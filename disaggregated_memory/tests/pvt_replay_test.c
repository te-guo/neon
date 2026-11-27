#include "postgres.h"
#include "fmgr.h"
#include "access/relation.h"
#include "access/generic_xlog.h"
#include "access/xlog.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "utils/pg_lsn.h"
#include "utils/rel.h"
#include "disaggregated_memory_client.h"
#include "dm_client.h"
#include "dm_pvt.h"
#include "neon.h"
#include "neon_utils.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(dm_test_page);
PG_FUNCTION_INFO_V1(dm_test_seed_dm);
PG_FUNCTION_INFO_V1(dm_test_generic_update);
PG_FUNCTION_INFO_V1(dm_test_request_rat_sync);
PG_FUNCTION_INFO_V1(dm_test_remove_item);
PG_FUNCTION_INFO_V1(dm_test_stale_address);
PG_FUNCTION_INFO_V1(dm_test_gc);
PG_FUNCTION_INFO_V1(dm_test_rat_offset);
PG_FUNCTION_INFO_V1(dm_test_read_ahead);

PG_FUNCTION_INFO_V1(dm_test_pending_start);
PG_FUNCTION_INFO_V1(dm_test_history_covered);
PG_FUNCTION_INFO_V1(dm_test_recovery_start);

Datum dm_test_recovery_start(PG_FUNCTION_ARGS) {
    PG_RETURN_LSN(DMPVTRecoveryStart());
}

Datum dm_test_history_covered(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
    DMPageKey key;
    uint8 tenant[16], timeline[16];
    XLogRecPtr *starts;
    int count;
    bool covered;
    HexDecodeString(tenant, neon_tenant, 16);
    HexDecodeString(timeline, neon_timeline, 16);
    BuildDMPageKey(&key, tenant, timeline, rel->rd_node.spcNode, rel->rd_node.dbNode,
                   rel->rd_node.relNode, PG_GETARG_INT32(1), 0);
    covered = DMGetPageHistory(&key, PG_GETARG_LSN(2), PG_GETARG_LSN(3), &starts, &count);
    if (starts) pfree(starts);
    relation_close(rel, AccessShareLock);
    PG_RETURN_BOOL(covered);
}

Datum dm_test_pending_start(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
    Buffer buf = ReadBufferExtended(rel, PG_GETARG_INT32(1), 0, RBM_NORMAL, NULL);
    XLogRecPtr start = dm_oldest_unflushed_lsn ? pg_atomic_read_u64(&dm_oldest_unflushed_lsn[buf - 1]) : 0;
    ReleaseBuffer(buf);
    relation_close(rel, AccessShareLock);
    PG_RETURN_LSN(start);
}

Datum dm_test_gc(PG_FUNCTION_ARGS) {
    DMPVTGarbageCollect(PG_GETARG_LSN(0));
    PG_RETURN_VOID();
}

/* Use a real standby with paused replay and a primary-produced future LSN.
 * The DM entry point must decline before reading or changing the caller's page. */
Datum dm_test_read_ahead(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
    XLogRecPtr target = PG_GETARG_LSN(2);
    neon_request_lsns req = {.request_lsn=target, .not_modified_since=target, .effective_request_lsn=target};
    PGAlignedBlock page, untouched;
    DMClientStats before, after;
    bool replayed = false;
    bool hit;

    if (!RecoveryInProgress() || target <= GetXLogReplayRecPtr(NULL))
        elog(ERROR, "expected a standby request ahead of completed replay");
    memset(untouched.data, 0x5a, BLCKSZ);
    memcpy(page.data, untouched.data, BLCKSZ);
    before = GetMemPoolStats(NULL);
    hit = ReadPageFromDM(InfoFromRelation(rel), MAIN_FORKNUM, PG_GETARG_UINT32(1), req,
                        page.data, InvalidBuffer, false, &replayed);
    after = GetMemPoolStats(NULL);
    if (hit || replayed || after.fetches != before.fetches ||
        memcmp(page.data, untouched.data, BLCKSZ) != 0)
        elog(ERROR, "DM did not decline the request before fetching its page");
    relation_close(rel, AccessShareLock);
    PG_RETURN_BOOL(true);
}

/* Inspect the compute's shared RAT without reading the relation's data page. */
Datum dm_test_rat_offset(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
    RelFileNode node = rel->rd_node;
    uint8 tenant[16], timeline[16];
    DMPageKey key;
    uint64 offset;
    if (!HexDecodeString(tenant, neon_tenant, 16) || !HexDecodeString(timeline, neon_timeline, 16))
        elog(ERROR, "invalid DM test identity");
    BuildDMPageKey(&key, tenant, timeline, node.spcNode, node.dbNode, node.relNode, MAIN_FORKNUM, PG_GETARG_UINT32(1));
    relation_close(rel, AccessShareLock);
    if (!LookupDMPageAddress(&key, &offset)) PG_RETURN_NULL();
    PG_RETURN_INT64((int64)offset);
}

/* Model a stale RAT entry on the test's single memory node. The slot for
 * block 1 still holds a CRC-valid page, but the reader requests block 0. */
Datum dm_test_stale_address(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
    RelFileNode node = rel->rd_node;
    uint8 tenant[16], timeline[16];
    uint64 offset;
    DMPageKey key;
    if (!HexDecodeString(tenant, neon_tenant, 16) || !HexDecodeString(timeline, neon_timeline, 16))
        elog(ERROR, "invalid DM test identity");
    BuildDMPageKey(&key, tenant, timeline, node.spcNode, node.dbNode, node.relNode, MAIN_FORKNUM, 1);
    if (!LookupDMPageAddress(&key, &offset))
        elog(ERROR, "block 1 missing from the standby RAT");
    key.block_num = 0;
    UpdateDMPageAddress(0, offset, &key);
    relation_close(rel, AccessShareLock);
    PG_RETURN_VOID();
}

Datum dm_test_request_rat_sync(PG_FUNCTION_ARGS) {
    RequestRATSync(true);
    PG_RETURN_VOID();
}

/* ReadBufferExtended exercises normal compute reads. Supplying an LSN instead
 * asks Page Server for the exact page version used as the comparison oracle. */
Datum dm_test_page(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessShareLock);
    ForkNumber fork = PG_GETARG_INT32(1);
    BlockNumber block = PG_GETARG_UINT32(2);
    bytea *result = palloc(BLCKSZ + VARHDRSZ);
    SET_VARSIZE(result, BLCKSZ + VARHDRSZ);
    if (PG_ARGISNULL(3)) {
        Buffer buf = ReadBufferExtended(rel, fork, block, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        memcpy(VARDATA(result), BufferGetPage(buf), BLCKSZ);
        UnlockReleaseBuffer(buf);
    } else {
        XLogRecPtr lsn = PG_GETARG_LSN(3);
        neon_request_lsns req = {.request_lsn=lsn, .not_modified_since=lsn, .effective_request_lsn=lsn};
        PGAlignedBlock page;
        XLogFlush(lsn);
        neon_read_at_lsn(InfoFromRelation(rel), fork, block, req, page.data);
        memcpy(VARDATA(result), page.data, BLCKSZ);
    }
    relation_close(rel, AccessShareLock);
    PG_RETURN_BYTEA_P(result);
}

/* Test fixture: evict only this dedicated relation's fork after flushing it,
 * then publish a known earlier image to the actual memory node (covering). */
Datum dm_test_seed_dm(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessExclusiveLock);
    ForkNumber fork = PG_GETARG_INT32(1);
    BlockNumber first = 0;
    FlushRelationBuffers(rel);
    DropRelFileNodeBuffers(RelationGetSmgr(rel), &fork, 1, &first);
    if (!PG_ARGISNULL(3)) {
        bytea *image = PG_GETARG_BYTEA_PP(3);
        if (VARSIZE_ANY_EXHDR(image) != BLCKSZ) elog(ERROR, "expected one PG page");
        if (DMStorageReadComplete(InfoFromRelation(rel), fork, PG_GETARG_UINT32(2), VARDATA_ANY(image)))
            elog(ERROR, "synchronous DM seed failed");
    }
    relation_close(rel, AccessExclusiveLock);
    PG_RETURN_VOID();
}

/* Exercise the PG14 generic WAL delta on a heap page of the test table. */
Datum dm_test_generic_update(PG_FUNCTION_ARGS) {
    Relation rel = relation_open(PG_GETARG_OID(0), AccessExclusiveLock);
    Buffer buf = ReadBuffer(rel, 0);
    GenericXLogState *state;
    Page page;
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    state = GenericXLogStart(rel);
    page = GenericXLogRegisterBuffer(state, buf, 0);
    ((PageHeader)page)->pd_flags ^= PD_PAGE_FULL;
    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
    relation_close(rel, AccessExclusiveLock);
    PG_RETURN_VOID();
}

/* Damage only the caller's copy. The first delta still applies, the second
 * references this absent tuple and must cause a full storage fallback. */
Datum dm_test_remove_item(PG_FUNCTION_ARGS) {
    bytea *bytes = PG_GETARG_BYTEA_P_COPY(0);
    Page page = VARDATA(bytes);
    OffsetNumber offset = PG_GETARG_INT32(1);
    if (VARSIZE(bytes) != BLCKSZ + VARHDRSZ || offset < FirstOffsetNumber ||
        offset > PageGetMaxOffsetNumber(page))
        elog(ERROR, "invalid test tuple offset");
    ItemIdSetUnused(PageGetItemId(page, offset));
    PG_RETURN_BYTEA_P(bytes);
}
