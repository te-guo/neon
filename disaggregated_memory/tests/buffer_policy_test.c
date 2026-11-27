#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "access/table.h"
#include "executor/instrument.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "storage/freespace.h"
#include "storage/lock.h"
#include "access/visibilitymap.h"
#include "utils/rel.h"
#include "neon_lwlsncache.h"
#include "pagestore_client.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(dm_test_extend);
PG_FUNCTION_INFO_V1(dm_test_read_page);
PG_FUNCTION_INFO_V1(dm_test_flush);
PG_FUNCTION_INFO_V1(dm_test_modify_aux);
PG_FUNCTION_INFO_V1(dm_test_lwlsn);
PG_FUNCTION_INFO_V1(dm_test_request_lsn);
PG_FUNCTION_INFO_V1(dm_test_page_state);
PG_FUNCTION_INFO_V1(dm_test_page_lsn);
PG_FUNCTION_INFO_V1(dm_test_hint_page);
PG_FUNCTION_INFO_V1(dm_test_flush_fail);
PG_FUNCTION_INFO_V1(dm_test_flush_pause);

static dm_fill_buffer_hook_type saved_fill_hook;
static bool fail_fill;
static uint64 pause_key;

static bool test_fill_hook(SMgrRelation rel, ForkNumber fork, BlockNumber block, char* page) {
    LOCKTAG tag;

    if (fail_fill)
        ereport(ERROR, (errmsg("injected DM fill failure")));
    SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32)(pause_key >> 32), (uint32)pause_key, 1);
    LockAcquire(&tag, ExclusiveLock, true, false);
    LockRelease(&tag, ExclusiveLock, true);
    return saved_fill_hook(rel, fork, block, page);
}

static void controlled_flush(Oid oid, bool fail, uint64 key) {
    Relation rel = table_open(oid, AccessShareLock);

    saved_fill_hook = dm_fill_buffer_hook;
    if (!saved_fill_hook)
        ereport(ERROR, (errmsg("DM fill hook is not installed")));
    fail_fill = fail;
    pause_key = key;
    PG_TRY();
    {
        dm_fill_buffer_hook = test_fill_hook;
        FlushRelationBuffers(rel);
        dm_fill_buffer_hook = saved_fill_hook;
    }
    PG_CATCH();
    {
        dm_fill_buffer_hook = saved_fill_hook;
        PG_RE_THROW();
    }
    PG_END_TRY();
    table_close(rel, AccessShareLock);
}

Datum dm_test_flush_fail(PG_FUNCTION_ARGS) {
    controlled_flush(PG_GETARG_OID(0), true, 0);
    PG_RETURN_VOID();
}

Datum dm_test_flush_pause(PG_FUNCTION_ARGS) {
    controlled_flush(PG_GETARG_OID(0), false, PG_GETARG_INT64(1));
    PG_RETURN_VOID();
}

/* Bits 0/1 describe dirty/fill-only while the page remains pinned. */
Datum dm_test_page_state(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessShareLock);
    Buffer buffer = ReadBufferExtended(rel, PG_GETARG_INT32(1), PG_GETARG_INT32(2), RBM_NORMAL, NULL);
    BufferDesc* header = GetBufferDescriptor(buffer - 1);
    uint32 state = LockBufHdr(header);
    int result = ((state & BM_DIRTY) ? 1 : 0) | (pg_atomic_read_u32(&header->dm_fill_only) ? 2 : 0);

    UnlockBufHdr(header, state);
    ReleaseBuffer(buffer);
    table_close(rel, AccessShareLock);
    PG_RETURN_INT32(result);
}

Datum dm_test_page_lsn(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessShareLock);
    Buffer buffer = ReadBufferExtended(rel, PG_GETARG_INT32(1), PG_GETARG_INT32(2), RBM_NORMAL, NULL);
    XLogRecPtr lsn;

    LockBuffer(buffer, BUFFER_LOCK_SHARE);
    lsn = BufferGetLSNAtomic(buffer);
    UnlockReleaseBuffer(buffer);
    table_close(rel, AccessShareLock);
    PG_RETURN_INT64(lsn);
}

Datum dm_test_hint_page(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessShareLock);
    Buffer buffer = ReadBufferExtended(rel, VISIBILITYMAP_FORKNUM, 0, RBM_NORMAL, NULL);

    LockBuffer(buffer, BUFFER_LOCK_SHARE);
    /* Unused on VM pages; exercises a real hint write without altering bits. */
    ((PageHeader)BufferGetPage(buffer))->pd_prune_xid ^= 1;
    MarkBufferDirtyHint(buffer, false);
    UnlockReleaseBuffer(buffer);
    table_close(rel, AccessShareLock);
    PG_RETURN_VOID();
}

/* Exercise P_NEW without an INSERT subsequently marking the page dirty.
 * Observe the state while pinned, before inspection queries can evict it. */
Datum dm_test_extend(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessExclusiveLock);
    Buffer buffer = ReadBufferExtended(rel, MAIN_FORKNUM, P_NEW, RBM_NORMAL, NULL);
    BufferDesc* header = BufferIsLocal(buffer) ? GetLocalBufferDescriptor(-buffer - 1)
                                             : GetBufferDescriptor(buffer - 1);
    bool dirty = (pg_atomic_read_u32(&header->state) & BM_DIRTY) != 0;

    ReleaseBuffer(buffer);
    table_close(rel, AccessExclusiveLock);
    PG_RETURN_BOOL(dirty);
}

Datum dm_test_read_page(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessShareLock);
    Buffer buffer = ReadBufferExtended(rel, PG_GETARG_INT32(1), PG_GETARG_INT32(2), RBM_NORMAL, NULL);
    BufferDesc* header = GetBufferDescriptor(buffer - 1);
    bool dirty = (pg_atomic_read_u32(&header->state) & BM_DIRTY) != 0;

    ReleaseBuffer(buffer);
    table_close(rel, AccessShareLock);
    PG_RETURN_BOOL(dirty);
}

Datum dm_test_flush(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessExclusiveLock);
    uint64 before = pgWalUsage.wal_bytes;
    uint64 bytes;

    FlushRelationBuffers(rel);
    bytes = pgWalUsage.wal_bytes - before;
    table_close(rel, AccessExclusiveLock);
    PG_RETURN_INT64(bytes);
}

/* Modify real auxiliary-page contents through the same APIs as PostgreSQL.
 * Clearing VM bits is conservative; no heap tuple is changed by this helper. */
Datum dm_test_modify_aux(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessExclusiveLock);
    Size space = GetRecordedFreeSpace(rel, 0);
    Buffer vm = InvalidBuffer;
    bool cleared;

    RecordPageWithFreeSpace(rel, 0, space ? 0 : BLCKSZ / 2);
    visibilitymap_pin(rel, 0, &vm);
    cleared = visibilitymap_clear(rel, 0, vm, VISIBILITYMAP_VALID_BITS);
    ReleaseBuffer(vm);
    table_close(rel, AccessExclusiveLock);
    PG_RETURN_BOOL(cleared);
}

Datum dm_test_lwlsn(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessShareLock);
    XLogRecPtr lsn;

    neon_get_lwlsn_v(InfoFromRelation(rel), PG_GETARG_INT32(1), PG_GETARG_INT32(2), 1, &lsn);
    table_close(rel, AccessShareLock);
    PG_RETURN_INT64(lsn);
}

Datum dm_test_request_lsn(PG_FUNCTION_ARGS) {
    Relation rel = table_open(PG_GETARG_OID(0), AccessShareLock);
    neon_request_lsns lsns;

    neon_get_request_lsns(InfoFromRelation(rel), PG_GETARG_INT32(1), PG_GETARG_INT32(2), &lsns, 1);
    table_close(rel, AccessShareLock);
    PG_RETURN_INT64(lsns.not_modified_since);
}
