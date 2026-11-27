/* Compute-local Page Version Tracker. OpenAurora's per-key list has twelve
 * record starts in the head and sixteen per continuation segment. */
#include "postgres.h"
#include "miscadmin.h"
#include "fmgr.h"
#include "access/dm_vm.h"
#include "access/heapam_xlog.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "catalog/storage_xlog.h"
#include "catalog/pg_type_d.h"
#include "portability/instr_time.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/fd.h"
#include "utils/array.h"
#include "utils/pg_lsn.h"
#include "neon.h"
#include "neon_utils.h"
#include "disaggregated_memory_client.h"
#include "dm_pvt.h"

/* OpenAurora's MemPoolClientShmemInit sizes: heads and continuations
 * draw from one pool. Slot zero terminates both chains. */
#define PVT_BUCKET_COUNT  (1U << 18)
typedef struct PVTSegment {
    uint32 next;
    XLogRecPtr starts[16];
} PVTSegment;

typedef struct PVTEntry {
    DMPageKey key;
    uint32 next_key;
    uint32 count, first, last;
    XLogRecPtr latest;
    XLogRecPtr starts[12];
} PVTEntry;

typedef struct PVTState {
    XLogRecPtr floor;  /* earliest covered base after startup or DB changes */
    XLogRecPtr gc_lsn; /* starts below this position are per-page summaries, not replay WAL */
    XLogRecPtr recovery_lsn; /* snapshot end; DM reads wait until WAL catches up */
    uint32 used, free_slot;
    uint32 buckets[PVT_BUCKET_COUNT];
    union {
        PVTEntry head;
        PVTSegment segment;
        uint32 free_next;
    } slots[FLEXIBLE_ARRAY_MEMBER];
} PVTState;

int dm_pvt_slots = DM_PVT_DEFAULT_SLOTS;
char *dm_pvt_directory = NULL;
int dm_pvt_checkpoint_interval = 60000;
static LWLock *pvt_lock;
static LWLock *checkpoint_lock;
static PVTState *state;
static uint8 tenant[16], timeline[16];
static bool have_identity;
static bool rebuilding;
static void LoadPVTCheckpoint(void);

static Size PVTShmemSize(void) {
    return add_size(offsetof(PVTState, slots),
                    mul_size((Size)dm_pvt_slots + 1, sizeof(state->slots[0])));
}

/* Only the GC worker owns these time samples; no per-record timestamps. */
typedef struct PVTGCSample {
    XLogRecPtr lsn;
    uint64 sampled_at;
    struct PVTGCSample *next;
} PVTGCSample;

typedef struct PVTGCRetention {
    PVTGCSample *first, *last;
    XLogRecPtr horizon;
} PVTGCRetention;

static PVTGCRetention gc_retention = {0};

XLogRecPtr LocalGCHorizon(int min_age_ms) {
    XLogRecPtr horizon = RecoveryInProgress() ? GetXLogReplayRecPtr(NULL) : DMPVTInsertTarget();
    PVTGCSample *sample;
    instr_time clock;
    uint64 now;

    for (int i = 0; i < NBuffers; i++) {
        XLogRecPtr unflushed_lsn = pg_atomic_read_u64(&dm_oldest_unflushed_lsn[i]);
        if (unflushed_lsn && unflushed_lsn < horizon) horizon = unflushed_lsn;
    }
    if (!min_age_ms) return horizon;

    INSTR_TIME_SET_CURRENT(clock);
    now = INSTR_TIME_GET_MICROSEC(clock);
    sample = palloc(sizeof(*sample));
    *sample = (PVTGCSample){horizon, now, NULL};
    if (gc_retention.last) gc_retention.last->next = sample;
    else gc_retention.first = sample;
    gc_retention.last = sample;
    while ((sample = gc_retention.first) && now - sample->sampled_at >= (uint64)min_age_ms * 1000) {
        gc_retention.horizon = sample->lsn;
        gc_retention.first = sample->next;
        pfree(sample);
    }
    return Min(horizon, gc_retention.horizon);
}

static bool PVTIdentity(void) {
    if (!have_identity)
        have_identity = neon_tenant && neon_timeline && strlen(neon_tenant) == 32 && strlen(neon_timeline) == 32 &&
                        HexDecodeString(tenant, neon_tenant, 16) && HexDecodeString(timeline, neon_timeline, 16);
    return have_identity;
}

static uint32 AllocatePVTSlot(void) {
    if (state->free_slot) {
        uint32 slot = state->free_slot;
        state->free_slot = state->slots[slot].free_next;
        return slot;
    }
    /* WAL insertion runs in a critical section, so ERROR becomes PANIC. */
    if (state->used == (uint32)dm_pvt_slots)
        elog(ERROR, "DM PVT shared memory is full");
    return ++state->used;
}

static void FreePVTSlot(uint32 slot) {
    state->slots[slot].free_next = state->free_slot;
    state->free_slot = slot;
}

static void FreePVTSegments(uint32 slot) {
    while (slot) {
        uint32 next = state->slots[slot].segment.next;
        FreePVTSlot(slot);
        slot = next;
    }
}

/* Insert hooks from different backends can publish starts out of order.
 * Compact towards the head, leaving all source links intact until done.
 * Ordinary pages keep the largest retired start in the same list. */
static void PrunePVTEntry(PVTEntry *entry, XLogRecPtr cutoff, bool keep_summary) {
    uint32 src = 0, dst = 0, kept = 0, pos = 0;
    uint32 remaining = entry->count;
    XLogRecPtr *out = entry->starts;
    XLogRecPtr *max_retired_lsn_ptr = NULL;
    uint32 capacity = lengthof(entry->starts);
    while (remaining) {
        const XLogRecPtr *in = src ? state->slots[src].segment.starts : entry->starts;
        uint32 n = Min(remaining, src ? lengthof(state->slots[src].segment.starts) : lengthof(entry->starts));
        for (uint32 i = 0; i < n; i++) {
            XLogRecPtr lsn = in[i];
            if (lsn < cutoff) {
                if (!keep_summary) continue;
                if (max_retired_lsn_ptr) {
                    *max_retired_lsn_ptr = Max(*max_retired_lsn_ptr, lsn);
                    continue;
                }
            }
            if (pos == capacity) {
                dst = dst ? state->slots[dst].segment.next : entry->first;
                out = state->slots[dst].segment.starts;
                capacity = lengthof(state->slots[dst].segment.starts);
                pos = 0;
            }
            if (lsn < cutoff) max_retired_lsn_ptr = &out[pos];
            out[pos++] = lsn;
            kept++;
        }
        remaining -= n;
        src = src ? state->slots[src].segment.next : entry->first;
    }
    Assert(kept > 0); /* a summary or a live record remains */
    if (dst) {
        FreePVTSegments(state->slots[dst].segment.next);
        state->slots[dst].segment.next = 0;
    } else {
        FreePVTSegments(entry->first);
        entry->first = 0;
    }
    entry->last = dst;
    entry->count = kept;
}

/* Keep one retired start per page to reject late stale DM images without
 * imposing the global cutoff on unchanged pages. */
void DMPVTGarbageCollect(XLogRecPtr cutoff) {
    if (!state || !cutoff) return;
    LWLockAcquire(checkpoint_lock, LW_EXCLUSIVE);
    LWLockAcquire(pvt_lock, LW_EXCLUSIVE);
    state->gc_lsn = Max(state->gc_lsn, cutoff);
    LWLockRelease(pvt_lock);
    for (uint32 first = 0; first < PVT_BUCKET_COUNT; first += 256) {
        CHECK_FOR_INTERRUPTS();
        LWLockAcquire(pvt_lock, LW_EXCLUSIVE);
        for (uint32 bucket = first; bucket < first + 256; bucket++) {
            uint32 *link = &state->buckets[bucket];
            while (*link) {
                uint32 slot = *link;
                PVTEntry *entry = &state->slots[slot].head;
                XLogRecPtr prune_before = cutoff;
                bool page = entry->key.block_num != InvalidBlockNumber;
                /* Keep the latest create/truncate as long as a covered base
                 * could predate it. Older guards can release their slots. */
                if (!page && entry->latest >= state->floor)
                    prune_before = Min(entry->latest, cutoff);
                if (!page && entry->latest < prune_before) {
                    *link = entry->next_key;
                    FreePVTSegments(entry->first);
                    FreePVTSlot(slot);
                } else {
                    PrunePVTEntry(entry, prune_before, page);
                    link = &entry->next_key;
                }
            }
        }
        LWLockRelease(pvt_lock);
    }
    LWLockRelease(checkpoint_lock);
}

static PVTEntry *FindPVTEntry(const DMPageKey *key, bool create) {
    uint32 bucket = DMPageKeyHash(key, 0) & (PVT_BUCKET_COUNT - 1);
    uint32 slot = state->buckets[bucket];
    PVTEntry *entry;
    while (slot) {
        entry = &state->slots[slot].head;
        if (DMPageKeyEquals(&entry->key, key)) return entry;
        slot = entry->next_key;
    }
    if (!create) return NULL;
    slot = AllocatePVTSlot();
    entry = &state->slots[slot].head;
    memset(entry, 0, sizeof(*entry));
    entry->key = *key;
    entry->next_key = state->buckets[bucket];
    state->buckets[bucket] = slot;
    return entry;
}

/* Called under the exclusive PVT lock, including during WAL insertion. */
static void AppendPVT(RelFileNode node, ForkNumber fork, BlockNumber block, XLogRecPtr lsn) {
    DMPageKey key;
    PVTEntry *entry;
    BuildDMPageKey(&key, tenant, timeline, node.spcNode, node.dbNode, node.relNode, fork, block);
    entry = FindPVTEntry(&key, true);
    if (entry->latest == lsn) return;
    if (entry->count < lengthof(entry->starts))
        entry->starts[entry->count] = lsn;
    else {
        uint32 pos = (entry->count - lengthof(entry->starts)) % 16;
        if (pos == 0) {
            uint32 seg = AllocatePVTSlot();
            if (entry->last) state->slots[entry->last].segment.next = seg;
            else entry->first = seg;
            entry->last = seg;
            state->slots[seg].segment.next = 0;
        }
        state->slots[entry->last].segment.starts[pos] = lsn;
    }
    entry->count++;
    entry->latest = Max(entry->latest, lsn);
}

/* Implicit VM clears in heap WAL have no registered VM block in Neon PG14. */
static bool TracksVM(RmgrId rm, uint8 op, const char *data, uint8 id, bool has_old) {
    if (!data) return false;
    if (rm == RM_HEAP2_ID && id == 0) {
        if (op == XLOG_HEAP2_MULTI_INSERT) return ((xl_heap_multi_insert *)data)->flags & XLH_INSERT_ALL_VISIBLE_CLEARED;
        if (op == XLOG_HEAP2_LOCK_UPDATED) return ((xl_heap_lock_updated *)data)->flags & XLH_LOCK_ALL_FROZEN_CLEARED;
    }
    if (rm != RM_HEAP_ID) return false;
    switch (op) {
        case XLOG_HEAP_INSERT: return id == 0 && (((xl_heap_insert *)data)->flags & XLH_INSERT_ALL_VISIBLE_CLEARED);
        case XLOG_HEAP_DELETE: return id == 0 && (((xl_heap_delete *)data)->flags & XLH_DELETE_ALL_VISIBLE_CLEARED);
        case XLOG_HEAP_LOCK: return id == 0 && (((xl_heap_lock *)data)->flags & XLH_LOCK_ALL_FROZEN_CLEARED);
        case XLOG_HEAP_UPDATE:
        case XLOG_HEAP_HOT_UPDATE: {
            uint8 flags = ((xl_heap_update *)data)->flags;
            return (id == (has_old ? 1 : 0) && (flags & XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED)) ||
                   (id == 0 && (flags & XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED));
        }
        default: return false;
    }
}

/* Record an unflushed WAL start by page identity, only if already buffered. */
static void DMRecordPageUnflushedLSN(RelFileNode node, ForkNumber fork, BlockNumber block, XLogRecPtr lsn) {
    BufferTag tag;
    uint32 hash;
    int slot;
    LWLock *lock;
    INIT_BUFFERTAG(tag, node, fork, block);
    hash = BufTableHashCode(&tag);
    lock = BufMappingPartitionLock(hash);
    LWLockAcquire(lock, LW_SHARED);
    slot = BufTableLookup(&tag, hash);
    if (slot >= 0) DMRecordBufferUnflushedLSN(slot + 1, lsn);
    LWLockRelease(lock);
}

/* Index a WAL record's pages and relation changes for all tracking paths.
 * lsn and end_lsn are the record's start and end positions, respectively. */
static void TrackWALRecordPages(RmgrId rm, uint8 info, const char *data, const DMWALBlock *blocks,
                                int nblocks, XLogRecPtr lsn, XLogRecPtr end_lsn) {
    uint8 op = info & ~XLR_INFO_MASK;
    bool has_old = nblocks > 1 && blocks[1].id == 1;
    if ((!nblocks && rm != RM_DBASE_ID && rm != RM_SMGR_ID) || !PVTIdentity()) return;
    if (dm_oldest_unflushed_lsn && !InRecovery && !rebuilding) {
        for (int i = 0; i < nblocks; i++) {
            const DMWALBlock *b = &blocks[i];
            DMRecordPageUnflushedLSN(b->rnode, b->forknum, b->blkno, lsn);
            if (TracksVM(rm, op & XLOG_HEAP_OPMASK, data, b->id, has_old))
                DMRecordPageUnflushedLSN(b->rnode, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(b->blkno), lsn);
        }
    }
    LWLockAcquire(pvt_lock, LW_EXCLUSIVE);
    if (!state->floor || rm == RM_DBASE_ID)
        state->floor = Max(state->floor, end_lsn);
    if (rm == RM_SMGR_ID && (op == XLOG_SMGR_CREATE || op == XLOG_SMGR_TRUNCATE)) {
        RelFileNode node = op == XLOG_SMGR_CREATE ? ((xl_smgr_create *)data)->rnode :
                                                    ((xl_smgr_truncate *)data)->rnode;
        AppendPVT(node, MAIN_FORKNUM, InvalidBlockNumber, lsn);
    }
    for (int i = 0; i < nblocks; i++) {
        const DMWALBlock *b = &blocks[i];
        AppendPVT(b->rnode, b->forknum, b->blkno, lsn);
        if (TracksVM(rm, op & XLOG_HEAP_OPMASK, data, b->id, has_old))
            AppendPVT(b->rnode, VISIBILITYMAP_FORKNUM, HEAPBLK_TO_MAPBLOCK(b->blkno), lsn);
    }
    LWLockRelease(pvt_lock);
}

/* Rebuild PVT from a decoded historical record without marking buffers unflushed. */
void RebuildPVTFromWALRecord(XLogReaderState *record) {
    DMWALBlock blocks[XLR_MAX_BLOCK_ID + 1];
    int count = 0;
    for (int id = 0; id <= record->max_block_id; id++) {
        DMWALBlock *block = &blocks[count];
        if (XLogRecGetBlockTag(record, id, &block->rnode, &block->forknum, &block->blkno)) {
            block->id = id;
            count++;
        }
    }
    rebuilding = true;
    TrackWALRecordPages(XLogRecGetRmid(record), XLogRecGetInfo(record), XLogRecGetData(record),
                        blocks, count, record->ReadRecPtr, record->EndRecPtr);
    rebuilding = false;
}

void DMPVTShmemRequest(void) {
    if (!DMClientEnabled() && (!dm_pvt_directory || !*dm_pvt_directory)) return;
    RequestAddinShmemSpace(MAXALIGN(PVTShmemSize()));
    RequestNamedLWLockTranche("neon_dm_pvt", 2);
}

void DMPVTShmemInit(void) {
    bool found;
    if (!DMClientEnabled() && (!dm_pvt_directory || !*dm_pvt_directory)) return;
    state = ShmemInitStruct("DM page versions", PVTShmemSize(), &found);
    if (!found) {
        state->floor = InvalidXLogRecPtr;
        state->used = 0;
        state->gc_lsn = InvalidXLogRecPtr;
        state->recovery_lsn = InvalidXLogRecPtr;
        state->free_slot = 0;
        memset(state->buckets, 0, sizeof(state->buckets));
    }
    pvt_lock = &GetNamedLWLockTranche("neon_dm_pvt")[0].lock;
    checkpoint_lock = &GetNamedLWLockTranche("neon_dm_pvt")[1].lock;
    if (!found) LoadPVTCheckpoint();
    dm_track_wal_hook = TrackWALRecordPages;
}

static int CompareStart(const void *a, const void *b) {
    XLogRecPtr x = *(const XLogRecPtr *)a, y = *(const XLogRecPtr *)b;
    return (x > y) - (x < y);
}

/* base is the page's completed EndRecPtr; target is the read upper bound.
 * A next record can start exactly at base. */
bool DMGetPageHistory(const DMPageKey *key, XLogRecPtr base, XLogRecPtr target,
                      XLogRecPtr **starts, int *count) {
    DMPageKey incarnation = *key;
    PVTEntry *entry;
    int n = 0;
    bool covered;
    *count = 0;
    *starts = NULL;
    if (!state) return false;
    incarnation.fork_num = MAIN_FORKNUM;
    incarnation.block_num = InvalidBlockNumber;
    LWLockAcquire(pvt_lock, LW_SHARED);
    covered = !state->recovery_lsn && state->floor && base >= state->floor && base <= target;
    entry = FindPVTEntry(&incarnation, false);
    if (entry && entry->latest >= base) covered = false;
    entry = FindPVTEntry(key, false);
    if (entry && entry->latest >= base) {
        uint32 seg = entry->first;
        uint32 i = 0;
        *starts = palloc(sizeof(XLogRecPtr) * entry->count);
        while (i < entry->count) {
            XLogRecPtr *items = i == 0 ? entry->starts : state->slots[seg].segment.starts;
            int len = Min(entry->count - i, i == 0 ? 12 : 16);
            for (int j = 0; j < len; j++) {
                if (key->block_num != InvalidBlockNumber && items[j] < state->gc_lsn) {
                    if (items[j] >= base) covered = false;
                    continue;
                }
                if (items[j] >= base && items[j] < target)
                    (*starts)[n++] = items[j];
            }
            if (i) seg = state->slots[seg].segment.next;
            i += len;
        }
    }
    LWLockRelease(pvt_lock);
    if (n > 1) {
        int unique = 1;
        qsort(*starts, n, sizeof(XLogRecPtr), CompareStart);
        for (int i = 1; i < n; i++)
            if ((*starts)[i] != (*starts)[unique-1]) (*starts)[unique++] = (*starts)[i];
        n = unique;
    }
    *count = n;
    return covered;
}

/* Diagnostic view of replay starts and relation guards, even before coverage.
 * Per-page retired summaries are excluded. */
PG_FUNCTION_INFO_V1(neon_dm_pvt);
Datum neon_dm_pvt(PG_FUNCTION_ARGS) {
    DMPageKey key;
    XLogRecPtr *starts;
    int count;
    Datum *values;
    if (!PVTIdentity()) PG_RETURN_NULL();
    BuildDMPageKey(&key, tenant, timeline, PG_GETARG_OID(0), PG_GETARG_OID(1), PG_GETARG_OID(2),
                   PG_GETARG_INT32(3), PG_GETARG_UINT32(4));
    DMGetPageHistory(&key, PG_GETARG_LSN(5), PG_GETARG_LSN(6), &starts, &count);
    if (!count) PG_RETURN_ARRAYTYPE_P(construct_empty_array(LSNOID));
    values = palloc(sizeof(Datum) * count);
    for (int i = 0; i < count; i++) values[i] = LSNGetDatum(starts[i]);
    PG_RETURN_ARRAYTYPE_P(construct_array(values, count, LSNOID, 8, FLOAT8PASSBYVAL, TYPALIGN_DOUBLE));
}

/* Same-architecture prototype format. Save the complete retained lists so a
 * checkpoint also works when GC is disabled. Retired maximum starts are retained. */
typedef struct PVTCheckpoint {
    uint8 tenant[16], timeline[16];
    uint64 system_id;
    XLogRecPtr end, floor, gc_lsn;
} PVTCheckpoint;

typedef struct PVTCheckpointEntry {
    DMPageKey key;
    uint32 count;
} PVTCheckpointEntry;

static void CheckpointPath(char *path) {
    if (!is_absolute_path(dm_pvt_directory))
        elog(ERROR, "neon.dm_pvt_directory must be an absolute path outside PGDATA");
    snprintf(path, MAXPGPATH, "%s/%s-%s.pvt", dm_pvt_directory, neon_tenant, neon_timeline);
}

static void ReadCheckpointBytes(FILE *file, void *data, size_t bytes) {
    if (fread(data, 1, bytes, file) != bytes)
        elog(ERROR, "could not read DM PVT checkpoint");
}

/* Called before installing WAL hooks, while the postmaster owns new shmem. */
static void LoadPVTCheckpoint(void) {
    char path[MAXPGPATH];
    PVTCheckpoint header;
    PVTCheckpointEntry entry;
    FILE *file;
    if (!dm_pvt_directory || !*dm_pvt_directory || !PVTIdentity()) return;
    CheckpointPath(path);
    file = fopen(path, "rb");
    if (!file) {
        if (errno != ENOENT) elog(ERROR, "could not open DM PVT checkpoint %s: %m", path);
        return;
    }
    ReadCheckpointBytes(file, &header, sizeof(header));
    if (header.system_id != GetSystemIdentifier() ||
        memcmp(header.tenant, tenant, 16) || memcmp(header.timeline, timeline, 16) ||
        !header.end || !header.floor || header.floor > header.end || header.gc_lsn > header.end)
        elog(ERROR, "invalid DM PVT checkpoint %s", path);
    for (;;) {
        ReadCheckpointBytes(file, &entry, sizeof(entry));
        if (!entry.count) break;
        for (uint32 i = 0; i < entry.count; i++) {
            XLogRecPtr lsn;
            RelFileNode node = {entry.key.spc_oid, entry.key.db_oid, entry.key.rel_number};
            ReadCheckpointBytes(file, &lsn, sizeof(lsn));
            if (!lsn || lsn >= header.end) elog(ERROR, "invalid DM PVT checkpoint LSN");
            AppendPVT(node, entry.key.fork_num, entry.key.block_num, lsn);
        }
    }
    fclose(file);
    state->floor = header.floor;
    state->gc_lsn = header.gc_lsn;
    state->recovery_lsn = header.end;
    elog(LOG, "DM PVT checkpoint loaded through %X/%X", LSN_FORMAT_ARGS(header.end));
}

XLogRecPtr DMPVTRecoveryStart(void) {
    XLogRecPtr lsn;
    if (!state) return InvalidXLogRecPtr;
    LWLockAcquire(pvt_lock, LW_SHARED);
    lsn = state->recovery_lsn;
    LWLockRelease(pvt_lock);
    return lsn;
}

void DMPVTRecoveryComplete(void) {
    LWLockAcquire(pvt_lock, LW_EXCLUSIVE);
    state->recovery_lsn = InvalidXLogRecPtr;
    LWLockRelease(pvt_lock);
}

static void WriteCheckpointBytes(FILE *file, const void *data, size_t bytes) {
    if (fwrite(data, 1, bytes, file) != bytes)
        elog(ERROR, "could not write DM PVT checkpoint: %m");
}

bool DMPVTCheckpoint(XLogRecPtr end) {
    char path[MAXPGPATH], temporary[MAXPGPATH];
    PVTCheckpoint header = {0};
    PVTCheckpointEntry stop = {0};
    FILE *file;
    StringInfoData bucket_data;
    if (!state || !dm_pvt_directory || !*dm_pvt_directory || !PVTIdentity() || !end) return false;
    LWLockAcquire(checkpoint_lock, LW_EXCLUSIVE);
    LWLockAcquire(pvt_lock, LW_SHARED);
    header.floor = state->floor;
    header.gc_lsn = state->gc_lsn;
    if (state->recovery_lsn || !header.floor || header.floor > end || header.gc_lsn > end) {
        LWLockRelease(pvt_lock);
        LWLockRelease(checkpoint_lock);
        return false;
    }
    LWLockRelease(pvt_lock);
    header.system_id = GetSystemIdentifier();
    memcpy(header.tenant, tenant, 16);
    memcpy(header.timeline, timeline, 16);
    header.end = end;
    CheckpointPath(path);
    snprintf(temporary, sizeof(temporary), "%s.tmp", path);
    if (MakePGDirectory(dm_pvt_directory) < 0 && errno != EEXIST)
        elog(ERROR, "could not create DM PVT directory %s: %m", dm_pvt_directory);
    file = AllocateFile(temporary, "wb");
    if (!file) elog(ERROR, "could not open DM PVT checkpoint %s: %m", temporary);
    initStringInfo(&bucket_data);
    WriteCheckpointBytes(file, &header, sizeof(header));
    for (uint32 bucket = 0; bucket < PVT_BUCKET_COUNT; bucket++) {
        CHECK_FOR_INTERRUPTS();
        resetStringInfo(&bucket_data);
        LWLockAcquire(pvt_lock, LW_SHARED);
        for (uint32 slot = state->buckets[bucket]; slot; slot = state->slots[slot].head.next_key) {
            PVTEntry *entry = &state->slots[slot].head;
            PVTCheckpointEntry saved = {entry->key, 0};
            int offset = bucket_data.len;
            uint32 segment = 0, remaining = entry->count;
            appendBinaryStringInfo(&bucket_data, (char *)&saved, sizeof(saved));
            while (remaining) {
                XLogRecPtr *items = segment ? state->slots[segment].segment.starts : entry->starts;
                uint32 n = Min(remaining, segment ? 16 : 12);
                for (uint32 i = 0; i < n; i++) {
                    if (items[i] < end) {
                        appendBinaryStringInfo(&bucket_data, (char *)&items[i], sizeof(items[i]));
                        saved.count++;
                    }
                }
                remaining -= n;
                segment = segment ? state->slots[segment].segment.next : entry->first;
            }
            if (saved.count) memcpy(bucket_data.data + offset, &saved, sizeof(saved));
            else bucket_data.len = offset;
        }
        LWLockRelease(pvt_lock);
        WriteCheckpointBytes(file, bucket_data.data, bucket_data.len);
    }
    pfree(bucket_data.data);
    WriteCheckpointBytes(file, &stop, sizeof(stop));
    if (fflush(file) || pg_fsync(fileno(file)))
        elog(ERROR, "could not sync DM PVT checkpoint: %m");
    if (FreeFile(file)) elog(ERROR, "could not close DM PVT checkpoint: %m");
    if (durable_rename(temporary, path, ERROR)) elog(ERROR, "could not publish DM PVT checkpoint");
    LWLockRelease(checkpoint_lock);
    return true;
}
