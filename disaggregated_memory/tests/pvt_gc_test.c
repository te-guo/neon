/* Run the actual PVT implementation in an isolated PG backend. No Neon
 * services or WAL hooks are installed by this fixture. */
#include "postgres.h"
#include "access/xlogdefs.h"
#include <time.h>

static bool TestRecoveryInProgress(void);
static XLogRecPtr TestInsertTarget(void);
static XLogRecPtr TestReplayRecPtr(TimeLineID *timeline);
static int TestClockGettime(clockid_t clock_id, struct timespec *value);

#define RecoveryInProgress TestRecoveryInProgress
#define DMPVTInsertTarget TestInsertTarget
#define GetXLogReplayRecPtr TestReplayRecPtr
#define clock_gettime TestClockGettime
#include "../../pgxn/neon/dm_pvt.c"
#undef RecoveryInProgress
#undef DMPVTInsertTarget
#undef GetXLogReplayRecPtr
#undef clock_gettime

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(dm_pvt_gc_test);

char *neon_tenant;
char *neon_timeline;
bool DMClientEnabled(void) { return false; }
bool HexDecodeString(uint8 *result, char *input, int nbytes) { return false; }

#define CHECK(condition) do { \
    if (!(condition)) elog(ERROR, "PVT GC test failed at line %d: %s", __LINE__, #condition); \
} while (0)

static RelFileNode node = {1663, 123, 456};
static bool test_standby;
static XLogRecPtr test_completed;
static uint64 test_now;

static bool TestRecoveryInProgress(void) { return test_standby; }
static XLogRecPtr TestInsertTarget(void) {
    CHECK(!test_standby);
    return test_completed;
}
static XLogRecPtr TestReplayRecPtr(TimeLineID *timeline) {
    CHECK(test_standby);
    return test_completed;
}
static int TestClockGettime(clockid_t clock_id, struct timespec *value) {
    value->tv_sec = test_now / 1000000;
    value->tv_nsec = (test_now % 1000000) * 1000;
    return 0;
}

/* Exercise the merged production entry point with controlled WAL and time. */
static XLogRecPtr SampleHorizon(PVTGCRetention *history, XLogRecPtr completed,
                               uint64 now, int min_age_ms) {
    XLogRecPtr result;
    gc_retention = *history;
    test_completed = completed;
    test_now = now;
    result = LocalGCHorizon(min_age_ms);
    *history = gc_retention;
    return result;
}

static DMPageKey Key(BlockNumber block) {
    DMPageKey key;
    BuildDMPageKey(&key, tenant, timeline, node.spcNode, node.dbNode,
                   node.relNode, MAIN_FORKNUM, block);
    return key;
}

static void Append(BlockNumber block, XLogRecPtr lsn) {
    LWLockAcquire(pvt_lock, LW_EXCLUSIVE);
    AppendPVT(node, MAIN_FORKNUM, block, lsn);
    LWLockRelease(pvt_lock);
}

static void History(DMPageKey key, XLogRecPtr base, XLogRecPtr target,
                    bool covered, const XLogRecPtr *expected, int n) {
    XLogRecPtr *starts;
    int count;
    CHECK(DMGetPageHistory(&key, base, target, &starts, &count) == covered);
    CHECK(count == n);
    for (int i = 0; i < n; i++) CHECK(starts[i] == expected[i]);
    if (starts) pfree(starts);
}

/* Inspect retention independently of DMGetPageHistory, which intentionally
 * omits summaries from its replay output. */
static void Summary(DMPageKey key, XLogRecPtr expected, uint32 total) {
    PVTEntry *entry = FindPVTEntry(&key, false);
    uint32 seg = 0, remaining, retired = 0;
    CHECK(entry && entry->count == total);
    remaining = entry->count;
    while (remaining) {
        const XLogRecPtr *items = seg ? state->slots[seg].segment.starts : entry->starts;
        uint32 n = Min(remaining, seg ? 16 : 12);
        for (uint32 i = 0; i < n; i++) {
            if (items[i] < state->gc_lsn) {
                CHECK(items[i] == expected);
                retired++;
            }
        }
        remaining -= n;
        seg = seg ? state->slots[seg].segment.next : entry->first;
    }
    CHECK(retired == (expected ? 1 : 0));
    if (total <= 12) CHECK(!entry->first && !entry->last);
}

Datum dm_pvt_gc_test(PG_FUNCTION_ARGS) {
    LWLock lock, save_lock;
    DMPageKey hot = Key(0), cold = Key(1), collision = hot;
    XLogRecPtr live[] = {230};
    XLogRecPtr expected[100];
    uint32 used;
    int saved_slots = dm_pvt_slots;
    pg_atomic_uint64 *saved_unflushed = dm_oldest_unflushed_lsn;
    dm_oldest_unflushed_lsn = palloc(sizeof(pg_atomic_uint64) * NBuffers);
    for (int i = 0; i < NBuffers; i++)
        pg_atomic_init_u64(&dm_oldest_unflushed_lsn[i], 0);
    dm_pvt_slots = 1 << 26;
    CHECK(PVTShmemSize() == offsetof(PVTState, slots) + ((Size)dm_pvt_slots + 1) * sizeof(state->slots[0]));
    CHECK(PVTShmemSize() > UINT32_MAX);
    dm_pvt_slots = 4096;
    state = palloc0(PVTShmemSize());
    state->floor = 100;
    LWLockInitialize(&lock, LWTRANCHE_BUFFER_MAPPING);
    LWLockInitialize(&save_lock, LWTRANCHE_BUFFER_MAPPING);
    checkpoint_lock = &save_lock;
    pvt_lock = &lock;

    Append(0, 110);
    Append(0, 150);
    Append(0, 230);
    Append(1, 110);
    /* A real hash collision must not inherit the hot page's summary. */
    do { collision.block_num++; }
    while ((DMPageKeyHash(&collision, 0) & (PVT_BUCKET_COUNT - 1)) !=
           (DMPageKeyHash(&hot, 0) & (PVT_BUCKET_COUNT - 1)));
    Append(collision.block_num, 110);
    DMPVTGarbageCollect(200);
    Summary(hot, 150, 2);
    Summary(cold, 110, 1);
    History(hot, 120, 300, false, live, 1);
    History(hot, 150, 300, false, live, 1);
    History(hot, 151, 300, true, live, 1);
    History(hot, 151, 230, true, NULL, 0);
    History(hot, 230, 300, true, live, 1);
    History(cold, 120, 300, true, NULL, 0);
    History(collision, 120, 300, true, NULL, 0);
    DMPVTGarbageCollect(230); /* exactly cutoff remains replayable */
    Summary(hot, 150, 2);
    DMPVTGarbageCollect(231);
    DMPVTGarbageCollect(231); /* idempotent, including summary-only entries */
    DMPVTGarbageCollect(200); /* a lower cutoff cannot revive retired WAL */
    Summary(hot, 230, 1);
    History(hot, 230, 300, false, NULL, 0);
    History(hot, 231, 300, true, NULL, 0);
    History(cold, 120, 300, true, NULL, 0);
    elog(NOTICE, "PVT GC: stale/equal bases rejected, unchanged and colliding pages accepted");

    /* TrackWALRecordPages must accept starts below an already-published cutoff.
     * Reads reject a stale base even before the next compaction. */
    {
        DMWALBlock block = {node, MAIN_FORKNUM, 3, 0};
        DMPageKey late = Key(3), vm = Key(0);
        xl_heap_insert insert = {0};
        have_identity = true;
        TrackWALRecordPages(RM_GENERIC_ID, 0, NULL, &block, 1, 150, 160);
        TrackWALRecordPages(RM_GENERIC_ID, 0, NULL, &block, 1, 190, 200);
        CHECK(FindPVTEntry(&late, false) && FindPVTEntry(&late, false)->count == 2);
        History(late, 150, 300, false, NULL, 0);
        History(late, 190, 300, false, NULL, 0);
        History(late, 200, 300, true, NULL, 0);
        block.blkno = 4;
        insert.flags = XLH_INSERT_ALL_VISIBLE_CLEARED;
        TrackWALRecordPages(RM_HEAP_ID, XLOG_HEAP_INSERT, (char *)&insert, &block, 1, 200, 210);
        vm.fork_num = VISIBILITYMAP_FORKNUM;
        History(Key(4), 200, 300, false, NULL, 0);
        History(vm, 200, 300, false, NULL, 0);
        DMPVTGarbageCollect(231);
        Summary(late, 190, 1);
        Summary(Key(4), 200, 1);
        Summary(vm, 200, 1);
        History(late, 200, 300, true, NULL, 0);
        History(vm, 210, 300, true, NULL, 0);
        have_identity = false;
    }
    elog(NOTICE, "PVT GC: late starts and implicit VM tracked below cutoff, then compacted into summaries");

    /* Mixed insertion order, duplicates, and the first retired value in a
     * continuation exercise compaction across both segment boundaries. */
    hot = Key(2);
    for (int i = 88; i < 100; i++) Append(2, 1000 + i * 10);
    for (int i = 0; i < 88; i++) Append(2, 1000 + ((i * 37) % 88) * 10);
    Append(2, 1500);
    Append(2, 1890);
    used = state->used;
    DMPVTGarbageCollect(1500);
    Summary(hot, 1490, 53); /* 50 live + two duplicates + one summary */
    for (int i = 0; i < 50; i++) expected[i] = 1500 + i * 10;
    History(hot, 1491, 3000, true, expected, 50);
    DMPVTGarbageCollect(1891);
    Summary(hot, 1890, 11);
    for (int i = 0; i < 10; i++) expected[i] = 1900 + i * 10;
    History(hot, 1891, 3000, true, expected, 10);
    for (int i = 0; i < 32; i++) Append(2, 2000 + i * 10);
    CHECK(state->used == used); /* freed continuations were reused */
    DMPVTGarbageCollect(2400);
    Summary(hot, 2310, 1);
    History(hot, 2310, 3000, false, NULL, 0);
    History(hot, 2311, 3000, true, NULL, 0);
    Append(2, 2500); /* append to an entry containing only its summary */
    expected[0] = 2500;
    History(hot, 2311, 3000, true, expected, 1);
    DMPVTGarbageCollect(2600);
    Summary(hot, 2500, 1);
    elog(NOTICE, "PVT GC: unordered multi-segment compaction, deduplication and slot reuse passed");

    /* Relation guards retain their original meaning and diagnostic output. */
    Append(InvalidBlockNumber, 120);
    Append(InvalidBlockNumber, 160);
    DMPVTGarbageCollect(2600);
    expected[0] = 160;
    History(Key(InvalidBlockNumber), 100, 3000, false, expected, 1);
    History(cold, 120, 3000, false, NULL, 0);
    state->floor = 170;
    DMPVTGarbageCollect(2600);
    collision = Key(InvalidBlockNumber);
    CHECK(!FindPVTEntry(&collision, false));
    History(cold, 120, 3000, false, NULL, 0); /* startup/coverage floor still applies */
    History(cold, 180, 3000, true, NULL, 0);
    History(cold, 180, 179, false, NULL, 0);
    elog(NOTICE, "PVT GC: relation guards, coverage floor and target checks passed");

    /* The latest sample at least 60 seconds old limits actual PVT pruning. */
    {
        PVTGCRetention history = {0}, restarted = {0}, disabled = {0};
        XLogRecPtr cutoff, recent[] = {3000, 3100, 3200};
        Append(5, 3000);
        CHECK(SampleHorizon(&history, 3010, 0, 60000) == 0);
        Append(5, 3100);
        CHECK(SampleHorizon(&history, 3110, 20000000, 60000) == 0);
        Append(5, 3200);
        cutoff = SampleHorizon(&history, 3210, 59999000, 60000);
        CHECK(cutoff == 0); /* not even one millisecond early */
        DMPVTGarbageCollect(cutoff);
        History(Key(5), 2990, 4000, true, recent, 3);
        cutoff = SampleHorizon(&history, 3310, 60000000, 60000);
        CHECK(cutoff == 3010);
        DMPVTGarbageCollect(cutoff);
        Summary(Key(5), 3000, 3);
        History(Key(5), 3010, 4000, true, recent + 1, 2);
        CHECK(SampleHorizon(&history, 3410, 80000000, 60000) == 3110);
        cutoff = SampleHorizon(&history, 3510, 150000000, 60000);
        CHECK(cutoff == 3410); /* a long sampling gap expires several samples */
        CHECK(history.first == history.last && history.first->lsn == 3510);
        DMPVTGarbageCollect(cutoff);
        Summary(Key(5), 3200, 1);
        History(Key(5), 3210, 4000, true, NULL, 0);
        CHECK(SampleHorizon(&restarted, 3510, 150000000, 60000) == 0);
        CHECK(SampleHorizon(&disabled, 3510, 150000000, 0) == 3510);
        CHECK(!disabled.first && !disabled.last);
        CHECK(SampleHorizon(&history, 3510, 210000000, 60000) == 3510);
        CHECK(history.first == history.last); /* idle WAL does not stall aging */
        pfree(history.first);
        pfree(restarted.first);
    }
    elog(NOTICE, "PVT GC: minimum age, exact expiry, sampling gaps, worker restart and disabled retention passed");

    /* A WAL start older than the time window must still be retained for a
     * full window after writeback allows the local horizon to pass it. */
    {
        PVTGCRetention history = {0};
        XLogRecPtr retained[] = {4000}, cutoff;
        Append(6, 4000);
        pg_atomic_write_u64(&dm_oldest_unflushed_lsn[0], 4000);
        pg_atomic_write_u64(&dm_oldest_unflushed_lsn[1], 4500);
        CHECK(SampleHorizon(&history, 5000, 0, 60000) == 0);
        cutoff = SampleHorizon(&history, 6000, 60000000, 60000);
        CHECK(cutoff == 4000);
        DMPVTGarbageCollect(cutoff);
        History(Key(6), 3990, 7000, true, retained, 1);
        /* Writeback completes at 70s and the local horizon rises. */
        pg_atomic_write_u64(&dm_oldest_unflushed_lsn[0], 0);
        pg_atomic_write_u64(&dm_oldest_unflushed_lsn[1], 0);
        CHECK(SampleHorizon(&history, 5000, 70000000, 60000) == 4000);
        cutoff = SampleHorizon(&history, 6000, 129999000, 60000);
        CHECK(cutoff == 4000);
        DMPVTGarbageCollect(cutoff);
        History(Key(6), 3990, 7000, true, retained, 1);
        cutoff = SampleHorizon(&history, 6000, 130000000, 60000);
        CHECK(cutoff == 5000);
        DMPVTGarbageCollect(cutoff);
        Summary(Key(6), 4000, 1);
        History(Key(6), 3990, 7000, false, NULL, 0);
        while (history.first) {
            PVTGCSample *next = history.first->next;
            pfree(history.first);
            history.first = next;
        }
    }
    elog(NOTICE, "PVT GC: aged WAL retained for 60 seconds after writeback releases the horizon");

    {
        PVTGCRetention history = {0};
        test_standby = true;
        pg_atomic_write_u64(&dm_oldest_unflushed_lsn[0], 4500);
        CHECK(SampleHorizon(&history, 5000, 0, 60000) == 0);
        CHECK(SampleHorizon(&history, 6000, 60000000, 60000) == 4500);
        pg_atomic_write_u64(&dm_oldest_unflushed_lsn[0], 0);
        CHECK(SampleHorizon(&history, 6000, 60000001, 0) == 6000);
        pfree(history.first);
        test_standby = false;
    }
    elog(NOTICE, "PVT GC: merged primary/standby horizon includes pending buffers before applying retention");

    /* Exhaustion is an explicit error, not a silently dropped WAL start.
     * No critical section here: production WAL insertion promotes it to PANIC. */
    {
        MemoryContext context = CurrentMemoryContext;
        uint32 saved_used = state->used, saved_free = state->free_slot;
        volatile bool reported = false;
        /* Exercise the configured last slot, including its free-list reuse. */
        state->used = dm_pvt_slots - 1;
        state->free_slot = 0;
        CHECK(AllocatePVTSlot() == (uint32)dm_pvt_slots);
        FreePVTSlot(dm_pvt_slots);
        CHECK(AllocatePVTSlot() == (uint32)dm_pvt_slots);
        state->used = dm_pvt_slots;
        state->free_slot = 0;
        PG_TRY();
        {
            AllocatePVTSlot();
        }
        PG_CATCH();
        {
            ErrorData *error;
            MemoryContextSwitchTo(context);
            error = CopyErrorData();
            FlushErrorState();
            CHECK(error->elevel == ERROR && strcmp(error->message, "DM PVT shared memory is full") == 0);
            FreeErrorData(error);
            reported = true;
        }
        PG_END_TRY();
        state->used = saved_used;
        state->free_slot = saved_free;
        CHECK(reported);
    }
    elog(NOTICE, "PVT GC: slot exhaustion reports an error");

    pfree(dm_oldest_unflushed_lsn);
    dm_oldest_unflushed_lsn = saved_unflushed;
    memset(&gc_retention, 0, sizeof(gc_retention));
    pfree(state);
    state = NULL;
    dm_pvt_slots = saved_slots;
    pvt_lock = NULL;
    checkpoint_lock = NULL;
    PG_RETURN_BOOL(true);
}
