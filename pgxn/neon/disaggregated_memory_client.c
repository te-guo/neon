#include "postgres.h"
#include "fmgr.h"
#include "access/xlog.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "utils/rel.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "postmaster/bgworker.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"
#include <math.h>

#include "disaggregated_memory_client.h"
#include "disaggregated_memory_page.h"
#include "dm_client.h"
#include "dm_pvt.h"
#include "access/xloginsert.h"
#include "neon.h"
#include "neon_utils.h"

StaticAssertDecl(BLCKSZ == NEON_DISAGGREGATED_PAGE_SIZE, "DM requires 8KB PostgreSQL pages");
StaticAssertDecl(sizeof(DMClientStats) == DM_STAT_COUNT * sizeof(uint64_t), "DM stat layout changed");

static char* dm_nodes = NULL;
static char* dm_device = NULL;
static int dm_ib_port = 1, dm_gid_index = -1, dm_timeout_ms = 1000;
static int dm_rat_size = 128 * 1024;
static bool dm_covering = false;
bool dm_centralized_rat = false;
static bool dm_pvt_gc = false;
static int dm_pvt_gc_min_age_ms = 60000;
static DMClient* client = NULL;
static uint8 tenant_id[16], timeline_id[16];

typedef struct DMPageAddress {
    uint64_t node;
    uint64_t offset;
} DMPageAddress;

typedef struct RATLookupEntry {
    DMPageKey page_id;
    DMPageAddress address;
} RATLookupEntry;

typedef struct DMPageArray {
    uint64_t base;
    uint64_t size;
} DMPageArray;

typedef struct DMSharedState {
    pg_atomic_uint64 stats[DM_STAT_COUNT];
    pg_atomic_uint64 to_async_rat;
    TimestampTz last_sync_rat;
    uint64_t page_array_slots;
} DMSharedState;

static HTAB* dm_rat = NULL;
static DMPageKey* dm_slot_page_ids = NULL;
static DMPageArray* dm_page_arrays = NULL;
static uint32_t dm_node_count = 0;
static LWLock* dm_rat_lock = NULL;
static DMSharedState* dm_shared = NULL;

static uint32 DMHash(const void* key, Size size) { return DMPageKeyHash(key, 0); }
static int DMKeyCmp(const void* a, const void* b, Size size) { return !DMPageKeyEquals(a, b); }

static long DMRATCapacity(void) {
    return dm_centralized_rat ? NBuffers : dm_rat_size;
}

void DMRATShmemRequest(void) {
    Size size;
    if (!dm_nodes || !*dm_nodes) return;
    dm_node_count = 1;
    for (const char* p = dm_nodes; *p; p++)
        if (*p == ',') dm_node_count++;
    size = hash_estimate_size(DMRATCapacity(), sizeof(RATLookupEntry));
    size = add_size(size, MAXALIGN(mul_size(dm_rat_size, sizeof(DMPageKey))));
    size = add_size(size, MAXALIGN(mul_size(dm_node_count, sizeof(DMPageArray))));
    size = add_size(size, MAXALIGN(sizeof(DMSharedState)));
    if (dm_pvt_gc)
        size = add_size(size, MAXALIGN(mul_size(NBuffers, sizeof(pg_atomic_uint64))));
    RequestAddinShmemSpace(size);
    RequestNamedLWLockTranche("neon_dm_rat", 1);
}

void DMRATShmemInit(void) {
    HASHCTL info;
    bool found;
    long rat_capacity = DMRATCapacity();
    if (!dm_nodes || !*dm_nodes) return;
    if (dm_pvt_gc) {
        Size bytes = mul_size(NBuffers, sizeof(pg_atomic_uint64));
        dm_oldest_unflushed_lsn = ShmemInitStruct("DM oldest unflushed LSN", bytes, &found);
        if (!found) {
            for (int i = 0; i < NBuffers; i++)
                pg_atomic_init_u64(&dm_oldest_unflushed_lsn[i], InvalidXLogRecPtr);
        }
    }
    memset(&info, 0, sizeof(info));
    info.keysize = sizeof(DMPageKey);
    info.entrysize = sizeof(RATLookupEntry);
    info.hash = DMHash;
    info.match = DMKeyCmp;
    dm_rat = ShmemInitHash("DM PageID-to-address map", DMRATCapacity(), DMRATCapacity(), &info,
                          HASH_ELEM | HASH_FUNCTION | HASH_COMPARE);
    dm_slot_page_ids = ShmemInitStruct("DM index-to-PageID map", mul_size(dm_rat_size, sizeof(DMPageKey)), &found);
    if (!found) memset(dm_slot_page_ids, 0, mul_size(dm_rat_size, sizeof(DMPageKey)));
    dm_page_arrays = ShmemInitStruct("DM page array offsets", mul_size(dm_node_count, sizeof(DMPageArray)), &found);
    if (!found) memset(dm_page_arrays, 0, mul_size(dm_node_count, sizeof(DMPageArray)));
    dm_rat_lock = &GetNamedLWLockTranche("neon_dm_rat")[0].lock;
    dm_shared = ShmemInitStruct("DM shared counters and sync state", sizeof(DMSharedState), &found);
    if (!found) {
        for (int i = 0; i < DM_STAT_COUNT; i++) pg_atomic_init_u64(&dm_shared->stats[i], 0);
        pg_atomic_init_u64(&dm_shared->to_async_rat, 1000);
        dm_shared->last_sync_rat = GetCurrentTimestamp();
        dm_shared->page_array_slots = 0;
    }
}

bool AppendDMPageArray(uint32_t node, uint64_t slots) {
    DMPageArray* array;
    uint64_t old_size;
    bool registered = false;
    Assert(node < dm_node_count && slots > 0);
    LWLockAcquire(dm_rat_lock, LW_EXCLUSIVE);
    array = &dm_page_arrays[node];
    old_size = array->size;
    if (old_size)
        registered = old_size == slots;
    else if (slots <= (uint64_t)dm_rat_size - dm_shared->page_array_slots) {
        array->base = dm_shared->page_array_slots;
        array->size = slots;
        dm_shared->page_array_slots += slots;
        registered = true;
    }
    LWLockRelease(dm_rat_lock);
    if (!registered) {
        if (old_size)
            ereport(WARNING, (errmsg("DM node %u changed page array size from %llu to %llu", node,
                                    (unsigned long long)old_size, (unsigned long long)slots),
                              errhint("Keep memory node capacities unchanged until the compute restarts.")));
        else
            ereport(WARNING, (errmsg("DM page array for node %u exceeds the shared RAT capacity", node),
                              errhint("Set neon.dm_rat_size to at least the total number of memory-node slots.")));
    }
    return registered;
}

// Called with dm_rat_lock held. Each registered page array owns a contiguous
// slice, as in OpenAurora's mpc_idx_to_pid[mpc_pa_size[pa_idx] + pa_ofs].
static DMPageKey* DMPageID(const DMPageAddress* address) {
    Assert(address->node < dm_node_count);
    Assert(address->offset < dm_page_arrays[address->node].size);
    return &dm_slot_page_ids[dm_page_arrays[address->node].base + address->offset];
}

void AddMemPoolStat(DMStat stat, uint64_t value) {
    if (dm_shared) pg_atomic_fetch_add_u64(&dm_shared->stats[stat], value);
}

DMClientStats GetMemPoolStats(DMClient* ignored) {
    DMClientStats stats = {0};
    if (dm_shared)
        for (int i = 0; i < DM_STAT_COUNT; i++)
            ((uint64_t*)&stats)[i] = pg_atomic_read_u64(&dm_shared->stats[i]);
    return stats;
}

void RequestRATSync(bool immediate) {
    if (!dm_shared) return;
    if (immediate) pg_atomic_write_u64(&dm_shared->to_async_rat, 1000);
    else pg_atomic_fetch_add_u64(&dm_shared->to_async_rat, 1);
}

bool LookupDMPageAddress(const DMPageKey* key, uint64_t* offset) {
    RATLookupEntry* entry;
    bool found;
    LWLockAcquire(dm_rat_lock, LW_SHARED);
    entry = hash_search(dm_rat, key, HASH_FIND, NULL);
    found = entry != NULL && entry->address.offset != UINT64_MAX;
    if (found) *offset = entry->address.offset;
    LWLockRelease(dm_rat_lock);
    return found;
}

void UpdateDMPageAddress(uint32_t node, uint64_t offset, const DMPageKey* key) {
    DMPageAddress address = {node, offset};
    DMPageKey empty = {0};
    RATLookupEntry* forward;
    DMPageKey* page_id;
    LWLockAcquire(dm_rat_lock, LW_EXCLUSIVE);
    page_id = DMPageID(&address);
    // A physical slot now contains another page (or is empty after restart).
    // Delete its former forward mapping even if nobody reads the old key again.
    if (!DMPageKeyEquals(page_id, &empty) && !DMPageKeyEquals(page_id, key)) {
        forward = hash_search(dm_rat, page_id, HASH_FIND, NULL);
        if (forward && memcmp(&forward->address, &address, sizeof(address)) == 0)
            hash_search(dm_rat, page_id, HASH_REMOVE, NULL);
    }
    *page_id = empty;
    if (DMPageKeyEquals(key, &empty)) {
        LWLockRelease(dm_rat_lock);
        return;
    }
    forward = hash_search(dm_rat, key, HASH_FIND, NULL);
    if (forward && memcmp(&forward->address, &address, sizeof(address)) != 0)
        *DMPageID(&forward->address) = empty;
    if (!forward)
        forward = hash_search(dm_rat, key, HASH_ENTER_NULL, NULL);
    if (forward) {
        *page_id = *key;
        forward->address = address;
    }
    LWLockRelease(dm_rat_lock);
}

void RemoveDMPageAddress(const DMPageKey* key) {
    RATLookupEntry* entry;
    LWLockAcquire(dm_rat_lock, LW_EXCLUSIVE);
    entry = hash_search(dm_rat, key, HASH_FIND, NULL);
    if (entry) {
        memset(DMPageID(&entry->address), 0, sizeof(DMPageKey));
        hash_search(dm_rat, key, HASH_REMOVE, NULL);
    }
    LWLockRelease(dm_rat_lock);
}

static long DMRATEntryCount(void) {
    long count;
    if (!dm_rat) return 0;
    LWLockAcquire(dm_rat_lock, LW_SHARED);
    count = hash_get_num_entries(dm_rat);
    LWLockRelease(dm_rat_lock);
    return count;
}

static void DisconnectDM(int code, Datum arg) {
    DisconnectDMClient(client);
    client = NULL;
}

static bool GetDMClient(void) {
    if (client) return true;
    if (!dm_nodes || !*dm_nodes) return false;
    if (!neon_tenant || strlen(neon_tenant) != 32 || !neon_timeline || strlen(neon_timeline) != 32 ||
        !HexDecodeString(tenant_id, neon_tenant, 16) || !HexDecodeString(timeline_id, neon_timeline, 16))
        return false;
    client = InitDMClient(dm_nodes, dm_device, dm_ib_port, dm_gid_index, dm_timeout_ms, dm_centralized_rat);
    if (client) on_proc_exit(DisconnectDM, (Datum)0);
    return client != NULL;
}

void InitDMClientGUCs(void) {
    DefineCustomStringVariable("neon.dm_nodes", "DM memory nodes as host:port,host:port.", NULL, &dm_nodes, "",
                               PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("neon.dm_device", "RDMA device for disaggregated memory.", NULL, &dm_device, "",
                               PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_ib_port", "RDMA device port.", NULL, &dm_ib_port, 1, 1, 255, PGC_POSTMASTER, 0,
                            NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_gid_index", "GID index (-1 for InfiniBand LID routing).", NULL, &dm_gid_index, -1,
                            -1, 255, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_timeout_ms", "DM operation timeout before Page Server fallback.", NULL,
                            &dm_timeout_ms, 1000, 1, 60000, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("neon.dm_centralized_rat", "Register and unregister shared-buffer pages at memory nodes.",
                             NULL, &dm_centralized_rat, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("neon.dm_covering", "Synchronously fill DM after storage reads (default: non-covering).",
                             NULL, &dm_covering, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("neon.dm_pvt_gc", "Periodically reclaim PVT history below the reported GC horizon.",
                             NULL, &dm_pvt_gc, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_pvt_slots", "Shared PVT slots for page entries and continuation segments.",
                            NULL, &dm_pvt_slots, DM_PVT_DEFAULT_SLOTS, 1, INT_MAX - 1, PGC_POSTMASTER, 0,
                            NULL, NULL, NULL);
    DefineCustomStringVariable("neon.dm_pvt_directory", "Persistent PVT checkpoints outside compute PGDATA.",
                               NULL, &dm_pvt_directory, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_pvt_checkpoint_interval", "Period between PVT checkpoints (0 disables).",
                            NULL, &dm_pvt_checkpoint_interval, 60000, 0, INT_MAX, PGC_POSTMASTER, GUC_UNIT_MS,
                            NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_pvt_gc_min_age", "Minimum delay before advancing the local PVT GC horizon (0 disables).",
                            NULL, &dm_pvt_gc_min_age_ms, 60000, 0, INT_MAX, PGC_POSTMASTER, GUC_UNIT_MS,
                            NULL, NULL, NULL);
    DefineCustomIntVariable("neon.dm_rat_size", "Shared RAT capacity; must cover all memory-node slots.", NULL,
                            &dm_rat_size, 128 * 1024, 1024, INT_MAX, PGC_POSTMASTER, 0, NULL, NULL, NULL);
}

void RegisterDMSyncWorker(void) {
    BackgroundWorker worker = {0};
    if ((!DMClientEnabled() && (!dm_pvt_directory || !*dm_pvt_directory)) ||
        !process_shared_preload_libraries_in_progress) return;
    worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
    worker.bgw_start_time = BgWorkerStart_ConsistentState;
    worker.bgw_restart_time = 1;
    snprintf(worker.bgw_library_name, BGW_MAXLEN, "neon");
    snprintf(worker.bgw_function_name, BGW_MAXLEN, "MemPoolSyncMain");
    snprintf(worker.bgw_name, BGW_MAXLEN, "DM RAT sync");
    snprintf(worker.bgw_type, BGW_MAXLEN, "DM RAT sync");
    RegisterBackgroundWorker(&worker);
}

void MemPoolSyncMain(Datum arg) {
    DMClientStats baseline = {0};
    double last_mempool_hit_ratio = 1.0;
    TimestampTz last_gc_report;
    XLogRecPtr lsn_gc_done = InvalidXLogRecPtr;
    TimestampTz last_checkpoint = 0;
    bool dm_enabled;
    bool recovering;

    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    dm_enabled = GetDMClient();
    DMPVTRecover();
    recovering = DMPVTRecoveryStart() != InvalidXLogRecPtr;
    if (!dm_enabled && (!dm_pvt_directory || !*dm_pvt_directory)) proc_exit(0);
    if (dm_enabled && dm_pvt_gc) ReportDMGCHorizon(client, tenant_id, timeline_id, InvalidXLogRecPtr);
    last_gc_report = GetCurrentTimestamp();
    for (;;) {
        TimestampTz now;
        DMClientStats stats;
        double total, multiplier;

        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        now = GetCurrentTimestamp();

        /* Periodically save a PVT checkpoint once recovery has completed. */
        if (!recovering && dm_pvt_checkpoint_interval && dm_pvt_directory && *dm_pvt_directory &&
            TimestampDifferenceExceeds(last_checkpoint, now, dm_pvt_checkpoint_interval)) {
            XLogRecPtr end = RecoveryInProgress() ? GetXLogReplayRecPtr(NULL) : DMPVTInsertTarget();
            if (!RecoveryInProgress()) XLogFlush(end);
            DMPVTCheckpoint(end);
            last_checkpoint = now;
        }

        if (!dm_enabled) {
            WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000L, PG_WAIT_EXTENSION);
            continue;
        }

        /* Report the local WAL GC horizon to memory nodes.
         * Advance local PVT GC using the returned global horizon. */
        if (!recovering && dm_pvt_gc && TimestampDifferenceExceeds(last_gc_report, now, 10000)) {
            XLogRecPtr lsn_gc_todo = ReportDMGCHorizon(client, tenant_id, timeline_id, LocalGCHorizon(dm_pvt_gc_min_age_ms));
            if (lsn_gc_todo > lsn_gc_done) {
                DMPVTGarbageCollect(lsn_gc_todo);
                lsn_gc_done = lsn_gc_todo;
            }
            last_gc_report = now;
        }

        if (!dm_centralized_rat) {
            stats = GetMemPoolStats(client);
            total = (double)(stats.memory_hits - baseline.memory_hits) +
                    (stats.local_hits - baseline.local_hits) + (stats.storage_hits - baseline.storage_hits);
            if (total > 1000)
                last_mempool_hit_ratio = (double)(stats.memory_hits - baseline.memory_hits) / total;
            multiplier = last_mempool_hit_ratio < 0.01 ? 10.0 : 1.0 / sqrt(last_mempool_hit_ratio);

            /* Fetch the latest RAT from memory nodes. */
            if (pg_atomic_read_u64(&dm_shared->to_async_rat) >= 1000 ||
                now - dm_shared->last_sync_rat >= 1000000 * multiplier) {
                dm_shared->last_sync_rat = now;
                GetNewestPageAddressTable(client);
                pg_atomic_write_u64(&dm_shared->to_async_rat, 0);
                baseline = GetMemPoolStats(client);
            }
        }

        WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10L, PG_WAIT_EXTENSION);
    }
}

bool RegisterDMPage(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno) {
    DMPageKey key;
    RATLookupEntry* entry;
    uint64_t node, offset;
    bool found, exists;

    if (!GetDMClient()) return false;
    BuildDMPageKey(&key, tenant_id, timeline_id, NInfoGetSpcOid(rinfo), NInfoGetDbOid(rinfo),
                   NInfoGetRelNumber(rinfo), forknum, blkno);

    /* Register once for the lifetime of a resident shared buffer. */
    LWLockAcquire(dm_rat_lock, LW_EXCLUSIVE);
    entry = hash_search(dm_rat, &key, HASH_ENTER_NULL, &found);
    if (!entry || (found && entry->address.offset != UINT64_MAX)) {
        LWLockRelease(dm_rat_lock);
        return false;
    }
    entry->address.offset = UINT64_MAX;
    LWLockRelease(dm_rat_lock);

    if (!RegisterPageOnMemoryPool(client, &key, &node, &offset, &exists))
        return false;

    LWLockAcquire(dm_rat_lock, LW_EXCLUSIVE);
    entry = hash_search(dm_rat, &key, HASH_FIND, NULL);
    Assert(entry);
    entry->address.node = node;
    entry->address.offset = offset;
    LWLockRelease(dm_rat_lock);
    return exists;
}

void UnregisterDMPage(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno) {
    DMPageKey key;
    RATLookupEntry* entry;
    bool registered;

    if (!GetDMClient()) return;
    BuildDMPageKey(&key, tenant_id, timeline_id, NInfoGetSpcOid(rinfo), NInfoGetDbOid(rinfo),
                   NInfoGetRelNumber(rinfo), forknum, blkno);

    LWLockAcquire(dm_rat_lock, LW_EXCLUSIVE);
    entry = hash_search(dm_rat, &key, HASH_FIND, NULL);
    if (!entry) {
        LWLockRelease(dm_rat_lock);
        return;
    }
    registered = entry->address.offset != UINT64_MAX;
    hash_search(dm_rat, &key, HASH_REMOVE, NULL);
    LWLockRelease(dm_rat_lock);
    if (registered)
        UnregisterPageOnMemoryPool(client, &key);
}

bool ReadPageFromDM(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno, neon_request_lsns lsns, void* buffer,
                    Buffer buf, bool exists_in_mempool, bool *replayed) {
    DMPageKey key;
    XLogRecPtr upper, base;
    bool usable;
    bool standby;
    /* The startup process owns the in-progress record and its native redo. */
    if (InRecovery || !GetDMClient()) return false;
    standby = RecoveryInProgress();
    /* Leave reads ahead of completed replay to Neon's normal read path. */
    if (standby && lsns.request_lsn > GetXLogReplayRecPtr(NULL))
        return false;
    if (dm_centralized_rat && (!BufferIsValid(buf) || !exists_in_mempool)) {
        AddMemPoolStat(DM_RAT_MISSES, 1);
        AddMemPoolStat(DM_MISSES, 1);
        return false;
    }
    BuildDMPageKey(&key, tenant_id, timeline_id, NInfoGetSpcOid(rinfo), NInfoGetDbOid(rinfo), NInfoGetRelNumber(rinfo),
                   forknum, blkno);
    if (!FetchPageFromMemoryPool(client, &key, buffer))
        return false;
    upper = standby ? lsns.request_lsn : GetXLogInsertRecPtr();
    base = PageGetLSN((Page)buffer);
    usable = base <= upper;
    if (usable) {
        XLogRecPtr *starts;
        int count;
        usable = DMGetPageHistory(&key, base, upper, &starts, &count);
        if (usable && count) {
            usable = BufferIsValid(buf) && replayed && DMReplayPage(buf, starts, count, upper);
            if (usable) {
                if (dm_oldest_unflushed_lsn) DMRecordBufferUnflushedLSN(buf, starts[0]);
                *replayed = true;
                AddMemPoolStat(DM_REPLAYED, 1);
                AddMemPoolStat(DM_REPLAY_RECORDS, count);
            }
        }
        if (starts) pfree(starts);
    }
    if (!usable) {
        AddMemPoolStat(DM_VERSION_MISSES, 1);
        AddMemPoolStat(DM_MISSES, 1);
        return false;
    }
    AddMemPoolStat(DM_HITS, 1);
    if (!dm_centralized_rat)
        AccessPageOnMemoryPool(client, &key);
    return true;
}

void FlushPageToDM(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno, const void* buffer) {
    DMPageKey key;
    if (!GetDMClient()) return;
    BuildDMPageKey(&key, tenant_id, timeline_id, NInfoGetSpcOid(rinfo), NInfoGetDbOid(rinfo), NInfoGetRelNumber(rinfo),
                   forknum, blkno);
    if (dm_centralized_rat) {
        uint64_t offset;
        if (!LookupDMPageAddress(&key, &offset))
            return;
    }
    AsyncFlushPageToMemoryPool(client, &key, buffer);
}

// Called after a storage read or new-page extension while ReadBuffer owns
// IO_IN_PROGRESS, before publishing BM_VALID. Return true if the page
// still needs to be copied to DM on flush.
bool DMStorageReadComplete(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno, const void* buffer) {
    DMPageKey key;
    if (!GetDMClient()) return false;
    BuildDMPageKey(&key, tenant_id, timeline_id, NInfoGetSpcOid(rinfo), NInfoGetDbOid(rinfo), NInfoGetRelNumber(rinfo),
                   forknum, blkno);
    if (dm_centralized_rat) {
        uint64_t offset;
        if (!LookupDMPageAddress(&key, &offset))
        return false;
    }
    if (dm_covering)
        return !SyncFlushPageToMemoryPool(client, &key, buffer);
    return true;
}

bool DMClientEnabled(void) {
    return dm_nodes && *dm_nodes;
}
void DMBufferReadStats(Relation reln, int hit, uint64 elapsed_us) {
    if (RelationGetNamespace(reln) == PG_CATALOG_NAMESPACE || RelationGetNamespace(reln) == PG_TOAST_NAMESPACE)
        return;
    // Use the same ReadBufferExtended timing for user index pages.
    if (reln->rd_rel->relkind == RELKIND_INDEX) {
        if (hit == 4) {
            AddMemPoolStat(DM_INDEX_LFC_HITS, 1);
            AddMemPoolStat(DM_INDEX_LFC_US, elapsed_us);
            return;
        }
        AddMemPoolStat(hit == 1 ? DM_INDEX_LOCAL_HITS : hit == 2 ? DM_INDEX_MEMORY_HITS : DM_INDEX_STORAGE_HITS, 1);
        AddMemPoolStat(hit == 1 ? DM_INDEX_LOCAL_US : hit == 2 ? DM_INDEX_MEMORY_US : DM_INDEX_STORAGE_US, elapsed_us);
        return;
    }
    // Same relation filter and full ReadBufferExtended timing as OpenAurora's
    // USE_MEMPOOL_STAT: user heap/matview/toast, excluding catalog namespaces.
    if (reln->rd_rel->relkind != RELKIND_RELATION && reln->rd_rel->relkind != RELKIND_MATVIEW &&
        reln->rd_rel->relkind != RELKIND_TOASTVALUE)
        return;
    if (hit == 4) {
        AddMemPoolStat(DM_LFC_HITS, 1);
        AddMemPoolStat(DM_LFC_US, elapsed_us);
        return;
    }
    AddMemPoolStat(hit == 1 ? DM_LOCAL_HITS : hit == 2 ? DM_MEMORY_HITS : DM_STORAGE_HITS, 1);
    AddMemPoolStat(hit == 1 ? DM_LOCAL_US : hit == 2 ? DM_MEMORY_US : DM_STORAGE_US, elapsed_us);
}

PG_FUNCTION_INFO_V1(neon_dm_stats);
Datum neon_dm_stats(PG_FUNCTION_ARGS) {
    static const char* names[DM_STAT_COUNT] = {
        "hits", "misses", "invalid", "version_misses", "errors", "writes", "read_us",
        "rat_hits", "rat_misses", "rat_syncs", "access_batches",
        "local_hits", "storage_hits", "storage_us", "flush_us", "fetches", "local_us", "network_bytes", "memory_hits", "memory_us", "replayed", "replay_records",
        "index_local_hits", "index_memory_hits", "index_storage_hits",
        "index_local_us", "index_memory_us", "index_storage_us",
        "lfc_hits", "lfc_us", "index_lfc_hits", "index_lfc_us", "registers", "unregisters"
    };
    DMClientStats stats = GetMemPoolStats(client);
    StringInfoData result;
    initStringInfo(&result);
    appendStringInfoChar(&result, '{');
    for (int i = 0; i < DM_STAT_COUNT; i++)
        appendStringInfo(&result, "\"%s\":%llu,", names[i], (unsigned long long)((uint64_t*)&stats)[i]);
    appendStringInfo(&result, "\"rat_entries\":%ld}", DMRATEntryCount());
    PG_RETURN_TEXT_P(cstring_to_text(result.data));
}
