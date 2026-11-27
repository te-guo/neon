#pragma once
#include <stdbool.h>
#include <stdint.h>
#include "disaggregated_memory_page.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct DMClient DMClient;
typedef enum DMStat {
    DM_HITS, DM_MISSES, DM_INVALID, DM_VERSION_MISSES, DM_ERRORS, DM_WRITES, DM_READ_US,
    DM_RAT_HITS, DM_RAT_MISSES, DM_RAT_SYNCS, DM_ACCESS_BATCHES,
    DM_LOCAL_HITS, DM_STORAGE_HITS, DM_STORAGE_US, DM_FLUSH_US, DM_FETCHES, DM_LOCAL_US, DM_NETWORK_BYTES, DM_MEMORY_HITS, DM_MEMORY_US, DM_REPLAYED, DM_REPLAY_RECORDS,
    DM_INDEX_LOCAL_HITS, DM_INDEX_MEMORY_HITS, DM_INDEX_STORAGE_HITS,
    DM_INDEX_LOCAL_US, DM_INDEX_MEMORY_US, DM_INDEX_STORAGE_US,
    DM_LFC_HITS, DM_LFC_US, DM_INDEX_LFC_HITS, DM_INDEX_LFC_US, DM_REGISTERS, DM_UNREGISTERS, DM_STAT_COUNT
} DMStat;
typedef struct DMClientStats {
    uint64_t hits, misses, invalid, version_misses, errors, writes, read_us;
    uint64_t rat_hits, rat_misses, rat_syncs, access_batches;
    uint64_t local_hits, storage_hits, storage_us, flush_us, fetches, local_us, network_bytes, memory_hits, memory_us, replayed, replay_records;
    uint64_t index_local_hits, index_memory_hits, index_storage_hits;
    uint64_t index_local_us, index_memory_us, index_storage_us;
    uint64_t lfc_hits, lfc_us, index_lfc_hits, index_lfc_us, registers, unregisters;
} DMClientStats;

// Implemented with compute-wide PostgreSQL shared memory, not backend maps.
bool AppendDMPageArray(uint32_t node, uint64_t slots);
bool LookupDMPageAddress(const DMPageKey* key, uint64_t* offset);
void UpdateDMPageAddress(uint32_t node, uint64_t offset, const DMPageKey* key);
void RemoveDMPageAddress(const DMPageKey* key);
void RequestRATSync(bool immediate);
void AddMemPoolStat(DMStat stat, uint64_t value);
DMClientStats GetMemPoolStats(DMClient* client);

DMClient* InitDMClient(const char* nodes, const char* device, int ib_port, int gid_index, int timeout_ms, bool centralized_rat);
void DisconnectDMClient(DMClient* client);
bool RegisterPageOnMemoryPool(DMClient* client, const DMPageKey* key,
                              uint64_t* node_id, uint64_t* offset, bool* exists);
void UnregisterPageOnMemoryPool(DMClient* client, const DMPageKey* key);
bool FetchPageFromMemoryPool(DMClient* client, const DMPageKey* key, void* page);
void AccessPageOnMemoryPool(DMClient* client, const DMPageKey* key);
void AsyncFlushPageToMemoryPool(DMClient* client, const DMPageKey* key, const void* page);
bool SyncFlushPageToMemoryPool(DMClient* client, const DMPageKey* key, const void* page);
bool GetNewestPageAddressTable(DMClient* client);
uint64_t ReportDMGCHorizon(DMClient* client, const uint8_t tenant[16], const uint8_t timeline[16], uint64_t horizon);

#ifdef __cplusplus
}
#endif
