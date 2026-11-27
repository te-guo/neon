#ifndef NEON_DISAGGREGATED_MEMORY_PAGE_H
#define NEON_DISAGGREGATED_MEMORY_PAGE_H

#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <string.h>

#define NEON_DISAGGREGATED_PAGE_SIZE 8192
#define NEON_DISAGGREGATED_PAGE_SLOT_SIZE 8248

/*
 * Prototype wire format for same-architecture compute and memory nodes.
 * Integers are native-endian.  checksum is PostgreSQL CRC32C over page bytes
 * followed by all 52 key bytes, with the normal initial/final XOR.
 */

#ifdef __cplusplus
extern "C" {
#endif

/* DM = Disaggregated Memory. Distinct from Page Server's storage Key. */
typedef struct DMPageKey {
    uint8_t tenant_id[16];
    uint8_t timeline_id[16];
    uint32_t spc_oid;
    uint32_t db_oid;
    uint32_t rel_number;
    uint32_t fork_num;
    uint32_t block_num;
} DMPageKey;

/* The memory node stores and exposes this entire slot as one unit. */
typedef struct NeonDisaggregatedPageSlot {
    uint8_t page[NEON_DISAGGREGATED_PAGE_SIZE];
    DMPageKey key;
    uint32_t checksum;
} NeonDisaggregatedPageSlot;

#ifdef __cplusplus
static_assert(sizeof(DMPageKey) == 52, "DMPageKey layout changed");
static_assert(sizeof(NeonDisaggregatedPageSlot) == NEON_DISAGGREGATED_PAGE_SLOT_SIZE, "page slot layout changed");
#else
_Static_assert(sizeof(DMPageKey) == 52, "DMPageKey layout changed");
_Static_assert(sizeof(NeonDisaggregatedPageSlot) == NEON_DISAGGREGATED_PAGE_SLOT_SIZE, "page slot layout changed");
#endif

extern void BuildDMPageKey(DMPageKey* key, const uint8_t tenant_id[16], const uint8_t timeline_id[16],
                           uint32_t spc_oid, uint32_t db_oid, uint32_t rel_number,
                           uint32_t fork_num, uint32_t block_num);
extern void PackDisaggregatedPage(NeonDisaggregatedPageSlot* slot, const void* page, const DMPageKey* key);
extern bool VerifyDisaggregatedPage(const NeonDisaggregatedPageSlot* slot, const DMPageKey* expected_key);

#ifdef __cplusplus
}
#endif

static inline bool DMPageKeyEquals(const DMPageKey* a, const DMPageKey* b) {
    return memcmp(a->tenant_id, b->tenant_id, sizeof(a->tenant_id)) == 0 &&
           memcmp(a->timeline_id, b->timeline_id, sizeof(a->timeline_id)) == 0 && a->spc_oid == b->spc_oid &&
           a->db_oid == b->db_oid && a->rel_number == b->rel_number && a->fork_num == b->fork_num &&
           a->block_num == b->block_num;
}

static inline uint32_t DMPageKeyHash(const DMPageKey* key, uint32_t seed) {
    const uint32_t m = 0xc6a4a793;
    uint32_t data[17];
    uint32_t h = seed ^ (17 * m);
    memcpy(data, key->tenant_id, 16);
    memcpy(data + 4, key->timeline_id, 16);
    data[8] = 0; data[9] = key->spc_oid;
    data[10] = 0; data[11] = key->db_oid;
    data[12] = 0; data[13] = key->rel_number;
    data[14] = key->fork_num;
    data[15] = 0; data[16] = key->block_num;
    for (size_t i = 0; i < 17; i++) {
        h += data[i];
        h *= m;
        h ^= h >> 16;
    }
    return h;
}

#ifdef __cplusplus
namespace disaggregated_memory {
struct KeyTypeHashFunction {
    size_t operator()(const DMPageKey& key) const {
        return DMPageKeyHash(&key, 0);
    }
};
struct KeyTypeEqualFunction {
    bool operator()(const DMPageKey& a, const DMPageKey& b) const { return DMPageKeyEquals(&a, &b); }
};
} // namespace disaggregated_memory
#endif

#endif
