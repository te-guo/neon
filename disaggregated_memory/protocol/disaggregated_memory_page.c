#include "c.h"
#include "port/pg_crc32c.h"

#include "disaggregated_memory_page.h"

void BuildDMPageKey(DMPageKey* key, const uint8_t tenant_id[16], const uint8_t timeline_id[16],
                    uint32_t spc_oid, uint32_t db_oid, uint32_t rel_number,
                    uint32_t fork_num, uint32_t block_num) {
    memset(key, 0, sizeof(*key));
    memcpy(key->tenant_id, tenant_id, sizeof(key->tenant_id));
    memcpy(key->timeline_id, timeline_id, sizeof(key->timeline_id));
    key->spc_oid = spc_oid;
    key->db_oid = db_oid;
    key->rel_number = rel_number;
    key->fork_num = fork_num;
    key->block_num = block_num;
}

static uint32_t DisaggregatedPageChecksum(const NeonDisaggregatedPageSlot* slot) {
    pg_crc32c crc;

    INIT_CRC32C(crc);
    COMP_CRC32C(crc, slot->page, sizeof(slot->page));
    COMP_CRC32C(crc, &slot->key, sizeof(slot->key));
    FIN_CRC32C(crc);
    return crc;
}

/* Pack the final page bytes and their identity before publishing the slot. */
void PackDisaggregatedPage(NeonDisaggregatedPageSlot* slot, const void* page, const DMPageKey* key) {
    memcpy(slot->page, page, NEON_DISAGGREGATED_PAGE_SIZE);
    memcpy(&slot->key, key, sizeof(slot->key));
    slot->checksum = DisaggregatedPageChecksum(slot);
}

/* Validate an RDMA read before copying its page into a PostgreSQL buffer. */
bool VerifyDisaggregatedPage(const NeonDisaggregatedPageSlot* slot, const DMPageKey* expected_key) {
    return DMPageKeyEquals(&slot->key, expected_key) && slot->checksum == DisaggregatedPageChecksum(slot);
}
