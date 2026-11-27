/* Standalone test for the disaggregated-memory slot used with data_checksums=off. */
#include "postgres.h"

#include <assert.h>

#include "disaggregated_memory_page.h"
#include "common/relpath.h"
#include "storage/relfilenode.h"

int main(void) {
    uint8 page[BLCKSZ] = {0};
    DMPageKey key = {0};
    DMPageKey other_key;
    NeonDisaggregatedPageSlot slot;
    uint32 original_checksum;
    RelFileNode rnode = {1663, 16384, 16385};
    uint8 tenant_id[16] = {1};
    uint8 timeline_id[16] = {2};

    BuildDMPageKey(&key, tenant_id, timeline_id, rnode.spcNode, rnode.dbNode, rnode.relNode, MAIN_FORKNUM, 42);
    assert(key.spc_oid == rnode.spcNode && key.db_oid == rnode.dbNode && key.rel_number == rnode.relNode);
    assert(key.fork_num == MAIN_FORKNUM && key.block_num == 42);
    page[0] = 17;
    page[BLCKSZ - 1] = 23;

    PackDisaggregatedPage(&slot, page, &key);
    assert(VerifyDisaggregatedPage(&slot, &key));
    original_checksum = slot.checksum;

    /* An out-of-date RAT must reject another page in the same slot. */
    other_key = key;
    other_key.timeline_id[0] = 3;
    assert(!VerifyDisaggregatedPage(&slot, &other_key));
    other_key = key;
    other_key.block_num++;
    assert(!VerifyDisaggregatedPage(&slot, &other_key));
    /* The checksum also covers the key stored in the memory-node slot. */
    slot.key.timeline_id[0] ^= 1;
    assert(!VerifyDisaggregatedPage(&slot, &slot.key));
    slot.key.timeline_id[0] ^= 1;

    /* A torn or corrupted page must fail even with PostgreSQL checksums off. */
    slot.page[BLCKSZ - 1] ^= 1;
    assert(!VerifyDisaggregatedPage(&slot, &key));
    slot.page[BLCKSZ - 1] ^= 1;
    slot.checksum ^= 1;
    assert(!VerifyDisaggregatedPage(&slot, &key));

    /* Repacking after an update publishes a checksum for the new bytes. */
    page[1] = 99;
    PackDisaggregatedPage(&slot, page, &key);
    assert(slot.checksum != original_checksum);
    assert(VerifyDisaggregatedPage(&slot, &key));

    return 0;
}
