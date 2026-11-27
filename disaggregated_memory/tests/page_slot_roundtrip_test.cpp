#include <array>
#include <cassert>
#include <cstdint>
#include <cstring>

#include "page_array.h"
#include "disaggregated_memory_page.h"

int main() {
    std::array<uint8_t, 16> tenant{};
    std::array<uint8_t, 16> timeline{};
    std::array<uint8_t, NEON_DISAGGREGATED_PAGE_SIZE> page{};
    DMPageKey key{};
    DMPageKey wrong_key;
    NeonDisaggregatedPageSlot packed;
    NeonDisaggregatedPageSlot received;

    tenant[0] = 0xaa;
    timeline[0] = 0xbb;
    page[0] = 31;
    page[NEON_DISAGGREGATED_PAGE_SIZE - 1] = 42;
    BuildDMPageKey(&key, tenant.data(), timeline.data(), 0x01020304, 0x05060708, 0x090a0b0c, 2, 0x0d0e0f10);

    PackDisaggregatedPage(&packed, page.data(), &key);
    disaggregated_memory::PageArray memory_node(2);
    assert(memory_node.bytes() == 2 * NEON_DISAGGREGATED_PAGE_SLOT_SIZE);
    assert(reinterpret_cast<uint8_t*>(&memory_node.data()[1]) - reinterpret_cast<uint8_t*>(&memory_node.data()[0]) ==
           NEON_DISAGGREGATED_PAGE_SLOT_SIZE);
    memory_node.apply_flush(0, packed);
    std::memcpy(&received, memory_node.data(), sizeof(received));
    assert(std::memcmp(&packed, &received, sizeof(received)) == 0);
    assert(VerifyDisaggregatedPage(&received, &key));

    wrong_key = key;
    wrong_key.timeline_id[0]++;
    assert(!VerifyDisaggregatedPage(&received, &wrong_key));

    /* Simulate a one-sided RDMA read racing with an in-place slot update. */
    memory_node.data()[0].page[0] ^= 1;
    std::memcpy(&received, memory_node.data(), sizeof(received));
    assert(!VerifyDisaggregatedPage(&received, &key));

    page[0] ^= 1;
    PackDisaggregatedPage(&packed, page.data(), &key);
    memory_node.apply_flush(0, packed);
    std::memcpy(&received, memory_node.data(), sizeof(received));
    assert(VerifyDisaggregatedPage(&received, &key));
    return 0;
}
