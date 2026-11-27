#include "mempool_lru.h"
#include "rdma_manager.h"
#include <cassert>
#include <cstdio>
#include <cstdlib>

using namespace disaggregated_memory;

static uint64_t FindPageOffset(RDMAConnection& connection, const DMPageKey& key) {
    for (uint64_t offset = 0; offset < connection.remote.slots; offset += RAT_SYNC_BATCH) {
        RDMARequest request{};
        RDMAReply reply{};
        request.command = sync_rat_;
        request.sync_rat = offset;
        assert(connection.SendRequest(request) && connection.ReceiveReply(&reply));
        assert(reply.command == sync_rat_ && reply.sync_rat.count <= RAT_SYNC_BATCH);
        for (uint32_t i = 0; i < reply.sync_rat.count; i++)
            if (DMPageKeyEquals(&reply.sync_rat.keys[i], &key)) return offset + i;
    }
    return UINT64_MAX;
}

// Fill the target's actual LRU shard, then verify that its remote slot was reused.
int main(int argc, char** argv) {
    if (argc != 7) return 1;
    DMPageKey key{};
    for (int i = 0; i < 16; i++) {
        unsigned value;
        assert(sscanf(argv[2] + i * 2, "%2x", &value) == 1);
        key.tenant_id[i] = value;
        assert(sscanf(argv[3] + i * 2, "%2x", &value) == 1);
        key.timeline_id[i] = value;
    }
    key.spc_oid = 1663;
    key.db_oid = strtoul(argv[4], nullptr, 10);
    key.rel_number = strtoul(argv[5], nullptr, 10);
    key.block_num = strtoul(argv[6], nullptr, 10);
    RDMAConnection connection;
    assert(connection.Init("mlx5_0", 1, -1, 1000));
    int fd = ConnectMemoryNode("127.0.0.1", atoi(argv[1]), 1000);
    assert(fd >= 0 && connection.Handshake(fd));
    uint64_t original_offset = FindPageOffset(connection, key);
    assert(original_offset != UINT64_MAX);
    NeonDisaggregatedPageSlot original;
    assert(connection.ReadPage(original_offset, &original) && VerifyDisaggregatedPage(&original, &key));

    const uint32_t shard = DMPageKeyHash(&key, 0) >> 25;
    const size_t shards = ShardedLRUCache::kNumShards;
    const size_t capacity = connection.remote.slots / shards + (shard < connection.remote.slots % shards);
    DMPageKey filler = key;
    filler.spc_oid = UINT32_MAX; // Cache-only identities cannot name a real test relation.
    size_t flushed = 0;
    for (filler.block_num = 0; flushed < capacity; filler.block_num++) {
        if ((DMPageKeyHash(&filler, 0) >> 25) != shard) continue;
        RDMARequest request{};
        RDMAReply reply{};
        request.command = sync_flush_page_;
        PackDisaggregatedPage(&request.sync_flush_page, original.page, &filler);
        assert(connection.SendRequest(request) && connection.ReceiveReply(&reply));
        assert(reply.command == sync_flush_page_);
        flushed++;
    }
    NeonDisaggregatedPageSlot replaced;
    assert(connection.ReadPage(original_offset, &replaced));
    assert(!DMPageKeyEquals(&replaced.key, &key));
    assert(FindPageOffset(connection, key) == UINT64_MAX);
    fprintf(stderr, "DM_PAGE_EVICTED: rel=%u block=%u old_offset=%llu shard=%u flushed=%zu\n",
            key.rel_number, key.block_num, (unsigned long long)original_offset, shard, flushed);
}
