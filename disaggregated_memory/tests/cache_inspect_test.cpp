#include "rdma_manager.h"
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <algorithm>
#include <vector>

using namespace disaggregated_memory;

// Inspect both test memory nodes through the same batched RAT protocol.
int main(int argc, char** argv) {
    if (argc != 6 && (argc != 7 || strcmp(argv[6], "--sample") != 0)) return 1;
    const bool sample = argc == 7;
    DMPageKey match{};
    for (int i = 0; i < 16; i++) {
        unsigned value;
        assert(sscanf(argv[2] + i * 2, "%2x", &value) == 1);
        match.tenant_id[i] = value;
        assert(sscanf(argv[3] + i * 2, "%2x", &value) == 1);
        match.timeline_id[i] = value;
    }
    match.db_oid = strtoul(argv[4], nullptr, 10);
    match.rel_number = strtoul(argv[5], nullptr, 10);
    size_t forks[4]{};
    std::vector<uint32_t> blocks;
    struct Sample {
        bool valid = false;
        uint32_t block = UINT32_MAX;
        uint64_t offset = 0;
        uint32_t checksum = 0;
        DMPageKey key{};
    } samples[2];
    for (int n = 0; n < 2; n++) {
        RDMAConnection connection;
        assert(connection.Init("mlx5_0", 1, -1, 1000));
        int fd = ConnectMemoryNode("127.0.0.1", atoi(argv[1]) + n, 1000);
        assert(fd >= 0 && connection.Handshake(fd));
        for (uint64_t offset = 0; offset < connection.remote.slots; offset += RAT_SYNC_BATCH) {
            RDMARequest request{};
            RDMAReply reply{};
            request.command = sync_rat_;
            request.sync_rat = offset;
            assert(connection.SendRequest(request) && connection.ReceiveReply(&reply));
            assert(reply.command == sync_rat_);
            for (uint32_t i = 0; i < reply.sync_rat.count; i++) {
                auto key = reply.sync_rat.keys[i];
                if (memcmp(key.tenant_id, match.tenant_id, 16) == 0 &&
                    memcmp(key.timeline_id, match.timeline_id, 16) == 0 &&
                    key.db_oid == match.db_oid && key.rel_number == match.rel_number && key.fork_num < 4)
                {
                    forks[key.fork_num]++;
                    if (key.fork_num == 0) {
                        blocks.push_back(key.block_num);
                        if (sample && key.block_num < samples[n].block) {
                            samples[n].block = key.block_num;
                            samples[n].offset = offset + i;
                            samples[n].key = key;
                        }
                    }
                }
            }
        }
        if (sample && samples[n].block != UINT32_MAX) {
            NeonDisaggregatedPageSlot slot;
            assert(connection.ReadPage(samples[n].offset, &slot));
            samples[n].valid = VerifyDisaggregatedPage(&slot, &samples[n].key);
            samples[n].checksum = slot.checksum;
        }
    }
    std::sort(blocks.begin(), blocks.end());
    printf("{\"main\":%zu,\"fsm\":%zu,\"vm\":%zu,\"init\":%zu,\"blocks\":[", forks[0], forks[1], forks[2], forks[3]);
    for (size_t i = 0; i < std::min<size_t>(blocks.size(), 16); i++) printf("%s%u", i ? "," : "", blocks[i]);
    printf("]");
    if (sample) {
        printf(",\"samples\":[");
        for (int n = 0; n < 2; n++) {
            if (n) printf(",");
            if (samples[n].valid)
                printf("{\"block\":%u,\"offset\":%llu,\"crc\":%u}", samples[n].block,
                       (unsigned long long)samples[n].offset, samples[n].checksum);
            else
                printf("null");
        }
        printf("]");
    }
    printf("}\n");
}
