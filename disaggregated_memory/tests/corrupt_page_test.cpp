#include "disaggregated_memory_page.h"
#include "rdma_manager.h"
#include <cassert>
#include <cstdio>
#include <cstdlib>

using namespace disaggregated_memory;

// Test helper: damage one cached relation page without updating its checksum.
int main(int argc, char** argv) {
    if (argc != 7 && argc != 8) return 1;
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
    int nodes = argc == 8 ? atoi(argv[7]) : 2;
    if (nodes <= 0) return 1;
    int port = atoi(argv[1]) + KeyTypeHashFunction()(key) % nodes;
    RDMAConnection connection;
    assert(connection.Init("mlx5_0", 1, -1, 1000));
    int fd = ConnectMemoryNode("127.0.0.1", port, 1000);
    assert(fd >= 0 && connection.Handshake(fd));
    RDMARequest request{};
    RDMAReply reply{};
    bool found = false;
    for (uint64_t offset = 0; offset < connection.remote.slots && !found; offset += RAT_SYNC_BATCH) {
        request.command = sync_rat_;
        request.sync_rat = offset;
        assert(connection.SendRequest(request) && connection.ReceiveReply(&reply));
        assert(reply.command == sync_rat_);
        for (uint32_t i = 0; i < reply.sync_rat.count; i++) {
            if (DMPageKeyEquals(&reply.sync_rat.keys[i], &key)) {
                assert(connection.ReadPage(offset + i, &request.sync_flush_page));
                found = true;
                break;
            }
        }
    }
    assert(found);
    request.sync_flush_page.page[100] ^= 1;
    request.command = sync_flush_page_;
    assert(connection.SendRequest(request));
    assert(connection.ReceiveReply(&reply));
    assert(reply.command == sync_flush_page_);
    fprintf(stderr, "Corrupted DM page rel=%u block=%u on port=%d\n", key.rel_number, key.block_num, port);
}
