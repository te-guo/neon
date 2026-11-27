#include "dm_client.h"
#include "rdma_manager.h"
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unordered_map>
#include <thread>
#include <vector>

using namespace disaggregated_memory;

// The standalone transport test has no PostgreSQL postmaster. SQL E2E tests
// exercise the production shared hash + reverse array across real backends.
static std::unordered_map<DMPageKey, uint64_t, KeyTypeHashFunction, KeyTypeEqualFunction> test_rat;
static std::vector<DMPageKey> test_reverse;
static DMClientStats test_stats{};

bool AppendDMPageArray(uint32_t node, uint64_t slots) {
    // Additional nodes are used only by GC reporting, without page lookups.
    if (node != 0) return slots > 0;
    if (test_reverse.empty()) test_reverse.resize(slots);
    return test_reverse.size() == slots;
}

bool LookupDMPageAddress(const DMPageKey* key, uint64_t* offset) {
    auto e = test_rat.find(*key);
    if (e == test_rat.end()) return false;
    *offset = e->second;
    return true;
}
void UpdateDMPageAddress(uint32_t node, uint64_t offset, const DMPageKey* key) {
    assert(node == 0);
    assert(offset < test_reverse.size());
    auto& old = test_reverse[offset];
    test_rat.erase(old);
    DMPageKey empty{};
    if (DMPageKeyEquals(&empty, key)) old = empty;
    else {
        auto forward = test_rat.find(*key);
        if (forward != test_rat.end()) test_reverse[forward->second] = empty;
        test_rat[*key] = offset;
        old = *key;
    }
}
void RemoveDMPageAddress(const DMPageKey* key) {
    auto forward = test_rat.find(*key);
    if (forward == test_rat.end()) return;
    test_reverse[forward->second] = DMPageKey{};
    test_rat.erase(forward);
}
void RequestRATSync(bool immediate) { (void)immediate; }
void AddMemPoolStat(DMStat stat, uint64_t value) { ((uint64_t*)&test_stats)[stat] += value; }
DMClientStats GetMemPoolStats(DMClient*) { return test_stats; }

static bool FetchTestPage(DMClient* client, const DMPageKey* key, void* out) {
    if (!FetchPageFromMemoryPool(client, key, out)) return false;
    AddMemPoolStat(DM_HITS, 1);
    AccessPageOnMemoryPool(client, key);
    return true;
}

static void WaitForGCHorizon(DMClient* client, const DMPageKey& key, uint64_t report, uint64_t expected) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    uint64_t published;
    do {
        published = ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, report);
        if (published == expected) return;
        assert(published < expected);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } while (std::chrono::steady_clock::now() < deadline);
    assert(published == expected);
}

static void GCFaultStep(const char* step) {
    printf("%s\n", step);
    fflush(stdout);
    assert(getchar() == '\n');
}

static void TestGCFaults(int first_port, int second_port) {
    char nodes[128], first_node[64], reversed_nodes[128];
    snprintf(nodes, sizeof(nodes), "127.0.0.1:%d,127.0.0.1:%d", first_port, second_port);
    snprintf(first_node, sizeof(first_node), "127.0.0.1:%d", first_port);
    snprintf(reversed_nodes, sizeof(reversed_nodes), "127.0.0.1:%d,127.0.0.1:%d", second_port, first_port);
    DMClient* client = InitDMClient(nodes, "mlx5_0", 1, -1, 100, false);
    DMClient* slow = InitDMClient(first_node, "mlx5_0", 1, -1, 100, false);
    assert(client && slow);
    DMPageKey key{};
    key.tenant_id[0] = 3;
    key.timeline_id[0] = 4;
    assert(ReportDMGCHorizon(slow, key.tenant_id, key.timeline_id, 0) == 0);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 400) == 0);
    assert(ReportDMGCHorizon(slow, key.tenant_id, key.timeline_id, 100) == 100);
    WaitForGCHorizon(client, key, 400, 100);

    GCFaultStep("GC_STOP_FIRST_NODE");
    WaitForGCHorizon(client, key, 400, 400);
    // Exercise failed nodes before and after the healthy node in the list.
    DMClient* reversed = InitDMClient(reversed_nodes, "mlx5_0", 1, -1, 100, false);
    assert(reversed);
    WaitForGCHorizon(reversed, key, 400, 400);
    DisconnectDMClient(reversed);

    GCFaultStep("GC_RESTART_FIRST_NODE");
    DMClient* rejoined = InitDMClient(first_node, "mlx5_0", 1, -1, 100, false);
    assert(rejoined);
    assert(ReportDMGCHorizon(rejoined, key.tenant_id, key.timeline_id, 400) == 400);
    // Let the original client's connection retry backoff expire.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 400) == 400);
    assert(ReportDMGCHorizon(rejoined, key.tenant_id, key.timeline_id, 0) == 0);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 400) == 0);
    assert(ReportDMGCHorizon(rejoined, key.tenant_id, key.timeline_id, 400) == 400);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 400) == 400);
    DisconnectDMClient(rejoined);

    GCFaultStep("GC_STOP_ALL_NODES");
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 400) == 0);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 400) == 0);
    DisconnectDMClient(slow);
    DisconnectDMClient(client);
    fprintf(stderr, "GC_NODE_FAILURE_TEST_PASSED: live minimum, failed-node order, reconnect zero, all offline\n");
}

int main(int argc, char** argv) {
    if (argc != 2 && argc != 3) return 1;
    int port = atoi(argv[1]);
    char nodes[128];
    snprintf(nodes, sizeof(nodes), "127.0.0.1:%d", port);
    DMClient* client = InitDMClient(nodes, "mlx5_0", 1, -1, 1000, false);
    assert(client);
    DMPageKey key{};
    key.tenant_id[0] = 1;
    key.timeline_id[0] = 2;
    key.rel_number = 42;
    uint8_t page[NEON_DISAGGREGATED_PAGE_SIZE]{};
    uint8_t out[NEON_DISAGGREGATED_PAGE_SIZE]{};
    uint32_t lsn[2] = {0, 100};
    memcpy(page, lsn, sizeof(lsn));
    page[100] = 99;
    assert(!FetchTestPage(client, &key, out));
    assert(SyncFlushPageToMemoryPool(client, &key, page));
    // A flushed page is learned only through bulk RAT sync, never a key RPC.
    assert(!FetchTestPage(client, &key, out));
    assert(GetNewestPageAddressTable(client));
    assert(FetchTestPage(client, &key, out));
    assert(memcmp(page, out, sizeof(page)) == 0);
    DMPageKey other_tenant = key;
    other_tenant.tenant_id[0]++;
    assert(!FetchTestPage(client, &other_tenant, out));
    DMPageKey other_timeline = key;
    other_timeline.timeline_id[0]++;
    assert(!FetchTestPage(client, &other_timeline, out));

    // Use another QP to inject a damaged page without recomputing its CRC.
    RDMAConnection writer;
    assert(writer.Init("mlx5_0", 1, -1, 1000));
    int fd = ConnectMemoryNode("127.0.0.1", port, 1000);
    assert(fd >= 0 && writer.Handshake(fd));
    RDMARequest request{};
    request.command = sync_flush_page_;
    PackDisaggregatedPage(&request.sync_flush_page, page, &key);
    request.sync_flush_page.page[100] ^= 1;
    assert(writer.SendRequest(request));
    RDMAReply reply{};
    assert(writer.ReceiveReply(&reply));
    assert(reply.command == sync_flush_page_);
    assert(!FetchTestPage(client, &key, out));
    assert(GetMemPoolStats(client).invalid == 1);

    PackDisaggregatedPage(&request.sync_flush_page, page, &key);
    request.command = sync_flush_page_;
    assert(writer.SendRequest(request));
    assert(writer.ReceiveReply(&reply));
    assert(reply.command == sync_flush_page_);
    assert(GetNewestPageAddressTable(client));
    assert(FetchTestPage(client, &key, out));

    // Run with 128 slots, one per LRU shard. Force a collision to reuse the
    // physical address while the compute still has the former key in its RAT.
    DMPageKey other_key = key;
    do { other_key.rel_number++; }
    while ((DMPageKeyHash(&other_key, 0) >> 25) != (DMPageKeyHash(&key, 0) >> 25));
    request.command = sync_flush_page_;
    PackDisaggregatedPage(&request.sync_flush_page, page, &other_key);
    assert(writer.SendRequest(request) && writer.ReceiveReply(&reply));
    assert(reply.command == sync_flush_page_);
    assert(!FetchTestPage(client, &key, out));
    auto s = GetMemPoolStats(client);
    assert(s.hits == 2 && s.invalid == 2 && s.version_misses == 0 && s.errors == 0);
    assert(GetNewestPageAddressTable(client));
    assert(test_rat.count(key) == 0 && test_rat.count(other_key) == 1);
    assert(test_rat.size() <= writer.remote.slots);
    assert(FetchTestPage(client, &other_key, out));
    // 300 hits produce far fewer access messages, with the batch reaching 128.
    auto batches = GetMemPoolStats(client).access_batches;
    for (int i = 0; i < 300; i++) assert(FetchTestPage(client, &other_key, out));
    assert(GetMemPoolStats(client).access_batches - batches < 10);
    DMClient* standby = InitDMClient(nodes, "mlx5_0", 1, -1, 500, false);
    assert(standby);
    assert(ReportDMGCHorizon(standby, key.tenant_id, key.timeline_id, 0) == 0);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 200) == 0);
    assert(ReportDMGCHorizon(standby, key.tenant_id, key.timeline_id, 100) == 100);
    assert(ReportDMGCHorizon(standby, key.tenant_id, key.timeline_id, 180) == 180);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 50) == 50);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 200) == 180);
    assert(ReportDMGCHorizon(standby, key.tenant_id, key.timeline_id, 0) == 0);
    assert(ReportDMGCHorizon(client, other_timeline.tenant_id, other_timeline.timeline_id, 300) == 300);
    assert(ReportDMGCHorizon(client, other_tenant.tenant_id, other_tenant.timeline_id, 300) == 300);
    assert(ReportDMGCHorizon(client, key.tenant_id, key.timeline_id, 200) == 0);
    DisconnectDMClient(standby);
    WaitForGCHorizon(client, key, 200, 200);
    DMClient* central = InitDMClient(nodes, "mlx5_0", 1, -1, 1000, true);
    assert(central);
    uint64_t node_id, offset, second_offset;
    bool exists;
    assert(RegisterPageOnMemoryPool(central, &other_key, &node_id, &offset, &exists));
    assert(node_id == 0 && exists);
    assert(RegisterPageOnMemoryPool(central, &other_key, &node_id, &second_offset, &exists));
    assert(exists && second_offset == offset);
    assert(!RegisterPageOnMemoryPool(central, &key, &node_id, &second_offset, &exists));
    UnregisterPageOnMemoryPool(central, &other_key);
    assert(!RegisterPageOnMemoryPool(central, &key, &node_id, &second_offset, &exists));
    UnregisterPageOnMemoryPool(central, &other_key);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!RegisterPageOnMemoryPool(central, &key, &node_id, &second_offset, &exists)) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    assert(!exists && second_offset == offset);
    UnregisterPageOnMemoryPool(central, &key);
    DisconnectDMClient(central);
    fprintf(stderr, "CENTRALIZED_RAT_TRANSPORT_PASSED\n");

    fprintf(stderr, "GC aggregation passed: immediate minimum, slow reporter, zero, tenant/timeline isolation, disconnect\n");
    fprintf(stderr, "RDMA tests passed: bulk RAT, hit, CRC, eviction/reverse map, access batches\n");
    DisconnectDMClient(client);
    if (argc == 3) TestGCFaults(port, atoi(argv[2]));
}
