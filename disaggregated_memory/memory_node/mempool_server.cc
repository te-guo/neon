#include "page_array.h"
#include "disaggregated_memory_page.h"
#include "rdma_manager.h"
#include <arpa/inet.h>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <optional>
#include "mempool_lru.h"
#include "ThreadPool.h"
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace disaggregated_memory;

struct GCHorizon {
    std::map<const RDMAConnection*, GCReport> reports;
    uint64_t MinHorizon() const {
        uint64_t minimum = UINT64_MAX;
        for (const auto& item : reports)
            minimum = std::min(minimum, item.second.horizon);
        return minimum;
    }
};

class MemPoolManager {
public:
    MemPoolManager(size_t slots, bool centralized_rat)
        : pages(slots), lru(slots), centralized_rat(centralized_rat) {}
    PageArray pages;

    void Access(const DMPageKey& key) {
        auto handle = lru.Lookup(key);
        if (handle) lru.Release(handle);
    }
    void Flush(const NeonDisaggregatedPageSlot& slot) {
        auto handle = lru.LookupInsert(slot.key, !centralized_rat);
        if (!handle) return;
        // The handle pins this physical slot against LRU reuse. PageArray's
        // per-slot rw_mtx serializes writers and RAT snapshots. RDMA readers
        // remain lock-free and validate the complete slot's key and checksum.
        pages.apply_flush(handle->offset, slot);
        lru.Release(handle);
    }
    RDMAReply RegisterPage(const DMPageKey& page_id) {
        RDMAReply reply{};
        reply.command = register_page_;
        size_t offset;
        bool exists;
        if (lru.Register(page_id, &offset, &exists)) {
            reply.register_page.registered = true;
            reply.register_page.offset = offset;
            auto key = pages.PageID(offset);
            reply.register_page.exists = exists && DMPageKeyEquals(&key, &page_id);
        }
        return reply;
    }
    void UnregisterPage(const DMPageKey& page_id) {
        lru.Unregister(page_id);
    }
    RDMAReply SyncRAT(uint64_t offset) {
        RDMAReply reply{};
        reply.command = sync_rat_;
        for (size_t i = offset; i < pages.size() && reply.sync_rat.count < RAT_SYNC_BATCH; i++)
            reply.sync_rat.keys[reply.sync_rat.count++] = pages.PageID(i);
        return reply;
    }
    RDMAReply ReportGC(const TenantTimelineId& id, const RDMAConnection *worker, const GCReport& report) {
        std::lock_guard<std::mutex> guard(gc_mutex);
        auto& group = gc_groups[id];
        group.reports[worker] = report;
        RDMAReply reply{};
        reply.command = report_gc_;
        reply.report_gc = group.MinHorizon();
        return reply;
    }
    void ForgetReporter(const TenantTimelineId& id, const RDMAConnection *worker) {
        std::lock_guard<std::mutex> guard(gc_mutex);
        auto group = gc_groups.find(id);
        group->second.reports.erase(worker);
        if (group->second.reports.empty()) gc_groups.erase(group);
    }
private:
    ShardedLRUCache lru;
    const bool centralized_rat;
    std::mutex gc_mutex;
    std::map<TenantTimelineId, GCHorizon> gc_groups;
};

int main(int argc, char** argv) {
    bool centralized_rat = argc > 1 && std::strcmp(argv[argc - 1], "--centralized-rat") == 0;
    if (centralized_rat) argc--;
    if (argc < 3) {
        fprintf(stderr, "usage: %s PORT SLOTS [DEVICE [IB_PORT [GID_INDEX]]] [--centralized-rat]\n", argv[0]);
        return 1;
    }
    int port = atoi(argv[1]);
    size_t slots = strtoull(argv[2], nullptr, 10);
    if (port < 1 || port > 65535 || slots < ShardedLRUCache::kNumShards) {
        fprintf(stderr, "memory node requires at least 128 slots (one per LRU shard)\n");
        return 1;
    }
    const char* device = argc > 3 ? argv[3] : "";
    int ib_port = argc > 4 ? atoi(argv[4]) : 1;
    int gid_index = argc > 5 ? atoi(argv[5]) : -1;
    signal(SIGPIPE, SIG_IGN);
    MemPoolManager manager(slots, centralized_rat);
    auto resource = std::make_shared<RDMAResource>();
    if (!resource->Init(device, ib_port, gid_index) ||
        !resource->RegisterPageArray(manager.pages.data(), manager.pages.size())) {
        fprintf(stderr, "memory node: cannot initialize/register page array\n");
        return 1;
    }
    ThreadPool pool(20);
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(listener, (sockaddr*)&address, sizeof(address)) || listen(listener, 64)) {
        perror("memory node listen");
        return 1;
    }
    fprintf(stderr, "DM memory node port=%d slots=%zu slot_size=%zu centralized_rat=%s\n",
            port, slots, sizeof(NeonDisaggregatedPageSlot), centralized_rat ? "on" : "off");
    for (;;) {
        int fd = accept(listener, nullptr, nullptr);
        if (fd < 0) continue;
        std::thread([&, fd] {
            auto connection = std::make_shared<RDMAConnection>();
            if (!connection->Init(resource, 1000)) {
                close(fd);
                fprintf(stderr, "memory node: cannot initialize RDMA QP\n");
                return;
            }
            if (!connection->Handshake(fd)) return;
            std::optional<TenantTimelineId> tenant_timeline_id;
            while (connection->ReceiveRequest()) {
                auto request = connection->request;
                if (request.command == report_gc_) {
                    const auto& id = request.report_gc.id;
                    if (tenant_timeline_id && *tenant_timeline_id != id)
                        manager.ForgetReporter(*tenant_timeline_id, connection.get());
                    tenant_timeline_id = id;
                    if (!connection->SendReply(manager.ReportGC(id, connection.get(), request.report_gc))) break;
                    continue;
                }
                pool.Schedule([&, connection, request] {
                    if (request.command == sync_rat_)
                        connection->SendReply(manager.SyncRAT(request.sync_rat));
                    else if (request.command == register_page_)
                        connection->SendReply(manager.RegisterPage(request.register_page));
                    else if (request.command == unregister_page_)
                        manager.UnregisterPage(request.unregister_page);
                    else if (request.command == async_flush_page_ || request.command == sync_flush_page_) {
                        manager.Flush(request.command == sync_flush_page_ ? request.sync_flush_page : request.async_flush_page);
                        if (request.command == sync_flush_page_) {
                            RDMAReply reply{};
                            reply.command = sync_flush_page_;
                            connection->SendReply(reply);
                        }
                    } else if (request.command == access_page_) {
                        for (uint32_t i = 0; i < request.access_page.count && i < ACCESS_PAGE_BATCH; i++)
                            manager.Access(request.access_page.keys[i]);
                    }
                });
            }
            if (tenant_timeline_id) manager.ForgetReporter(*tenant_timeline_id, connection.get());
        }).detach();
    }
}
