#include "dm_client.h"
#include "rdma_manager.h"
#include <algorithm>
#include <chrono>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

using namespace disaggregated_memory;
using Clock = std::chrono::steady_clock;

struct MemoryNode {
    std::string host;
    int port;
    std::unique_ptr<RDMAConnection> connection;
    Clock::time_point retry_after{};
    RDMARequest access{};
    size_t access_batch_size = 1;
};

struct DMClient {
    std::vector<MemoryNode> nodes;
    std::string device;
    int ib_port, gid_index, timeout_ms;
    bool centralized_rat;

    bool Connect(MemoryNode& node) {
        if (node.connection) return true;
        if (Clock::now() < node.retry_after) return false;
        node.retry_after = Clock::now() + std::chrono::seconds(1);
        auto connection = std::make_unique<RDMAConnection>();
        if (!connection->Init(device.c_str(), ib_port, gid_index, timeout_ms)) return false;
        int fd = ConnectMemoryNode(node.host.c_str(), node.port, timeout_ms);
        if (fd < 0 || !connection->Handshake(fd)) return false;
        if (!AppendDMPageArray(&node - nodes.data(), connection->remote.slots)) return false;
        node.connection = std::move(connection);
        if (!centralized_rat) RequestRATSync(true);
        return true;
    }
    void Failed(MemoryNode& node) {
        AddMemPoolStat(DM_ERRORS, 1);
        node.connection.reset();
        node.access.access_page.count = 0;
        node.retry_after = Clock::now() + std::chrono::seconds(1);
        if (!centralized_rat) RequestRATSync(true);
    }
    void AccessPage(MemoryNode& node, const DMPageKey& key) {
        node.access.command = access_page_;
        node.access.access_page.keys[node.access.access_page.count++] = key;
        if (node.access.access_page.count < node.access_batch_size) return;
        if (!node.connection->SendRequest(node.access))
            Failed(node);
        else {
            AddMemPoolStat(DM_ACCESS_BATCHES, 1);
            AddMemPoolStat(DM_NETWORK_BYTES, offsetof(RDMARequest, access_page.keys) + node.access.access_page.count * sizeof(DMPageKey));
            node.access.access_page.count = 0;
            node.access_batch_size = std::min(node.access_batch_size * 2, ACCESS_PAGE_BATCH);
        }
    }
};

DMClient* InitDMClient(const char* nodes, const char* device, int ib_port, int gid_index, int timeout_ms, bool centralized_rat) {
    try {
        auto client = std::make_unique<DMClient>();
        client->device = device;
        client->ib_port = ib_port;
        client->gid_index = gid_index;
        client->timeout_ms = timeout_ms;
        client->centralized_rat = centralized_rat;
        std::istringstream stream(nodes);
        std::string endpoint;
        while (std::getline(stream, endpoint, ',')) {
            auto colon = endpoint.rfind(':');
            if (colon == std::string::npos) return nullptr;
            int port = std::stoi(endpoint.substr(colon + 1));
            if (port < 1 || port > 65535) return nullptr;
            MemoryNode node;
            node.host = endpoint.substr(0, colon);
            node.port = port;
            client->nodes.push_back(std::move(node));
        }
        return client->nodes.empty() ? nullptr : client.release();
    } catch (...) {
        return nullptr;
    }
}

void DisconnectDMClient(DMClient* client) { delete client; }

uint64_t ReportDMGCHorizon(DMClient* client, const uint8_t tenant[16], const uint8_t timeline[16], uint64_t horizon) {
    RDMARequest request{};
    request.command = report_gc_;
    memcpy(request.report_gc.id.tenant.data(), tenant, request.report_gc.id.tenant.size());
    memcpy(request.report_gc.id.timeline.data(), timeline, request.report_gc.id.timeline.size());
    request.report_gc.horizon = horizon;
    uint64_t cutoff = horizon;
    bool reported = false;
    for (auto& node : client->nodes) {
        try {
            if (!client->Connect(node)) continue;
            RDMAReply reply{};
            if (!node.connection->SendRequest(request) || !node.connection->ReceiveReply(&reply) ||
                reply.command != report_gc_) {
                client->Failed(node);
                continue;
            }
            cutoff = std::min(cutoff, reply.report_gc);
            reported = true;
        } catch (...) {
            client->Failed(node);
        }
    }
    return reported ? cutoff : 0;
}

bool GetNewestPageAddressTable(DMClient* client) {
    bool complete = true;
    for (size_t node_id = 0; node_id < client->nodes.size(); node_id++) {
        auto& node = client->nodes[node_id];
        try {
            if (!client->Connect(node)) { complete = false; continue; }
            for (uint64_t offset = 0; offset < node.connection->remote.slots; offset += RAT_SYNC_BATCH) {
                RDMARequest request{};
                RDMAReply reply{};
                request.command = sync_rat_;
                request.sync_rat = offset;
                uint64_t count = std::min<uint64_t>(RAT_SYNC_BATCH, node.connection->remote.slots - offset);
                if (!node.connection->SendRequest(request) || !node.connection->ReceiveReply(&reply) ||
                    reply.command != sync_rat_ || reply.sync_rat.count != count) {
                    client->Failed(node);
                    complete = false;
                    break;
                }
                AddMemPoolStat(DM_NETWORK_BYTES, offsetof(RDMARequest, sync_rat) + sizeof(request.sync_rat) +
                               offsetof(RDMAReply, sync_rat.keys) + reply.sync_rat.count * sizeof(DMPageKey));
                for (uint32_t i = 0; i < reply.sync_rat.count; i++)
                    UpdateDMPageAddress(node_id, offset + i, &reply.sync_rat.keys[i]);
            }
        } catch (...) {
            client->Failed(node);
            complete = false;
        }
    }
    if (complete) AddMemPoolStat(DM_RAT_SYNCS, 1);
    return complete;
}

bool RegisterPageOnMemoryPool(DMClient* client, const DMPageKey* key,
                              uint64_t* node_id, uint64_t* offset, bool* exists) {
    auto start = Clock::now();
    *exists = false;
    *node_id = KeyTypeHashFunction()(*key) % client->nodes.size();
    auto& node = client->nodes[*node_id];
    bool registered = false;
    try {
        if (!client->Connect(node)) {
            AddMemPoolStat(DM_ERRORS, 1);
        } else {
            RDMARequest request{};
            RDMAReply reply{};
            request.command = register_page_;
            request.register_page = *key;
            if (!node.connection->SendRequest(request) || !node.connection->ReceiveReply(&reply) ||
                reply.command != register_page_) {
                client->Failed(node);
            } else {
                AddMemPoolStat(DM_REGISTERS, 1);
                AddMemPoolStat(DM_NETWORK_BYTES, offsetof(RDMARequest, register_page) + sizeof(request.register_page) +
                               offsetof(RDMAReply, register_page) + sizeof(reply.register_page));
                registered = reply.register_page.registered;
                if (registered) {
                    *offset = reply.register_page.offset;
                    *exists = reply.register_page.exists;
                }
            }
        }
    } catch (...) {
        client->Failed(node);
    }
    AddMemPoolStat(DM_READ_US, std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count());
    return registered;
}

void UnregisterPageOnMemoryPool(DMClient* client, const DMPageKey* key) {
    auto& node = client->nodes[KeyTypeHashFunction()(*key) % client->nodes.size()];
    try {
        if (!client->Connect(node)) {
            AddMemPoolStat(DM_ERRORS, 1);
            return;
        }
        RDMARequest request{};
        request.command = unregister_page_;
        request.unregister_page = *key;
        if (!node.connection->SendRequest(request)) {
            client->Failed(node);
        } else {
            AddMemPoolStat(DM_UNREGISTERS, 1);
            AddMemPoolStat(DM_NETWORK_BYTES, offsetof(RDMARequest, unregister_page) + sizeof(request.unregister_page));
        }
    } catch (...) {
        client->Failed(node);
    }
}

bool FetchPageFromMemoryPool(DMClient* client, const DMPageKey* key, void* page) {
    auto start = Clock::now();
    auto& node = client->nodes[KeyTypeHashFunction()(*key) % client->nodes.size()];
    bool hit = false;
    try {
        uint64_t offset;
        if (!LookupDMPageAddress(key, &offset)) {
            AddMemPoolStat(DM_RAT_MISSES, 1);
        } else {
            AddMemPoolStat(DM_RAT_HITS, 1);
            if (!client->Connect(node))
                AddMemPoolStat(DM_ERRORS, 1);
            else {
                NeonDisaggregatedPageSlot slot;
                AddMemPoolStat(DM_FETCHES, 1);
                AddMemPoolStat(DM_NETWORK_BYTES, sizeof(NeonDisaggregatedPageSlot));
                if (!node.connection->ReadPage(offset, &slot)) {
                    if (!client->centralized_rat) RemoveDMPageAddress(key);
                    client->Failed(node);
                } else if (!VerifyDisaggregatedPage(&slot, key)) {
                    AddMemPoolStat(DM_INVALID, 1);
                    if (!client->centralized_rat) {
                        RemoveDMPageAddress(key);
                        RequestRATSync(false);
                    }
                } else {
                    memcpy(page, slot.page, sizeof(slot.page));
                    hit = true;
                }
            }
        }
    } catch (...) {
        client->Failed(node);
    }
    if (!hit) AddMemPoolStat(DM_MISSES, 1);
    AddMemPoolStat(DM_READ_US, std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count());
    return hit;
}

void AccessPageOnMemoryPool(DMClient* client, const DMPageKey* key) {
    auto& node = client->nodes[KeyTypeHashFunction()(*key) % client->nodes.size()];
    if (node.connection) client->AccessPage(node, *key);
}

static bool FlushPageToMemoryPool(DMClient* client, const DMPageKey* key, const void* page, bool sync) {
    auto start = Clock::now();
    auto& node = client->nodes[KeyTypeHashFunction()(*key) % client->nodes.size()];
    try {
        if (!client->Connect(node)) { AddMemPoolStat(DM_ERRORS, 1); return false; }
        RDMARequest request{};
        request.command = sync ? sync_flush_page_ : async_flush_page_;
        auto& slot = sync ? request.sync_flush_page : request.async_flush_page;
        PackDisaggregatedPage(&slot, page, key);
        RDMAReply reply{};
        // Async waits for send completion only; sync waits for server ack.
        bool success = node.connection->SendRequest(request);
        if (success && sync)
            success = node.connection->ReceiveReply(&reply) && reply.command == sync_flush_page_;
        if (!success) {
            client->Failed(node);
            return false;
        }
        AddMemPoolStat(DM_WRITES, 1);
        AddMemPoolStat(DM_NETWORK_BYTES, sizeof(RDMARequest) + (sync ? sizeof(reply.command) : 0));
        AddMemPoolStat(DM_FLUSH_US, std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count());
        return true;
    } catch (...) {
        client->Failed(node);
        return false;
    }
}

void AsyncFlushPageToMemoryPool(DMClient* client, const DMPageKey* key, const void* page) {
    FlushPageToMemoryPool(client, key, page, false);
}
bool SyncFlushPageToMemoryPool(DMClient* client, const DMPageKey* key, const void* page) {
    return FlushPageToMemoryPool(client, key, page, true);
}
