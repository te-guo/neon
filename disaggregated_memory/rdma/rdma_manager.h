#pragma once
#include <infiniband/verbs.h>
#include <memory>
#include <mutex>
#include "rdma_protocol.h"

namespace disaggregated_memory {

// The memory node opens one device/PD and registers its page array once.
// Accepted QPs reuse this owner and MR, as in OpenAurora.
class RDMAResource {
public:
    ~RDMAResource();
    bool Init(const char* device, int port, int gid);
    bool RegisterPageArray(void* pages, size_t slots);
    ibv_context* context = nullptr;
    ibv_pd* pd = nullptr;
    ibv_mr* page_mr = nullptr;
    int ib_port = 1, gid_index = -1;
    size_t page_slots = 0;
};

class RDMAConnection {
public:
    RDMAConnection() = default;
    ~RDMAConnection();
    RDMAConnection(const RDMAConnection&) = delete;
    RDMAConnection& operator=(const RDMAConnection&) = delete;
    bool Init(const char* device, int ib_port, int gid_index, int timeout_ms);
    bool Init(std::shared_ptr<RDMAResource> resource, int timeout_ms);
    bool Handshake(int socket_fd);
    bool SendRequest(const RDMARequest& request);
    bool ReceiveRequest();
    bool SendReply(const RDMAReply& reply);
    bool ReceiveReply(RDMAReply* reply);
    bool ReadPage(size_t offset, NeonDisaggregatedPageSlot* slot);

    RDMARequest request{};
    QPConfig remote{};

private:
    bool PostReceive(size_t index);
    bool Send(const void* data, size_t bytes);
    bool Wait(ibv_cq* cq, ibv_wc* completion = nullptr, bool idle = false);
    int socket_fd_ = -1;
    int timeout_ms_ = 1000;
    std::shared_ptr<RDMAResource> resource_;
    std::mutex send_mutex_;
    ibv_cq* send_cq_ = nullptr;
    ibv_cq* recv_cq_ = nullptr;
    ibv_qp* qp_ = nullptr;
    ibv_mr* send_mr_ = nullptr;
    ibv_mr* recv_mr_ = nullptr;
    RDMABuffer send_buffer_{};
    RDMABuffer recv_buffers_[RECEIVE_DEPTH]{};
};

int ConnectMemoryNode(const char* host, int port, int timeout_ms);

} // namespace disaggregated_memory
