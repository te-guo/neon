#include "rdma_manager.h"
#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace disaggregated_memory {

int ConnectMemoryNode(const char* host, int port, int timeout_ms) {
    addrinfo hints{}, *addresses = nullptr;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_family = AF_INET;
    char service[16];
    snprintf(service, sizeof(service), "%d", port);
    if (getaddrinfo(host, service, &hints, &addresses)) return -1;
    int fd = -1;
    for (auto a = addresses; a; a = a->ai_next) {
        fd = socket(a->ai_family, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (fd < 0) continue;
        int rc = connect(fd, a->ai_addr, a->ai_addrlen);
        pollfd p{fd, POLLOUT, 0};
        int error = 0;
        socklen_t length = sizeof(error);
        if (rc != 0) {
            do {
                rc = poll(&p, 1, timeout_ms);
            } while (rc < 0 && errno == EINTR);
        } else {
            rc = 1;
        }
        if (rc > 0 && getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length) == 0 &&
            error == 0) {
            fcntl(fd, F_SETFL, 0);
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(addresses);
    return fd;
}

RDMAResource::~RDMAResource() {
    if (page_mr) ibv_dereg_mr(page_mr);
    if (pd) ibv_dealloc_pd(pd);
    if (context) ibv_close_device(context);
}

bool RDMAResource::Init(const char* device, int port, int gid) {
    ib_port = port;
    gid_index = gid;
    int count;
    auto devices = ibv_get_device_list(&count);
    if (!devices) return false;
    for (int i = 0; i < count; i++) {
        if (!device || !*device || strcmp(device, ibv_get_device_name(devices[i])) == 0) {
            context = ibv_open_device(devices[i]);
            break;
        }
    }
    ibv_free_device_list(devices);
    if (!context) return false;
    pd = ibv_alloc_pd(context);
    return pd != nullptr;
}

bool RDMAResource::RegisterPageArray(void* pages, size_t slots) {
    page_mr = ibv_reg_mr(pd, pages, slots * sizeof(NeonDisaggregatedPageSlot),
                         IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
    page_slots = slots;
    return page_mr != nullptr;
}

RDMAConnection::~RDMAConnection() {
    if (qp_) ibv_destroy_qp(qp_);
    if (send_mr_) ibv_dereg_mr(send_mr_);
    if (recv_mr_) ibv_dereg_mr(recv_mr_);
    if (send_cq_) ibv_destroy_cq(send_cq_);
    if (recv_cq_) ibv_destroy_cq(recv_cq_);
    if (socket_fd_ >= 0) close(socket_fd_);
}

bool RDMAConnection::Init(const char* device, int ib_port, int gid_index, int timeout_ms) {
    auto resource = std::make_shared<RDMAResource>();
    return resource->Init(device, ib_port, gid_index) && Init(resource, timeout_ms);
}

bool RDMAConnection::Init(std::shared_ptr<RDMAResource> resource, int timeout_ms) {
    resource_ = std::move(resource);
    timeout_ms_ = timeout_ms;
    send_cq_ = ibv_create_cq(resource_->context, RECEIVE_DEPTH, nullptr, nullptr, 0);
    recv_cq_ = ibv_create_cq(resource_->context, RECEIVE_DEPTH, nullptr, nullptr, 0);
    if (!send_cq_ || !recv_cq_) return false;
    ibv_qp_init_attr init{};
    init.send_cq = send_cq_;
    init.recv_cq = recv_cq_;
    init.qp_type = IBV_QPT_RC;
    init.cap.max_send_wr = 8;
    init.cap.max_recv_wr = RECEIVE_DEPTH;
    init.cap.max_send_sge = init.cap.max_recv_sge = 1;
    qp_ = ibv_create_qp(resource_->pd, &init);
    send_mr_ = ibv_reg_mr(resource_->pd, &send_buffer_, sizeof(send_buffer_), IBV_ACCESS_LOCAL_WRITE);
    recv_mr_ = ibv_reg_mr(resource_->pd, recv_buffers_, sizeof(recv_buffers_), IBV_ACCESS_LOCAL_WRITE);
    if (!qp_ || !send_mr_ || !recv_mr_) return false;
    ibv_qp_attr attr{};
    attr.qp_state = IBV_QPS_INIT;
    attr.port_num = resource_->ib_port;
    attr.qp_access_flags = IBV_ACCESS_REMOTE_READ;
    return ibv_modify_qp(qp_, &attr, IBV_QP_STATE | IBV_QP_PORT | IBV_QP_PKEY_INDEX | IBV_QP_ACCESS_FLAGS) == 0;
}

static bool SocketTransfer(int fd, void* data, size_t bytes, bool write) {
    char* p = (char*)data;
    while (bytes) {
        ssize_t n = write ? send(fd, p, bytes, MSG_NOSIGNAL) : recv(fd, p, bytes, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n;
        bytes -= n;
    }
    return true;
}

bool RDMAConnection::Handshake(int socket_fd) {
    socket_fd_ = socket_fd;
    timeval timeout{timeout_ms_ / 1000, (timeout_ms_ % 1000) * 1000};
    setsockopt(socket_fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(socket_fd_, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    ibv_port_attr port{};
    if (ibv_query_port(resource_->context, resource_->ib_port, &port)) return false;
    QPConfig local{};
    local.qp_num = qp_->qp_num;
    local.lid = port.lid;
    local.mtu = port.active_mtu;
    if (resource_->gid_index >= 0) {
        ibv_gid gid{};
        if (ibv_query_gid(resource_->context, resource_->ib_port, resource_->gid_index, &gid)) return false;
        memcpy(local.gid, &gid, 16);
    }
    if (resource_->page_mr) {
        local.address = (uint64_t)resource_->page_mr->addr;
        local.slots = resource_->page_slots;
        local.rkey = resource_->page_mr->rkey;
    }
    if (!SocketTransfer(socket_fd_, &local, sizeof(local), true) ||
        !SocketTransfer(socket_fd_, &remote, sizeof(remote), false))
        return false;
    ibv_qp_attr attr{};
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = (ibv_mtu)std::min(local.mtu, remote.mtu);
    attr.dest_qp_num = remote.qp_num;
    attr.max_dest_rd_atomic = 1;
    attr.min_rnr_timer = 12;
    attr.ah_attr.dlid = remote.lid;
    attr.ah_attr.port_num = resource_->ib_port;
    if (resource_->gid_index >= 0) {
        attr.ah_attr.is_global = 1;
        memcpy(&attr.ah_attr.grh.dgid, remote.gid, 16);
        attr.ah_attr.grh.sgid_index = resource_->gid_index;
        attr.ah_attr.grh.hop_limit = 255;
    }
    if (ibv_modify_qp(qp_, &attr,
                      IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
                          IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER))
        return false;
    attr = {};
    attr.qp_state = IBV_QPS_RTS;
    attr.timeout = 12;
    attr.retry_cnt = 7;
    attr.rnr_retry = 7;
    attr.max_rd_atomic = 1;
    if (ibv_modify_qp(qp_, &attr,
                      IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
                          IBV_QP_MAX_QP_RD_ATOMIC))
        return false;
    for (size_t i = 0; i < RECEIVE_DEPTH; i++)
        if (!PostReceive(i)) return false;
    char ready = 1;
    return SocketTransfer(socket_fd_, &ready, 1, true) && SocketTransfer(socket_fd_, &ready, 1, false);
}

bool RDMAConnection::PostReceive(size_t index) {
    ibv_sge sge{(uint64_t)&recv_buffers_[index], sizeof(RDMABuffer), recv_mr_->lkey};
    ibv_recv_wr wr{}, *bad;
    wr.wr_id = index;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    return ibv_post_recv(qp_, &wr, &bad) == 0;
}

bool RDMAConnection::Wait(ibv_cq* cq, ibv_wc* completion, bool idle) {
    auto start = std::chrono::steady_clock::now();
    uint64_t spins = 0;
    for (;;) {
        ibv_wc wc{};
        int n = ibv_poll_cq(cq, 1, &wc);
        if (n) {
            if (completion) *completion = wc;
            return n > 0 && wc.status == IBV_WC_SUCCESS;
        }
        // Client CQ waits busy-poll, like OpenAurora. Only idle server receive
        // threads back off. Keep timeout/socket checks off the tight path.
        if (++spins % 256 == 0) {
            pollfd p{socket_fd_, POLLIN, 0};
            if (poll(&p, 1, 0) > 0) return false;
            if (!idle && std::chrono::steady_clock::now() - start > std::chrono::milliseconds(timeout_ms_)) return false;
        }
        if (idle && spins >= 256)
            std::this_thread::sleep_for(std::chrono::microseconds(spins < 512 ? 16 : spins < 1024 ? 256 : 1000));
    }
}

bool RDMAConnection::Send(const void* data, size_t bytes) {
    std::lock_guard<std::mutex> guard(send_mutex_);
    memcpy(&send_buffer_, data, bytes);
    ibv_sge sge{(uint64_t)&send_buffer_, (uint32_t)bytes, send_mr_->lkey};
    ibv_send_wr wr{}, *bad;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    return ibv_post_send(qp_, &wr, &bad) == 0 && Wait(send_cq_);
}

bool RDMAConnection::SendRequest(const RDMARequest& r) {
    size_t bytes;
    switch (r.command) {
        case sync_rat_:
            bytes = offsetof(RDMARequest, sync_rat) + sizeof(r.sync_rat);
            break;
        case async_flush_page_:
        case sync_flush_page_:
            bytes = sizeof(r);
            break;
        case access_page_:
            bytes = offsetof(RDMARequest, access_page.keys) + r.access_page.count * sizeof(DMPageKey);
            break;
        case report_gc_:
            bytes = offsetof(RDMARequest, report_gc) + sizeof(r.report_gc);
            break;
        case register_page_:
            bytes = offsetof(RDMARequest, register_page) + sizeof(r.register_page);
            break;
        case unregister_page_:
            bytes = offsetof(RDMARequest, unregister_page) + sizeof(r.unregister_page);
            break;
        default:
            return false;
    }
    return Send(&r, bytes);
}

bool RDMAConnection::SendReply(const RDMAReply& r) {
    size_t bytes;
    switch (r.command) {
        case sync_rat_:
            bytes = offsetof(RDMAReply, sync_rat.keys) + r.sync_rat.count * sizeof(DMPageKey);
            break;
        case sync_flush_page_:
            bytes = sizeof(r.command);
            break;
        case report_gc_:
            bytes = offsetof(RDMAReply, report_gc) + sizeof(r.report_gc);
            break;
        case register_page_:
            bytes = offsetof(RDMAReply, register_page) + sizeof(r.register_page);
            break;
        default:
            return false;
    }
    return Send(&r, bytes);
}

bool RDMAConnection::ReceiveRequest() {
    ibv_wc wc{};
    if (!Wait(recv_cq_, &wc, true)) return false;
    request = recv_buffers_[wc.wr_id].request;
    return PostReceive(wc.wr_id);
}
bool RDMAConnection::ReceiveReply(RDMAReply* r) {
    ibv_wc wc{};
    if (!Wait(recv_cq_, &wc)) return false;
    memcpy(r, &recv_buffers_[wc.wr_id].reply, sizeof(*r));
    return PostReceive(wc.wr_id);
}
bool RDMAConnection::ReadPage(size_t offset, NeonDisaggregatedPageSlot* slot) {
    std::lock_guard<std::mutex> guard(send_mutex_);
    if (offset >= remote.slots) return false;
    ibv_sge sge{(uint64_t)&send_buffer_, sizeof(*slot), send_mr_->lkey};
    ibv_send_wr wr{}, *bad;
    wr.opcode = IBV_WR_RDMA_READ;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.wr.rdma.remote_addr = remote.address + offset * sizeof(*slot);
    wr.wr.rdma.rkey = remote.rkey;
    if (ibv_post_send(qp_, &wr, &bad) || !Wait(send_cq_)) return false;
    memcpy(slot, &send_buffer_, sizeof(*slot));
    return true;
}

} // namespace disaggregated_memory
