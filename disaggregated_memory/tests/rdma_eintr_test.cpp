#include <atomic>
#include <cerrno>
#include <cstdio>
#include <dlfcn.h>
#include <poll.h>
#include <sys/socket.h>

// Preload into rdma_test to interrupt each TCP handshake operation once.
// Its existing assertions also require successful page reads and errors == 0.
static bool TCPStream(int fd) {
    int domain = 0, type = 0;
    socklen_t size = sizeof(int);
    return getsockopt(fd, SOL_SOCKET, SO_DOMAIN, &domain, &size) == 0 && domain == AF_INET &&
           getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &size) == 0 && type == SOCK_STREAM;
}

extern "C" ssize_t send(int fd, const void* data, size_t size, int flags) {
    static auto real_send = reinterpret_cast<decltype(&send)>(dlsym(RTLD_NEXT, "send"));
    static std::atomic<bool> injected{false};
    if (TCPStream(fd) && !injected.exchange(true)) {
        fprintf(stderr, "SEND_EINTR_INJECTED\n");
        errno = EINTR;
        return -1;
    }
    return real_send(fd, data, size, flags);
}

extern "C" ssize_t recv(int fd, void* data, size_t size, int flags) {
    static auto real_recv = reinterpret_cast<decltype(&recv)>(dlsym(RTLD_NEXT, "recv"));
    static std::atomic<bool> injected{false};
    if (TCPStream(fd) && !injected.exchange(true)) {
        fprintf(stderr, "RECV_EINTR_INJECTED\n");
        errno = EINTR;
        return -1;
    }
    return real_recv(fd, data, size, flags);
}

extern "C" int poll(pollfd* fds, nfds_t count, int timeout) {
    static auto real_poll = reinterpret_cast<decltype(&poll)>(dlsym(RTLD_NEXT, "poll"));
    static std::atomic<bool> injected{false};
    if (count == 1 && timeout > 0 && TCPStream(fds[0].fd) && !injected.exchange(true)) {
        fprintf(stderr, "POLL_EINTR_INJECTED\n");
        errno = EINTR;
        return -1;
    }
    return real_poll(fds, count, timeout);
}
