#pragma once

#include "../../config.hpp"
#include "../conns.hpp"
#include "../../errors.hpp"
#include "../protocol/payloads.hpp"
#include "../protocol/peer.hpp"
#include "../protocol/client.hpp"
#include <sys/socket.h>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <format>
#include <unordered_map>
#ifdef DEBUG
#include <iostream>
#endif
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/timerfd.h>
#include <sys/socket.h>
#include <unistd.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>

constexpr int MAX_ATTEMPTS = 10;

struct ReplyHandlerVisitor;
struct RequestHandlerVisitor;

enum EpollContextKind : uint8_t { Listen, Wake, Peer, Client, PeerTimer };

template <SocketType T>
struct ClientData;

template <>
struct ClientData<TCP> {
    std::unordered_map<IPAddrPort, ClientConn<TCP>*> client_ip_to_conn;
    std::unordered_map<FD, IPAddrPort> client_fd_to_ip;
};

template <>
struct ClientData<UDP> {
    std::unordered_map<IPAddrPort, ClientConn<UDP>*> client_ip_to_conn;
};

/*
One event loop runs on one thread.
*/
template <SocketType T>
struct EventLoop {
    public:
    static std::optional<std::string> CreateEventLoop(EventLoop&, ELNodeInbox*, NodeID node_id, int this_id, uint num_peers_init, std::atomic<bool>* node_wake_armed, FD node_event_fd);
    EventLoop() = default;
    ~EventLoop();
    EventLoop(EventLoop&&) = delete;
    EventLoop& operator=(EventLoop&&) = delete;
    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    std::optional<std::string> Run();
    void Stop(); // event loop can be stopped via a signal on the event fd
    void Wake();
    std::optional<std::string> AddPeer(NodeID id, IPAddr ip_addr);

    SPSCQueue<EventLoopMessage, EVENT_LOOP_INBOX_RING_CAP> outbound_inbox{};

	NodeID node_id;
    int this_id;
	
    std::atomic<bool> stopped{false};

    private:
    ClientData<T> client_data;
    std::vector<PeerConn<T>> peer_id_to_conn;

    ClientConnSlab<T> client_slab;

    ELNodeInbox* node_inbox{nullptr}; // incoming messages; multi-producer (each event loop is a producer)

    uint64_t heartbeat_period_sec;
    uint64_t heartbeat_period_nsec;
    uint64_t rpc_timeout_sec;
    uint64_t rpc_timeout_nsec;
    std::atomic<bool>* node_wake_armed{nullptr};
    std::atomic<bool> wake_armed{false};

    FD epoll_fd = -1;
    FD listen_fd = -1;
    FD event_fd = -1;
    FD node_event_fd = -1;

    uint32_t listen_epoll_events = 0; // current epoll mask for listen_fd (used by UDP replies)

    // ---- helpers ----
    static std::optional<const char*> set_nonblocking(FD fd);
    std::optional<const char*> register_fd(FD fd, uint32_t events, EpollContextKind, TimerKind, uint32_t);
    std::optional<const char*> register_fd(FD fd, uint32_t events, EpollContextKind, uint32_t);
    std::optional<const char*> register_fd(FD fd, uint32_t events, EpollContextKind);
    std::optional<const char*> modify_client_interest(ClientConn<T>* __restrict c, uint32_t events);
    std::optional<const char*> modify_peer_interest(PeerConn<T>& __restrict p, uint32_t events);
    std::optional<const char*> modify_listener_interest(uint32_t events);

    std::optional<std::string> post_inflight(AppendEntriesReqPayload& __restrict payload);
    std::optional<std::string> post_inflight(RequestVoteReqPayload& __restrict payload);
    std::optional<std::string> post_inflight(InstallSnapshotReqPayload& __restrict payload);
    std::optional<std::string> post_inflight(ForwardLeaderMsg& __restrict payload);

    std::optional<std::string> post_reply(AppendEntriesRespPayload& __restrict payload);
    std::optional<std::string> post_reply(RequestVoteRespPayload& __restrict payload);
    std::optional<std::string> post_reply(InstallSnapshotRespPayload& __restrict payload);

    // inbound messaging
    std::optional<const char*> setup_listen_socket();
    std::optional<const char*> Accept();
    std::optional<const char*> OnClientReadable(ClientConn<TCP>* __restrict c);
    std::optional<const char*> OnClientWritable(ClientConn<TCP>* __restrict c);
    void CloseClient(ClientConn<TCP>* c);

    // outbound messaging
    std::optional<const char*> OnPeerWritable(PeerConn<T>& __restrict p);
    std::optional<const char*> OnPeerReadable(PeerConn<T>& __restrict p);
    std::optional<const char*> OnPeerAERPCTimeout(PeerConn<T>& __restrict p);
    std::optional<const char*> OnPeerRVRPCTimeout(PeerConn<T>& __restrict p);
    std::optional<const char*> OnPeerISRPCTimeout(PeerConn<T>& __restrict p);
    std::optional<std::string> StartConnect(PeerConn<T>& __restrict p);
    void DropPeer(PeerConn<T>& p);

    // wake / inbox
    std::optional<std::string> DrainInbox();
    std::optional<std::string> OnEventFd();
    void wake_eventfd_unconditional();
    void wake_node();

    bool post_node_inbox(NodeMessage&& msg) {
        #ifdef DEBUG
        std::cout << "Posting message to node inbox\n";
        #endif
        bool ok{false};
        for (int attempt = 0; attempt < MAX_ATTEMPTS; ++attempt) {
            if (node_inbox->Push(this_id,
                NodeMessage(std::forward<NodeMessage>(msg)))) [[likely]] {
                ok = true;
                break;
            }
        }
        wake_node();
        return ok;
    }
};

#include "./client.hpp"
#include "./peer.hpp"

template <SocketType T>
inline std::optional<std::string> EventLoop<T>::CreateEventLoop(EventLoop& loop, ELNodeInbox* node_inbox, NodeID node_id, int this_id, uint num_peers_init, std::atomic<bool>* node_wake_armed, FD node_event_fd) {
    loop.node_inbox = node_inbox;
	loop.node_id = node_id;
    loop.this_id = this_id;
    loop.peer_id_to_conn.resize(num_peers_init);
    loop.node_wake_armed = node_wake_armed;
    loop.node_event_fd = node_event_fd;
    loop.heartbeat_period_sec = HEARTBEAT_INTERVAL_NS / NS_PER_SEC;
    loop.heartbeat_period_nsec = HEARTBEAT_INTERVAL_NS % NS_PER_SEC;
    loop.rpc_timeout_sec = RPC_TIMEOUT_NS / NS_PER_SEC;
    loop.rpc_timeout_nsec = RPC_TIMEOUT_NS % NS_PER_SEC;

    uint8_t errs{0};
    uint8_t count{0};
    // Epoll fd
    loop.epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
    errs |= (loop.epoll_fd < 0) << count++;
    // if (loop->epoll_fd < 0) [[unlikely]] return ("epoll_create1 failed");

    // Listening socket
    std::optional<const char*> listen_err = loop.setup_listen_socket();
    errs |= int(bool(listen_err)) << count++;
    // if (listen_err) return ("listen socket could not be set up");
    std::optional<const char*> register_err = loop.register_fd(loop->listen_fd, EPOLLIN | EPOLLET, EpollContextKind::Listen);
    // if (register_err) return (
    //     std::format("error initializing event loop; listen fd registration failed:\n{}\n", register_err.value())
    // );
    errs |= int(bool(register_err)) << count++;
    loop.listen_epoll_events = EPOLLIN | EPOLLET;

    // Cross-thread event fd
    loop.event_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (loop.event_fd < 0) return ("eventfd failed");
    register_err = loop.register_fd(loop->event_fd, EPOLLIN | EPOLLET, EpollContextKind::Wake);
    if (register_err) return (
        std::format("error initializing event loop; event fd registration failed:\n{}\n", register_err.value())
    );

    return {};
}

template <SocketType T>
inline EventLoop<T>::~EventLoop() {
    if (listen_fd >= 0) ::close(listen_fd);
    if (epoll_fd >= 0) ::close(epoll_fd);
    if (event_fd >= 0) ::close(event_fd);
    for (PeerConn<T>& p : peer_id_to_conn) {
        if (p.fd >= 0) ::close(p.fd);
    }
};

template <SocketType T>
inline void EventLoop<T>::Stop() {
    stopped.store(true, std::memory_order_release);
    wake_eventfd_unconditional();
}

template <SocketType T>
inline void EventLoop<T>::wake_node() {
    #ifdef DEBUG
    std::cout << "waking node\n";
    #endif
    if (!node_wake_armed->load(std::memory_order_acquire) && !node_wake_armed->exchange(true, std::memory_order_acq_rel)) {
        uint64_t one = 1;
        ssize_t n = ::write(node_event_fd, &one, sizeof(one));
    }

}

template <SocketType T>
inline void EventLoop<T>::Wake() {
    #ifdef DEBUG
    std::cout << "waking event loop " << this_id << "\n";
    #endif
    if (!wake_armed.load(std::memory_order_acquire) && !wake_armed.exchange(true, std::memory_order_acq_rel)) {
        wake_eventfd_unconditional();
    }

}

template <SocketType T>
inline void EventLoop<T>::wake_eventfd_unconditional() {
    #ifdef DEBUG
    std::cout << "waking event loop " << this_id << "\n";
    #endif
    uint64_t one = 1;
    ssize_t  n   = ::write(event_fd, &one, sizeof(one));
}

template <SocketType T>
inline std::optional<const char*> EventLoop<T>::register_fd(FD fd, uint32_t events, EpollContextKind kind, TimerKind subtype, uint32_t idx) {
    epoll_event ev{};
    ev.events  = events;
    ev.data.u64 |= (static_cast<uint64_t>(kind) << 56)
        | (static_cast<uint64_t>(subtype) << 48)
        | idx;

    if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) [[unlikely]] {
        return ("epoll_ctl ADD failed");
    }
    return {};
}


template <SocketType T>
inline std::optional<const char*> EventLoop<T>::register_fd(FD fd, uint32_t events, EpollContextKind kind, uint32_t idx) {
    epoll_event ev{};
    ev.events  = events;
    ev.data.u64 |= (static_cast<uint64_t>(kind) << 56)
        | idx;

    if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) [[unlikely]] {
        return ("epoll_ctl ADD failed");
    }
    return {};
}


template <SocketType T>
inline std::optional<const char*> EventLoop<T>::register_fd(FD fd, uint32_t events, EpollContextKind kind) {
    epoll_event ev{};
    ev.events  = events;
    ev.data.u64 |= (static_cast<uint64_t>(kind) << 56)
        | fd;

    if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) [[unlikely]] {
        return ("epoll_ctl ADD failed");
    }
    return {};
}

template <SocketType T>
inline std::optional<const char*> EventLoop<T>::setup_listen_socket() {
    addrinfo hints{};
    hints.ai_family   = AF_INET;
    if constexpr (T == TCP) {
        hints.ai_socktype = SOCK_STREAM;
    }
    if constexpr (T == UDP) {
        hints.ai_socktype = SOCK_DGRAM;
    }
    hints.ai_flags    = AI_PASSIVE;

    uint8_t errs{0};
    uint8_t count{0};
    addrinfo* res = nullptr;
    const std::string port_str = std::to_string(SERVER_PORT);
	if constexpr (LOOPBACK) {
		#ifdef DEBUG
		std::cout << "binding listen socket to " << INIT_CLUSTER[node_id].c_str() << "\n";
		#endif
        errs |= (::getaddrinfo(INIT_CLUSTER[node_id].c_str(), port_str.c_str(), &hints, &res) != 0 || res == nullptr) << count++;
	}
	if constexpr (!LOOPBACK) {
		errs |= (::getaddrinfo(nullptr, port_str.c_str(), &hints, &res) != 0 || res == nullptr) << count++;
	}
    if (::getaddrinfo(nullptr, port_str.c_str(), &hints, &res) != 0 || res == nullptr) {
        return ("getaddrinfo failed");
    }

	listen_fd = ::socket(res->ai_family, res->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, res->ai_protocol);
    errs |= (listen_fd < 0) << count++;

    int yes = 1;
    // SO_REUSEPORT allows for kernel load balancing of incoming requests
	if constexpr (!LOOPBACK) {
		::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));
	}
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    if constexpr (SOCKET_TYPE == TCP) {
        ::setsockopt(listen_fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    }
	
    // TODO: tune the send/receive buffer size
    if constexpr (SOCKET_TYPE == UDP) {
        const auto send_size = RESP_SIZE + sizeof(RESP_SIZE) + sizeof(RpcKind);
        const auto rcv_size = REQ_SIZE + sizeof(REQ_SIZE) + sizeof(RpcKind);
        ::setsockopt(listen_fd, SOL_SOCKET, SO_SNDBUF, &send_size, sizeof(send_size));
        ::setsockopt(listen_fd, SOL_SOCKET, SO_RCVBUF, &rcv_size, sizeof(rcv_size));
    }

	if (LOOPBACK) {
		addrinfo* p = nullptr;
		for (p = res; p; p = p->ai_next) {
			if (::bind(listen_fd, p->ai_addr, p->ai_addrlen) == 0) break;
			#ifdef DEBUG
			char ipstr[46];
			sockaddr_in* sin = (struct sockaddr_in *)p->ai_addr;
			inet_ntop(AF_INET, &sin->sin_addr, ipstr, 46);
			std::cout << "bind address is " << ipstr << "\n"; 
            #endif
		}

		errs |= (!p) << count++;
	}

	if (!LOOPBACK) {
		addrinfo* p = nullptr;
		for (p = res; p; p = p->ai_next) {
			if (::bind(listen_fd, p->ai_addr, p->ai_addrlen) == 0) break;
		}	

		errs |= (!p) << count++;
	}

    if (errs != 0) [[unlikely]] {
        if (listen_fd > 0) ::close(listen_fd);
        return "failed to initialize + bind + listen listener socket fd\n";
    }
    ::freeaddrinfo(res);

    if constexpr (SOCKET_TYPE == TCP) {
        if (::listen(listen_fd, SERVER_BACKLOG) != 0) {
            ::close(listen_fd);
            return ("listen failed");
        }
    }

    return {};
}

/* Cross-thread messaging */
template <SocketType T>
inline std::optional<std::string> EventLoop<T>::DrainInbox() {
    // Disarm BEFORE draining the ring. Any producer that pushes after this
    // store but before we finish draining will see armed=false, rearm, and
    // re-wake -- so the next epoll_wait will see the eventfd already
    // counted up and we'll come right back. No lost items.
    #ifdef DEBUG
    std::cout << "draining inbox...\n";
    #endif
    wake_armed.store(false, std::memory_order_release);

    EventLoopMessage out;
    while (outbound_inbox.PopOne(&out)) {
        std::optional<std::string> err = std::visit([&out, this](auto&& payload) -> std::optional<std::string> {
            using U = std::decay_t<decltype(payload)>;

            if constexpr (std::is_same_v<U, AppendEntriesReqPayload>
                || std::is_same_v<U, RequestVoteReqPayload>
                || std::is_same_v<U, InstallSnapshotReqPayload>
                || std::is_same_v<U, ForwardLeaderMsg>) {
                #ifdef DEBUG
                std::cout << "found request in event loop outbound inbox\n";
                #endif
                std::optional<std::string> post_err = post_inflight(payload);
                if (post_err) [[unlikely]] {
                    return (std::format(
                        "Error while draining event loop inbox - failed to post RPC to inflight queue for peer {}:\n{}",
                        payload.dest_id, post_err.value()
                    ));
                }
            }

            else if constexpr (std::is_same_v<U, AppendEntriesRespPayload>
                || std::is_same_v<U, RequestVoteRespPayload>
                || std::is_same_v<U, InstallSnapshotRespPayload>) {
                #ifdef DEBUG
                std::cout << "found reply in event loop outbound inbox\n";
                #endif
                std::optional<std::string> post_err = post_reply(payload);
                if (post_err) [[unlikely]] {
                    return (std::format(
                        "Error while draining event loop inbox - failed to post reply to inflight queue for peer {}:\n{}",
                        payload.server_id, post_err.value()
                    ));
                }
            }

            else if constexpr (std::is_same_v<U, AddPeerMsg>) {
                #ifdef DEBUG
                std::cout << "found add peer msg\n";
                #endif

                std::optional<std::string> add_peer_err = AddPeer(payload.dest_id, payload.ip_addr);
                if (add_peer_err) [[unlikely]] {
                    return (std::format(
                        "Failed to add peer - AddPeer failed for ip address + port {}\n{}\n",
                        payload.ip_addr, add_peer_err.value()
                    ));
                }

            }
            // else if constexpr (std::is_same_v<U, RemovePeerMsg>) {

            // }

            else static_assert(false, "non-exhaustive visitor!");
            return {};
        }, out);
        if (err) [[unlikely]] return err;
    }
    return {};
}

// drains this event loop's MPSC inbox
// for each message in the inbox, enqueue onto the corresponding peer's RPC outbox
template <SocketType T>
inline std::optional<std::string> EventLoop<T>::OnEventFd() {
    uint64_t counter;
    for (;;) {
        ssize_t n = ::read(event_fd, &counter, sizeof(counter));
        if (n == sizeof(counter)) break;
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        break;
    }
    std::optional<std::string> drain_err = DrainInbox();
    if (drain_err) [[unlikely]] {
        return (std::format(
            "Error while draining inbox:\n{}\n",
            drain_err.value()
        ));
    }
    return {};
}
