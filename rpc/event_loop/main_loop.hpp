#pragma once
#include "./event_loop.hpp"

template <SocketType T>
inline std::optional<std::string> EventLoop<T>::Run() {
    log(std::format("starting event loop with id {}\n", this_id));
    epoll_event evs[EPOLL_BATCH];
    while (!stopped.load(std::memory_order_acquire)) {
        log("---\nwaiting for events...\n");
        int n = ::epoll_wait(epoll_fd, evs, EPOLL_BATCH, -1);

        if (n < 0) [[unlikely]] {
            if (errno == EINTR) continue;
            return ("epoll_wait failed");
        }

        // loop over all ready FDs
        log(std::format("Networking thread - found {} ready fds\n", n));

        for (int i = 0; i < n; ++i) {
            const uint64_t ctx = evs[i].data.u64;
            const EpollContextKind kind = static_cast<EpollContextKind>(ctx >> 56);

            const uint32_t e = evs[i].events;
            log(std::format("{}th fd:\n", i));

            switch (kind) {
                case EpollContextKind::Listen: {
                    if constexpr (T == TCP) {
                        log("accepting new client connection\n");
                        std::optional<const char*> accept_err = Accept();
                        if (accept_err) [[unlikely]] {
                            return std::format(
                                "failed to accept new client connection; skipping:\n{}\n",
                                accept_err.value());
                        }
                        break;
                    }
                    if constexpr (T == UDP) {
                        if (e & EPOLLIN) {
                            std::byte bufs[UDP_RECV_BATCH][REQ_SIZE + sizeof(REQ_SIZE) + sizeof(RpcKind)];
                            struct sockaddr_in addrs[UDP_RECV_BATCH];
                            struct iovec iovecs[UDP_RECV_BATCH];
                            struct mmsghdr msgs[UDP_RECV_BATCH]{};

                            for (int k = 0; k < UDP_RECV_BATCH; ++k) {
                                iovecs[k].iov_base = bufs[k];
                                iovecs[k].iov_len  = sizeof(bufs[k]);
                                msgs[k].msg_hdr.msg_name    = &addrs[k];
                                msgs[k].msg_hdr.msg_namelen = sizeof(addrs[k]);
                                msgs[k].msg_hdr.msg_iov     = &iovecs[k];
                                msgs[k].msg_hdr.msg_iovlen  = 1;
                            }

                            for (;;) {
                                for (unsigned int k = 0; k < UDP_RECV_BATCH; ++k) {
                                    msgs[k].msg_hdr.msg_namelen = sizeof(addrs[k]);
                                }

                                int nmsgs = ::recvmmsg(listen_fd, msgs, UDP_RECV_BATCH, 0, nullptr);

                                if (nmsgs < 0) {
                                    if (errno == EINTR) continue;
                                    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                                    break; // TODO: handle this
                                }

                                for (int k = 0; k < nmsgs; ++k) {
                                    log("found client message (UDP)\n");
                                    if (msgs[k].msg_hdr.msg_flags & MSG_TRUNC) {
                                        continue; // TODO: handle truncation
                                    }
                                    if (msgs[k].msg_len < sizeof(uint32_t)) {
                                        continue; // datagram too small to parse TODO: handle this
                                    }
                                    std::byte* buf = bufs[k];
                                    struct sockaddr_in& raw_addr = addrs[k];

                                    uint64_t key = encode(raw_addr.sin_addr.s_addr, raw_addr.sin_port);

                                    if (!client_data.client_ip_to_conn.contains(key)) {
                                        ClientConn<UDP>* c = client_slab.Acquire();
                                        if (!c) continue;
                                        c->client_ip_addr = key;
                                        client_data.client_ip_to_conn[key] = c;
                                    }

                                    uint32_t net_len;
                                    std::memcpy(&net_len, buf, sizeof(net_len));
                                    uint32_t msg_len = ntohl(net_len);
                                    if (msg_len > sizeof(bufs[k]) - sizeof(uint32_t)) {
                                       continue;
                                    }

                                    auto request_raw = parse_datagram(buf, msgs[k].msg_len, key);
                                    if (std::holds_alternative<const char*>(request_raw)) {
                                        continue;
                                    }

                                    post_node_inbox(std::move(std::get<NodeMessage>(request_raw)));
                                }
                            }

                        }

                        // ready to send reply to client
                        if (e & EPOLLOUT) {
                            bool drained = true;
                            for (auto& [client_ip_addr, c] : client_data.client_ip_to_conn) {
                                if (c->wbuf_size == 0) continue;

                                auto [client_ip, client_port] = decode(c->client_ip_addr);
                                struct sockaddr_in raw_addr;
                                raw_addr.sin_family = AF_INET;
                                raw_addr.sin_addr.s_addr = client_ip;
                                raw_addr.sin_port = client_port;

                                while (c->wbuf_size > 0) {
                                    uint32_t msg_len;
                                    std::memcpy(&msg_len, c->wbuf, sizeof(uint32_t));
                                    msg_len = ntohl(msg_len);

                                    ssize_t sent = ::sendto(listen_fd,
                                        c->wbuf, sizeof(msg_len) + msg_len,
                                        0,
                                        (struct sockaddr*)&raw_addr, sizeof(raw_addr));
                                    if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                                        drained = false; // keep the datagram queued and EPOLLOUT armed
                                        break;
                                    }
                                    c->wbuf_size -= (sizeof(msg_len) + msg_len); // sent, or dropped on error (UDP is best-effort)
                                    if (c->wbuf_size > 0) {
                                        std::memmove(c->wbuf, c->wbuf + (sizeof(msg_len) + msg_len), c->wbuf_size);
                                    }
                                }
                            }
                            if (drained) {
                                // all replies flushed; disarm EPOLLOUT so the next
                                // post_reply re-arm generates a fresh edge
                                std::optional<const char*> modify_err =
                                    modify_listener_interest(listen_epoll_events & ~EPOLLOUT);
                                if (modify_err) [[unlikely]] {
                                    log(std::format("{}\n", modify_err.value()));
                                }
                            }
                        }
                        break;
                    }
                }

                case EpollContextKind::Wake: {
                    log("event fd awakened\n");
                    std::optional<std::string> on_event_fd_err = OnEventFd();
                    if (on_event_fd_err) [[unlikely]] {
                        return (std::format(
                            "Failed to process new event:\n{}\n",
                            on_event_fd_err.value()
                        ));
                    }
                    break;
                }

                case EpollContextKind::Peer: {
                    PeerConn<T>& p = peer_id_to_conn[ctx & 0xFFFFFFFF];
                    if (e & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) [[unlikely]] {
                        log(std::format("event loop received epoll error "));
                        if (e & EPOLLERR) {
                            log("EPOLLERR");
                        }
                        else if (e & EPOLLHUP) {
                            log("EPOLLHUP");
                        }
                        else if (e & EPOLLRDHUP) {
                            log("EPOLLRDHUP");
                        }
                        log(std::format(" for peer {}; disconnecting peer\n", p.peer_id));
                        DropPeer(p);
                        break;
                    }
                    if (e & EPOLLIN) {
                        log(std::format("obtained reply from peer {}\n", p.peer_id));
                        std::optional<const char*> readable_err = OnPeerReadable(p);
                        if (readable_err) [[unlikely]] {
                            log(std::format("failed to read incoming peer reply:\n{}\n", readable_err.value()));
                            break;
                        }
                    }
                    if (e & EPOLLOUT) {
                        log(std::format("ready to send RPC to peer {}\n", p.peer_id));
                        std::optional<const char*> writable_err = OnPeerWritable(p);
                        if (writable_err) [[unlikely]] {
                            log(std::format("failed to write RPC to peer socket:\n{}\n", writable_err.value()));
                            break;
                        }
                    }
                    break;
                }

                case EpollContextKind::Client: {
                    if constexpr (T == TCP) {
                        const uint32_t client_fd = ctx & 0xFFFFFFFF;
                        if (!client_data.client_fd_to_ip.contains(client_fd)) break;
                        if (!client_data.client_ip_to_conn.contains(client_data.client_fd_to_ip[client_fd])) break;
                        ClientConn<TCP>* c = client_data.client_ip_to_conn[client_data.client_fd_to_ip[client_fd]];
                        if (e & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) [[unlikely]] {
                            log(std::format("epoll error found for client {}:", c->client_ip_addr));
                            if (e & EPOLLERR) {
                                log("EPOLLERR\n");
                            }
                            else if (e & EPOLLHUP) {
                                log("EPOLLHUP\n");
                            }
                            else if (e & EPOLLRDHUP) {
                                log("EPOLLRDHUP\n");
                            }
                            CloseClient(c);
                            break;
                        }
                        if (e & EPOLLIN) {
                            log(std::format("new client message from client with ip {}\n", c->client_ip_addr));
                            std::optional<const char*> readable_err = OnClientReadable(c);
                            if (readable_err) [[unlikely]] {
                                log(std::format("failed to read incoming client message from client with ip {}:\n{}\n", c->client_ip_addr, readable_err.value()));
                                break;
                            }
                        }
                        if (e & EPOLLOUT) {
                            log(std::format("ready to send reply to client with ip {}\n", c->client_ip_addr));
                            std::optional<const char*> writable_err = OnClientWritable(c);
                            if (writable_err) [[unlikely]] {
                                log(std::format("failed to write to client socket:\n{}\n", writable_err.value()));
                                break;
                            }
                        }
                    }
                    break;
                }

                case EpollContextKind::PeerTimer: {
                    PeerConn<T>& p = peer_id_to_conn[ctx & 0xFFFFFFFF];
                    const TimerKind subtype = static_cast<TimerKind>((ctx >> 48) & 0xFF);

                    if (e & EPOLLIN) {
						std::string_view kind_name[] = {"AE", "RV", "IS"};
                        log(std::format("{} timer fired for peer {}\n", kind_name[static_cast<uint8_t>(subtype)], p.peer_id));
                        std::optional<const char*> timer_err;
                        switch (subtype) {
                            case TimerKind::AE: timer_err = OnPeerAERPCTimeout(p);     break;
                            case TimerKind::RV: timer_err = OnPeerRVRPCTimeout(p);     break;
                            case TimerKind::IS: timer_err = OnPeerISRPCTimeout(p);     break;
                        }
                        if (timer_err) [[unlikely]] {
                            log(std::format("failed to handle {} timer for peer {}:\n{}\n", kind_name[static_cast<uint8_t>(subtype)], p.peer_id, timer_err.value()));
                            break;
                        }
                    }
                    break;
                }

                default:
                    break;
            }
        }
    }
    return {};
}
