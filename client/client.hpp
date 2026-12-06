#include <optional>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include "../debug.hpp"
#include "../rpc/protocol/payloads.hpp"
#include "../core/node.hpp"

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
struct RaftClient {
    RaftClient() = default;
    ~RaftClient();
    RaftClient<A,C,R>& operator=(const RaftClient<A,C,R>&) = delete;
    RaftClient(const RaftClient<A,C,R>&) = delete;
    RaftClient<A,C,R>& operator=(RaftClient<A,C,R>&&) = delete;
    RaftClient(RaftClient<A,C,R>&&) = delete;

    static std::optional<std::string> CreateRaftClient(RaftClient<A,C,R>& client, A&& apply_func, C&& on_commit_callback, R&& on_read_state_callback, NodeID node_id);
    void AppendCommands(const std::vector<const std::byte*>& commands);
    void AppendCommands(const std::byte (&commands)[MAX_ENTRIES][CMD_SIZE], size_t num_entries);
    void ReadState(FILE*);
    void Start();
    void Stop();

    Node<A,C,R> node_;
    ELNodeInbox eli_{};
    ClientNodeInbox ci_{};
    std::thread node_thread_;

};

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline RaftClient<A,C,R>::~RaftClient() {
    if (node_.running_.load(std::memory_order_acquire)) {
        Stop();
    }
    if (node_thread_.joinable()) {
        node_thread_.join();
    }
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline void RaftClient<A,C,R>::AppendCommands(const std::vector<const std::byte*>& commands) {
	log("client request to append commands\n");
    size_t sent{0};
    while (sent < commands.size()) {
        size_t to_send = std::min(MAX_ENTRIES, commands.size() - sent);
        AppendClientReq req{.num_commands = to_send};
        for (int i = 0; i < to_send; ++i) {
            std::memcpy(req.commands[i], commands[sent + i], CMD_SIZE);
        }

        bool done = false;
        while (!done) {
            done = ci_.PushOne(std::move(req));
        }
        sent += to_send;
    }
    node_.Wake();
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline void RaftClient<A,C,R>::AppendCommands(const std::byte (&commands)[MAX_ENTRIES][CMD_SIZE], size_t num_commands) {
    dassert(num_commands <= MAX_ENTRIES, "num_commands exceeds MAX_ENTRIES");
    dassert(num_commands > 0, "num_commands is non-positive");

    AppendClientReq req{.num_commands = std::min(MAX_ENTRIES, num_commands)};
    std::memcpy(req.commands, commands, req.num_commands * CMD_SIZE);

    bool done = false;
    while (!done) {
        done = ci_.PushOne(std::move(req));
    }
    node_.Wake();
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline void RaftClient<A,C,R>::ReadState(FILE* out) {
	log("Client request to read state\n");
    bool done = false;
    while (!done) {
        done = ci_.PushOne(ReadStateClientReq{out});
    }
    node_.Wake();
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline void RaftClient<A,C,R>::Start() {
    node_thread_ = std::thread([&node_r = node_]() {
		std::optional<std::string> err = node_r.MainLoop();
        if (err) {
			log(std::format("Raft node crashed: {}\n", err.value()));
        }
        return err;
    });
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline void RaftClient<A,C,R>::Stop() {
    bool done = false;
    while (!done) {
        done = ci_.PushOne(StopNodeMsg{});
    }
    node_.Wake();
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline std::optional<std::string>
RaftClient<A,C,R>::CreateRaftClient(RaftClient<A,C,R>& client, A&& apply_func, C&& on_commit_callback, R&& on_read_state_callback, NodeID node_id) {
    std::optional<std::string> node_err = Node<A,C,R>::CreateNode(client.node_, &client.eli_, &client.ci_,
                                                        std::forward<decltype(apply_func)>(apply_func),
                                                        std::forward<decltype(on_commit_callback)>(on_commit_callback),
														std::forward<decltype(on_read_state_callback)>(on_read_state_callback),
														node_id);

    if (node_err) {
        return node_err.value();
    }

    return {};
}
