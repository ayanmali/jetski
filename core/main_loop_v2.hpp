#pragma once
#include "./node.hpp"
#include "../debug.hpp"
#include <format>
#include <sys/epoll.h>
#include <sys/timerfd.h>

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline std::optional<std::string> Node<A,C,R>::OnWake(bool& __restrict leader_contact) {
    wake_armed_.store(false, std::memory_order_release);
    // drain the inbox, handle messages accordingly
    auto el_handler = [&leader_contact, this](NodeMessage&& message) -> std::optional<std::string> {
        log("draining event loop messages...\n");
        std::optional<std::string> err = std::visit([this, &message, &leader_contact](auto&& payload) -> std::optional<std::string> {
            using T = std::decay_t<decltype(payload)>;

            /* Handlers */

            if constexpr (std::is_same_v<T, AppendEntriesReqPayload>) {
                log(std::format("found AE RPC from node {}\n", payload.leader_id));
                log(std::format("state_ = {}\n", static_cast<int>(state_)));
                log(std::format("payload term = {}\n", payload.term));
                log(std::format("current term = {}\n", current_term_));
                log(std::format("entries_len = {}\n", payload.entries_len));
                log(std::format("prev log index = {}\n", payload.prev_log_idx));
                log(std::format("prev log term = {}\n", payload.prev_log_term));
                log(std::format("commit index = {}\n", payload.leader_commit));
                log(std::format("log size = {}\n", log_.size()));

                log("next indexes: ");
                for (auto n : next_indexes_) {
                    log(std::format("{}, ", n));
                }
                log("\n");

                log("match indexes: ");
                for (auto n : match_indexes_) {
                    log(std::format("{}, ", n));
                }
                log("\n");

                IPAddr ip_addr = (payload.client_ip_addr >> 16) & 0xFFFFFFFF;
                auto& el = loops_[get_loop_idx(payload.leader_id)];
                add_peer_if_not_exists(payload.leader_id, ip_addr, el);

                // reply false if:
                // term < current_term
                // log doesn't contain an entry at prev_log_index whose term matches prev_log_term.
                // prev_log_idx == base_logical_idx_ - 1 references the last entry covered by the
                // snapshot, which is validated against base_term_ instead
                if (current_term_ > payload.term) {
                    log("rejecting AE RPC: current term > payload term\n");
                    send(AppendEntriesRespPayload{
                        .entries_len = 0,
                        .client_ip_addr = payload.client_ip_addr,
                        .server_id = my_id_,
                        .prev_log_idx = payload.prev_log_idx,
                        .term = current_term_,
                        .success = 0}, el);
                    return {};
                }

                if (payload.prev_log_idx < base_logical_idx_ - 1) {
                    log("rejecting AE RPC: payload prev log idx < base logical idx - 1\n");
                    send(AppendEntriesRespPayload{
                        .entries_len = 0,
                        .client_ip_addr = payload.client_ip_addr,
                        .server_id = my_id_,
                        .prev_log_idx = payload.prev_log_idx,
                        .term = current_term_,
                        .success = 0}, el);
                    return {};
                }

                if (payload.prev_log_idx == base_logical_idx_ - 1) {
                    if (payload.prev_log_term != base_term_) {
                        log("rejecting AE RPC: payload prev log idx == base logical idx - 1 and payload prev log term != base term\n");
                        send(AppendEntriesRespPayload{
                            .entries_len = 0,
                            .client_ip_addr = payload.client_ip_addr,
                            .server_id = my_id_,
                            .prev_log_idx = payload.prev_log_idx,
                            .term = current_term_,
                            .success = 0}, el);
                        return {};
                    }
                }
                else {
                    const size_t log_offset = payload.prev_log_idx - base_logical_idx_;
                    log(std::format("log offset = {}\n", log_offset));
                    if (log_offset >= log_.size() || log_[log_offset].term != payload.prev_log_term) {
                        log("rejecting AE RPC: log offset >= log_size or log[log_offset].term != payload.prev_log_term\n");
                        send(AppendEntriesRespPayload{
                            .entries_len = 0,
                            .client_ip_addr = payload.client_ip_addr,
                            .server_id = my_id_,
                            .prev_log_idx = payload.prev_log_idx,
                            .term = current_term_,
                            .success = 0}, el);
                        return {};
                    }
                }

                OnFlush();

                if (payload.leader_commit > commit_index_) {
                    commit_index_ = std::min(payload.leader_commit, static_cast<uint32_t>(payload.prev_log_idx + payload.entries_len));
                }

                if (payload.entries_len == 0) {
                    if (current_term_ != payload.term) advance_to_term(payload.term);
                    leader_id_ = payload.leader_id;
                    leader_contact = true;

                    log("accepting AE RPC\n");
                    send(AppendEntriesRespPayload{
                        .entries_len = payload.entries_len,
                        .client_ip_addr = payload.client_ip_addr,
                        .server_id = my_id_,
                        .prev_log_idx = payload.prev_log_idx,
                        .term = current_term_,
                        .success = 1}, el);
                    return {};
                }

                const size_t after_prev_offset = payload.prev_log_idx >= base_logical_idx_
                    ? payload.prev_log_idx - base_logical_idx_ + 1
                    : 0;

                log(std::format("after_prev_offset = {}\n", after_prev_offset));
                // if an existing entry conflicts w/ a new one (same index but
                // different terms), delete the existing entry and all that
                // follow it. The scan is bounded by BOTH the number of local
                // log entries after prev_log_idx and the number of incoming
                // entries, so neither log_ nor payload.entries is indexed OOB.
                const size_t existing_after_prev = log_.size() - after_prev_offset;
                const size_t scan_limit = std::min(existing_after_prev, payload.entries_len);
                size_t i = 0;
                bool log_truncated = false;
                for (; i < scan_limit; ++i) {
                    const size_t log_idx = after_prev_offset + i;
                    if (log_[log_idx].term != payload.entries[i].term) {
                        // conflict: truncate the local log from this index on.
                        log_.erase(log_.begin() + log_idx, log_.end());
                        log_truncated = true;
                        break;
                    }
                }

                // append any entries not already in the log
                size_t start = log_.size();
                log_.resize(log_.size() + payload.entries_len - i);
                log(std::format("start = {}\n", start));
                log(std::format("i = {}\n", i));
                log(std::format("new log size = {}\n", log_.size()));
                std::memcpy(log_.data() + start, payload.entries + i, (payload.entries_len - i) * sizeof(LogEntry));

                if (log_truncated) {
                    ::freopen(LOG_FILE_PATH, "w+", log_fp_);
                    ::fwrite(&current_term_, sizeof(current_term_), 1, log_fp_);
                    ::fwrite(&voted_for_, sizeof(voted_for_), 1, log_fp_);
                    ::fwrite(log_.data(), sizeof(LogEntry), log_.size(), log_fp_);
                }
                else {
                    ::fseek(log_fp_, 0, SEEK_END);
                    ::fwrite(log_.data() + start, sizeof(LogEntry), payload.entries_len - i, log_fp_);
                }

                if (current_term_ != payload.term) advance_to_term(payload.term);
                leader_id_ = payload.leader_id;
                leader_contact = true;

                log("accepting AE RPC\n");
                send(AppendEntriesRespPayload{
                    .entries_len = payload.entries_len,
                    .client_ip_addr = payload.client_ip_addr,
                    .server_id = my_id_,
                    .prev_log_idx = payload.prev_log_idx,
                    .term = current_term_,
                    .success = 1}, el);
            }

            else if constexpr (std::is_same_v<T, RequestVoteReqPayload>) {
                log(std::format("found RV RPC from node {}\n", payload.candidate_id));

                print_cluster();

                log(std::format("Current state = {}\n", static_cast<int>(state_)));

                log(std::format("Payload term = {}, this node's term = {}\n", payload.term, current_term_));
                log(std::format("Payload last log term = {}\n", payload.last_log_term));
                log(std::format("Payload last log idx = {}\n", payload.last_log_idx));
                log(std::format("This node's voted_for = {}\n", voted_for_));
                log(std::format("This node's voters = "));
                for (auto v : voters_) {
                    log(std::format("{}, ", v));
                }
                log("\n");
                IPAddr ip_addr = (payload.client_ip_addr >> 16) & 0xFFFFFFFF;
                auto& el = loops_[get_loop_idx(payload.candidate_id)];
                add_peer_if_not_exists(payload.candidate_id, ip_addr, el);

                if (payload.term > current_term_) {
                    advance_to_term(payload.term);
                    leader_id_ = -1;
                    // leader_id_ = payload.candidate_id;
                    // leader_contact = true;
                }

                if (payload.term < current_term_) {
                    log(std::format("rejecting RV from node {}\n", payload.candidate_id));
                    send(RequestVoteRespPayload{
                        .client_ip_addr = payload.client_ip_addr,
                        .server_id = my_id_,
                        .term = current_term_,
                        .vote_granted = 0}, el);
                    return {};
                }

                OnFlush();

                const uint32_t last_log_idx = static_cast<uint32_t>(log_.size() - 1) + base_logical_idx_; // logical index
                const uint32_t last_log_term = log_.empty() ? base_term_ : log_.back().term;
                log(std::format("last_log_idx = {}\n", last_log_idx));
                log(std::format("last_log_term = {}\n", last_log_term));
                if ((voted_for_ == -1 || voted_for_ == payload.candidate_id)
                &&  (payload.last_log_term > last_log_term
                || (payload.last_log_term == last_log_term
                    && payload.last_log_idx >= last_log_idx)))
                {
                    voted_for_ = payload.candidate_id;
                    write_voted_for();
                    send(RequestVoteRespPayload{
                        .client_ip_addr = payload.client_ip_addr,
                        .server_id = my_id_,
                        .term = current_term_,
                        .vote_granted = 1}, el);
                    log(std::format("voting for node {}\n", payload.candidate_id));
                    demote();
                    leader_contact = true; // to reset the election timer
                    return {};
                }

                log(std::format("(default) rejecting RV from node {}\n", payload.candidate_id));
                send(RequestVoteRespPayload{
                    .client_ip_addr = payload.client_ip_addr,
                    .server_id = my_id_,
                    .term = current_term_,
                    .vote_granted = 0}, el);
                return {};

            }

            else if constexpr (std::is_same_v<T, InstallSnapshotReqPayload>) {
                log(std::format("found IS RPC from node {}\n", payload.leader_id));
                log(std::format("last applied idx = {}\n", last_applied_idx_));
                log(std::format("current term = {}\n", current_term_));
                log(std::format("payload.term = {}\n", payload.term));
                log(std::format("payload.last_included_idx = {}\n", payload.last_included_idx));
                log(std::format("payload.last_included_term = {}\n", payload.last_included_term));
                log(std::format("payload.offset = {}\n", payload.offset));
                log(std::format("payload.leader_id = {}\n", payload.leader_id));
                log(std::format("payload.done = {}\n", static_cast<int>(payload.done)));
                log(std::format("payload.data_len = {}\n", payload.data_len));
                log("payload partial state bytes:\n");
                for (std::byte b : payload.partial_state) {
                    log(std::format("{}, ", static_cast<int>(b)));
                }
                log("\n");
                print_cluster();
                IPAddr ip_addr = (payload.client_ip_addr >> 16) & 0xFFFFFFFF;
                auto& el = loops_[get_loop_idx(payload.leader_id)];
                add_peer_if_not_exists(payload.leader_id, ip_addr, el);

                if (payload.term > current_term_) {
                    advance_to_term(payload.term);
                    leader_id_ = payload.leader_id;
                    leader_contact = true;
                }

                if (payload.term < current_term_ || payload.last_included_idx < last_applied_idx_) {
                    if (payload.term < current_term_) {
                        log(std::format("payload.term = {}, current term = {}; rejecting IS RPC from node {}\n", payload.term, current_term_, payload.leader_id));
                    }
                    else {
                        log(std::format("payload last included index = {}, this last included index = {}; rejecting IS RPC from node {}\n", payload.last_included_idx, last_applied_idx_, payload.leader_id));
                    }
                    return {};
                }

                log("accepting snapshot chunk\n");
                send(InstallSnapshotRespPayload{
                    .client_ip_addr = payload.client_ip_addr,
                    .server_id = my_id_,
                    .term = current_term_}, el);

                if (payload.offset == 0) {
                    if (snapshot_tmp_fp_ != nullptr) {
                        ::fclose(snapshot_tmp_fp_);
                    }
                    snapshot_tmp_fp_ = ::fopen(SNAPSHOT_TMP_FILE_PATH, "w+");
                    if (snapshot_tmp_fp_ == NULL) return (
                        "error in InstallSnapshotRPC handler; failed to open snapshot tmp file\n"
                    );
                }

                // write data into snapshot file at given offset
                ::fwrite(payload.partial_state, payload.data_len, 1, snapshot_tmp_fp_);

                if (payload.done == 0) return {};
                // leader sent the last chunk

                // commit the temp file to disk
                ::fflush(snapshot_tmp_fp_);
                ::fsync(fileno(snapshot_tmp_fp_));
                ::fclose(snapshot_tmp_fp_);
                snapshot_tmp_fp_ = nullptr;
                ::rename(SNAPSHOT_TMP_FILE_PATH, SNAPSHOT_FILE_PATH);

                snapshot_fp_ = ::fopen(SNAPSHOT_FILE_PATH, "r+");

                // note: last included idx/term is included in the snapshot file bytes as well as the payload itself
                if (payload.last_included_idx > last_applied_idx_) {
                    const size_t offset = payload.last_included_idx - base_logical_idx_;
                    if (offset < log_.size() && log_[offset].term == payload.last_included_term) {
                        // Matching entry found; discard entries up to and including last_included_idx
                        log_.erase(log_.begin(), log_.begin() + offset + 1);
                    } else {
                        // Conflict or snapshot extends beyond log; discard all entries
                        log_.clear();
                    }

                    log("overwriting log file w/ current term, voted for, and log entries\n");
                    ::freopen(LOG_FILE_PATH, "w+", log_fp_);
                    ::fwrite(&current_term_, sizeof(current_term_), 1, log_fp_);
                    ::fwrite(&voted_for_, sizeof(voted_for_), 1, log_fp_);
                    ::fwrite(log_.data(), sizeof(LogEntry), log_.size(), log_fp_);
                }

                commit_index_ = payload.last_included_idx;
                last_applied_idx_ = payload.last_included_idx;
                last_applied_term_ = payload.last_included_term;
                base_logical_idx_ = payload.last_included_idx + 1;
                base_term_ = payload.last_included_term;

                size_t cluster_size;
                ::fseek(snapshot_fp_, snapshot_config_and_data_offset_bytes(), SEEK_SET);
                ::fread(&cluster_size, sizeof(cluster_size), 1, snapshot_fp_);
                node_ids_.reset_cluster(snapshot_fp_, cluster_size);
                node_ids_.set_unavailable_node(my_id_);
                ::rewind(snapshot_fp_);

                log("new cluster configuration after snapshot first chunk:\n");
                print_cluster();
                return {};
            }

            else if constexpr (std::is_same_v<T, AppendEntriesRespPayload>) {
                log(std::format("found AE reply from node {}\n", payload.server_id));
                log(std::format("server term = {}\n", payload.term));
                log(std::format("current term = {}\n", current_term_));
                log(std::format("success = {}\n", static_cast<int>(payload.success)));

                log("next indexes: ");
                for (auto n : next_indexes_) {
                    log(std::format("{}, ", n));
                }
                log("\n");

                log("match indexes: ");
                for (auto n : match_indexes_) {
                    log(std::format("{}, ", n));
                }
                log("\n");

                if (payload.server_id < 0 || payload.server_id >= node_ids_.bits()) [[unlikely]] {
                    return {};
                }

                if (payload.term > current_term_) [[unlikely]] { // this shouldn't happen
                    advance_to_term(payload.term);
                    // leader_id_ = payload.server_id;
                    // leader_contact = true;
                    // return {};
                }

                if (payload.success == 1) {
                    next_indexes_[payload.server_id] = payload.prev_log_idx + 1 + payload.entries_len;
                    match_indexes_[payload.server_id] = payload.prev_log_idx + payload.entries_len;

                    commit_entries_if_available();
                    return {};
                }

                const uint32_t last_log_idx = static_cast<uint32_t>(log_.size() - 1) + base_logical_idx_;
                if (payload.prev_log_idx < 1 || payload.prev_log_idx > last_log_idx) {
                    return (std::format(
                        "Failed to retry AE RPC: next_index {} for server id {} already at the snapshot boundary",
                        payload.prev_log_idx, payload.server_id
                    ));
                }
                next_indexes_[payload.server_id] = payload.prev_log_idx;

                auto& el = loops_[get_loop_idx(payload.server_id)];

                if (payload.prev_log_idx < base_logical_idx_) {
                    installing_snapshot_.set(payload.server_id);
                    std::optional<std::string> send_is_err = send_install_snapshot(el, payload.server_id);
                    if (send_is_err) [[unlikely]] {
                        return (std::format(
                            "error retrying IS RPC:\n{}\n",
                            send_is_err.value()
                        ));
                    }
                    return {};
                }
                return send_append_entries(next_indexes_[payload.server_id], el, payload.server_id);

            }

            else if constexpr (std::is_same_v<T, RequestVoteRespPayload>) {
                log(std::format("found RV reply from node {}\n", payload.server_id));
                print_cluster();

                log(std::format("Current state = {}\n", static_cast<int>(state_)));

                log(std::format("Payload term = {}, this node's term = {}\n", payload.term, current_term_));
                log(std::format("vote granted = {}\n", static_cast<int>(payload.vote_granted)));
                log(std::format("This node's voted_for = {}\n", voted_for_));
                log("This node's voters = ");
                for (auto v : voters_) {
                    log(std::format("{}, ", v));
                }
                log("\n");

                if (payload.term > current_term_) {
                    advance_to_term(payload.term);
                    leader_contact = true;
                }

                if (payload.vote_granted == 0
                    || state_ != NodeState::Candidate
                    || payload.term < current_term_
                    || !voters_.insert(payload.server_id).second
                ) {
                    log(std::format("this node is no longer a candidate, or node {} has already voted for this node, or payload term is less than this node's current term; skipping\n", payload.server_id));
                    return {};
                }

                // become leader if quorum of votes achieved
                if (voters_.size() > node_ids_.num_in_cluster / 2) {
                    become_leader();
                }
                return {};
            }

            else if constexpr (std::is_same_v<T, InstallSnapshotRespPayload>) {
                log(std::format("found IS reply from node {}\n", payload.server_id));
                log(std::format("payload.term = {}\n", payload.term));
                if (payload.server_id < 0 || payload.server_id >= node_ids_.bits()) [[unlikely]] {
                    return {};
                }

                if (payload.term > current_term_) {
                    advance_to_term(payload.term);
                }

                struct stat snapshot_stat;
                if (stat(SNAPSHOT_FILE_PATH, &snapshot_stat) != 0) {
                    return "failed to send snapshot chunk; couldn't get snapshot file size\n";
                }
                if (snapshot_stat.st_size < static_cast<off_t>(snapshot_header_bytes())) {
                    return "failed to send snapshot chunk; snapshot file smaller than its header\n";
                }

                if (++chunks_sent_[payload.server_id] * SNAPSHOT_CHUNK_SIZE <= snapshot_stat.st_size) {
                    auto& el = loops_[get_loop_idx(payload.server_id)];
                    send_install_snapshot(el, payload.server_id);
                    return {};
                }

                // done sending
                chunks_sent_[payload.server_id] = 0;
                next_indexes_[payload.server_id] = base_logical_idx_;
                match_indexes_[payload.server_id] = base_logical_idx_ - 1;
                installing_snapshot_.unset(payload.server_id);
            }

            else if constexpr (std::is_same_v<T, DropPeerMsg>) {
                log(std::format("Received drop peer message - dropping peer {}\n", payload.source_id));
                if (payload.source_id < node_ids_.bits()) {
                    node_ids_.set_unavailable_node(payload.source_id);
                }
                next_indexes_[payload.source_id] = -1;
                //match_indexes_[payload.source_id] = -1;
                chunks_sent_[payload.source_id] = -1;

                voters_.erase(payload.source_id);
                if (voted_for_ == payload.source_id) {
                    voted_for_ = -1;
                    write_voted_for();
                }

                if (leader_id_ == payload.source_id) {
                    leader_id_ = -1;
                }
            }

            else if constexpr (std::is_same_v<T, ForwardLeaderMsg>) {
                log("found ForwardLeader message\n");
                for (int i = 0; i < payload.entries_len; ++i) {
                    for (int j = 0; j < CMD_SIZE; ++j) {
                        log(std::format("{}, ", static_cast<int>(payload.entries[i][j])));
                    }
                    log("\n");

                }

                IPAddr ip_addr = (payload.client_ip_addr >> 16) & 0xFFFFFFFF;
                auto& el = loops_[get_loop_idx(payload.sender_id)];
                add_peer_if_not_exists(payload.sender_id, ip_addr, el);

                if (payload.term != current_term_) {
                    log(std::format("forwarded request has a stale term = {}\n", payload.term));
                    return {};
                }

                append_commands_local(payload.entries, payload.entries_len);
            }

            else if constexpr (std::is_same_v<T, AETimeout>) {
                // Stale AE retry timer after demotion; only a leader retries AEs.
                if (state_ != NodeState::Leader || !node_ids_.is_available(payload.source_id)) return {};
                auto& el = loops_[get_loop_idx(payload.source_id)];
                const int32_t next_idx = next_indexes_[payload.source_id];
                if (next_idx == 0) [[unlikely]] {
                    return (std::format(
                        "Failed to process HeartbeatTimeout: next_index 0 for node id {} cannot derive prev_log_idx",
                        payload.source_id
                    ));
                }

                if (next_idx < base_logical_idx_) {
                    installing_snapshot_.set(payload.source_id);
                    std::optional<std::string> send_is_err = send_install_snapshot(el, payload.source_id);
                    if (send_is_err) [[unlikely]] {
                        return (std::format(
                            "error retrying IS RPC:\n{}\n",
                            send_is_err.value()
                        ));
                    }
                    return {};
                }

                std::optional<std::string> send_ae_err = send_append_entries(next_idx, el, payload.source_id);
                if (send_ae_err) [[unlikely]] {
                    return (std::format(
                        "error retrying AE RPC:\n{}\n",
                        send_ae_err.value()
                    ));
                }
            }

            else if constexpr (std::is_same_v<T, RVTimeout>) {
                // Only a candidate still seeking votes retries; guards
                // against a stale RV timer firing after winning/demotion.
                if (state_ != NodeState::Candidate || !node_ids_.is_available(payload.source_id)) return {};
                auto& el = loops_[get_loop_idx(payload.source_id)];
                // retry
                auto p = RequestVoteReqPayload{
                    .dest_id = payload.source_id,
                    .term = current_term_,
                    .candidate_id = my_id_,
                    .last_log_idx = static_cast<uint32_t>(log_.size() - 1) + base_logical_idx_,
                    .last_log_term = log_.empty() ? base_term_ : log_.back().term,
                };
                send(std::move(p), el);
            }

            else if constexpr (std::is_same_v<T, ISTimeout>) {
                // retry; only a leader (still installing this snapshot) retries
                if (state_ != NodeState::Leader || !installing_snapshot_.is_set(payload.source_id)) return {};

                auto& el = loops_[get_loop_idx(payload.source_id)];
                std::optional<std::string> send_is_err = send_install_snapshot(el, payload.source_id);
                if (send_is_err) [[unlikely]] {
                    return (std::format(
                        "error retrying IS RPC:\n{}\n",
                        send_is_err.value()
                    ));
                }
            }

            else {
                static_assert(false, "non-exhaustive visitor");
            }
            return {};
        }, message);
        return err ? err : std::optional<std::string>{};
    };

    for (size_t i = 0; i < EVENT_LOOP_THREADS; ++i) {
        NodeMessage nmsg;
        while (el_inbox_->qs[i].PopOne(&nmsg)) {
            std::optional<std::string> err = el_handler(std::move(nmsg));
            if (err) [[unlikely]] return err;
        }
    }

    if (leader_contact) {
        // reset timer
        log("received leader contact\n");
        reset_timer(election_timeout_fd_, election_timeout_secs_, election_timeout_nsecs_);
        demote();
    }

    auto client_handler = [this](ClientMessage&& message) -> std::optional<std::string> {
        std::optional<std::string> err = std::visit([this, &message](auto&& payload) -> std::optional<std::string> {
            using T = std::decay_t<decltype(payload)>;

            if constexpr (std::is_same_v<T, StopNodeMsg>) {
                running_.store(false, std::memory_order_release);
                wake_unconditional();
            }

            else if constexpr (std::is_same_v<T, AppendClientReq>) {
                log(std::format("found client append request with {} commands\n", payload.num_commands));
                append_commands_local(payload.commands, payload.num_commands);
            }

            else if constexpr (std::is_same_v<T, ReadStateClientReq>) {
                std::optional<std::string> err = reconstruct_state(payload.fp, commit_index_);
                if (err) [[unlikely]] {
                    log("error reconstructing state\n");
                    return err;
                }
                on_read_state_callback_(payload.fp, commit_index_);
            }

            return {};
        }, message);
        return err ? err : std::optional<std::string>{};
    };

    ClientMessage cmsg;
    while (client_inbox_->PopOne(&cmsg)) {
        std::optional<std::string> err = client_handler(std::move(cmsg));
        if (err) [[unlikely]] return err;
    }

    return {};
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline std::optional<std::string> Node<A,C,R>::OnElectionTimeout() {
    log("election timeout; starting election...\n");
    state_ = NodeState::Candidate;

    ++current_term_;
    voted_for_ = my_id_;
    write_current_term();
    write_voted_for();
    voters_.clear();
    voters_.insert(my_id_);

    for (int i = 0; i < MAX_TIMER_RETRIES; ++i) {
        uint64_t expirations = 0;
        ssize_t n = ::read(election_timeout_fd_, &expirations, sizeof(expirations));
        if (n == -1) [[unlikely]] {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return "error reading election timeout fd\n";
            }
            if (errno == EINTR) {
                // retry
                continue;
            }
            return "unexpected error on election timeout fd read\n"; // some other error
        }
        else if (n != sizeof(expirations)) [[unlikely]] {
            // short read (not typical)
            return {};
        }
        break;
    }
    if (1 > (node_ids_.num_in_cluster / 2)) {
        become_leader();
        return {};
    }
    request_votes();
    return {};
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline std::optional<std::string> Node<A,C,R>::OnHeartbeat() {
    if (node_ids_.num_available != 0) [[likely]] {
        log(std::format("last_applied_idx_ = {}\n", last_applied_idx_));
        log(std::format("base_logical_idx_ = {}\n", base_logical_idx_));
        std::optional<std::string> err;
        iterate_node_ids([&](size_t id) {
            log(std::format("sending heartbeat to node {}...\n", id));
            log(std::format("next index = {}\n", next_indexes_[id]));
            auto& el = loops_[get_loop_idx(id)];
            const int32_t next_idx = next_indexes_[id];
            if (next_idx == 0) [[unlikely]] {
                err = (std::format(
                    "Failed to process HeartbeatTimeout: next_index 0 for node id {} cannot derive prev_log_idx",
                    id
                ));
                return;
            }

            // if last log index >= this follower's nextIndex,
            // then send AE RPC w/ log entries starting at nextIndex. Otherwise, send term w/ no entries

            if (next_idx < base_logical_idx_) {
                installing_snapshot_.set(id);

                std::optional<std::string> send_is_err = send_install_snapshot(el, id);
                if (send_is_err) {
                    err = (std::format(
                        "error retrying IS RPC:\n{}\n",
                        send_is_err.value()
                    ));
                }
                return;
            }
            std::optional<std::string> send_ae_err = send_append_entries(next_idx, el, id);
            if (send_ae_err) {
                err = (std::format(
                    "error retrying AE RPC:\n{}\n",
                    send_ae_err.value()
                ));
            }
        });

        if (err) [[unlikely]] return err;
    }

    for (int i = 0; i < MAX_TIMER_RETRIES; ++i) {
        uint64_t expirations = 0;
        ssize_t n = ::read(heartbeat_fd_, &expirations, sizeof(expirations));
        if (n == -1) [[unlikely]] {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return "error attempting to read heartbeat fd\n";
            }
            if (errno == EINTR) {
                // retry
                continue;
            }
            return "unexpected error on heartbeat fd read\n"; // some other error
        }
        else if (n != sizeof(expirations)) [[unlikely]] {
            // short read (not typical)
            return {};
        }
        break;
    }

    return {};
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline std::optional<std::string> Node<A,C,R>::OnFlush() {
    log("flushing files...\n");
    if (log_fp_) [[likely]] { ::fflush(log_fp_); ::fsync(fileno(log_fp_)); }
    if (snapshot_fp_) [[likely]] { ::fflush(snapshot_fp_); ::fsync(fileno(snapshot_fp_)); }

    for (int i = 0; i < MAX_TIMER_RETRIES; ++i) {
        uint64_t expirations = 0;
        ssize_t n = ::read(flush_fd_, &expirations, sizeof(expirations));
        if (n == -1) [[unlikely]] {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return "error attempting to read flush fd\n";
            }
            if (errno == EINTR) {
                // retry
                continue;
            }
            return "unexpected error on flush fd read\n"; // some other error
        }
        else if (n != sizeof(expirations)) [[unlikely]] {
            // short read (not typical)
            return {};
        }
        break;
    }

    return {};
}

template <ApplyFunc A, OnCommitCallback C, OnReadStateCallback R>
inline std::optional<std::string> Node<A,C,R>::MainLoop() {
    epoll_event evs[4]; // one per fd

    while (running_) {
        int n = ::epoll_wait(epoll_fd_, evs, 4, -1);

        if (n < 0) [[unlikely]] {
            if (errno == EINTR) continue;
            return ("epoll_wait failed");
        }

        // loop over all ready FDs
        log(std::format("Main thread - found {} ready fds\n", n));

        if (last_applied_idx_ != commit_index_) {
            last_applied_idx_ = commit_index_;
            last_applied_term_ = commit_index_ < base_logical_idx_ ? base_term_ : log_[commit_index_ - base_logical_idx_].term;
            log(std::format("last_applied_idx_ set to {}\n", last_applied_idx_));
            log(std::format("last_applied_term_ set to {}\n", last_applied_term_));
        }

        bool leader_contact{false};
        for (int i = 0; i < n; ++i) {
            const FD fd = evs[i].data.fd;
            const uint32_t e = evs[i].events;

            if (fd == event_fd_) {
                log("event fd fired\n");
                auto err = OnWake(leader_contact);
                if (err) [[unlikely]] {
                    log(std::format("error in OnWake:\n{}\n", err.value()));
                }

                if (state_ == NodeState::Candidate && voters_.size() > (node_ids_.num_in_cluster / 2)) {
                    become_leader();
                    //return {};
                }
                continue;
            }

            if (fd == heartbeat_fd_ && state_ == NodeState::Leader) {
                log("heartbeat fd fired\n");
                auto err = OnHeartbeat();
                if (err) [[unlikely]] {
                    log(std::format("error in OnHeartbeat:\n{}\n", err.value()));
                }
                continue;
            }

            if (fd == election_timeout_fd_ && state_ != NodeState::Leader && !leader_contact) {
                log("election timeout fd fired\n");
                auto err = OnElectionTimeout();
                if (err) [[unlikely]] {
                    log(std::format("error in OnElectionTimeout:\n{}\n", err.value()));
                }
                randomize_election_timeout();
                set_timer(election_timeout_fd_, election_timeout_secs_, election_timeout_nsecs_);
                continue;
            }

            if (fd == flush_fd_) {
                log("flush fd fired\n");
                auto err = OnFlush();
                if (err) [[unlikely]] {
                    log(std::format("error in OnFlush:\n{}\n", err.value()));
                }
                continue;
            }
        }

        // only compact entries that have been applied
        if (log_.size() >= LOG_COMPACT_THRESHOLD
            && last_applied_idx_ >= base_logical_idx_) {
                auto err = compact();
                if (err) [[unlikely]] {
                    log(std::format("Error during compaction: {}\n", err.value()));
                }
        }
    }
    return {};
}
