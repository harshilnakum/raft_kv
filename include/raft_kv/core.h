#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "raft_kv/message.h"
#include "raft_kv/random.h"
#include "raft_kv/wal.h"

namespace raft_kv
{

enum class Role
{
    Follower,
    Candidate,
    Leader
};

struct Config
{
    std::uint64_t id = 0;
    std::vector<std::uint64_t> peers;
    std::uint64_t seed = 0;
    std::uint64_t min_timeout = 10;
    std::uint64_t max_timeout = 20;
    std::uint64_t heartbeat_ticks = 3;
    std::uint64_t max_entries_per_message = 64;
};

struct ReadResult
{
    std::uint64_t id = 0;
    std::uint64_t index = 0;
    bool ok = false;
};

struct PendingRead
{
    std::uint64_t id = 0;
    std::uint64_t index = 0;
    std::uint64_t seq = 0;
};

struct Output
{
    std::vector<Message> messages;
    bool persist_term_vote = false;
    std::uint64_t truncate_from = 0;
    std::vector<LogEntry> append_entries;
    std::vector<LogEntry> committed;
    std::uint64_t proposed_index = 0;
    bool save_snapshot = false;
    bool install_snapshot = false;
    Snapshot snapshot;
    std::vector<ReadResult> reads;
};

class Core
{
  public:
    Core(const Config &config, const DurableState &state);

    Output tick();
    Output step(const Message &m);
    Output propose(const std::string &command);
    Output compact(std::uint64_t index, const std::string &data);
    Output read_index(std::uint64_t id);

    Role role() const;
    std::uint64_t term() const;
    std::uint64_t voted_for() const;
    std::uint64_t leader_id() const;
    std::uint64_t commit_index() const;
    std::uint64_t last_log_index() const;
    std::uint64_t snapshot_index() const;
    std::uint64_t snapshot_term() const;
    std::uint64_t quiet_ticks() const;
    std::uint64_t timeout() const;
    std::uint64_t next_index(std::uint64_t peer) const;
    std::uint64_t match_index(std::uint64_t peer) const;
    const std::vector<LogEntry> &log() const;

  private:
    void reset_timer();
    void become_follower(std::uint64_t term, Output &out);
    void become_leader(Output &out);
    void start_election(Output &out);
    void handle_request_vote(const Message &m, Output &out);
    void handle_vote_reply(const Message &m, Output &out);
    void handle_append_entries(const Message &m, Output &out);
    void handle_append_reply(const Message &m, Output &out);
    void handle_install_snapshot(const Message &m, Output &out);
    void send_snapshot(std::uint64_t peer, Output &out);
    void send_append(std::uint64_t peer, Output &out);
    void send_heartbeats(Output &out);
    void advance_commit(Output &out);
    void confirm_reads(Output &out);
    void fail_reads(Output &out);
    void commit_up_to(std::uint64_t index, Output &out);
    void store_entries(const Message &m, Output &out);
    std::uint64_t majority() const;
    std::uint64_t term_at(std::uint64_t index) const;
    const LogEntry &entry_at(std::uint64_t index) const;

    Config config_;
    DurableState state_;
    Random random_;
    Role role_;
    std::uint64_t leader_id_;
    std::uint64_t commit_index_;
    std::uint64_t quiet_ticks_;
    std::uint64_t timeout_;
    std::uint64_t heartbeat_wait_;
    std::set<std::uint64_t> votes_;
    std::map<std::uint64_t, std::uint64_t> next_index_;
    std::map<std::uint64_t, std::uint64_t> match_index_;
    std::uint64_t read_seq_ = 0;
    std::map<std::uint64_t, std::uint64_t> read_ack_;
    std::vector<PendingRead> pending_reads_;
};

} // namespace raft_kv
