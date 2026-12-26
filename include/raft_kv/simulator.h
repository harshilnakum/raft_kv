#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "raft_kv/core.h"
#include "raft_kv/history.h"
#include "raft_kv/invariants.h"
#include "raft_kv/random.h"
#include "raft_kv/state_machine.h"

namespace raft_kv
{

struct NetworkConfig
{
    std::uint64_t min_delay = 0;
    std::uint64_t max_delay = 3;
    std::uint64_t drop_per_mille = 0;
    std::uint64_t duplicate_per_mille = 0;
};

struct NodeSettings
{
    std::uint64_t min_timeout = 10;
    std::uint64_t max_timeout = 20;
    std::uint64_t heartbeat_ticks = 3;
    std::uint64_t max_entries_per_message = 64;
    std::uint64_t snapshot_every = 0;
};

struct FaultPlan
{
    std::uint64_t partition_per_mille = 0;
    std::uint64_t heal_per_mille = 0;
    std::uint64_t crash_per_mille = 0;
    std::uint64_t crash_leader_per_mille = 0;
    std::uint64_t restart_per_mille = 0;
    int max_down = 1;
};

struct SimStats
{
    std::uint64_t sent = 0;
    std::uint64_t dropped = 0;
    std::uint64_t duplicated = 0;
    std::uint64_t delivered = 0;
    std::uint64_t lost = 0;
    std::uint64_t crashes = 0;
    std::uint64_t leader_crashes = 0;
    std::uint64_t restarts = 0;
    std::uint64_t partitions = 0;
    std::uint64_t snapshots_taken = 0;
    std::uint64_t snapshots_installed = 0;
    std::uint64_t reads_started = 0;
    std::uint64_t reads_refused = 0;
    std::uint64_t reads_failed = 0;
    std::uint64_t reads_served = 0;
};

struct HeldRead
{
    std::uint64_t node = 0;
    std::uint64_t client_id = 0;
    std::uint64_t sequence = 0;
    std::string key;
    std::uint64_t index = 0;
    bool confirmed = false;
};

class Simulator
{
  public:
    Simulator(int size, std::uint64_t seed,
              const NetworkConfig &network = NetworkConfig(),
              const NodeSettings &settings = NodeSettings());

    void run_ticks(int count);
    void run_ticks_with_faults(int count, const FaultPlan &plan);
    void recover_everything();
    bool propose(std::uint64_t id, const std::string &command);
    bool propose_on_leader(const std::string &command);
    bool read(std::uint64_t id, std::uint64_t client_id,
              std::uint64_t sequence, const std::string &key);
    void crash(std::uint64_t id);
    void restart(std::uint64_t id);
    void
    partition(const std::vector<std::set<std::uint64_t>> &groups);
    void heal();
    bool is_up(std::uint64_t id) const;
    bool is_partitioned() const;
    int down_count() const;

    std::uint64_t leader_id() const;
    std::uint64_t now() const;
    int size() const;
    std::size_t in_flight() const;
    const Core &node(std::uint64_t id) const;
    const std::vector<LogEntry> &applied(std::uint64_t id) const;
    const SimStats &stats() const;
    const std::string &violation() const;
    const History &history() const;
    bool logs_are_equal() const;
    bool logs_match_by_index_and_term() const;
    bool state_machines_agree() const;
    std::uint64_t applied_index(std::uint64_t id) const;
    const StateMachine &machine(std::uint64_t id) const;

  private:
    void step_one_tick();
    void handle(std::uint64_t id, const Output &out);
    void save_to_disk(std::uint64_t id, const Output &out);
    void send(const Message &m);
    void enqueue(const Message &m);
    void deliver_due();
    void record_applied(std::uint64_t id, const LogEntry &entry);
    void install_snapshot(std::uint64_t id, const Snapshot &snapshot);
    void maybe_compact(std::uint64_t id);
    void handle_reads(std::uint64_t id, const Output &out);
    void serve_reads(std::uint64_t id);
    void drop_reads(std::uint64_t id);
    void check_snapshot(const Snapshot &snapshot);
    void check_leaders();
    void check_invariants();
    void record_invoked(const std::string &command);
    void complete_operations(const LogEntry &entry);
    void fail(const std::string &text);
    bool roll(Random &random, std::uint64_t per_mille);
    void inject_faults(const FaultPlan &plan);
    void split_randomly();
    std::uint64_t pick_node(bool want_up);
    bool connected(std::uint64_t a, std::uint64_t b) const;

    NetworkConfig network_;
    NodeSettings settings_;
    Random network_random_;
    Random fault_random_;
    std::vector<Core> nodes_;
    std::vector<Config> configs_;
    std::vector<DurableState> saved_;
    std::vector<bool> up_;
    std::vector<std::uint64_t> restart_count_;
    std::map<std::uint64_t, int> group_of_;
    std::vector<std::vector<LogEntry>> applied_;
    std::vector<StateMachine> machines_;
    std::vector<std::uint64_t> applied_index_;
    std::map<std::uint64_t, Snapshot> snapshot_of_;
    std::map<std::uint64_t, HeldRead> held_reads_;
    std::uint64_t next_read_ = 1;
    std::map<std::pair<std::uint64_t, std::uint64_t>, Message>
        pending_;
    std::map<std::uint64_t, LogEntry> committed_;
    std::map<std::uint64_t, std::uint64_t> leader_of_term_;
    InvariantTracker tracker_;
    StateMachine reference_;
    std::uint64_t reference_applied_ = 0;
    History history_;
    std::map<std::pair<std::uint64_t, std::uint64_t>, std::size_t>
        operation_of_;
    SimStats stats_;
    std::string violation_;
    std::uint64_t now_;
    std::uint64_t sequence_;
};

} // namespace raft_kv
