#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "raft_kv/core.h"
#include "raft_kv/random.h"

namespace raft_kv
{

struct NetworkConfig
{
    std::uint64_t min_delay = 0;
    std::uint64_t max_delay = 3;
    std::uint64_t drop_per_mille = 0;
    std::uint64_t duplicate_per_mille = 0;
};

struct SimStats
{
    std::uint64_t sent = 0;
    std::uint64_t dropped = 0;
    std::uint64_t duplicated = 0;
    std::uint64_t delivered = 0;
    std::uint64_t lost = 0;
    std::uint64_t crashes = 0;
    std::uint64_t restarts = 0;
    std::uint64_t partitions = 0;
};

class Simulator
{
  public:
    Simulator(int size, std::uint64_t seed,
              const NetworkConfig &network = NetworkConfig());

    void run_ticks(int count);
    bool propose(std::uint64_t id, const std::string &command);
    bool propose_on_leader(const std::string &command);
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
    bool logs_are_equal() const;

  private:
    void step_one_tick();
    void handle(std::uint64_t id, const Output &out);
    void send(const Message &m);
    void enqueue(const Message &m);
    void deliver_due();
    void record_applied(std::uint64_t id, const LogEntry &entry);
    void check_leaders();
    void fail(const std::string &text);
    bool roll(std::uint64_t per_mille);
    bool connected(std::uint64_t a, std::uint64_t b) const;

    NetworkConfig network_;
    Random network_random_;
    std::vector<Core> nodes_;
    std::vector<Config> configs_;
    std::vector<DurableState> saved_;
    std::vector<bool> up_;
    std::vector<std::uint64_t> restart_count_;
    std::map<std::uint64_t, int> group_of_;
    std::vector<std::vector<LogEntry>> applied_;
    std::map<std::pair<std::uint64_t, std::uint64_t>, Message>
        pending_;
    std::map<std::uint64_t, LogEntry> committed_;
    std::map<std::uint64_t, std::uint64_t> leader_of_term_;
    SimStats stats_;
    std::string violation_;
    std::uint64_t now_;
    std::uint64_t sequence_;
};

} // namespace raft_kv
