#pragma once

#include <cstdint>
#include <deque>
#include <set>
#include <string>
#include <vector>

#include "raft_kv/core.h"

namespace raft_kv_test
{

class Cluster
{
  public:
    Cluster(int size, std::uint64_t seed);

    void run_ticks(int count);
    void isolate(std::uint64_t id, bool value);
    void propose(std::uint64_t id, const std::string &command);
    bool propose_on_leader(const std::string &command);

    int leader_count() const;
    std::uint64_t leader_id() const;
    raft_kv::Core &node(std::uint64_t id);
    const std::vector<raft_kv::LogEntry> &
    applied(std::uint64_t id) const;
    int size() const;
    bool terms_have_one_leader() const;
    bool applied_logs_agree() const;
    bool logs_match_by_index_and_term() const;
    bool logs_are_equal() const;

  private:
    void apply(std::uint64_t id, const raft_kv::Output &out);
    void deliver_all();
    bool reachable(std::uint64_t id) const;

    std::vector<raft_kv::Core> nodes_;
    std::vector<std::vector<raft_kv::LogEntry>> applied_;
    std::deque<raft_kv::Message> queue_;
    std::set<std::uint64_t> isolated_;
};

} // namespace raft_kv_test
