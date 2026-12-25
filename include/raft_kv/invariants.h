#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "raft_kv/core.h"
#include "raft_kv/wal.h"

namespace raft_kv
{

struct NodeView
{
    std::uint64_t id = 0;
    Role role = Role::Follower;
    std::uint64_t term = 0;
    std::uint64_t voted_for = 0;
    std::uint64_t commit_index = 0;
    std::uint64_t log_offset = 0;
    const std::vector<LogEntry> *log = nullptr;
};

class InvariantTracker
{
  public:
    std::string observe(const NodeView &view);
    void forget_commit(std::uint64_t id);

  private:
    struct Seen
    {
        std::uint64_t term = 0;
        std::uint64_t voted_for = 0;
        std::uint64_t commit_index = 0;
    };

    struct Committed
    {
        std::uint64_t term = 0;
        std::string command;
        std::uint64_t commit_term = 0;
    };

    std::string check_term_and_vote(const NodeView &view,
                                    const Seen &before) const;
    std::string check_commit_index(const NodeView &view,
                                   const Seen &before) const;
    std::string record_committed(const NodeView &view);
    std::string check_leader_completeness(const NodeView &view) const;

    std::map<std::uint64_t, Seen> seen_;
    std::map<std::uint64_t, Committed> committed_;
};

} // namespace raft_kv
