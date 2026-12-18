#pragma once

#include <cstdint>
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
};

struct Output
{
    std::vector<Message> messages;
    bool persist_term_vote = false;
};

class Core
{
  public:
    Core(const Config &config, const DurableState &state);

    Output tick();

    Role role() const;
    std::uint64_t term() const;
    std::uint64_t voted_for() const;
    std::uint64_t quiet_ticks() const;
    std::uint64_t timeout() const;

  private:
    void reset_timer();
    Output start_election();

    Config config_;
    DurableState state_;
    Random random_;
    Role role_;
    std::uint64_t quiet_ticks_;
    std::uint64_t timeout_;
};

} // namespace raft_kv
