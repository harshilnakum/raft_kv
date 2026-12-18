#include "raft_kv/core.h"

namespace raft_kv
{

namespace
{

std::uint64_t last_index(const DurableState &state);
std::uint64_t last_term(const DurableState &state);

} // namespace

Core::Core(const Config &config, const DurableState &state)
    : config_(config), state_(state), random_(config.seed),
      role_(Role::Follower), quiet_ticks_(0), timeout_(0)
{
    reset_timer();
}

Output Core::tick()
{
    Output out;
    if (role_ == Role::Leader)
    {
        return out;
    }

    quiet_ticks_++;
    if (quiet_ticks_ < timeout_)
    {
        return out;
    }

    return start_election();
}

Role Core::role() const
{
    return role_;
}

std::uint64_t Core::term() const
{
    return state_.term;
}

std::uint64_t Core::voted_for() const
{
    return state_.voted_for;
}

std::uint64_t Core::quiet_ticks() const
{
    return quiet_ticks_;
}

std::uint64_t Core::timeout() const
{
    return timeout_;
}

void Core::reset_timer()
{
    quiet_ticks_ = 0;
    timeout_ =
        random_.range(config_.min_timeout, config_.max_timeout);
}

Output Core::start_election()
{
    Output out;
    state_.term++;
    state_.voted_for = config_.id;
    role_ = Role::Candidate;
    reset_timer();
    out.persist_term_vote = true;

    for (std::uint64_t peer : config_.peers)
    {
        Message m;
        m.type = MessageType::RequestVote;
        m.from = config_.id;
        m.to = peer;
        m.term = state_.term;
        m.last_log_index = last_index(state_);
        m.last_log_term = last_term(state_);
        out.messages.push_back(m);
    }

    return out;
}

namespace
{

std::uint64_t last_index(const DurableState &state)
{
    if (state.log.empty())
    {
        return 0;
    }

    return state.log.back().index;
}

std::uint64_t last_term(const DurableState &state)
{
    if (state.log.empty())
    {
        return 0;
    }

    return state.log.back().term;
}

} // namespace

} // namespace raft_kv
