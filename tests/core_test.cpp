#include <gtest/gtest.h>

#include <cstdint>

#include "raft_kv/core.h"

using raft_kv::Config;
using raft_kv::Core;
using raft_kv::DurableState;
using raft_kv::LogEntry;
using raft_kv::MessageType;
using raft_kv::Output;
using raft_kv::Role;

namespace
{

Config make_config(std::uint64_t seed);
Output run_until_election(Core &core, int limit);

} // namespace

TEST(Core, StartsAsFollowerWithTimeoutInRange)
{
    Core core(make_config(1), DurableState());
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.term(), 0u);
    EXPECT_EQ(core.quiet_ticks(), 0u);
    EXPECT_GE(core.timeout(), 10u);
    EXPECT_LE(core.timeout(), 20u);
}

TEST(Core, NoElectionBeforeTimeout)
{
    Core core(make_config(2), DurableState());
    std::uint64_t wait = core.timeout();
    for (std::uint64_t i = 1; i < wait; i++)
    {
        Output out = core.tick();
        EXPECT_TRUE(out.messages.empty());
        EXPECT_FALSE(out.persist_term_vote);
    }
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.quiet_ticks(), wait - 1);
}

TEST(Core, ElectionStartsExactlyAtTimeout)
{
    Core core(make_config(3), DurableState());
    std::uint64_t wait = core.timeout();
    for (std::uint64_t i = 1; i < wait; i++)
    {
        core.tick();
    }
    Output out = core.tick();
    EXPECT_EQ(core.role(), Role::Candidate);
    EXPECT_TRUE(out.persist_term_vote);
    EXPECT_EQ(out.messages.size(), 2u);
}

TEST(Core, CandidateBumpsTermAndVotesForSelf)
{
    Core core(make_config(4), DurableState());
    run_until_election(core, 100);
    EXPECT_EQ(core.term(), 1u);
    EXPECT_EQ(core.voted_for(), 1u);
}

TEST(Core, RequestVoteGoesToEveryPeer)
{
    Core core(make_config(5), DurableState());
    Output out = run_until_election(core, 100);
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].to, 2u);
    EXPECT_EQ(out.messages[1].to, 3u);
    for (const auto &m : out.messages)
    {
        EXPECT_EQ(m.type, MessageType::RequestVote);
        EXPECT_EQ(m.from, 1u);
        EXPECT_EQ(m.term, 1u);
    }
}

TEST(Core, RequestVoteCarriesEmptyLogPosition)
{
    Core core(make_config(6), DurableState());
    Output out = run_until_election(core, 100);
    EXPECT_EQ(out.messages[0].last_log_index, 0u);
    EXPECT_EQ(out.messages[0].last_log_term, 0u);
}

TEST(Core, RequestVoteCarriesLastLogPosition)
{
    DurableState state;
    state.term = 4;
    LogEntry first;
    first.index = 1;
    first.term = 2;
    LogEntry second;
    second.index = 2;
    second.term = 4;
    state.log.push_back(first);
    state.log.push_back(second);
    Core core(make_config(7), state);
    Output out = run_until_election(core, 100);
    EXPECT_EQ(core.term(), 5u);
    EXPECT_EQ(out.messages[0].last_log_index, 2u);
    EXPECT_EQ(out.messages[0].last_log_term, 4u);
}

TEST(Core, CandidateRetriesWithNewTermAfterTimeout)
{
    Core core(make_config(8), DurableState());
    run_until_election(core, 100);
    EXPECT_EQ(core.term(), 1u);
    run_until_election(core, 100);
    EXPECT_EQ(core.term(), 2u);
    EXPECT_EQ(core.role(), Role::Candidate);
}

TEST(Core, TimerResetsAfterElectionStarts)
{
    Core core(make_config(9), DurableState());
    run_until_election(core, 100);
    EXPECT_EQ(core.quiet_ticks(), 0u);
    EXPECT_GE(core.timeout(), 10u);
    EXPECT_LE(core.timeout(), 20u);
}

TEST(Core, SameSeedGivesSameTimeouts)
{
    Core a(make_config(11), DurableState());
    Core b(make_config(11), DurableState());
    for (int i = 0; i < 20; i++)
    {
        EXPECT_EQ(a.timeout(), b.timeout());
        run_until_election(a, 100);
        run_until_election(b, 100);
    }
}

TEST(Core, DifferentSeedsGiveDifferentTimeouts)
{
    bool differ = false;
    for (std::uint64_t seed = 0; seed < 20; seed++)
    {
        Core a(make_config(seed), DurableState());
        Core b(make_config(seed + 100), DurableState());
        if (a.timeout() != b.timeout())
        {
            differ = true;
        }
    }
    EXPECT_TRUE(differ);
}

TEST(Core, TimeoutsCoverTheWholeRange)
{
    std::uint64_t low = 100;
    std::uint64_t high = 0;
    Core core(make_config(12), DurableState());
    for (int i = 0; i < 500; i++)
    {
        if (core.timeout() < low)
        {
            low = core.timeout();
        }
        if (core.timeout() > high)
        {
            high = core.timeout();
        }
        run_until_election(core, 100);
    }
    EXPECT_EQ(low, 10u);
    EXPECT_EQ(high, 20u);
}

TEST(Core, SingleNodeStillBecomesCandidateWithNoMessages)
{
    Config config = make_config(13);
    config.peers.clear();
    Core core(config, DurableState());
    Output out = run_until_election(core, 100);
    EXPECT_EQ(core.role(), Role::Candidate);
    EXPECT_TRUE(out.messages.empty());
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Core, RestoredTermIsKept)
{
    DurableState state;
    state.term = 9;
    state.voted_for = 3;
    Core core(make_config(14), state);
    EXPECT_EQ(core.term(), 9u);
    EXPECT_EQ(core.voted_for(), 3u);
    EXPECT_EQ(core.role(), Role::Follower);
}

namespace
{

Config make_config(std::uint64_t seed)
{
    Config config;
    config.id = 1;
    config.peers.push_back(2);
    config.peers.push_back(3);
    config.seed = seed;
    return config;
}

Output run_until_election(Core &core, int limit)
{
    Output out;
    for (int i = 0; i < limit; i++)
    {
        out = core.tick();
        if (out.persist_term_vote)
        {
            return out;
        }
    }
    return out;
}

} // namespace
