#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>

#include "campaign.h"
#include "kv_helpers.h"
#include "raft_kv/linearizability.h"
#include "raft_kv/simulator.h"

using raft_kv::NetworkConfig;
using raft_kv::Operation;
using raft_kv::Simulator;
using raft_kv::Status;
using raft_kv_test::find_op;
using raft_kv_test::put;

namespace
{

std::uint64_t elect(Simulator &sim)
{
    sim.run_ticks(200);
    return sim.leader_id();
}

std::uint64_t other_node(std::uint64_t leader)
{
    if (leader == 1)
    {
        return 2;
    }
    return 1;
}

} // namespace

TEST(SimRead, AReadSeesAnEarlierWrite)
{
    Simulator sim(3, 1);
    std::uint64_t leader = elect(sim);
    ASSERT_NE(leader, 0u);
    sim.propose(leader, put(1, 1, "a", "one"));
    sim.run_ticks(20);
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(20);
    const Operation *op = find_op(sim.history(), 2, 1);
    ASSERT_NE(op, nullptr);
    EXPECT_TRUE(op->completed);
    EXPECT_EQ(op->status, Status::Ok);
    EXPECT_EQ(op->output, "one");
    EXPECT_EQ(sim.stats().reads_served, 1u);
    EXPECT_EQ(sim.violation(), "");
}

TEST(SimRead, AReadOfAMissingKeyIsNotFound)
{
    Simulator sim(3, 2);
    std::uint64_t leader = elect(sim);
    ASSERT_TRUE(sim.read(leader, 2, 1, "nothing"));
    sim.run_ticks(20);
    const Operation *op = find_op(sim.history(), 2, 1);
    ASSERT_NE(op, nullptr);
    EXPECT_TRUE(op->completed);
    EXPECT_EQ(op->status, Status::NotFound);
    EXPECT_EQ(op->output, "");
}

TEST(SimRead, TheResponseComesAfterTheInvocation)
{
    Simulator sim(3, 3);
    std::uint64_t leader = elect(sim);
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(20);
    const Operation *op = find_op(sim.history(), 2, 1);
    ASSERT_NE(op, nullptr);
    EXPECT_GE(op->response, op->invoke);
}

TEST(SimRead, AFollowerRefusesAndNothingIsRecorded)
{
    Simulator sim(3, 4);
    std::uint64_t leader = elect(sim);
    EXPECT_FALSE(sim.read(other_node(leader), 2, 1, "a"));
    EXPECT_EQ(sim.stats().reads_refused, 1u);
    EXPECT_EQ(find_op(sim.history(), 2, 1), nullptr);
}

TEST(SimRead, ADownNodeRefuses)
{
    Simulator sim(3, 5);
    std::uint64_t leader = elect(sim);
    sim.crash(leader);
    EXPECT_FALSE(sim.read(leader, 2, 1, "a"));
    EXPECT_EQ(sim.stats().reads_refused, 0u);
}

TEST(SimRead, AnIsolatedLeaderNeverAnswers)
{
    Simulator sim(3, 6);
    std::uint64_t leader = elect(sim);
    sim.propose(leader, put(1, 1, "a", "old"));
    sim.run_ticks(20);
    std::set<std::uint64_t> alone = {leader};
    std::set<std::uint64_t> rest;
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (id != leader)
        {
            rest.insert(id);
        }
    }
    sim.partition({alone, rest});
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(60);
    const Operation *op = find_op(sim.history(), 2, 1);
    ASSERT_NE(op, nullptr);
    EXPECT_FALSE(op->completed);
    EXPECT_EQ(sim.stats().reads_served, 0u);
}

TEST(SimRead, ADeposedLeaderFailsItsReadAfterTheHeal)
{
    Simulator sim(3, 7);
    std::uint64_t leader = elect(sim);
    std::set<std::uint64_t> alone = {leader};
    std::set<std::uint64_t> rest;
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (id != leader)
        {
            rest.insert(id);
        }
    }
    sim.partition({alone, rest});
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(100);
    sim.heal();
    sim.run_ticks(100);
    EXPECT_EQ(sim.stats().reads_served, 0u);
    EXPECT_EQ(sim.stats().reads_failed, 1u);
    EXPECT_FALSE(find_op(sim.history(), 2, 1)->completed);
}

TEST(SimRead, ACrashDropsTheHeldReads)
{
    Simulator sim(3, 8);
    std::uint64_t leader = elect(sim);
    std::set<std::uint64_t> alone = {leader};
    std::set<std::uint64_t> rest;
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (id != leader)
        {
            rest.insert(id);
        }
    }
    sim.partition({alone, rest});
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.crash(leader);
    EXPECT_EQ(sim.stats().reads_failed, 1u);
    sim.heal();
    sim.restart(leader);
    sim.run_ticks(200);
    EXPECT_EQ(sim.stats().reads_served, 0u);
}

TEST(SimRead, ANewLeaderNeverServesTheOldValueAfterAWrite)
{
    Simulator sim(3, 9);
    std::uint64_t leader = elect(sim);
    sim.propose(leader, put(1, 1, "a", "old"));
    sim.run_ticks(20);
    std::set<std::uint64_t> alone = {leader};
    std::set<std::uint64_t> rest;
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (id != leader)
        {
            rest.insert(id);
        }
    }
    sim.partition({alone, rest});
    sim.run_ticks(200);
    std::uint64_t fresh = 0;
    for (std::uint64_t id : rest)
    {
        if (sim.node(id).role() == raft_kv::Role::Leader)
        {
            fresh = id;
        }
    }
    ASSERT_NE(fresh, 0u);
    sim.propose(fresh, put(1, 2, "a", "new"));
    sim.run_ticks(40);
    sim.read(leader, 2, 1, "a");
    EXPECT_EQ(sim.stats().reads_served, 0u);
    ASSERT_TRUE(sim.read(fresh, 2, 2, "a"));
    sim.run_ticks(40);
    const Operation *op = find_op(sim.history(), 2, 2);
    ASSERT_NE(op, nullptr);
    EXPECT_TRUE(op->completed);
    EXPECT_EQ(op->output, "new");
    sim.heal();
    sim.run_ticks(200);
    EXPECT_EQ(sim.violation(), "");
    EXPECT_EQ(raft_kv::check_linearizable(sim.history()).verdict,
              raft_kv::Verdict::Linearizable);
}

TEST(SimRead, ARepeatedReadCompletesTheOperationOnce)
{
    Simulator sim(3, 10);
    std::uint64_t leader = elect(sim);
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(30);
    EXPECT_EQ(sim.stats().reads_served, 2u);
    std::size_t count = 0;
    for (const Operation &op : sim.history())
    {
        if (op.client_id == 2 && op.sequence == 1)
        {
            count++;
        }
    }
    EXPECT_EQ(count, 1u);
}

TEST(SimRead, ASingleNodeServesAtOnce)
{
    Simulator sim(1, 11);
    sim.run_ticks(100);
    ASSERT_EQ(sim.leader_id(), 1u);
    sim.propose(1, put(1, 1, "a", "one"));
    sim.run_ticks(5);
    ASSERT_TRUE(sim.read(1, 2, 1, "a"));
    const Operation *op = find_op(sim.history(), 2, 1);
    ASSERT_NE(op, nullptr);
    EXPECT_TRUE(op->completed);
    EXPECT_EQ(op->output, "one");
}

TEST(SimRead, ALaterRepeatDoesNotRewriteTheAnswer)
{
    Simulator sim(3, 12);
    std::uint64_t leader = elect(sim);
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(20);
    sim.propose(leader, put(1, 1, "a", "later"));
    sim.run_ticks(20);
    ASSERT_TRUE(sim.read(leader, 2, 1, "a"));
    sim.run_ticks(20);
    const Operation *op = find_op(sim.history(), 2, 1);
    ASSERT_NE(op, nullptr);
    EXPECT_EQ(op->status, Status::NotFound);
    EXPECT_EQ(op->output, "");
}
