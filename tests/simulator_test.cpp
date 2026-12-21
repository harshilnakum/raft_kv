#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "kv_helpers.h"
#include "raft_kv/simulator.h"

using raft_kv::NetworkConfig;
using raft_kv::Simulator;
using raft_kv_test::put;

namespace
{

NetworkConfig make_network(std::uint64_t low, std::uint64_t high,
                           std::uint64_t drop, std::uint64_t dup);
bool same_run(const Simulator &a, const Simulator &b);
void drive(Simulator &sim, int rounds);

} // namespace

TEST(Simulator, ThreeNodesElectOneLeader)
{
    Simulator sim(3, 1);
    sim.run_ticks(150);
    EXPECT_NE(sim.leader_id(), 0u);
    EXPECT_EQ(sim.violation(), "");
}

TEST(Simulator, ProposeFailsWithoutALeader)
{
    Simulator sim(3, 1);
    EXPECT_FALSE(sim.propose_on_leader(put(1, 1, "k", "v")));
}

TEST(Simulator, MessagesArriveAfterTheirDelay)
{
    Simulator sim(3, 2, make_network(5, 5, 0, 0));
    sim.run_ticks(300);
    ASSERT_NE(sim.leader_id(), 0u);
    std::size_t before = sim.applied(1).size();
    sim.propose_on_leader(put(1, 1, "k", "v"));
    EXPECT_GT(sim.in_flight(), 0u);
    sim.run_ticks(9);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_EQ(sim.applied(id).size(), before) << "node " << id;
    }
    sim.run_ticks(40);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_EQ(sim.applied(id).size(), before + 1)
            << "node " << id;
    }
}

TEST(Simulator, DroppingEverythingMeansNoLeader)
{
    Simulator sim(3, 3, make_network(0, 3, 1000, 0));
    sim.run_ticks(300);
    EXPECT_EQ(sim.leader_id(), 0u);
    EXPECT_EQ(sim.stats().delivered, 0u);
    EXPECT_EQ(sim.stats().dropped, sim.stats().sent);
    EXPECT_GT(sim.stats().sent, 0u);
}

TEST(Simulator, DuplicatedMessagesDoNotBreakAnything)
{
    Simulator sim(3, 4, make_network(0, 4, 0, 500));
    drive(sim, 20);
    sim.run_ticks(200);
    EXPECT_GT(sim.stats().duplicated, 0u);
    EXPECT_EQ(sim.violation(), "");
    EXPECT_TRUE(sim.logs_are_equal());
    EXPECT_EQ(sim.applied(1).size(), sim.applied(2).size());
    EXPECT_EQ(sim.applied(2).size(), sim.applied(3).size());
}

TEST(Simulator, SameSeedGivesTheSameRun)
{
    NetworkConfig network = make_network(0, 6, 100, 100);
    Simulator a(3, 9, network);
    Simulator b(3, 9, network);
    drive(a, 30);
    drive(b, 30);
    EXPECT_TRUE(same_run(a, b));
    EXPECT_GT(a.stats().sent, 100u);
}

TEST(Simulator, DifferentSeedsGiveDifferentRuns)
{
    NetworkConfig network = make_network(0, 6, 100, 100);
    Simulator a(3, 1, network);
    Simulator b(3, 2, network);
    Simulator c(3, 3, network);
    drive(a, 30);
    drive(b, 30);
    drive(c, 30);
    bool all_same = same_run(a, b) && same_run(b, c);
    EXPECT_FALSE(all_same);
}

TEST(Simulator, LateAndLostMessagesKeepEverySafetyRule)
{
    for (std::uint64_t seed = 1; seed <= 60; seed++)
    {
        Simulator sim(3, seed, make_network(0, 8, 100, 100));
        drive(sim, 25);
        sim.run_ticks(100);
        EXPECT_EQ(sim.violation(), "") << "seed " << seed;
    }
}

TEST(Simulator, FiveNodesAlsoKeepEverySafetyRule)
{
    for (std::uint64_t seed = 1; seed <= 20; seed++)
    {
        Simulator sim(5, seed, make_network(0, 6, 100, 100));
        drive(sim, 25);
        sim.run_ticks(100);
        EXPECT_EQ(sim.violation(), "") << "seed " << seed;
    }
}

namespace
{

NetworkConfig make_network(std::uint64_t low, std::uint64_t high,
                           std::uint64_t drop, std::uint64_t dup)
{
    NetworkConfig network;
    network.min_delay = low;
    network.max_delay = high;
    network.drop_per_mille = drop;
    network.duplicate_per_mille = dup;
    return network;
}

bool same_run(const Simulator &a, const Simulator &b)
{
    if (a.stats().sent != b.stats().sent ||
        a.stats().dropped != b.stats().dropped ||
        a.stats().duplicated != b.stats().duplicated ||
        a.stats().delivered != b.stats().delivered)
    {
        return false;
    }
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (a.node(id).term() != b.node(id).term() ||
            a.node(id).commit_index() != b.node(id).commit_index() ||
            a.node(id).last_log_index() !=
                b.node(id).last_log_index())
        {
            return false;
        }
    }
    return true;
}

void drive(Simulator &sim, int rounds)
{
    sim.run_ticks(100);
    for (int i = 1; i <= rounds; i++)
    {
        std::string key = "k" + std::to_string(i % 4);
        sim.propose_on_leader(
            put(1, i, key, "v" + std::to_string(i)));
        sim.run_ticks(4);
    }
}

} // namespace
