#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "kv_helpers.h"
#include "raft_kv/simulator.h"

using raft_kv::LogEntry;
using raft_kv::NetworkConfig;
using raft_kv::Simulator;
using raft_kv_test::put;

namespace
{

NetworkConfig make_network(std::uint64_t low, std::uint64_t high,
                           std::uint64_t drop, std::uint64_t dup);
bool same_run(const Simulator &a, const Simulator &b);
void drive(Simulator &sim, int rounds);
bool has_command(const std::vector<LogEntry> &log,
                 const std::string &command);
std::set<std::uint64_t> others(int size, std::uint64_t skip);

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

TEST(SimulatorFaults, CrashedNodeStopsAndTheRestKeepWorking)
{
    Simulator sim(3, 5);
    sim.run_ticks(150);
    std::uint64_t old_leader = sim.leader_id();
    ASSERT_NE(old_leader, 0u);
    sim.crash(old_leader);
    EXPECT_FALSE(sim.is_up(old_leader));
    EXPECT_TRUE(sim.applied(old_leader).empty());
    sim.run_ticks(200);
    std::uint64_t new_leader = sim.leader_id();
    EXPECT_NE(new_leader, 0u);
    EXPECT_NE(new_leader, old_leader);
    EXPECT_TRUE(sim.propose_on_leader(put(1, 1, "k", "v")));
    sim.run_ticks(50);
    EXPECT_TRUE(
        has_command(sim.applied(new_leader), put(1, 1, "k", "v")));
    EXPECT_EQ(sim.violation(), "");
}

TEST(SimulatorFaults, ProposeOnADownNodeFails)
{
    Simulator sim(3, 5);
    sim.run_ticks(150);
    sim.crash(2);
    EXPECT_FALSE(sim.propose(2, put(1, 1, "k", "v")));
}

TEST(SimulatorFaults, RestartKeepsTermVoteAndLogButNotMemory)
{
    Simulator sim(3, 6);
    drive(sim, 5);
    sim.run_ticks(50);
    std::uint64_t id = 1;
    if (sim.leader_id() == 1)
    {
        id = 2;
    }
    std::uint64_t term = sim.node(id).term();
    std::uint64_t vote = sim.node(id).voted_for();
    std::uint64_t last = sim.node(id).last_log_index();
    ASSERT_GT(last, 0u);
    sim.crash(id);
    sim.restart(id);
    EXPECT_TRUE(sim.is_up(id));
    EXPECT_EQ(sim.node(id).term(), term);
    EXPECT_EQ(sim.node(id).voted_for(), vote);
    EXPECT_EQ(sim.node(id).last_log_index(), last);
    EXPECT_EQ(sim.node(id).commit_index(), 0u);
    EXPECT_EQ(sim.node(id).role(), raft_kv::Role::Follower);
    EXPECT_TRUE(sim.applied(id).empty());
}

TEST(SimulatorFaults, RestartedNodeCatchesUpAndAppliesAgain)
{
    Simulator sim(3, 7);
    sim.run_ticks(150);
    std::uint64_t down = 3;
    if (sim.leader_id() == 3)
    {
        down = 2;
    }
    sim.crash(down);
    for (int i = 1; i <= 10; i++)
    {
        sim.propose_on_leader(put(1, i, "k", std::to_string(i)));
        sim.run_ticks(4);
    }
    sim.restart(down);
    sim.run_ticks(200);
    EXPECT_TRUE(sim.logs_are_equal());
    std::uint64_t other = 1;
    if (down == 1)
    {
        other = 3;
    }
    EXPECT_EQ(sim.applied(down).size(), sim.applied(other).size());
    EXPECT_EQ(sim.violation(), "");
}

TEST(SimulatorFaults, CommittedEntrySurvivesLosingTheLeader)
{
    Simulator sim(3, 8);
    sim.run_ticks(150);
    std::string command = put(1, 1, "k", "kept");
    ASSERT_TRUE(sim.propose_on_leader(command));
    sim.run_ticks(30);
    std::uint64_t old_leader = sim.leader_id();
    ASSERT_TRUE(has_command(sim.applied(old_leader), command));
    sim.crash(old_leader);
    sim.run_ticks(200);
    std::uint64_t new_leader = sim.leader_id();
    ASSERT_NE(new_leader, 0u);
    EXPECT_TRUE(has_command(sim.node(new_leader).log(), command));
    sim.restart(old_leader);
    sim.run_ticks(200);
    EXPECT_TRUE(sim.logs_are_equal());
    EXPECT_EQ(sim.violation(), "");
}

TEST(SimulatorFaults, MinorityLeaderCannotCommitAndLosesItsEntry)
{
    Simulator sim(3, 9);
    sim.run_ticks(150);
    std::uint64_t old_leader = sim.leader_id();
    ASSERT_NE(old_leader, 0u);
    std::set<std::uint64_t> alone = {old_leader};
    sim.partition({alone, others(3, old_leader)});
    EXPECT_TRUE(sim.is_partitioned());
    std::string lost = put(1, 1, "k", "lost");
    sim.propose(old_leader, lost);
    sim.run_ticks(200);
    EXPECT_FALSE(has_command(sim.applied(old_leader), lost));
    std::uint64_t new_leader = sim.leader_id();
    EXPECT_NE(new_leader, old_leader);
    EXPECT_GT(sim.node(new_leader).term(), 0u);
    sim.propose(new_leader, put(2, 1, "k", "won"));
    sim.run_ticks(50);
    sim.heal();
    sim.run_ticks(300);
    EXPECT_TRUE(sim.logs_are_equal());
    EXPECT_FALSE(has_command(sim.node(1).log(), lost));
    EXPECT_TRUE(
        has_command(sim.node(1).log(), put(2, 1, "k", "won")));
    EXPECT_EQ(sim.violation(), "");
    EXPECT_GT(sim.stats().lost, 0u);
}

TEST(SimulatorFaults, MajorityPartitionKeepsCommitting)
{
    Simulator sim(5, 10);
    sim.run_ticks(200);
    std::set<std::uint64_t> small = {4, 5};
    std::set<std::uint64_t> big = {1, 2, 3};
    sim.partition({big, small});
    sim.run_ticks(300);
    std::uint64_t leader = sim.leader_id();
    ASSERT_NE(leader, 0u);
    ASSERT_TRUE(big.count(leader) == 1);
    std::string command = put(1, 1, "k", "v");
    sim.propose(leader, command);
    sim.run_ticks(50);
    EXPECT_TRUE(has_command(sim.applied(leader), command));
    EXPECT_FALSE(has_command(sim.applied(4), command));
    sim.heal();
    sim.run_ticks(300);
    EXPECT_TRUE(has_command(sim.applied(4), command));
    EXPECT_TRUE(sim.logs_are_equal());
}

TEST(SimulatorFaults, SplitIntoSinglesHasNoLeaderUntilHealed)
{
    Simulator sim(3, 11);
    std::set<std::uint64_t> a = {1};
    std::set<std::uint64_t> b = {2};
    std::set<std::uint64_t> c = {3};
    sim.partition({a, b, c});
    sim.run_ticks(300);
    EXPECT_EQ(sim.leader_id(), 0u);
    sim.heal();
    EXPECT_FALSE(sim.is_partitioned());
    sim.run_ticks(300);
    EXPECT_NE(sim.leader_id(), 0u);
    EXPECT_EQ(sim.violation(), "");
}

TEST(SimulatorFaults, CrashAndRestartAreCounted)
{
    Simulator sim(3, 12);
    sim.run_ticks(100);
    sim.crash(1);
    sim.crash(1);
    EXPECT_EQ(sim.down_count(), 1);
    sim.restart(1);
    sim.restart(1);
    EXPECT_EQ(sim.down_count(), 0);
    EXPECT_EQ(sim.stats().crashes, 1u);
    EXPECT_EQ(sim.stats().restarts, 1u);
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

bool has_command(const std::vector<LogEntry> &log,
                 const std::string &command)
{
    for (const LogEntry &entry : log)
    {
        if (entry.command == command)
        {
            return true;
        }
    }
    return false;
}

std::set<std::uint64_t> others(int size, std::uint64_t skip)
{
    std::set<std::uint64_t> result;
    for (std::uint64_t id = 1; id <= (std::uint64_t)size; id++)
    {
        if (id != skip)
        {
            result.insert(id);
        }
    }
    return result;
}

} // namespace
