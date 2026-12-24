#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "campaign.h"
#include "kv_helpers.h"
#include "raft_kv/simulator.h"

using raft_kv::FaultPlan;
using raft_kv::LogEntry;
using raft_kv::NetworkConfig;
using raft_kv::Simulator;
using raft_kv_test::put;
using raft_kv_test::seed_count;

namespace
{

NetworkConfig make_network(std::uint64_t low, std::uint64_t high,
                           std::uint64_t drop, std::uint64_t dup);
bool same_run(const Simulator &a, const Simulator &b);
void drive(Simulator &sim, int rounds);
FaultPlan make_plan(int max_down);
void run_campaign(Simulator &sim, int rounds, const FaultPlan &plan);
std::string finish_and_check(Simulator &sim);
bool has_settled(const Simulator &sim);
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

TEST(SimulatorCampaign, ThreeNodesSurviveRandomFaultsOver100Seeds)
{
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(100); seed++)
    {
        Simulator sim(3, seed, make_network(0, 6, 50, 50));
        run_campaign(sim, 60, make_plan(1));
        EXPECT_EQ(sim.violation(), "") << "seed " << seed;
        EXPECT_TRUE(sim.logs_match_by_index_and_term())
            << "seed " << seed;
        EXPECT_EQ(finish_and_check(sim), "") << "seed " << seed;
    }
}

TEST(SimulatorCampaign, FiveNodesSurviveRandomFaultsOver40Seeds)
{
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(40); seed++)
    {
        Simulator sim(5, seed, make_network(0, 6, 50, 50));
        run_campaign(sim, 60, make_plan(2));
        EXPECT_EQ(sim.violation(), "") << "seed " << seed;
        EXPECT_TRUE(sim.logs_match_by_index_and_term())
            << "seed " << seed;
        EXPECT_EQ(finish_and_check(sim), "") << "seed " << seed;
    }
}

TEST(SimulatorCampaign, TheFaultsReallyHappen)
{
    std::uint64_t crashes = 0;
    std::uint64_t restarts = 0;
    std::uint64_t partitions = 0;
    std::uint64_t lost = 0;
    for (std::uint64_t seed = 1; seed <= 20; seed++)
    {
        Simulator sim(3, seed, make_network(0, 6, 50, 50));
        run_campaign(sim, 60, make_plan(1));
        crashes += sim.stats().crashes;
        restarts += sim.stats().restarts;
        partitions += sim.stats().partitions;
        lost += sim.stats().lost;
    }
    EXPECT_GT(crashes, 20u);
    EXPECT_GT(restarts, 10u);
    EXPECT_GT(partitions, 20u);
    EXPECT_GT(lost, 100u);
}

TEST(SimulatorCampaign, NeverMoreNodesDownThanThePlanAllows)
{
    Simulator sim(5, 3, make_network(0, 3, 0, 0));
    FaultPlan plan = make_plan(2);
    plan.crash_per_mille = 500;
    plan.restart_per_mille = 5;
    for (int i = 0; i < 300; i++)
    {
        sim.run_ticks_with_faults(1, plan);
        EXPECT_LE(sim.down_count(), 2);
    }
    EXPECT_EQ(sim.down_count(), 2);
}

TEST(SimulatorCampaign, SameSeedReplaysTheSameFaults)
{
    NetworkConfig network = make_network(0, 6, 50, 50);
    Simulator a(3, 17, network);
    Simulator b(3, 17, network);
    run_campaign(a, 60, make_plan(1));
    run_campaign(b, 60, make_plan(1));
    EXPECT_TRUE(same_run(a, b));
    EXPECT_EQ(a.stats().crashes, b.stats().crashes);
    EXPECT_EQ(a.stats().partitions, b.stats().partitions);
    EXPECT_EQ(a.stats().lost, b.stats().lost);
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

FaultPlan make_plan(int max_down)
{
    FaultPlan plan;
    plan.partition_per_mille = 20;
    plan.heal_per_mille = 40;
    plan.crash_per_mille = 15;
    plan.restart_per_mille = 40;
    plan.max_down = max_down;
    return plan;
}

void run_campaign(Simulator &sim, int rounds, const FaultPlan &plan)
{
    sim.run_ticks_with_faults(100, plan);
    for (int i = 1; i <= rounds; i++)
    {
        std::string key = "k" + std::to_string(i % 4);
        sim.propose_on_leader(
            put(1, i, key, "v" + std::to_string(i)));
        sim.run_ticks_with_faults(5, plan);
    }
}

bool has_settled(const Simulator &sim)
{
    if (sim.leader_id() == 0 || sim.logs_are_equal() == false)
    {
        return false;
    }
    for (std::uint64_t id = 2; id <= (std::uint64_t)sim.size(); id++)
    {
        if (sim.applied(id).size() != sim.applied(1).size())
        {
            return false;
        }
    }
    return true;
}

std::string finish_and_check(Simulator &sim)
{
    sim.recover_everything();
    sim.run_ticks(400);
    for (int waited = 0; waited < 1000 && sim.leader_id() == 0;
         waited += 10)
    {
        sim.run_ticks(10);
    }
    if (sim.leader_id() == 0)
    {
        return "no leader after recovery";
    }
    sim.propose_on_leader(put(2, 1, "final", "value"));
    sim.run_ticks(100);
    for (int waited = 0; waited < 2000 && has_settled(sim) == false;
         waited += 10)
    {
        sim.run_ticks(10);
    }
    if (sim.logs_are_equal() == false)
    {
        return "logs differ after recovery";
    }
    if (sim.violation() != "")
    {
        return sim.violation();
    }
    if (has_settled(sim) == false)
    {
        return "applied counts differ after recovery";
    }
    return "";
}

} // namespace
