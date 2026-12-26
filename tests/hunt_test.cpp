#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "campaign.h"
#include "kv_helpers.h"
#include "raft_kv/linearizability.h"
#include "raft_kv/random.h"
#include "raft_kv/simulator.h"

using raft_kv::check_linearizable;
using raft_kv::FaultPlan;
using raft_kv::NetworkConfig;
using raft_kv::NodeSettings;
using raft_kv::Random;
using raft_kv::Simulator;
using raft_kv::Verdict;
using raft_kv_test::Client;
using raft_kv_test::drive_clients;
using raft_kv_test::make_clients;
using raft_kv_test::seed_count;

namespace
{

struct Hunt
{
    int size = 3;
    NetworkConfig network;
    NodeSettings settings;
    FaultPlan plan;
    int clients = 3;
    int rounds = 80;
    std::uint64_t stale_retry_per_mille = 0;
    std::uint64_t read_per_mille = 0;
};

Hunt leader_crash_hunt();
Hunt slow_network_hunt();
Hunt stale_retry_hunt();
Hunt snapshot_hunt();
Hunt snapshot_crash_hunt();
Hunt read_partition_hunt();
Hunt read_crash_hunt();
std::string run_hunt(const Hunt &hunt, std::uint64_t seed,
                     Simulator &sim);

} // namespace

TEST(Hunt, ClustersWithTinyBatchesSurviveLeaderCrashes)
{
    Hunt hunt = leader_crash_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(300); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, SlowNetworksKeepTheHistoryLinearizable)
{
    Hunt hunt = slow_network_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(100); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, StaleRetriesNeverRunTwice)
{
    Hunt hunt = stale_retry_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(100); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, SnapshotsKeepEveryNodeInStep)
{
    Hunt hunt = snapshot_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(200); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, SnapshotsSurviveCrashesOfEveryKind)
{
    Hunt hunt = snapshot_crash_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(200); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, TheSnapshotHuntsReallyTakeAndInstallSnapshots)
{
    std::uint64_t taken = 0;
    std::uint64_t installed = 0;
    std::uint64_t restarts = 0;
    for (std::uint64_t seed = 1; seed <= 20; seed++)
    {
        Hunt hunt = snapshot_hunt();
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        run_hunt(hunt, seed, sim);
        taken += sim.stats().snapshots_taken;
        installed += sim.stats().snapshots_installed;
        Hunt crashy = snapshot_crash_hunt();
        Simulator other(crashy.size, seed, crashy.network,
                        crashy.settings);
        run_hunt(crashy, seed, other);
        taken += other.stats().snapshots_taken;
        installed += other.stats().snapshots_installed;
        restarts += other.stats().restarts;
    }
    EXPECT_GT(taken, 200u);
    EXPECT_GT(installed, 20u);
    EXPECT_GT(restarts, 50u);
}

TEST(Hunt, ReadsStayLinearizableAcrossPartitions)
{
    Hunt hunt = read_partition_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(200); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, ReadsStayLinearizableAcrossCrashesAndSnapshots)
{
    Hunt hunt = read_crash_hunt();
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(200); seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        EXPECT_EQ(run_hunt(hunt, seed, sim), "") << "seed " << seed;
    }
}

TEST(Hunt, TheReadHuntsReallyServeReadsAndRefuseSome)
{
    std::uint64_t served = 0;
    std::uint64_t failed = 0;
    std::uint64_t refused = 0;
    for (std::uint64_t seed = 1; seed <= 20; seed++)
    {
        Hunt hunt = read_partition_hunt();
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        run_hunt(hunt, seed, sim);
        served += sim.stats().reads_served;
        failed += sim.stats().reads_failed;
        refused += sim.stats().reads_refused;
    }
    EXPECT_GT(served, 200u);
    EXPECT_GT(failed + refused, 10u);
}

TEST(Liveness, AHealthyClusterKeepsItsLeader)
{
    NetworkConfig network;
    network.max_delay = 3;
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(60); seed++)
    {
        int size = 3 + 2 * (seed % 2);
        Simulator sim(size, seed, network);
        sim.run_ticks(300);
        std::uint64_t leader = sim.leader_id();
        ASSERT_NE(leader, 0u) << "seed " << seed;
        std::uint64_t term = sim.node(leader).term();
        sim.run_ticks(1000);
        EXPECT_EQ(sim.leader_id(), leader) << "seed " << seed;
        EXPECT_EQ(sim.node(leader).term(), term) << "seed " << seed;
    }
}

TEST(Liveness, AMajorityKeepsCommittingWithOneNodeDown)
{
    NetworkConfig network;
    network.max_delay = 3;
    for (std::uint64_t seed = 1;
         seed <= (std::uint64_t)seed_count(40); seed++)
    {
        Simulator sim(3, seed, network);
        sim.run_ticks(300);
        std::uint64_t leader = sim.leader_id();
        ASSERT_NE(leader, 0u) << "seed " << seed;
        std::uint64_t down = leader % 3 + 1;
        sim.crash(down);
        std::size_t before = sim.applied(leader).size();
        for (std::uint64_t i = 1; i <= 10; i++)
        {
            sim.propose_on_leader(
                raft_kv_test::put(1, i, "k", std::to_string(i)));
            sim.run_ticks(5);
        }
        sim.run_ticks(100);
        EXPECT_EQ(sim.leader_id(), leader) << "seed " << seed;
        EXPECT_EQ(sim.applied(leader).size(), before + 10)
            << "seed " << seed;
    }
}

TEST(Hunt, TheLeaderCrashHuntReallyCrashesLeaders)
{
    Hunt hunt = leader_crash_hunt();
    std::uint64_t leader_crashes = 0;
    std::uint64_t elections = 0;
    for (std::uint64_t seed = 1; seed <= 20; seed++)
    {
        Simulator sim(hunt.size, seed, hunt.network, hunt.settings);
        run_hunt(hunt, seed, sim);
        leader_crashes += sim.stats().leader_crashes;
        elections += sim.node(1).term();
    }
    EXPECT_GT(leader_crashes, 50u);
    EXPECT_GT(elections, 200u);
}

namespace
{

Hunt leader_crash_hunt()
{
    Hunt hunt;
    hunt.size = 5;
    hunt.network.max_delay = 2;
    hunt.network.drop_per_mille = 150;
    hunt.network.duplicate_per_mille = 30;
    hunt.settings.max_entries_per_message = 1;
    hunt.plan.partition_per_mille = 10;
    hunt.plan.heal_per_mille = 40;
    hunt.plan.crash_per_mille = 10;
    hunt.plan.crash_leader_per_mille = 100;
    hunt.plan.restart_per_mille = 30;
    hunt.plan.max_down = 2;
    hunt.clients = 4;
    hunt.rounds = 200;
    return hunt;
}

Hunt slow_network_hunt()
{
    Hunt hunt;
    hunt.size = 5;
    hunt.network.max_delay = 60;
    hunt.network.drop_per_mille = 50;
    hunt.network.duplicate_per_mille = 300;
    hunt.plan.partition_per_mille = 10;
    hunt.plan.heal_per_mille = 40;
    hunt.plan.crash_per_mille = 10;
    hunt.plan.crash_leader_per_mille = 30;
    hunt.plan.restart_per_mille = 30;
    hunt.plan.max_down = 2;
    hunt.clients = 4;
    hunt.rounds = 120;
    return hunt;
}

Hunt stale_retry_hunt()
{
    Hunt hunt;
    hunt.size = 3;
    hunt.network.max_delay = 6;
    hunt.network.drop_per_mille = 50;
    hunt.network.duplicate_per_mille = 50;
    hunt.plan.partition_per_mille = 20;
    hunt.plan.heal_per_mille = 40;
    hunt.plan.crash_per_mille = 15;
    hunt.plan.restart_per_mille = 40;
    hunt.plan.max_down = 1;
    hunt.stale_retry_per_mille = 400;
    return hunt;
}

Hunt snapshot_hunt()
{
    Hunt hunt;
    hunt.size = 5;
    hunt.network.max_delay = 3;
    hunt.network.drop_per_mille = 100;
    hunt.network.duplicate_per_mille = 40;
    hunt.settings.max_entries_per_message = 2;
    hunt.settings.snapshot_every = 6;
    hunt.plan.partition_per_mille = 20;
    hunt.plan.heal_per_mille = 30;
    hunt.plan.crash_per_mille = 10;
    hunt.plan.crash_leader_per_mille = 40;
    hunt.plan.restart_per_mille = 25;
    hunt.plan.max_down = 2;
    hunt.clients = 3;
    hunt.rounds = 80;
    return hunt;
}

Hunt snapshot_crash_hunt()
{
    Hunt hunt;
    hunt.size = 3;
    hunt.network.max_delay = 6;
    hunt.network.drop_per_mille = 60;
    hunt.network.duplicate_per_mille = 60;
    hunt.settings.snapshot_every = 3;
    hunt.plan.partition_per_mille = 10;
    hunt.plan.heal_per_mille = 40;
    hunt.plan.crash_per_mille = 40;
    hunt.plan.crash_leader_per_mille = 40;
    hunt.plan.restart_per_mille = 40;
    hunt.plan.max_down = 1;
    hunt.clients = 3;
    hunt.rounds = 80;
    hunt.stale_retry_per_mille = 200;
    return hunt;
}

Hunt read_partition_hunt()
{
    Hunt hunt;
    hunt.size = 5;
    hunt.network.max_delay = 5;
    hunt.network.drop_per_mille = 40;
    hunt.plan.partition_per_mille = 30;
    hunt.plan.heal_per_mille = 30;
    hunt.plan.crash_per_mille = 0;
    hunt.clients = 3;
    hunt.rounds = 80;
    hunt.read_per_mille = 700;
    return hunt;
}

Hunt read_crash_hunt()
{
    Hunt hunt = snapshot_crash_hunt();
    hunt.read_per_mille = 700;
    return hunt;
}

std::string run_hunt(const Hunt &hunt, std::uint64_t seed,
                     Simulator &sim)
{
    Random random(seed * 15485863);
    std::vector<Client> clients = make_clients(hunt.clients);
    sim.run_ticks_with_faults(100, hunt.plan);
    drive_clients(sim, clients, random, hunt.rounds, hunt.plan,
                  hunt.stale_retry_per_mille, hunt.read_per_mille);
    sim.recover_everything();
    sim.run_ticks(600);
    if (sim.violation() != "")
    {
        return sim.violation();
    }
    if (sim.state_machines_agree() == false)
    {
        return "state machines disagree";
    }
    raft_kv::CheckResult result = check_linearizable(sim.history());
    if (result.verdict != Verdict::Linearizable)
    {
        return "not linearizable: " + result.detail;
    }
    return "";
}

} // namespace
