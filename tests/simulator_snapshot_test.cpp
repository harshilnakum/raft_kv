#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>

#include "kv_helpers.h"
#include "raft_kv/simulator.h"

using raft_kv::NetworkConfig;
using raft_kv::NodeSettings;
using raft_kv::Simulator;
using raft_kv_test::put;

namespace
{

NodeSettings every(std::uint64_t count);
std::uint64_t elect(Simulator &sim);
void write_keys(Simulator &sim, std::uint64_t first,
                std::uint64_t last);

} // namespace

TEST(SimSnapshot, EntriesAreCompactedAfterEnoughAreApplied)
{
    Simulator sim(3, 1, NetworkConfig(), every(5));
    elect(sim);
    write_keys(sim, 1, 30);
    sim.run_ticks(50);
    EXPECT_EQ(sim.violation(), "");
    EXPECT_GT(sim.stats().snapshots_taken, 0u);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_GE(sim.node(id).snapshot_index(), 20u) << id;
        EXPECT_LT(sim.node(id).log().size(), 15u) << id;
    }
    EXPECT_TRUE(sim.state_machines_agree());
    EXPECT_TRUE(sim.logs_are_equal());
}

TEST(SimSnapshot, NothingIsCompactedWhenTheSettingIsZero)
{
    Simulator sim(3, 1);
    elect(sim);
    write_keys(sim, 1, 30);
    sim.run_ticks(50);
    EXPECT_EQ(sim.stats().snapshots_taken, 0u);
    EXPECT_EQ(sim.stats().snapshots_installed, 0u);
    EXPECT_EQ(sim.node(1).snapshot_index(), 0u);
    EXPECT_GE(sim.node(1).log().size(), 30u);
}

TEST(SimSnapshot, ASnapshotNeverPassesTheAppliedIndex)
{
    Simulator sim(3, 2, NetworkConfig(), every(3));
    elect(sim);
    for (std::uint64_t i = 1; i <= 40; i++)
    {
        write_keys(sim, i, i);
        sim.run_ticks(2);
        for (std::uint64_t id = 1; id <= 3; id++)
        {
            EXPECT_LE(sim.node(id).snapshot_index(),
                      sim.applied_index(id));
            EXPECT_LE(sim.applied_index(id),
                      sim.node(id).commit_index());
        }
    }
    EXPECT_EQ(sim.violation(), "");
}

TEST(SimSnapshot, ACrashedNodeCatchesUpWithAnInstalledSnapshot)
{
    Simulator sim(3, 3, NetworkConfig(), every(5));
    std::uint64_t leader = elect(sim);
    std::uint64_t down = leader % 3 + 1;
    sim.crash(down);
    write_keys(sim, 1, 40);
    sim.run_ticks(50);
    ASSERT_GT(sim.node(leader).snapshot_index(), 0u);

    sim.restart(down);
    sim.run_ticks(300);
    EXPECT_EQ(sim.violation(), "");
    EXPECT_GE(sim.stats().snapshots_installed, 1u);
    EXPECT_GT(sim.node(down).snapshot_index(), 0u);
    EXPECT_EQ(sim.applied_index(down), sim.applied_index(leader));
    EXPECT_TRUE(sim.machine(down) == sim.machine(leader));
    EXPECT_TRUE(sim.logs_are_equal());
    EXPECT_TRUE(sim.state_machines_agree());
}

TEST(SimSnapshot, AnIsolatedNodeCatchesUpAfterTheHeal)
{
    Simulator sim(3, 4, NetworkConfig(), every(5));
    std::uint64_t leader = elect(sim);
    std::uint64_t lonely = leader % 3 + 1;
    std::set<std::uint64_t> rest = {1, 2, 3};
    rest.erase(lonely);
    sim.partition({{lonely}, rest});
    write_keys(sim, 1, 40);
    sim.run_ticks(50);
    EXPECT_LT(sim.applied_index(lonely), 10u);

    sim.heal();
    sim.run_ticks(300);
    EXPECT_EQ(sim.violation(), "");
    EXPECT_GE(sim.stats().snapshots_installed, 1u);
    EXPECT_EQ(sim.applied_index(lonely),
              sim.applied_index(sim.leader_id()));
    EXPECT_TRUE(sim.state_machines_agree());
}

TEST(SimSnapshot, RestartingEveryNodeRestoresFromTheDiskSnapshot)
{
    Simulator sim(3, 5, NetworkConfig(), every(5));
    elect(sim);
    write_keys(sim, 1, 30);
    sim.run_ticks(60);
    std::uint64_t before = sim.node(1).snapshot_index();
    ASSERT_GT(before, 0u);

    for (std::uint64_t id = 1; id <= 3; id++)
    {
        sim.crash(id);
        EXPECT_EQ(sim.applied_index(id), 0u);
        EXPECT_EQ(sim.machine(id).size(), 0u);
    }
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        sim.restart(id);
        EXPECT_GT(sim.applied_index(id), 0u) << id;
        EXPECT_GT(sim.machine(id).size(), 0u) << id;
        EXPECT_EQ(sim.node(id).commit_index(),
                  sim.node(id).snapshot_index());
    }
    sim.run_ticks(300);
    write_keys(sim, 31, 40);
    sim.run_ticks(100);
    EXPECT_EQ(sim.violation(), "");
    EXPECT_GE(sim.node(1).snapshot_index(), before);
    EXPECT_TRUE(sim.state_machines_agree());
    EXPECT_TRUE(sim.logs_are_equal());
}

TEST(SimSnapshot, TheMachinesHoldTheSameKeysAsTheLeader)
{
    Simulator sim(5, 6, NetworkConfig(), every(4));
    elect(sim);
    write_keys(sim, 1, 25);
    sim.run_ticks(80);
    std::uint64_t leader = sim.leader_id();
    ASSERT_NE(leader, 0u);
    for (std::uint64_t id = 1; id <= 5; id++)
    {
        EXPECT_EQ(sim.machine(id).snapshot(),
                  sim.machine(leader).snapshot())
            << id;
    }
}

TEST(SimSnapshot, ADownNodeKeepsNoMachineState)
{
    Simulator sim(3, 7, NetworkConfig(), every(5));
    elect(sim);
    write_keys(sim, 1, 10);
    sim.run_ticks(30);
    sim.crash(1);
    EXPECT_EQ(sim.applied_index(1), 0u);
    EXPECT_EQ(sim.machine(1).size(), 0u);
}

namespace
{

NodeSettings every(std::uint64_t count)
{
    NodeSettings settings;
    settings.snapshot_every = count;
    return settings;
}

std::uint64_t elect(Simulator &sim)
{
    sim.run_ticks(200);
    return sim.leader_id();
}

void write_keys(Simulator &sim, std::uint64_t first,
                std::uint64_t last)
{
    for (std::uint64_t i = first; i <= last; i++)
    {
        std::string key = "k" + std::to_string(i % 6);
        sim.propose_on_leader(
            put(1, i, key, "v" + std::to_string(i)));
        sim.run_ticks(3);
    }
}

} // namespace
