#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "cluster.h"
#include "raft_kv/random.h"

using raft_kv::Role;
using raft_kv_test::Cluster;

namespace
{

void check_safety(const Cluster &cluster);
bool has_command(const Cluster &cluster, std::uint64_t id,
                 const std::string &command);

} // namespace

TEST(Cluster, ThreeNodesElectOneLeader)
{
    Cluster cluster(3, 1);
    cluster.run_ticks(100);
    EXPECT_EQ(cluster.leader_count(), 1);
    std::uint64_t leader = cluster.leader_id();
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_EQ(cluster.node(id).leader_id(), leader);
        EXPECT_EQ(cluster.node(id).term(),
                  cluster.node(leader).term());
    }
}

TEST(Cluster, FiveNodesElectOneLeader)
{
    Cluster cluster(5, 2);
    cluster.run_ticks(150);
    EXPECT_EQ(cluster.leader_count(), 1);
}

TEST(Cluster, SingleNodeClusterWorks)
{
    Cluster cluster(1, 3);
    cluster.run_ticks(40);
    EXPECT_EQ(cluster.leader_count(), 1);
    EXPECT_TRUE(cluster.propose_on_leader("a"));
    EXPECT_TRUE(has_command(cluster, 1, "a"));
}

TEST(Cluster, SameSeedGivesSameLeaderAndTerm)
{
    Cluster a(3, 7);
    Cluster b(3, 7);
    a.run_ticks(100);
    b.run_ticks(100);
    EXPECT_EQ(a.leader_id(), b.leader_id());
    EXPECT_EQ(a.node(a.leader_id()).term(),
              b.node(b.leader_id()).term());
}

TEST(Cluster, ProposalsCommitOnEveryNode)
{
    Cluster cluster(3, 4);
    cluster.run_ticks(100);
    for (int i = 0; i < 5; i++)
    {
        EXPECT_TRUE(
            cluster.propose_on_leader("cmd" + std::to_string(i)));
    }
    cluster.run_ticks(20);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        for (int i = 0; i < 5; i++)
        {
            EXPECT_TRUE(
                has_command(cluster, id, "cmd" + std::to_string(i)));
        }
        EXPECT_EQ(cluster.applied(id).size(), 6u);
    }
    EXPECT_TRUE(cluster.applied_logs_agree());
}

TEST(Cluster, CommandsApplyInProposalOrder)
{
    Cluster cluster(3, 5);
    cluster.run_ticks(100);
    for (int i = 0; i < 10; i++)
    {
        cluster.propose_on_leader("n" + std::to_string(i));
    }
    cluster.run_ticks(20);
    const auto &log = cluster.applied(1);
    ASSERT_EQ(log.size(), 11u);
    for (int i = 0; i < 10; i++)
    {
        EXPECT_EQ(log[i + 1].command, "n" + std::to_string(i));
    }
}

TEST(Cluster, LeaderFailureElectsANewLeader)
{
    Cluster cluster(3, 6);
    cluster.run_ticks(100);
    std::uint64_t old_leader = cluster.leader_id();
    std::uint64_t old_term = cluster.node(old_leader).term();
    cluster.isolate(old_leader, true);
    cluster.run_ticks(100);
    std::uint64_t now = cluster.leader_id();
    EXPECT_NE(now, 0u);
    bool changed = false;
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        bool other = id != old_leader;
        if (other && cluster.node(id).role() == Role::Leader)
        {
            changed = true;
            EXPECT_GT(cluster.node(id).term(), old_term);
        }
    }
    EXPECT_TRUE(changed);
}

TEST(Cluster, CommittedEntriesSurviveAFailover)
{
    Cluster cluster(3, 8);
    cluster.run_ticks(100);
    cluster.propose_on_leader("before1");
    cluster.propose_on_leader("before2");
    cluster.run_ticks(20);
    cluster.isolate(cluster.leader_id(), true);
    cluster.run_ticks(100);
    cluster.propose_on_leader("after");
    cluster.run_ticks(20);
    int checked = 0;
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (has_command(cluster, id, "after"))
        {
            EXPECT_TRUE(has_command(cluster, id, "before1"));
            EXPECT_TRUE(has_command(cluster, id, "before2"));
            checked++;
        }
    }
    EXPECT_EQ(checked, 2);
    EXPECT_TRUE(cluster.applied_logs_agree());
}

TEST(Cluster, OldLeaderStepsDownWhenItReturns)
{
    Cluster cluster(3, 9);
    cluster.run_ticks(100);
    std::uint64_t old_leader = cluster.leader_id();
    cluster.isolate(old_leader, true);
    cluster.run_ticks(100);
    cluster.isolate(old_leader, false);
    cluster.run_ticks(100);
    EXPECT_EQ(cluster.leader_count(), 1);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_EQ(cluster.node(id).term(),
                  cluster.node(cluster.leader_id()).term());
    }
    EXPECT_TRUE(cluster.terms_have_one_leader());
}

TEST(Cluster, IsolatedLeaderCannotCommit)
{
    Cluster cluster(3, 10);
    cluster.run_ticks(100);
    std::uint64_t leader = cluster.leader_id();
    cluster.isolate(leader, true);
    cluster.propose(leader, "lost");
    cluster.run_ticks(20);
    EXPECT_FALSE(has_command(cluster, leader, "lost"));
}

TEST(Cluster, DivergentLogIsRepairedAfterTheLeaderReturns)
{
    Cluster cluster(3, 11);
    cluster.run_ticks(100);
    std::uint64_t old_leader = cluster.leader_id();
    cluster.isolate(old_leader, true);
    cluster.propose(old_leader, "lost1");
    cluster.propose(old_leader, "lost2");
    cluster.run_ticks(100);
    cluster.propose_on_leader("kept");
    cluster.run_ticks(20);
    cluster.isolate(old_leader, false);
    cluster.run_ticks(200);
    EXPECT_TRUE(cluster.logs_are_equal());
    EXPECT_TRUE(has_command(cluster, old_leader, "kept"));
    EXPECT_FALSE(has_command(cluster, old_leader, "lost1"));
    EXPECT_FALSE(has_command(cluster, old_leader, "lost2"));
    check_safety(cluster);
}

TEST(Cluster, NoLeaderWithoutAMajority)
{
    Cluster cluster(3, 12);
    cluster.run_ticks(100);
    std::uint64_t leader = cluster.leader_id();
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        if (id != leader)
        {
            cluster.isolate(id, true);
        }
    }
    cluster.propose(leader, "stuck");
    cluster.run_ticks(60);
    EXPECT_FALSE(has_command(cluster, leader, "stuck"));
}

TEST(Cluster, MinorityFailureKeepsTheClusterWorking)
{
    Cluster cluster(5, 13);
    cluster.run_ticks(150);
    std::uint64_t leader = cluster.leader_id();
    int cut = 0;
    for (std::uint64_t id = 1; id <= 5 && cut < 2; id++)
    {
        if (id != leader)
        {
            cluster.isolate(id, true);
            cut++;
        }
    }
    cluster.propose(leader, "still");
    cluster.run_ticks(20);
    EXPECT_TRUE(has_command(cluster, leader, "still"));
}

TEST(Cluster, RandomFaultsNeverBreakSafety)
{
    for (std::uint64_t seed = 1; seed <= 60; seed++)
    {
        int size = 3;
        if (seed % 3 == 0)
        {
            size = 5;
        }
        Cluster cluster(size, seed);
        raft_kv::Random random(seed + 1000);
        std::uint64_t cut = 0;
        for (int t = 0; t < 400; t++)
        {
            cluster.run_ticks(1);
            if (t % 7 == 0)
            {
                cluster.propose_on_leader("s" + std::to_string(t));
            }
            if (t % 41 == 0)
            {
                if (cut != 0)
                {
                    cluster.isolate(cut, false);
                }
                cut = random.range(0, size);
                if (cut != 0)
                {
                    cluster.isolate(cut, true);
                }
            }
            check_safety(cluster);
            if (::testing::Test::HasFailure())
            {
                FAIL() << "seed " << seed << " tick " << t;
            }
        }
        if (cut != 0)
        {
            cluster.isolate(cut, false);
        }
        cluster.run_ticks(300);
        EXPECT_EQ(cluster.leader_count(), 1) << "seed " << seed;
        EXPECT_TRUE(cluster.logs_are_equal()) << "seed " << seed;
        check_safety(cluster);
    }
}

namespace
{

void check_safety(const Cluster &cluster)
{
    EXPECT_TRUE(cluster.terms_have_one_leader());
    EXPECT_TRUE(cluster.applied_logs_agree());
    EXPECT_TRUE(cluster.logs_match_by_index_and_term());
}

bool has_command(const Cluster &cluster, std::uint64_t id,
                 const std::string &command)
{
    for (const auto &entry : cluster.applied(id))
    {
        if (entry.command == command)
        {
            return true;
        }
    }
    return false;
}

} // namespace
