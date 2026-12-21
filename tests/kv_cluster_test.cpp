#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "cluster.h"
#include "kv_helpers.h"
#include "raft_kv/random.h"
#include "raft_kv/state_machine.h"

using raft_kv::LogEntry;
using raft_kv::StateMachine;
using raft_kv_test::Cluster;
using raft_kv_test::del;
using raft_kv_test::put;

namespace
{

StateMachine build(const Cluster &cluster, std::uint64_t id);
bool all_machines_equal(const Cluster &cluster);
std::string value_of(const StateMachine &machine,
                     const std::string &key);

} // namespace

TEST(KvCluster, EveryReplicaEndsWithTheSameData)
{
    Cluster cluster(3, 11);
    cluster.run_ticks(100);
    for (int i = 1; i <= 30; i++)
    {
        std::uint64_t client = 1 + i % 3;
        std::uint64_t sequence = 1 + i / 3;
        std::string key = "k" + std::to_string(i % 5);
        cluster.propose_on_leader(
            put(client, sequence, key, "v" + std::to_string(i)));
        cluster.run_ticks(3);
    }
    cluster.run_ticks(100);
    EXPECT_TRUE(all_machines_equal(cluster));
    EXPECT_EQ(build(cluster, 1).size(), 5u);
}

TEST(KvCluster, RetryAfterAnotherWriteIsSkippedOnEveryReplica)
{
    Cluster cluster(3, 12);
    cluster.run_ticks(100);
    cluster.propose_on_leader(put(1, 1, "k", "one"));
    cluster.propose_on_leader(put(2, 1, "k", "two"));
    cluster.propose_on_leader(put(1, 1, "k", "one"));
    cluster.run_ticks(100);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        StateMachine machine = build(cluster, id);
        EXPECT_EQ(value_of(machine, "k"), "two") << "node " << id;
        EXPECT_EQ(machine.last_sequence(1), 1u);
    }
}

TEST(KvCluster, RetryAfterAFailoverStillRunsOnce)
{
    Cluster cluster(3, 13);
    cluster.run_ticks(100);
    std::uint64_t old_leader = cluster.leader_id();
    ASSERT_NE(old_leader, 0u);
    cluster.propose_on_leader(put(1, 1, "k", "one"));
    cluster.run_ticks(20);

    cluster.isolate(old_leader, true);
    cluster.run_ticks(150);
    ASSERT_TRUE(cluster.propose_on_leader(put(2, 1, "k", "two")));
    ASSERT_TRUE(cluster.propose_on_leader(put(1, 1, "k", "one")));
    cluster.run_ticks(50);

    cluster.isolate(old_leader, false);
    cluster.run_ticks(300);
    EXPECT_TRUE(all_machines_equal(cluster));
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_EQ(value_of(build(cluster, id), "k"), "two")
            << "node " << id;
    }
}

TEST(KvCluster, DeleteIsAppliedEverywhere)
{
    Cluster cluster(3, 14);
    cluster.run_ticks(100);
    cluster.propose_on_leader(put(1, 1, "k", "v"));
    cluster.propose_on_leader(del(1, 2, "k"));
    cluster.run_ticks(100);
    for (std::uint64_t id = 1; id <= 3; id++)
    {
        EXPECT_EQ(build(cluster, id).size(), 0u);
    }
}

TEST(KvCluster, NoOpEntriesDoNotCreateSessionsOrData)
{
    Cluster cluster(3, 15);
    cluster.run_ticks(100);
    StateMachine machine = build(cluster, 1);
    EXPECT_GE(cluster.applied(1).size(), 1u);
    EXPECT_EQ(machine.size(), 0u);
    EXPECT_EQ(machine.session_count(), 0u);
}

TEST(KvCluster, RandomRetriesAndFaultsNeverApplyTwice)
{
    for (std::uint64_t seed = 1; seed <= 40; seed++)
    {
        int size = 3;
        if (seed % 4 == 0)
        {
            size = 5;
        }
        Cluster cluster(size, seed);
        raft_kv::Random random(seed + 5000);
        std::vector<std::string> sent;
        std::uint64_t next_sequence[4] = {0, 0, 0, 0};
        std::uint64_t cut = 0;
        for (int t = 0; t < 300; t++)
        {
            cluster.run_ticks(1);
            if (t % 5 == 0)
            {
                std::string command;
                bool retry =
                    sent.size() > 0 && random.range(0, 4) == 0;
                if (retry)
                {
                    command = sent[random.range(0, sent.size() - 1)];
                }
                else
                {
                    std::uint64_t client = 1 + random.range(0, 2);
                    next_sequence[client]++;
                    std::string key = "k" + std::to_string(t % 4);
                    command = put(client, next_sequence[client], key,
                                  "v" + std::to_string(t));
                    sent.push_back(command);
                }
                cluster.propose_on_leader(command);
            }
            if (t % 37 == 0)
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
        }
        if (cut != 0)
        {
            cluster.isolate(cut, false);
        }
        cluster.run_ticks(400);
        ASSERT_TRUE(cluster.logs_are_equal()) << "seed " << seed;
        ASSERT_TRUE(all_machines_equal(cluster)) << "seed " << seed;

        StateMachine machine = build(cluster, 1);
        StateMachine again = machine;
        for (const LogEntry &entry : cluster.applied(1))
        {
            again.apply(entry.command);
        }
        EXPECT_TRUE(again == machine) << "seed " << seed;
    }
}

namespace
{

StateMachine build(const Cluster &cluster, std::uint64_t id)
{
    StateMachine machine;
    for (const LogEntry &entry : cluster.applied(id))
    {
        machine.apply(entry.command);
    }
    return machine;
}

bool all_machines_equal(const Cluster &cluster)
{
    StateMachine first = build(cluster, 1);
    for (int id = 2; id <= cluster.size(); id++)
    {
        if ((first == build(cluster, id)) == false)
        {
            return false;
        }
    }
    return true;
}

std::string value_of(const StateMachine &machine,
                     const std::string &key)
{
    std::string value;
    if (machine.lookup(key, value) == false)
    {
        return "<missing>";
    }
    return value;
}

} // namespace
