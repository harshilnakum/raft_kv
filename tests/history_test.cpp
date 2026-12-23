#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "kv_helpers.h"
#include "raft_kv/linearizability.h"
#include "raft_kv/random.h"
#include "raft_kv/simulator.h"

using raft_kv::check_linearizable;
using raft_kv::CommandType;
using raft_kv::FaultPlan;
using raft_kv::History;
using raft_kv::NetworkConfig;
using raft_kv::Operation;
using raft_kv::Random;
using raft_kv::Simulator;
using raft_kv::Status;
using raft_kv::Verdict;
using raft_kv_test::del;
using raft_kv_test::get;
using raft_kv_test::put;

namespace
{

struct Client
{
    std::uint64_t id = 0;
    std::uint64_t sequence = 0;
    std::string command;
};

NetworkConfig make_network();
FaultPlan make_plan(int max_down);
std::set<std::uint64_t> others(int size, std::uint64_t skip);
const Operation *find_op(const History &history, std::uint64_t client,
                         std::uint64_t sequence);
std::string next_command(Random &random, Client &client);
void drive_clients(Simulator &sim, std::vector<Client> &clients,
                   Random &random, int rounds, const FaultPlan &plan);
std::uint64_t pick_follower(const Simulator &sim);

} // namespace

TEST(History, ProposingOnAFollowerRecordsNothing)
{
    Simulator sim(3, 1);
    sim.run_ticks(150);
    ASSERT_NE(sim.leader_id(), 0u);
    sim.propose(pick_follower(sim), put(1, 1, "k", "v"));
    EXPECT_TRUE(sim.history().empty());
}

TEST(History, ProposingOnADownNodeRecordsNothing)
{
    Simulator sim(3, 1);
    sim.run_ticks(150);
    std::uint64_t id = pick_follower(sim);
    sim.crash(id);
    EXPECT_FALSE(sim.propose(id, put(1, 1, "k", "v")));
    EXPECT_TRUE(sim.history().empty());
}

TEST(History, ALeaderProposalIsRecordedAndCompletes)
{
    Simulator sim(3, 1);
    sim.run_ticks(150);
    std::uint64_t before = sim.now();
    ASSERT_TRUE(sim.propose_on_leader(put(1, 1, "k", "v")));
    ASSERT_EQ(sim.history().size(), 1u);
    EXPECT_FALSE(sim.history()[0].completed);
    EXPECT_EQ(sim.history()[0].invoke, before);
    sim.run_ticks(50);

    const Operation &op = sim.history()[0];
    EXPECT_TRUE(op.completed);
    EXPECT_EQ(op.client_id, 1u);
    EXPECT_EQ(op.sequence, 1u);
    EXPECT_EQ(op.type, CommandType::Put);
    EXPECT_EQ(op.key, "k");
    EXPECT_EQ(op.input, "v");
    EXPECT_EQ(op.status, Status::Ok);
    EXPECT_GE(op.response, op.invoke);
}

TEST(History, ReadsAndDeletesCarryTheirReplies)
{
    Simulator sim(3, 2);
    sim.run_ticks(150);
    sim.propose_on_leader(put(1, 1, "k", "v"));
    sim.run_ticks(30);
    sim.propose_on_leader(get(1, 2, "k"));
    sim.run_ticks(30);
    sim.propose_on_leader(del(1, 3, "k"));
    sim.run_ticks(30);
    sim.propose_on_leader(get(1, 4, "k"));
    sim.run_ticks(30);

    const History &h = sim.history();
    ASSERT_EQ(h.size(), 4u);
    EXPECT_EQ(find_op(h, 1, 2)->status, Status::Ok);
    EXPECT_EQ(find_op(h, 1, 2)->output, "v");
    EXPECT_EQ(find_op(h, 1, 3)->status, Status::Ok);
    EXPECT_EQ(find_op(h, 1, 4)->status, Status::NotFound);
    EXPECT_EQ(check_linearizable(h).verdict, Verdict::Linearizable);
}

TEST(History, ARetriedCommandIsOneOperation)
{
    Simulator sim(3, 3);
    sim.run_ticks(150);
    std::string command = put(1, 1, "k", "v");
    sim.propose_on_leader(command);
    sim.run_ticks(3);
    sim.propose_on_leader(command);
    sim.run_ticks(60);
    ASSERT_EQ(sim.history().size(), 1u);
    EXPECT_TRUE(sim.history()[0].completed);
}

TEST(History, ABadCommandIsNotRecorded)
{
    Simulator sim(3, 3);
    sim.run_ticks(150);
    ASSERT_TRUE(sim.propose_on_leader("not a command"));
    sim.run_ticks(60);
    EXPECT_TRUE(sim.history().empty());
}

TEST(History, AStaleLeadersWriteStaysPendingUntilARetryLands)
{
    Simulator sim(3, 4);
    sim.run_ticks(150);
    std::uint64_t old_leader = sim.leader_id();
    ASSERT_NE(old_leader, 0u);

    sim.partition({{old_leader}, others(3, old_leader)});
    std::string command = put(1, 1, "k", "v");
    ASSERT_TRUE(sim.propose(old_leader, command));
    sim.run_ticks(400);
    ASSERT_EQ(sim.history().size(), 1u);
    EXPECT_FALSE(sim.history()[0].completed);
    EXPECT_NE(sim.leader_id(), old_leader);

    std::uint64_t at = sim.now();
    ASSERT_TRUE(sim.propose_on_leader(command));
    sim.run_ticks(60);
    ASSERT_EQ(sim.history().size(), 1u);
    EXPECT_TRUE(sim.history()[0].completed);
    EXPECT_GT(sim.history()[0].response, at);
    EXPECT_LT(sim.history()[0].invoke, at);
    EXPECT_EQ(sim.violation(), "");
}

TEST(History, AReadOfAnOldValueAfterANewWriteIsCaught)
{
    Simulator sim(3, 5);
    sim.run_ticks(150);
    std::uint64_t old_leader = sim.leader_id();
    sim.propose_on_leader(put(1, 1, "k", "old"));
    sim.run_ticks(60);

    sim.partition({{old_leader}, others(3, old_leader)});
    sim.run_ticks(400);
    ASSERT_NE(sim.leader_id(), old_leader);
    sim.propose_on_leader(put(1, 2, "k", "new"));
    sim.run_ticks(60);

    History h = sim.history();
    ASSERT_EQ(h.size(), 2u);
    ASSERT_TRUE(h[1].completed);
    EXPECT_EQ(check_linearizable(h).verdict, Verdict::Linearizable);

    Operation read;
    read.client_id = 2;
    read.sequence = 1;
    read.type = CommandType::Get;
    read.key = "k";
    read.invoke = h[1].response + 1;
    read.completed = true;
    read.response = read.invoke + 1;
    read.status = Status::Ok;

    History stale = h;
    read.output = "old";
    stale.push_back(read);
    raft_kv::CheckResult bad = check_linearizable(stale);
    EXPECT_EQ(bad.verdict, Verdict::NotLinearizable);
    EXPECT_EQ(bad.key, "k");

    History fresh = h;
    read.output = "new";
    fresh.push_back(read);
    EXPECT_EQ(check_linearizable(fresh).verdict,
              Verdict::Linearizable);
}

TEST(HistoryCampaign, ThreeNodesStayLinearizableOver100Seeds)
{
    for (std::uint64_t seed = 1; seed <= 100; seed++)
    {
        Simulator sim(3, seed, make_network());
        Random random(seed * 7919);
        std::vector<Client> clients(3);
        for (std::uint64_t i = 0; i < 3; i++)
        {
            clients[i].id = i + 1;
        }
        FaultPlan plan = make_plan(1);
        sim.run_ticks_with_faults(100, plan);
        drive_clients(sim, clients, random, 60, plan);
        sim.recover_everything();
        sim.run_ticks(400);
        EXPECT_EQ(sim.violation(), "") << "seed " << seed;
        raft_kv::CheckResult result =
            check_linearizable(sim.history());
        EXPECT_EQ(result.verdict, Verdict::Linearizable)
            << "seed " << seed << ": " << result.detail;
    }
}

TEST(HistoryCampaign, FiveNodesStayLinearizableOver40Seeds)
{
    for (std::uint64_t seed = 1; seed <= 40; seed++)
    {
        Simulator sim(5, seed, make_network());
        Random random(seed * 104729);
        std::vector<Client> clients(4);
        for (std::uint64_t i = 0; i < 4; i++)
        {
            clients[i].id = i + 1;
        }
        FaultPlan plan = make_plan(2);
        sim.run_ticks_with_faults(100, plan);
        drive_clients(sim, clients, random, 60, plan);
        sim.recover_everything();
        sim.run_ticks(400);
        EXPECT_EQ(sim.violation(), "") << "seed " << seed;
        raft_kv::CheckResult result =
            check_linearizable(sim.history());
        EXPECT_EQ(result.verdict, Verdict::Linearizable)
            << "seed " << seed << ": " << result.detail;
    }
}

TEST(HistoryCampaign, TheCampaignRecordsRealWork)
{
    std::size_t completed = 0;
    std::size_t pending = 0;
    std::size_t reads = 0;
    for (std::uint64_t seed = 1; seed <= 30; seed++)
    {
        Simulator sim(3, seed, make_network());
        Random random(seed * 7919);
        std::vector<Client> clients(3);
        for (std::uint64_t i = 0; i < 3; i++)
        {
            clients[i].id = i + 1;
        }
        FaultPlan plan = make_plan(1);
        sim.run_ticks_with_faults(100, plan);
        drive_clients(sim, clients, random, 60, plan);
        for (const Operation &op : sim.history())
        {
            if (op.completed)
            {
                completed++;
            }
            else
            {
                pending++;
            }
            if (op.type == CommandType::Get)
            {
                reads++;
            }
        }
    }
    EXPECT_GT(completed, 500u);
    EXPECT_GT(reads, 100u);
    EXPECT_GT(pending, 0u);
}

TEST(HistoryCampaign, SameSeedGivesTheSameHistory)
{
    std::vector<std::string> texts;
    for (int run = 0; run < 2; run++)
    {
        Simulator sim(3, 9, make_network());
        Random random(55);
        std::vector<Client> clients(3);
        for (std::uint64_t i = 0; i < 3; i++)
        {
            clients[i].id = i + 1;
        }
        FaultPlan plan = make_plan(1);
        sim.run_ticks_with_faults(100, plan);
        drive_clients(sim, clients, random, 30, plan);
        std::string text;
        for (const Operation &op : sim.history())
        {
            text += raft_kv::describe(op) + "\n";
        }
        texts.push_back(text);
    }
    EXPECT_FALSE(texts[0].empty());
    EXPECT_EQ(texts[0], texts[1]);
}

namespace
{

NetworkConfig make_network()
{
    NetworkConfig network;
    network.min_delay = 0;
    network.max_delay = 6;
    network.drop_per_mille = 50;
    network.duplicate_per_mille = 50;
    return network;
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

std::set<std::uint64_t> others(int size, std::uint64_t skip)
{
    std::set<std::uint64_t> ids;
    for (std::uint64_t id = 1; id <= (std::uint64_t)size; id++)
    {
        if (id != skip)
        {
            ids.insert(id);
        }
    }
    return ids;
}

const Operation *find_op(const History &history, std::uint64_t client,
                         std::uint64_t sequence)
{
    for (const Operation &op : history)
    {
        if (op.client_id == client && op.sequence == sequence)
        {
            return &op;
        }
    }
    return nullptr;
}

std::string next_command(Random &random, Client &client)
{
    client.sequence++;
    std::string key = "k" + std::to_string(random.range(0, 7));
    std::uint64_t pick = random.range(0, 9);
    if (pick < 4)
    {
        std::string value = "v" + std::to_string(client.id) + "." +
                            std::to_string(client.sequence);
        return put(client.id, client.sequence, key, value);
    }
    if (pick < 8)
    {
        return get(client.id, client.sequence, key);
    }
    return del(client.id, client.sequence, key);
}

void drive_clients(Simulator &sim, std::vector<Client> &clients,
                   Random &random, int rounds, const FaultPlan &plan)
{
    for (int i = 0; i < rounds; i++)
    {
        for (Client &client : clients)
        {
            const Operation *op =
                find_op(sim.history(), client.id, client.sequence);
            bool need_new = client.command.empty() ||
                            (op != nullptr && op->completed);
            if (need_new)
            {
                client.command = next_command(random, client);
            }
            sim.propose_on_leader(client.command);
        }
        sim.run_ticks_with_faults(4, plan);
    }
}

std::uint64_t pick_follower(const Simulator &sim)
{
    for (std::uint64_t id = 1; id <= (std::uint64_t)sim.size(); id++)
    {
        if (id != sim.leader_id())
        {
            return id;
        }
    }
    return 0;
}

} // namespace
