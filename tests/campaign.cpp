#include "campaign.h"

#include <cstdlib>

#include "kv_helpers.h"

using raft_kv::FaultPlan;
using raft_kv::History;
using raft_kv::Operation;
using raft_kv::Random;
using raft_kv::Simulator;

namespace raft_kv_test
{

namespace
{

std::string next_command(Random &random, Client &client);

} // namespace

int seed_count(int base)
{
    const char *text = std::getenv("RAFT_KV_SEED_SCALE");
    if (text == nullptr)
    {
        return base;
    }
    int scale = std::atoi(text);
    if (scale < 1)
    {
        return base;
    }
    return base * scale;
}

std::vector<Client> make_clients(int count)
{
    std::vector<Client> clients(count);
    for (int i = 0; i < count; i++)
    {
        clients[i].id = i + 1;
    }
    return clients;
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

void drive_clients(Simulator &sim, std::vector<Client> &clients,
                   Random &random, int rounds, const FaultPlan &plan,
                   std::uint64_t stale_retry_per_mille)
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
                client.previous = client.command;
                client.command = next_command(random, client);
            }
            if (client.previous.empty() == false &&
                random.range(0, 999) < stale_retry_per_mille)
            {
                sim.propose_on_leader(client.previous);
            }
            sim.propose_on_leader(client.command);
        }
        sim.run_ticks_with_faults(4, plan);
    }
}

namespace
{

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

} // namespace

} // namespace raft_kv_test
