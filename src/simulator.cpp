#include "raft_kv/simulator.h"

namespace raft_kv
{

namespace
{

Config make_config(int size, int id, std::uint64_t seed);

} // namespace

Simulator::Simulator(int size, std::uint64_t seed,
                     const NetworkConfig &network)
    : network_(network), network_random_(seed * 7 + 1), now_(0),
      sequence_(0)
{
    for (int id = 1; id <= size; id++)
    {
        nodes_.push_back(
            Core(make_config(size, id, seed), DurableState()));
        applied_.push_back(std::vector<LogEntry>());
    }
}

void Simulator::run_ticks(int count)
{
    for (int i = 0; i < count; i++)
    {
        step_one_tick();
    }
}

bool Simulator::propose(std::uint64_t id, const std::string &command)
{
    handle(id, nodes_[id - 1].propose(command));
    deliver_due();
    return true;
}

bool Simulator::propose_on_leader(const std::string &command)
{
    std::uint64_t id = leader_id();
    if (id == 0)
    {
        return false;
    }
    return propose(id, command);
}

std::uint64_t Simulator::leader_id() const
{
    std::uint64_t best = 0;
    std::uint64_t best_term = 0;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        const Core &node = nodes_[id - 1];
        if (node.role() == Role::Leader && node.term() >= best_term)
        {
            best = id;
            best_term = node.term();
        }
    }
    return best;
}

std::uint64_t Simulator::now() const
{
    return now_;
}

int Simulator::size() const
{
    return nodes_.size();
}

std::size_t Simulator::in_flight() const
{
    return pending_.size();
}

const Core &Simulator::node(std::uint64_t id) const
{
    return nodes_[id - 1];
}

const std::vector<LogEntry> &
Simulator::applied(std::uint64_t id) const
{
    return applied_[id - 1];
}

const SimStats &Simulator::stats() const
{
    return stats_;
}

const std::string &Simulator::violation() const
{
    return violation_;
}

bool Simulator::logs_are_equal() const
{
    const std::vector<LogEntry> &first = nodes_[0].log();
    for (const Core &node : nodes_)
    {
        const std::vector<LogEntry> &other = node.log();
        if (first.size() != other.size())
        {
            return false;
        }
        for (size_t i = 0; i < first.size(); i++)
        {
            bool same = first[i].term == other[i].term &&
                        first[i].command == other[i].command;
            if (same == false)
            {
                return false;
            }
        }
    }
    return true;
}

void Simulator::step_one_tick()
{
    now_++;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        handle(id, nodes_[id - 1].tick());
    }
    deliver_due();
    check_leaders();
}

void Simulator::handle(std::uint64_t id, const Output &out)
{
    for (const Message &m : out.messages)
    {
        send(m);
    }
    for (const LogEntry &entry : out.committed)
    {
        record_applied(id, entry);
    }
}

void Simulator::send(const Message &m)
{
    stats_.sent++;
    if (roll(network_.drop_per_mille))
    {
        stats_.dropped++;
        return;
    }
    enqueue(m);
    if (roll(network_.duplicate_per_mille))
    {
        stats_.duplicated++;
        enqueue(m);
    }
}

void Simulator::enqueue(const Message &m)
{
    std::uint64_t delay =
        network_random_.range(network_.min_delay, network_.max_delay);
    sequence_++;
    pending_[{now_ + delay, sequence_}] = m;
}

void Simulator::deliver_due()
{
    int guard = 0;
    while (pending_.empty() == false && guard < 1000000)
    {
        auto first = pending_.begin();
        if (first->first.first > now_)
        {
            break;
        }
        Message m = first->second;
        pending_.erase(first);
        guard++;
        stats_.delivered++;
        handle(m.to, nodes_[m.to - 1].step(m));
    }
}

void Simulator::record_applied(std::uint64_t id,
                               const LogEntry &entry)
{
    applied_[id - 1].push_back(entry);
    auto found = committed_.find(entry.index);
    if (found == committed_.end())
    {
        committed_[entry.index] = entry;
        return;
    }
    bool same = found->second.term == entry.term &&
                found->second.command == entry.command;
    if (same == false)
    {
        fail("index " + std::to_string(entry.index) +
             " was applied with two different entries");
    }
}

void Simulator::check_leaders()
{
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        const Core &node = nodes_[id - 1];
        if (node.role() != Role::Leader)
        {
            continue;
        }
        auto found = leader_of_term_.find(node.term());
        if (found == leader_of_term_.end())
        {
            leader_of_term_[node.term()] = id;
        }
        else if (found->second != id)
        {
            fail("term " + std::to_string(node.term()) +
                 " had two leaders");
        }
    }
}

void Simulator::fail(const std::string &text)
{
    if (violation_.empty())
    {
        violation_ = "tick " + std::to_string(now_) + ": " + text;
    }
}

bool Simulator::roll(std::uint64_t per_mille)
{
    if (per_mille == 0)
    {
        return false;
    }
    return network_random_.range(0, 999) < per_mille;
}

namespace
{

Config make_config(int size, int id, std::uint64_t seed)
{
    Config config;
    config.id = id;
    config.seed = seed * 100 + id;
    for (int peer = 1; peer <= size; peer++)
    {
        if (peer != id)
        {
            config.peers.push_back(peer);
        }
    }
    return config;
}

} // namespace

} // namespace raft_kv
