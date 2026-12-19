#include "cluster.h"

#include <algorithm>
#include <map>

namespace raft_kv_test
{

using raft_kv::Config;
using raft_kv::Core;
using raft_kv::DurableState;
using raft_kv::LogEntry;
using raft_kv::Message;
using raft_kv::Output;
using raft_kv::Role;

Cluster::Cluster(int size, std::uint64_t seed)
{
    for (int i = 1; i <= size; i++)
    {
        Config config;
        config.id = i;
        config.seed = seed * 100 + i;
        for (int j = 1; j <= size; j++)
        {
            if (j != i)
            {
                config.peers.push_back(j);
            }
        }
        nodes_.push_back(Core(config, DurableState()));
        applied_.push_back(std::vector<LogEntry>());
    }
}

void Cluster::run_ticks(int count)
{
    for (int t = 0; t < count; t++)
    {
        for (std::uint64_t id = 1; id <= nodes_.size(); id++)
        {
            apply(id, nodes_[id - 1].tick());
        }
        deliver_all();
    }
}

void Cluster::isolate(std::uint64_t id, bool value)
{
    if (value)
    {
        isolated_.insert(id);
    }
    else
    {
        isolated_.erase(id);
    }
}

void Cluster::propose(std::uint64_t id, const std::string &command)
{
    apply(id, nodes_[id - 1].propose(command));
    deliver_all();
}

bool Cluster::propose_on_leader(const std::string &command)
{
    std::uint64_t id = leader_id();
    if (id == 0)
    {
        return false;
    }
    propose(id, command);
    return true;
}

int Cluster::leader_count() const
{
    int cnt = 0;
    for (const Core &node : nodes_)
    {
        if (node.role() == Role::Leader)
        {
            cnt++;
        }
    }
    return cnt;
}

std::uint64_t Cluster::leader_id() const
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

Core &Cluster::node(std::uint64_t id)
{
    return nodes_[id - 1];
}

const std::vector<LogEntry> &Cluster::applied(std::uint64_t id) const
{
    return applied_[id - 1];
}

int Cluster::size() const
{
    return nodes_.size();
}

bool Cluster::terms_have_one_leader() const
{
    std::map<std::uint64_t, std::uint64_t> leader_of_term;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        const Core &node = nodes_[id - 1];
        if (node.role() != Role::Leader)
        {
            continue;
        }
        if (leader_of_term.find(node.term()) != leader_of_term.end())
        {
            return false;
        }
        leader_of_term[node.term()] = id;
    }
    return true;
}

bool Cluster::applied_logs_agree() const
{
    for (const auto &a : applied_)
    {
        for (const auto &b : applied_)
        {
            size_t n = std::min(a.size(), b.size());
            for (size_t i = 0; i < n; i++)
            {
                bool same = a[i].index == b[i].index &&
                            a[i].term == b[i].term &&
                            a[i].command == b[i].command;
                if (same == false)
                {
                    return false;
                }
            }
        }
    }
    return true;
}

bool Cluster::logs_match_by_index_and_term() const
{
    for (const Core &a : nodes_)
    {
        for (const Core &b : nodes_)
        {
            for (const LogEntry &x : a.log())
            {
                if (x.index > b.log().size())
                {
                    continue;
                }
                const LogEntry &y = b.log()[x.index - 1];
                if (x.term == y.term && x.command != y.command)
                {
                    return false;
                }
            }
        }
    }
    return true;
}

bool Cluster::logs_are_equal() const
{
    for (const Core &node : nodes_)
    {
        const auto &first = nodes_[0].log();
        const auto &other = node.log();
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

void Cluster::apply(std::uint64_t id, const Output &out)
{
    for (const Message &m : out.messages)
    {
        queue_.push_back(m);
    }
    for (const LogEntry &entry : out.committed)
    {
        applied_[id - 1].push_back(entry);
    }
}

void Cluster::deliver_all()
{
    int guard = 0;
    while (queue_.empty() == false && guard < 100000)
    {
        Message m = queue_.front();
        queue_.pop_front();
        guard++;
        if (reachable(m.from) == false || reachable(m.to) == false)
        {
            continue;
        }
        apply(m.to, nodes_[m.to - 1].step(m));
    }
}

bool Cluster::reachable(std::uint64_t id) const
{
    return isolated_.find(id) == isolated_.end();
}

} // namespace raft_kv_test
