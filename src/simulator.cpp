#include "raft_kv/simulator.h"

namespace raft_kv
{

namespace
{

Config make_config(int size, int id, std::uint64_t seed,
                   const NodeSettings &settings);

} // namespace

Simulator::Simulator(int size, std::uint64_t seed,
                     const NetworkConfig &network,
                     const NodeSettings &settings)
    : network_(network), network_random_(seed * 7 + 1),
      fault_random_(seed * 13 + 2), now_(0), sequence_(0)
{
    for (int id = 1; id <= size; id++)
    {
        Config config = make_config(size, id, seed, settings);
        configs_.push_back(config);
        nodes_.push_back(Core(config, DurableState()));
        saved_.push_back(DurableState());
        up_.push_back(true);
        restart_count_.push_back(0);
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
    if (is_up(id) == false)
    {
        return false;
    }
    Output out = nodes_[id - 1].propose(command);
    if (out.proposed_index != 0)
    {
        record_invoked(command);
    }
    handle(id, out);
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
        if (up_[id - 1] == false)
        {
            continue;
        }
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

void Simulator::run_ticks_with_faults(int count,
                                      const FaultPlan &plan)
{
    for (int i = 0; i < count; i++)
    {
        inject_faults(plan);
        step_one_tick();
    }
}

void Simulator::recover_everything()
{
    heal();
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        restart(id);
    }
}

void Simulator::inject_faults(const FaultPlan &plan)
{
    if (is_partitioned() == false &&
        roll(fault_random_, plan.partition_per_mille))
    {
        split_randomly();
    }
    else if (is_partitioned() &&
             roll(fault_random_, plan.heal_per_mille))
    {
        heal();
    }
    std::uint64_t leader = leader_id();
    if (leader != 0 && down_count() < plan.max_down &&
        roll(fault_random_, plan.crash_leader_per_mille))
    {
        crash(leader);
        stats_.leader_crashes++;
    }
    else if (down_count() < plan.max_down && down_count() < size() &&
             roll(fault_random_, plan.crash_per_mille))
    {
        crash(pick_node(true));
    }
    else if (down_count() > 0 &&
             roll(fault_random_, plan.restart_per_mille))
    {
        restart(pick_node(false));
    }
}

void Simulator::split_randomly()
{
    std::set<std::uint64_t> first;
    std::set<std::uint64_t> second;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        if (fault_random_.range(0, 1) == 0)
        {
            first.insert(id);
        }
        else
        {
            second.insert(id);
        }
    }
    if (first.empty() || second.empty())
    {
        return;
    }
    partition({first, second});
}

std::uint64_t Simulator::pick_node(bool want_up)
{
    std::vector<std::uint64_t> choices;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        if (up_[id - 1] == want_up)
        {
            choices.push_back(id);
        }
    }
    return choices[fault_random_.range(0, choices.size() - 1)];
}

bool Simulator::logs_match_by_index_and_term() const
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

void Simulator::crash(std::uint64_t id)
{
    if (is_up(id) == false)
    {
        return;
    }
    up_[id - 1] = false;
    applied_[id - 1].clear();
    stats_.crashes++;
}

void Simulator::restart(std::uint64_t id)
{
    if (is_up(id))
    {
        return;
    }
    tracker_.forget_commit(id);
    restart_count_[id - 1]++;
    Config config = configs_[id - 1];
    config.seed += restart_count_[id - 1] * 1000003;
    nodes_[id - 1] = Core(config, saved_[id - 1]);
    up_[id - 1] = true;
    stats_.restarts++;
}

void Simulator::partition(
    const std::vector<std::set<std::uint64_t>> &groups)
{
    group_of_.clear();
    int number = 1;
    for (const std::set<std::uint64_t> &group : groups)
    {
        for (std::uint64_t id : group)
        {
            group_of_[id] = number;
        }
        number++;
    }
    stats_.partitions++;
}

void Simulator::heal()
{
    group_of_.clear();
}

bool Simulator::is_up(std::uint64_t id) const
{
    return up_[id - 1];
}

bool Simulator::is_partitioned() const
{
    return group_of_.empty() == false;
}

int Simulator::down_count() const
{
    int cnt = 0;
    for (bool up : up_)
    {
        if (up == false)
        {
            cnt++;
        }
    }
    return cnt;
}

bool Simulator::logs_are_equal() const
{
    const std::vector<LogEntry> *first = nullptr;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        if (up_[id - 1] == false)
        {
            continue;
        }
        const std::vector<LogEntry> &other = nodes_[id - 1].log();
        if (first == nullptr)
        {
            first = &other;
            continue;
        }
        if (first->size() != other.size())
        {
            return false;
        }
        for (size_t i = 0; i < other.size(); i++)
        {
            bool same = (*first)[i].term == other[i].term &&
                        (*first)[i].command == other[i].command;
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
        if (up_[id - 1])
        {
            handle(id, nodes_[id - 1].tick());
        }
    }
    deliver_due();
    check_leaders();
    check_invariants();
}

void Simulator::save_to_disk(std::uint64_t id, const Output &out)
{
    DurableState &disk = saved_[id - 1];
    if (out.persist_term_vote)
    {
        disk.term = nodes_[id - 1].term();
        disk.voted_for = nodes_[id - 1].voted_for();
    }
    if (out.truncate_from != 0 &&
        disk.log.size() >= out.truncate_from)
    {
        disk.log.resize(out.truncate_from - 1);
    }
    for (const LogEntry &entry : out.append_entries)
    {
        disk.log.push_back(entry);
    }
}

void Simulator::handle(std::uint64_t id, const Output &out)
{
    save_to_disk(id, out);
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
    if (roll(network_random_, network_.drop_per_mille))
    {
        stats_.dropped++;
        return;
    }
    enqueue(m);
    if (roll(network_random_, network_.duplicate_per_mille))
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
        if (is_up(m.to) == false || connected(m.from, m.to) == false)
        {
            stats_.lost++;
            continue;
        }
        stats_.delivered++;
        handle(m.to, nodes_[m.to - 1].step(m));
    }
}

void Simulator::record_applied(std::uint64_t id,
                               const LogEntry &entry)
{
    applied_[id - 1].push_back(entry);
    complete_operations(entry);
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
        if (up_[id - 1] == false || node.role() != Role::Leader)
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

void Simulator::check_invariants()
{
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        if (up_[id - 1] == false)
        {
            continue;
        }
        const Core &node = nodes_[id - 1];
        NodeView view;
        view.id = id;
        view.role = node.role();
        view.term = node.term();
        view.voted_for = node.voted_for();
        view.commit_index = node.commit_index();
        view.log = &node.log();
        std::string text = tracker_.observe(view);
        if (text.empty() == false)
        {
            fail(text);
        }
    }
}

void Simulator::record_invoked(const std::string &command)
{
    Command decoded;
    if (decode_command(command, decoded) == false)
    {
        return;
    }
    auto key = std::make_pair(decoded.client_id, decoded.sequence);
    if (operation_of_.count(key) != 0)
    {
        return;
    }
    Operation op;
    op.client_id = decoded.client_id;
    op.sequence = decoded.sequence;
    op.type = decoded.type;
    op.key = decoded.key;
    op.input = decoded.value;
    op.invoke = now_;
    operation_of_[key] = history_.size();
    history_.push_back(op);
}

void Simulator::complete_operations(const LogEntry &entry)
{
    if (entry.index != reference_applied_ + 1)
    {
        return;
    }
    reference_applied_ = entry.index;
    Reply reply = reference_.apply(entry.command);
    Command decoded;
    if (decode_command(entry.command, decoded) == false)
    {
        return;
    }
    if (reply.status != Status::Ok &&
        reply.status != Status::NotFound)
    {
        return;
    }
    auto key = std::make_pair(decoded.client_id, decoded.sequence);
    auto found = operation_of_.find(key);
    if (found == operation_of_.end())
    {
        return;
    }
    Operation &op = history_[found->second];
    if (op.completed)
    {
        return;
    }
    op.completed = true;
    op.response = now_;
    op.status = reply.status;
    op.output = reply.value;
}

const History &Simulator::history() const
{
    return history_;
}

void Simulator::fail(const std::string &text)
{
    if (violation_.empty())
    {
        violation_ = "tick " + std::to_string(now_) + ": " + text;
    }
}

bool Simulator::connected(std::uint64_t a, std::uint64_t b) const
{
    int group_a = 0;
    int group_b = 0;
    auto found_a = group_of_.find(a);
    if (found_a != group_of_.end())
    {
        group_a = found_a->second;
    }
    auto found_b = group_of_.find(b);
    if (found_b != group_of_.end())
    {
        group_b = found_b->second;
    }
    return group_a == group_b;
}

bool Simulator::roll(Random &random, std::uint64_t per_mille)
{
    if (per_mille == 0)
    {
        return false;
    }
    return random.range(0, 999) < per_mille;
}

namespace
{

Config make_config(int size, int id, std::uint64_t seed,
                   const NodeSettings &settings)
{
    Config config;
    config.id = id;
    config.seed = seed * 100 + id;
    config.min_timeout = settings.min_timeout;
    config.max_timeout = settings.max_timeout;
    config.heartbeat_ticks = settings.heartbeat_ticks;
    config.max_entries_per_message = settings.max_entries_per_message;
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
