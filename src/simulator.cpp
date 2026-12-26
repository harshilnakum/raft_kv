#include "raft_kv/simulator.h"

#include <algorithm>

namespace raft_kv
{

namespace
{

Config make_config(int size, int id, std::uint64_t seed,
                   const NodeSettings &settings);
const LogEntry *find_entry(const Core &core, std::uint64_t index);

} // namespace

Simulator::Simulator(int size, std::uint64_t seed,
                     const NetworkConfig &network,
                     const NodeSettings &settings)
    : network_(network), settings_(settings),
      network_random_(seed * 7 + 1), fault_random_(seed * 13 + 2),
      now_(0), sequence_(0)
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
        machines_.push_back(StateMachine());
        applied_index_.push_back(0);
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

std::uint64_t Simulator::applied_index(std::uint64_t id) const
{
    return applied_index_[id - 1];
}

const StateMachine &Simulator::machine(std::uint64_t id) const
{
    return machines_[id - 1];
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
                const LogEntry *y = find_entry(b, x.index);
                if (y == nullptr)
                {
                    continue;
                }
                if (x.term == y->term && x.command != y->command)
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
    drop_reads(id);
    applied_[id - 1].clear();
    machines_[id - 1] = StateMachine();
    applied_index_[id - 1] = 0;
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
    const Snapshot &disk = saved_[id - 1].snapshot;
    if (disk.index > 0 &&
        machines_[id - 1].restore(disk.data) == false)
    {
        fail("node " + std::to_string(id) +
             " could not restore its saved snapshot");
    }
    applied_index_[id - 1] = disk.index;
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
    const Core *first = nullptr;
    for (std::uint64_t id = 1; id <= nodes_.size(); id++)
    {
        if (up_[id - 1] == false)
        {
            continue;
        }
        const Core &other = nodes_[id - 1];
        if (first == nullptr)
        {
            first = &other;
            continue;
        }
        if (first->last_log_index() != other.last_log_index())
        {
            return false;
        }
        std::uint64_t start =
            std::max(first->snapshot_index(), other.snapshot_index());
        for (std::uint64_t i = start + 1; i <= other.last_log_index();
             i++)
        {
            const LogEntry *x = find_entry(*first, i);
            const LogEntry *y = find_entry(other, i);
            bool same =
                x->term == y->term && x->command == y->command;
            if (same == false)
            {
                return false;
            }
        }
    }
    return true;
}

bool Simulator::state_machines_agree() const
{
    for (std::uint64_t a = 1; a <= nodes_.size(); a++)
    {
        if (up_[a - 1] == false)
        {
            continue;
        }
        if (applied_index_[a - 1] == reference_applied_ &&
            (machines_[a - 1] == reference_) == false)
        {
            return false;
        }
        for (std::uint64_t b = a + 1; b <= nodes_.size(); b++)
        {
            if (up_[b - 1] == false ||
                applied_index_[a - 1] != applied_index_[b - 1])
            {
                continue;
            }
            if ((machines_[a - 1] == machines_[b - 1]) == false)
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
    if (out.truncate_from > disk.snapshot.index)
    {
        std::uint64_t keep =
            out.truncate_from - disk.snapshot.index - 1;
        if (disk.log.size() > keep)
        {
            disk.log.resize(keep);
        }
    }
    if (out.save_snapshot)
    {
        std::uint64_t drop = out.snapshot.index - disk.snapshot.index;
        if (drop > disk.log.size())
        {
            drop = disk.log.size();
        }
        disk.log.erase(disk.log.begin(), disk.log.begin() + drop);
        disk.snapshot = out.snapshot;
    }
    for (const LogEntry &entry : out.append_entries)
    {
        disk.log.push_back(entry);
    }
}

void Simulator::handle(std::uint64_t id, const Output &out)
{
    save_to_disk(id, out);
    if (out.install_snapshot)
    {
        install_snapshot(id, out.snapshot);
    }
    for (const Message &m : out.messages)
    {
        send(m);
    }
    for (const LogEntry &entry : out.committed)
    {
        record_applied(id, entry);
    }
    handle_reads(id, out);
    maybe_compact(id);
}

void Simulator::install_snapshot(std::uint64_t id,
                                 const Snapshot &snapshot)
{
    check_snapshot(snapshot);
    if (machines_[id - 1].restore(snapshot.data) == false)
    {
        fail("node " + std::to_string(id) +
             " could not restore a snapshot it was sent");
        return;
    }
    applied_index_[id - 1] = snapshot.index;
    stats_.snapshots_installed++;
}

void Simulator::maybe_compact(std::uint64_t id)
{
    if (settings_.snapshot_every == 0)
    {
        return;
    }
    Core &core = nodes_[id - 1];
    std::uint64_t applied = applied_index_[id - 1];
    if (applied < core.snapshot_index() + settings_.snapshot_every)
    {
        return;
    }
    Output out = core.compact(applied, machines_[id - 1].snapshot());
    if (out.save_snapshot == false)
    {
        return;
    }
    save_to_disk(id, out);
    check_snapshot(out.snapshot);
    stats_.snapshots_taken++;
}

void Simulator::check_snapshot(const Snapshot &snapshot)
{
    auto found = snapshot_of_.find(snapshot.index);
    if (found == snapshot_of_.end())
    {
        snapshot_of_[snapshot.index] = snapshot;
        return;
    }
    bool same = found->second.term == snapshot.term &&
                found->second.data == snapshot.data;
    if (same == false)
    {
        fail("index " + std::to_string(snapshot.index) +
             " has two different snapshots");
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
    if (entry.index != applied_index_[id - 1] + 1)
    {
        fail("node " + std::to_string(id) + " applied index " +
             std::to_string(entry.index) + " after " +
             std::to_string(applied_index_[id - 1]));
    }
    applied_index_[id - 1] = entry.index;
    machines_[id - 1].apply(entry.command);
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
        view.log_offset = node.snapshot_index();
        view.log = &node.log();
        std::string text = tracker_.observe(view);
        if (text.empty() == false)
        {
            fail(text);
        }
    }
}

bool Simulator::read(std::uint64_t id, std::uint64_t client_id,
                     std::uint64_t sequence, const std::string &key)
{
    if (is_up(id) == false)
    {
        return false;
    }
    std::uint64_t token = next_read_++;
    Output out = nodes_[id - 1].read_index(token);
    for (const ReadResult &result : out.reads)
    {
        if (result.id == token && result.ok == false)
        {
            stats_.reads_refused++;
            return false;
        }
    }

    Command command;
    command.type = CommandType::Get;
    command.client_id = client_id;
    command.sequence = sequence;
    command.key = key;
    record_invoked(encode_command(command));

    HeldRead held;
    held.node = id;
    held.client_id = client_id;
    held.sequence = sequence;
    held.key = key;
    held_reads_[token] = held;
    stats_.reads_started++;
    handle(id, out);
    deliver_due();
    return true;
}

void Simulator::handle_reads(std::uint64_t id, const Output &out)
{
    for (const ReadResult &result : out.reads)
    {
        auto found = held_reads_.find(result.id);
        if (found == held_reads_.end())
        {
            continue;
        }
        if (result.ok == false)
        {
            held_reads_.erase(found);
            stats_.reads_failed++;
            continue;
        }
        found->second.confirmed = true;
        found->second.index = result.index;
    }
    serve_reads(id);
}

void Simulator::serve_reads(std::uint64_t id)
{
    auto it = held_reads_.begin();
    while (it != held_reads_.end())
    {
        const HeldRead &held = it->second;
        bool ready = held.node == id && held.confirmed &&
                     held.index <= applied_index_[id - 1];
        if (ready == false)
        {
            ++it;
            continue;
        }

        auto key = std::make_pair(held.client_id, held.sequence);
        auto found = operation_of_.find(key);
        if (found != operation_of_.end())
        {
            Operation &op = history_[found->second];
            std::string value;
            bool exists = machines_[id - 1].lookup(held.key, value);
            if (op.completed == false)
            {
                op.completed = true;
                op.response = now_;
                op.status = Status::Ok;
                if (exists == false)
                {
                    op.status = Status::NotFound;
                }
                op.output = value;
            }
        }
        stats_.reads_served++;
        it = held_reads_.erase(it);
    }
}

void Simulator::drop_reads(std::uint64_t id)
{
    auto it = held_reads_.begin();
    while (it != held_reads_.end())
    {
        if (it->second.node == id)
        {
            stats_.reads_failed++;
            it = held_reads_.erase(it);
        }
        else
        {
            ++it;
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

const LogEntry *find_entry(const Core &core, std::uint64_t index)
{
    if (index <= core.snapshot_index() ||
        index > core.last_log_index())
    {
        return nullptr;
    }
    return &core.log()[index - core.snapshot_index() - 1];
}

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
