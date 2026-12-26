#include "raft_kv/core.h"

#include <algorithm>

namespace raft_kv
{

namespace
{

std::uint64_t last_index(const DurableState &state);
std::uint64_t last_term(const DurableState &state);
bool log_matches(const DurableState &state, std::uint64_t index,
                 std::uint64_t term);
bool is_up_to_date(const DurableState &state, const Message &m);
Message make_reply(MessageType type, std::uint64_t id,
                   const Message &m, std::uint64_t term);

} // namespace

Core::Core(const Config &config, const DurableState &state)
    : config_(config), state_(state), random_(config.seed),
      role_(Role::Follower), leader_id_(0),
      commit_index_(state.snapshot.index), quiet_ticks_(0),
      timeout_(0), heartbeat_wait_(0)
{
    reset_timer();
}

Output Core::tick()
{
    Output out;
    if (role_ == Role::Leader)
    {
        heartbeat_wait_++;
        if (heartbeat_wait_ >= config_.heartbeat_ticks)
        {
            send_heartbeats(out);
        }
        return out;
    }

    quiet_ticks_++;
    if (quiet_ticks_ >= timeout_)
    {
        start_election(out);
    }
    return out;
}

Output Core::step(const Message &m)
{
    Output out;
    if (m.to != config_.id)
    {
        return out;
    }

    if (m.term > state_.term)
    {
        become_follower(m.term, out);
    }

    if (m.type == MessageType::RequestVote)
    {
        handle_request_vote(m, out);
    }
    else if (m.type == MessageType::RequestVoteReply)
    {
        handle_vote_reply(m, out);
    }
    else if (m.type == MessageType::AppendEntries)
    {
        handle_append_entries(m, out);
    }
    else if (m.type == MessageType::InstallSnapshot)
    {
        handle_install_snapshot(m, out);
    }
    else
    {
        handle_append_reply(m, out);
    }
    return out;
}

Output Core::propose(const std::string &command)
{
    Output out;
    if (role_ != Role::Leader)
    {
        return out;
    }

    LogEntry entry;
    entry.index = last_index(state_) + 1;
    entry.term = state_.term;
    entry.command = command;
    state_.log.push_back(entry);
    out.append_entries.push_back(entry);
    out.proposed_index = entry.index;

    for (std::uint64_t peer : config_.peers)
    {
        send_append(peer, out);
    }
    heartbeat_wait_ = 0;
    advance_commit(out);
    return out;
}

Output Core::compact(std::uint64_t index, const std::string &data)
{
    Output out;
    if (index <= state_.snapshot.index || index > commit_index_)
    {
        return out;
    }

    Snapshot snapshot;
    snapshot.index = index;
    snapshot.term = term_at(index);
    snapshot.data = data;

    std::uint64_t drop = index - state_.snapshot.index;
    state_.log.erase(state_.log.begin(), state_.log.begin() + drop);
    state_.snapshot = snapshot;

    out.save_snapshot = true;
    out.snapshot = snapshot;
    return out;
}

Role Core::role() const
{
    return role_;
}

std::uint64_t Core::term() const
{
    return state_.term;
}

std::uint64_t Core::voted_for() const
{
    return state_.voted_for;
}

std::uint64_t Core::leader_id() const
{
    return leader_id_;
}

std::uint64_t Core::commit_index() const
{
    return commit_index_;
}

std::uint64_t Core::last_log_index() const
{
    return last_index(state_);
}

std::uint64_t Core::snapshot_index() const
{
    return state_.snapshot.index;
}

std::uint64_t Core::snapshot_term() const
{
    return state_.snapshot.term;
}

std::uint64_t Core::quiet_ticks() const
{
    return quiet_ticks_;
}

std::uint64_t Core::timeout() const
{
    return timeout_;
}

std::uint64_t Core::next_index(std::uint64_t peer) const
{
    auto itr = next_index_.find(peer);
    if (itr == next_index_.end())
    {
        return 0;
    }
    return itr->second;
}

std::uint64_t Core::match_index(std::uint64_t peer) const
{
    auto itr = match_index_.find(peer);
    if (itr == match_index_.end())
    {
        return 0;
    }
    return itr->second;
}

const std::vector<LogEntry> &Core::log() const
{
    return state_.log;
}

void Core::reset_timer()
{
    quiet_ticks_ = 0;
    timeout_ =
        random_.range(config_.min_timeout, config_.max_timeout);
}

void Core::become_follower(std::uint64_t term, Output &out)
{
    if (term > state_.term)
    {
        state_.term = term;
        state_.voted_for = 0;
        out.persist_term_vote = true;
    }
    if (role_ == Role::Leader)
    {
        fail_reads(out);
    }
    role_ = Role::Follower;
    votes_.clear();
    reset_timer();
}

void Core::start_election(Output &out)
{
    state_.term++;
    state_.voted_for = config_.id;
    role_ = Role::Candidate;
    leader_id_ = 0;
    votes_.clear();
    votes_.insert(config_.id);
    reset_timer();
    out.persist_term_vote = true;

    if (votes_.size() >= majority())
    {
        become_leader(out);
        return;
    }

    for (std::uint64_t peer : config_.peers)
    {
        Message m;
        m.type = MessageType::RequestVote;
        m.from = config_.id;
        m.to = peer;
        m.term = state_.term;
        m.last_log_index = last_index(state_);
        m.last_log_term = last_term(state_);
        out.messages.push_back(m);
    }
}

void Core::become_leader(Output &out)
{
    role_ = Role::Leader;
    leader_id_ = config_.id;
    votes_.clear();
    next_index_.clear();
    match_index_.clear();
    for (std::uint64_t peer : config_.peers)
    {
        next_index_[peer] = last_index(state_) + 1;
        match_index_[peer] = 0;
    }

    LogEntry noop;
    noop.index = last_index(state_) + 1;
    noop.term = state_.term;
    state_.log.push_back(noop);
    out.append_entries.push_back(noop);

    send_heartbeats(out);
    advance_commit(out);
}

void Core::handle_request_vote(const Message &m, Output &out)
{
    Message reply = make_reply(MessageType::RequestVoteReply,
                               config_.id, m, state_.term);
    bool can_vote =
        state_.voted_for == 0 || state_.voted_for == m.from;
    bool granted = false;
    if (m.term == state_.term && can_vote)
    {
        granted = is_up_to_date(state_, m);
    }

    if (granted)
    {
        state_.voted_for = m.from;
        out.persist_term_vote = true;
        reset_timer();
    }
    reply.success = granted;
    out.messages.push_back(reply);
}

void Core::handle_vote_reply(const Message &m, Output &out)
{
    if (role_ != Role::Candidate || m.term != state_.term)
    {
        return;
    }
    if (m.success == false)
    {
        return;
    }

    votes_.insert(m.from);
    if (votes_.size() >= majority())
    {
        become_leader(out);
    }
}

void Core::handle_append_entries(const Message &m, Output &out)
{
    Message reply = make_reply(MessageType::AppendEntriesReply,
                               config_.id, m, state_.term);
    if (m.term < state_.term)
    {
        out.messages.push_back(reply);
        return;
    }

    become_follower(m.term, out);
    leader_id_ = m.from;

    if (log_matches(state_, m.prev_log_index, m.prev_log_term) ==
        false)
    {
        std::uint64_t hint = m.prev_log_index - 1;
        reply.match_index = std::min(hint, last_index(state_));
        out.messages.push_back(reply);
        return;
    }

    store_entries(m, out);
    std::uint64_t matched = m.prev_log_index + m.entries.size();
    if (m.leader_commit > commit_index_)
    {
        commit_up_to(std::min(m.leader_commit, matched), out);
    }

    reply.success = true;
    reply.match_index = matched;
    out.messages.push_back(reply);
}

void Core::handle_append_reply(const Message &m, Output &out)
{
    if (role_ != Role::Leader || m.term != state_.term)
    {
        return;
    }
    if (next_index_.find(m.from) == next_index_.end())
    {
        return;
    }

    read_ack_[m.from] = std::max(read_ack_[m.from], m.read_seq);
    confirm_reads(out);

    if (m.success)
    {
        match_index_[m.from] =
            std::max(match_index_[m.from], m.match_index);
        next_index_[m.from] = match_index_[m.from] + 1;
        advance_commit(out);
        if (next_index_[m.from] <= last_index(state_))
        {
            send_append(m.from, out);
        }
        return;
    }

    std::uint64_t back =
        std::min(next_index_[m.from] - 1, m.match_index + 1);
    next_index_[m.from] = std::max<std::uint64_t>(back, 1);
    send_append(m.from, out);
}

void Core::handle_install_snapshot(const Message &m, Output &out)
{
    Message reply = make_reply(MessageType::AppendEntriesReply,
                               config_.id, m, state_.term);
    if (m.term < state_.term)
    {
        out.messages.push_back(reply);
        return;
    }

    become_follower(m.term, out);
    leader_id_ = m.from;
    reply.term = state_.term;
    reply.success = true;
    reply.match_index = m.snapshot.index;
    if (m.snapshot.index <= commit_index_)
    {
        out.messages.push_back(reply);
        return;
    }

    bool keeps_tail = m.snapshot.index <= last_index(state_) &&
                      term_at(m.snapshot.index) == m.snapshot.term;
    if (keeps_tail)
    {
        std::uint64_t drop = m.snapshot.index - state_.snapshot.index;
        state_.log.erase(state_.log.begin(),
                         state_.log.begin() + drop);
    }
    else
    {
        if (state_.log.empty() == false)
        {
            out.truncate_from = state_.snapshot.index + 1;
        }
        state_.log.clear();
    }
    state_.snapshot = m.snapshot;
    commit_index_ = m.snapshot.index;

    out.save_snapshot = true;
    out.install_snapshot = true;
    out.snapshot = m.snapshot;
    out.messages.push_back(reply);
}

Output Core::read_index(std::uint64_t id)
{
    Output out;
    ReadResult refused;
    refused.id = id;
    bool ready = role_ == Role::Leader &&
                 term_at(commit_index_) == state_.term;
    if (ready == false)
    {
        out.reads.push_back(refused);
        return out;
    }

    PendingRead read;
    read.id = id;
    read.index = commit_index_;
    read.seq = ++read_seq_;
    pending_reads_.push_back(read);
    send_heartbeats(out);
    confirm_reads(out);
    return out;
}

void Core::confirm_reads(Output &out)
{
    std::vector<PendingRead> waiting;
    for (const PendingRead &read : pending_reads_)
    {
        std::uint64_t acks = 1;
        for (const auto &entry : read_ack_)
        {
            if (entry.second >= read.seq)
            {
                acks++;
            }
        }

        if (acks < majority())
        {
            waiting.push_back(read);
            continue;
        }
        ReadResult result;
        result.id = read.id;
        result.index = read.index;
        result.ok = true;
        out.reads.push_back(result);
    }
    pending_reads_ = waiting;
}

void Core::fail_reads(Output &out)
{
    for (const PendingRead &read : pending_reads_)
    {
        ReadResult result;
        result.id = read.id;
        out.reads.push_back(result);
    }
    pending_reads_.clear();
    read_ack_.clear();
}

void Core::send_snapshot(std::uint64_t peer, Output &out)
{
    Message m;
    m.type = MessageType::InstallSnapshot;
    m.from = config_.id;
    m.to = peer;
    m.term = state_.term;
    m.read_seq = read_seq_;
    m.snapshot = state_.snapshot;
    out.messages.push_back(m);
}

void Core::send_append(std::uint64_t peer, Output &out)
{
    std::uint64_t next = next_index_[peer];
    if (next <= state_.snapshot.index)
    {
        send_snapshot(peer, out);
        return;
    }
    Message m;
    m.type = MessageType::AppendEntries;
    m.from = config_.id;
    m.to = peer;
    m.term = state_.term;
    m.read_seq = read_seq_;
    m.prev_log_index = next - 1;
    m.prev_log_term = term_at(next - 1);
    m.leader_commit = commit_index_;

    std::uint64_t last = last_index(state_);
    for (std::uint64_t i = next; i <= last; i++)
    {
        if (m.entries.size() >= config_.max_entries_per_message)
        {
            break;
        }
        m.entries.push_back(entry_at(i));
    }
    out.messages.push_back(m);
}

void Core::send_heartbeats(Output &out)
{
    heartbeat_wait_ = 0;
    for (std::uint64_t peer : config_.peers)
    {
        send_append(peer, out);
    }
}

void Core::advance_commit(Output &out)
{
    for (std::uint64_t n = last_index(state_); n > commit_index_; n--)
    {
        if (term_at(n) != state_.term)
        {
            break;
        }

        std::uint64_t count = 1;
        for (std::uint64_t peer : config_.peers)
        {
            if (match_index_[peer] >= n)
            {
                count++;
            }
        }
        if (count >= majority())
        {
            commit_up_to(n, out);
            break;
        }
    }
}

void Core::commit_up_to(std::uint64_t index, Output &out)
{
    if (index <= commit_index_)
    {
        return;
    }
    for (std::uint64_t i = commit_index_ + 1; i <= index; i++)
    {
        out.committed.push_back(entry_at(i));
    }
    commit_index_ = index;
}

void Core::store_entries(const Message &m, Output &out)
{
    for (const LogEntry &entry : m.entries)
    {
        if (entry.index <= state_.snapshot.index)
        {
            continue;
        }
        if (entry.index <= last_index(state_))
        {
            if (term_at(entry.index) == entry.term)
            {
                continue;
            }
            state_.log.resize(entry.index - 1 -
                              state_.snapshot.index);
            out.truncate_from = entry.index;
        }
        state_.log.push_back(entry);
        out.append_entries.push_back(entry);
    }
}

std::uint64_t Core::majority() const
{
    return (config_.peers.size() + 1) / 2 + 1;
}

std::uint64_t Core::term_at(std::uint64_t index) const
{
    if (index == 0 || index < state_.snapshot.index)
    {
        return 0;
    }
    if (index == state_.snapshot.index)
    {
        return state_.snapshot.term;
    }
    return entry_at(index).term;
}

const LogEntry &Core::entry_at(std::uint64_t index) const
{
    return state_.log[index - state_.snapshot.index - 1];
}

namespace
{

std::uint64_t last_index(const DurableState &state)
{
    if (state.log.empty())
    {
        return state.snapshot.index;
    }

    return state.log.back().index;
}

std::uint64_t last_term(const DurableState &state)
{
    if (state.log.empty())
    {
        return state.snapshot.term;
    }

    return state.log.back().term;
}

bool log_matches(const DurableState &state, std::uint64_t index,
                 std::uint64_t term)
{
    if (index == 0 || index < state.snapshot.index)
    {
        return true;
    }
    if (index == state.snapshot.index)
    {
        return state.snapshot.term == term;
    }
    if (index > last_index(state))
    {
        return false;
    }
    return state.log[index - state.snapshot.index - 1].term == term;
}

bool is_up_to_date(const DurableState &state, const Message &m)
{
    if (m.last_log_term != last_term(state))
    {
        return m.last_log_term > last_term(state);
    }
    return m.last_log_index >= last_index(state);
}

Message make_reply(MessageType type, std::uint64_t id,
                   const Message &m, std::uint64_t term)
{
    Message reply;
    reply.type = type;
    reply.from = id;
    reply.to = m.from;
    reply.term = term;
    reply.read_seq = m.read_seq;
    return reply;
}

} // namespace

} // namespace raft_kv
