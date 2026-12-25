#include "raft_kv/invariants.h"

#include <algorithm>

namespace raft_kv
{

namespace
{

std::string label(const NodeView &view);

} // namespace

std::string InvariantTracker::observe(const NodeView &view)
{
    Seen before = seen_[view.id];
    std::string problem = check_term_and_vote(view, before);
    if (problem.empty())
    {
        problem = check_commit_index(view, before);
    }
    if (problem.empty())
    {
        problem = record_committed(view);
    }
    if (problem.empty())
    {
        problem = check_leader_completeness(view);
    }

    Seen &now = seen_[view.id];
    now.term = view.term;
    now.voted_for = view.voted_for;
    now.commit_index = view.commit_index;
    return problem;
}

void InvariantTracker::forget_commit(std::uint64_t id)
{
    seen_[id].commit_index = 0;
}

std::string
InvariantTracker::check_term_and_vote(const NodeView &view,
                                      const Seen &before) const
{
    if (view.term < before.term)
    {
        return label(view) + " term went back from " +
               std::to_string(before.term) + " to " +
               std::to_string(view.term);
    }
    bool same_term = view.term == before.term;
    if (same_term && before.voted_for != 0 &&
        view.voted_for != before.voted_for)
    {
        return label(view) + " changed its vote in term " +
               std::to_string(view.term) + " from " +
               std::to_string(before.voted_for) + " to " +
               std::to_string(view.voted_for);
    }
    return "";
}

std::string
InvariantTracker::check_commit_index(const NodeView &view,
                                     const Seen &before) const
{
    if (view.commit_index < before.commit_index)
    {
        return label(view) + " commit index went back from " +
               std::to_string(before.commit_index) + " to " +
               std::to_string(view.commit_index);
    }
    std::uint64_t last = view.log_offset + view.log->size();
    if (view.commit_index > last)
    {
        return label(view) + " commit index " +
               std::to_string(view.commit_index) +
               " is past its last log index " + std::to_string(last);
    }
    if (view.log_offset > view.commit_index)
    {
        return label(view) + " snapshot index " +
               std::to_string(view.log_offset) +
               " is past its commit index " +
               std::to_string(view.commit_index);
    }
    return "";
}

std::string InvariantTracker::record_committed(const NodeView &view)
{
    for (std::uint64_t index = view.log_offset + 1;
         index <= view.commit_index; index++)
    {
        const LogEntry &entry =
            (*view.log)[index - view.log_offset - 1];
        auto found = committed_.find(index);
        if (found == committed_.end())
        {
            Committed fresh;
            fresh.term = entry.term;
            fresh.command = entry.command;
            fresh.commit_term = view.term;
            committed_[index] = fresh;
            continue;
        }
        Committed &old = found->second;
        if (old.term != entry.term || old.command != entry.command)
        {
            return label(view) +
                   " committed a different entry at index " +
                   std::to_string(index) + " (term " +
                   std::to_string(entry.term) + " instead of term " +
                   std::to_string(old.term) + ")";
        }
        old.commit_term = std::min(old.commit_term, view.term);
    }
    return "";
}

std::string InvariantTracker::check_leader_completeness(
    const NodeView &view) const
{
    if (view.role != Role::Leader)
    {
        return "";
    }
    for (const auto &item : committed_)
    {
        std::uint64_t index = item.first;
        const Committed &entry = item.second;
        if (entry.commit_term >= view.term)
        {
            continue;
        }
        if (index <= view.log_offset)
        {
            continue;
        }
        bool missing = index > view.log_offset + view.log->size();
        if (missing == false)
        {
            const LogEntry &have =
                (*view.log)[index - view.log_offset - 1];
            missing = have.term != entry.term ||
                      have.command != entry.command;
        }
        if (missing)
        {
            return label(view) + " is leader of term " +
                   std::to_string(view.term) +
                   " but lacks the entry at index " +
                   std::to_string(index) + " committed in term " +
                   std::to_string(entry.commit_term);
        }
    }
    return "";
}

namespace
{

std::string label(const NodeView &view)
{
    return "node " + std::to_string(view.id);
}

} // namespace

} // namespace raft_kv
