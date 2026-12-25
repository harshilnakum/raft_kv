#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "raft_kv/invariants.h"

using raft_kv::InvariantTracker;
using raft_kv::LogEntry;
using raft_kv::NodeView;
using raft_kv::Role;

namespace
{

using Log = std::vector<LogEntry>;

Log make_log(const std::vector<std::uint64_t> &terms);
NodeView view(std::uint64_t id, Role role, std::uint64_t term,
              std::uint64_t voted_for, std::uint64_t commit,
              const Log &log);
NodeView compacted_view(std::uint64_t id, Role role,
                        std::uint64_t term, std::uint64_t commit,
                        std::uint64_t offset, const Log &log);
Log make_tail(std::uint64_t offset, std::uint64_t count,
              std::uint64_t term);

} // namespace

TEST(Invariants, QuietNodesAreFine)
{
    InvariantTracker tracker;
    Log log = make_log({1, 1});
    EXPECT_EQ(tracker.observe(view(1, Role::Leader, 1, 1, 2, log)),
              "");
    EXPECT_EQ(tracker.observe(view(2, Role::Follower, 1, 1, 2, log)),
              "");
    EXPECT_EQ(tracker.observe(view(1, Role::Leader, 1, 1, 2, log)),
              "");
}

TEST(Invariants, TermNeverGoesBack)
{
    InvariantTracker tracker;
    Log log;
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 5, 0, 0, log)),
              "");
    std::string text =
        tracker.observe(view(1, Role::Follower, 4, 0, 0, log));
    EXPECT_NE(text.find("term went back from 5 to 4"),
              std::string::npos);
}

TEST(Invariants, TermMayStayOrGrow)
{
    InvariantTracker tracker;
    Log log;
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 5, 0, 0, log)),
              "");
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 5, 0, 0, log)),
              "");
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 6, 0, 0, log)),
              "");
}

TEST(Invariants, TermStillCannotGoBackAfterARestart)
{
    InvariantTracker tracker;
    Log log;
    tracker.observe(view(1, Role::Follower, 5, 0, 0, log));
    tracker.forget_commit(1);
    EXPECT_NE(tracker.observe(view(1, Role::Follower, 3, 0, 0, log)),
              "");
}

TEST(Invariants, OneVotePerTerm)
{
    InvariantTracker tracker;
    Log log;
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 2, 0, 0, log)),
              "");
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 2, 3, 0, log)),
              "");
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 2, 3, 0, log)),
              "");
    std::string text =
        tracker.observe(view(1, Role::Follower, 2, 2, 0, log));
    EXPECT_NE(text.find("changed its vote in term 2 from 3 to 2"),
              std::string::npos);
}

TEST(Invariants, ANewTermMayVoteForSomeoneElse)
{
    InvariantTracker tracker;
    Log log;
    tracker.observe(view(1, Role::Follower, 2, 3, 0, log));
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 3, 2, 0, log)),
              "");
}

TEST(Invariants, CommitIndexNeverGoesBackWhileUp)
{
    InvariantTracker tracker;
    Log log = make_log({1, 1, 1});
    tracker.observe(view(1, Role::Follower, 1, 0, 3, log));
    std::string text =
        tracker.observe(view(1, Role::Follower, 1, 0, 2, log));
    EXPECT_NE(text.find("commit index went back from 3 to 2"),
              std::string::npos);
}

TEST(Invariants, CommitIndexMayResetAfterForget)
{
    InvariantTracker tracker;
    Log log = make_log({1, 1, 1});
    tracker.observe(view(1, Role::Follower, 1, 0, 3, log));
    tracker.forget_commit(1);
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 1, 0, 0, log)),
              "");
}

TEST(Invariants, CommitIndexMustFitTheLog)
{
    InvariantTracker tracker;
    Log log = make_log({1, 1});
    std::string text =
        tracker.observe(view(1, Role::Follower, 1, 0, 3, log));
    EXPECT_NE(text.find("past its last log index 2"),
              std::string::npos);
}

TEST(Invariants, CommittedEntriesNeverChange)
{
    InvariantTracker tracker;
    Log first = make_log({1, 1});
    Log other = make_log({1, 2});
    tracker.observe(view(1, Role::Follower, 1, 0, 2, first));
    std::string text =
        tracker.observe(view(2, Role::Follower, 2, 0, 2, other));
    EXPECT_NE(text.find("committed a different entry at index 2"),
              std::string::npos);
}

TEST(Invariants, ACommandChangeAtTheSameTermIsCaught)
{
    InvariantTracker tracker;
    Log first = make_log({1});
    Log other = make_log({1});
    other[0].command = "different";
    tracker.observe(view(1, Role::Follower, 1, 0, 1, first));
    EXPECT_NE(
        tracker.observe(view(2, Role::Follower, 1, 0, 1, other)), "");
}

TEST(Invariants, UncommittedEntriesMayDiffer)
{
    InvariantTracker tracker;
    Log first = make_log({1, 1});
    Log other = make_log({1, 2});
    tracker.observe(view(1, Role::Follower, 1, 0, 1, first));
    EXPECT_EQ(
        tracker.observe(view(2, Role::Follower, 2, 0, 1, other)), "");
}

TEST(Invariants, ALaterLeaderMustHoldCommittedEntries)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1});
    Log short_log = make_log({1});
    tracker.observe(view(1, Role::Leader, 1, 1, 2, full));
    std::string text =
        tracker.observe(view(2, Role::Leader, 2, 2, 0, short_log));
    EXPECT_NE(text.find("lacks the entry at index 2 committed in "
                        "term 1"),
              std::string::npos);
}

TEST(Invariants, ALaterLeaderWithADifferentEntryIsCaught)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1});
    Log other = make_log({1, 2});
    tracker.observe(view(1, Role::Leader, 1, 1, 2, full));
    EXPECT_NE(tracker.observe(view(2, Role::Leader, 3, 2, 0, other)),
              "");
}

TEST(Invariants, ALaterLeaderWithTheEntriesIsFine)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1});
    Log longer = make_log({1, 1, 2});
    tracker.observe(view(1, Role::Leader, 1, 1, 2, full));
    EXPECT_EQ(tracker.observe(view(2, Role::Leader, 2, 2, 0, longer)),
              "");
}

TEST(Invariants, AStaleLeaderNeedsNothingCommittedLater)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1, 2});
    Log old_log = make_log({1});
    tracker.observe(view(2, Role::Leader, 2, 2, 3, full));
    EXPECT_EQ(
        tracker.observe(view(1, Role::Leader, 1, 1, 0, old_log)), "");
}

TEST(Invariants, FollowersMayLackCommittedEntries)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1});
    Log short_log = make_log({1});
    tracker.observe(view(1, Role::Leader, 1, 1, 2, full));
    EXPECT_EQ(
        tracker.observe(view(2, Role::Follower, 2, 0, 0, short_log)),
        "");
}

TEST(Invariants, ALeaderOfTheSameTermIsNotHeldToItsOwnCommit)
{
    InvariantTracker tracker;
    Log log = make_log({2});
    EXPECT_EQ(tracker.observe(view(1, Role::Leader, 2, 1, 1, log)),
              "");
    EXPECT_EQ(tracker.observe(view(1, Role::Leader, 2, 1, 1, log)),
              "");
}

TEST(Invariants, CommitTermUsesTheLowestTermThatSawTheEntry)
{
    InvariantTracker tracker;
    Log full = make_log({1});
    Log empty;
    tracker.observe(view(2, Role::Follower, 5, 0, 1, full));
    tracker.observe(view(1, Role::Leader, 2, 1, 1, full));
    EXPECT_NE(tracker.observe(view(3, Role::Leader, 3, 3, 0, empty)),
              "");
}

TEST(InvariantsSnapshot, CommitMayPointIntoTheSnapshot)
{
    InvariantTracker tracker;
    Log tail = make_tail(5, 2, 1);
    EXPECT_EQ(tracker.observe(
                  compacted_view(1, Role::Follower, 1, 5, 5, tail)),
              "");
    EXPECT_EQ(tracker.observe(
                  compacted_view(1, Role::Follower, 1, 7, 5, tail)),
              "");
}

TEST(InvariantsSnapshot, CommitMustFitOffsetPlusTheLog)
{
    InvariantTracker tracker;
    Log tail = make_tail(5, 2, 1);
    std::string text = tracker.observe(
        compacted_view(1, Role::Follower, 1, 8, 5, tail));
    EXPECT_NE(
        text.find("commit index 8 is past its last log index 7"),
        std::string::npos);
}

TEST(InvariantsSnapshot, ASnapshotMayNotPassTheCommitIndex)
{
    InvariantTracker tracker;
    Log tail = make_tail(5, 2, 1);
    std::string text = tracker.observe(
        compacted_view(1, Role::Follower, 1, 4, 5, tail));
    EXPECT_NE(
        text.find("snapshot index 5 is past its commit index 4"),
        std::string::npos);
}

TEST(InvariantsSnapshot, CommittedEntriesAreReadAboveTheOffset)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1, 1, 1, 1, 1, 1});
    EXPECT_EQ(tracker.observe(view(1, Role::Follower, 1, 0, 7, full)),
              "");
    Log tail = make_tail(5, 2, 1);
    EXPECT_EQ(tracker.observe(
                  compacted_view(2, Role::Follower, 1, 7, 5, tail)),
              "");
}

TEST(InvariantsSnapshot, ADifferentEntryAboveTheOffsetIsCaught)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1, 1, 1, 1, 1, 1});
    tracker.observe(view(1, Role::Follower, 1, 0, 7, full));
    Log tail = make_tail(5, 2, 1);
    tail[1].command = "other";
    std::string text = tracker.observe(
        compacted_view(2, Role::Follower, 1, 7, 5, tail));
    EXPECT_NE(text.find("committed a different entry at index 7"),
              std::string::npos);
}

TEST(InvariantsSnapshot, ALeaderWithoutTheCompactedPartIsFine)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1, 1, 1, 1, 1, 1});
    tracker.observe(view(1, Role::Follower, 1, 0, 7, full));
    Log tail = make_tail(5, 2, 1);
    EXPECT_EQ(tracker.observe(
                  compacted_view(2, Role::Leader, 2, 7, 5, tail)),
              "");
}

TEST(InvariantsSnapshot, ALeaderMissingAnEntryAboveTheOffsetIsCaught)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1, 1, 1, 1, 1, 1});
    tracker.observe(view(1, Role::Follower, 1, 0, 7, full));
    Log tail = make_tail(5, 1, 1);
    std::string text = tracker.observe(
        compacted_view(2, Role::Leader, 2, 6, 5, tail));
    EXPECT_NE(text.find("lacks the entry at index 7"),
              std::string::npos);
}

TEST(InvariantsSnapshot, ALeaderWithAWrongEntryAboveTheOffsetIsCaught)
{
    InvariantTracker tracker;
    Log full = make_log({1, 1, 1, 1, 1, 1, 1});
    tracker.observe(view(1, Role::Follower, 1, 0, 7, full));
    Log tail = make_tail(5, 2, 1);
    tail[0].command = "other";
    std::string text = tracker.observe(
        compacted_view(2, Role::Leader, 2, 5, 5, tail));
    EXPECT_NE(text.find("lacks the entry at index 6"),
              std::string::npos);
}

namespace
{

Log make_log(const std::vector<std::uint64_t> &terms)
{
    Log log;
    for (std::uint64_t term : terms)
    {
        LogEntry entry;
        entry.index = log.size() + 1;
        entry.term = term;
        entry.command = "cmd" + std::to_string(entry.index);
        log.push_back(entry);
    }
    return log;
}

NodeView view(std::uint64_t id, Role role, std::uint64_t term,
              std::uint64_t voted_for, std::uint64_t commit,
              const Log &log)
{
    NodeView v;
    v.id = id;
    v.role = role;
    v.term = term;
    v.voted_for = voted_for;
    v.commit_index = commit;
    v.log = &log;
    return v;
}

NodeView compacted_view(std::uint64_t id, Role role,
                        std::uint64_t term, std::uint64_t commit,
                        std::uint64_t offset, const Log &log)
{
    NodeView v = view(id, role, term, 0, commit, log);
    v.log_offset = offset;
    return v;
}

Log make_tail(std::uint64_t offset, std::uint64_t count,
              std::uint64_t term)
{
    Log log;
    for (std::uint64_t i = 1; i <= count; i++)
    {
        LogEntry entry;
        entry.index = offset + i;
        entry.term = term;
        entry.command = "cmd" + std::to_string(entry.index);
        log.push_back(entry);
    }
    return log;
}

} // namespace
