#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "raft_kv/core.h"

using raft_kv::Config;
using raft_kv::Core;
using raft_kv::DurableState;
using raft_kv::LogEntry;
using raft_kv::Message;
using raft_kv::MessageType;
using raft_kv::Output;
using raft_kv::Role;

namespace
{

Config make_config(std::uint64_t seed, int size = 3);
LogEntry make_entry(std::uint64_t index, std::uint64_t term);
DurableState state_with_log(std::uint64_t term, int count,
                            std::uint64_t entry_term);
Message append_request(std::uint64_t term, std::uint64_t prev_index,
                       std::uint64_t prev_term, int count,
                       std::uint64_t entry_term,
                       std::uint64_t commit);
Message append_reply(std::uint64_t from, std::uint64_t term,
                     bool success, std::uint64_t match);
Message vote_reply(std::uint64_t from, std::uint64_t term);
Core make_leader(const Config &config, const DurableState &state);

} // namespace

TEST(Append, StaleTermIsRejected)
{
    DurableState state;
    state.term = 5;
    Core core(make_config(1), state);
    core.tick();
    Output out = core.step(append_request(3, 0, 0, 1, 3, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].term, 5u);
    EXPECT_EQ(core.last_log_index(), 0u);
    EXPECT_EQ(core.quiet_ticks(), 1u);
}

TEST(Append, EmptyHeartbeatIsAcceptedAndResetsTimer)
{
    Core core(make_config(2), DurableState());
    core.tick();
    core.tick();
    Output out = core.step(append_request(1, 0, 0, 0, 1, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].type, MessageType::AppendEntriesReply);
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 0u);
    EXPECT_EQ(core.quiet_ticks(), 0u);
    EXPECT_EQ(core.leader_id(), 2u);
    EXPECT_EQ(core.term(), 1u);
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Append, EntriesAreAppendedToAnEmptyLog)
{
    Core core(make_config(3), DurableState());
    Output out = core.step(append_request(1, 0, 0, 2, 1, 0));
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 2u);
    EXPECT_EQ(core.last_log_index(), 2u);
    EXPECT_EQ(out.append_entries.size(), 2u);
    EXPECT_EQ(out.truncate_from, 0u);
}

TEST(Append, MissingPreviousEntryIsRejectedWithHint)
{
    Core core(make_config(4), DurableState());
    Output out = core.step(append_request(1, 3, 1, 1, 1, 0));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 0u);
    EXPECT_EQ(core.last_log_index(), 0u);
}

TEST(Append, ShortLogHintIsItsLastIndex)
{
    Core core(make_config(5), state_with_log(1, 2, 1));
    Output out = core.step(append_request(1, 5, 1, 1, 1, 0));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 2u);
}

TEST(Append, PreviousTermMismatchIsRejectedWithHint)
{
    Core core(make_config(6), state_with_log(1, 3, 1));
    Output out = core.step(append_request(2, 3, 2, 1, 2, 0));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 2u);
    EXPECT_EQ(core.last_log_index(), 3u);
}

TEST(Append, ConflictingEntriesReplaceTheTail)
{
    Core core(make_config(7), state_with_log(1, 3, 1));
    Output out = core.step(append_request(2, 1, 1, 2, 2, 0));
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.truncate_from, 2u);
    EXPECT_EQ(out.append_entries.size(), 2u);
    ASSERT_EQ(core.log().size(), 3u);
    EXPECT_EQ(core.log()[0].term, 1u);
    EXPECT_EQ(core.log()[1].term, 2u);
    EXPECT_EQ(core.log()[2].term, 2u);
}

TEST(Append, MatchingEntriesAreNotWrittenAgain)
{
    Core core(make_config(8), DurableState());
    core.step(append_request(1, 0, 0, 3, 1, 0));
    Output out = core.step(append_request(1, 0, 0, 3, 1, 0));
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 3u);
    EXPECT_TRUE(out.append_entries.empty());
    EXPECT_EQ(out.truncate_from, 0u);
}

TEST(Append, OldShorterMessageDoesNotCutTheLog)
{
    Core core(make_config(9), state_with_log(1, 3, 1));
    Output out = core.step(append_request(1, 0, 0, 1, 1, 0));
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 1u);
    EXPECT_EQ(core.last_log_index(), 3u);
    EXPECT_EQ(out.truncate_from, 0u);
}

TEST(Append, CommitFollowsTheLeader)
{
    Core core(make_config(10), DurableState());
    Output out = core.step(append_request(1, 0, 0, 3, 1, 2));
    EXPECT_EQ(core.commit_index(), 2u);
    ASSERT_EQ(out.committed.size(), 2u);
    EXPECT_EQ(out.committed[0].index, 1u);
    EXPECT_EQ(out.committed[1].index, 2u);
}

TEST(Append, CommitIsLimitedToWhatMatched)
{
    Core core(make_config(11), DurableState());
    core.step(append_request(1, 0, 0, 2, 1, 10));
    EXPECT_EQ(core.commit_index(), 2u);
}

TEST(Append, CommitNeverGoesBackwards)
{
    Core core(make_config(12), DurableState());
    core.step(append_request(1, 0, 0, 3, 1, 3));
    Output out = core.step(append_request(1, 0, 0, 3, 1, 1));
    EXPECT_EQ(core.commit_index(), 3u);
    EXPECT_TRUE(out.committed.empty());
}

TEST(Append, SameEntriesAreHandedOverOnlyOnce)
{
    Core core(make_config(13), DurableState());
    core.step(append_request(1, 0, 0, 2, 1, 2));
    Output out = core.step(append_request(1, 0, 0, 2, 1, 2));
    EXPECT_TRUE(out.committed.empty());
}

TEST(Append, HeartbeatDoesNotCommitPastItsPreviousIndex)
{
    Core core(make_config(14), state_with_log(1, 3, 1));
    Output out = core.step(append_request(1, 1, 1, 0, 1, 3));
    EXPECT_EQ(core.commit_index(), 1u);
    EXPECT_EQ(out.committed.size(), 1u);
}

TEST(Append, CandidateStepsDownForALeaderOfTheSameTerm)
{
    Core core(make_config(15), DurableState());
    for (int i = 0; i < 100 && core.role() != Role::Candidate; i++)
    {
        core.tick();
    }
    ASSERT_EQ(core.role(), Role::Candidate);
    core.step(append_request(core.term(), 0, 0, 0, 1, 0));
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.leader_id(), 2u);
}

TEST(Append, HigherTermIsAdoptedAndSaved)
{
    DurableState state;
    state.term = 2;
    state.voted_for = 3;
    Core core(make_config(16), state);
    Output out = core.step(append_request(6, 0, 0, 0, 6, 0));
    EXPECT_EQ(core.term(), 6u);
    EXPECT_EQ(core.voted_for(), 0u);
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Append, SameTermDoesNotCauseASave)
{
    DurableState state;
    state.term = 4;
    Core core(make_config(17), state);
    Output out = core.step(append_request(4, 0, 0, 0, 4, 0));
    EXPECT_FALSE(out.persist_term_vote);
}

TEST(Propose, FollowerRefuses)
{
    Core core(make_config(18), DurableState());
    Output out = core.propose("x");
    EXPECT_EQ(out.proposed_index, 0u);
    EXPECT_TRUE(out.messages.empty());
    EXPECT_TRUE(out.append_entries.empty());
}

TEST(Propose, LeaderAppendsAndSendsToEveryPeer)
{
    Core core = make_leader(make_config(19), DurableState());
    Output out = core.propose("x");
    EXPECT_EQ(out.proposed_index, 2u);
    ASSERT_EQ(out.append_entries.size(), 1u);
    EXPECT_EQ(out.append_entries[0].command, "x");
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].prev_log_index, 0u);
    EXPECT_EQ(out.messages[0].entries.size(), 2u);
    EXPECT_EQ(core.last_log_index(), 2u);
}

TEST(Propose, SingleNodeCommitsAtOnce)
{
    Config config = make_config(20);
    config.peers.clear();
    Core core = make_leader(config, DurableState());
    Output out = core.propose("x");
    EXPECT_EQ(core.commit_index(), 2u);
    ASSERT_EQ(out.committed.size(), 1u);
    EXPECT_EQ(out.committed[0].command, "x");
}

TEST(Leader, SuccessMovesMatchAndNextIndex)
{
    Core core = make_leader(make_config(21), DurableState());
    core.step(append_reply(2, 1, true, 1));
    EXPECT_EQ(core.match_index(2), 1u);
    EXPECT_EQ(core.next_index(2), 2u);
}

TEST(Leader, MajorityCommitsTheEntry)
{
    Core core = make_leader(make_config(22), DurableState());
    Output out = core.step(append_reply(2, 1, true, 1));
    EXPECT_EQ(core.commit_index(), 1u);
    ASSERT_EQ(out.committed.size(), 1u);
}

TEST(Leader, NoCommitWithoutMajority)
{
    Core core = make_leader(make_config(23, 5), DurableState());
    core.step(append_reply(2, 1, true, 1));
    EXPECT_EQ(core.commit_index(), 0u);
    core.step(append_reply(3, 1, true, 1));
    EXPECT_EQ(core.commit_index(), 1u);
}

TEST(Leader, OldTermEntriesAreNotCommittedByCounting)
{
    DurableState state = state_with_log(1, 1, 1);
    state.term = 1;
    Core core = make_leader(make_config(24), state);
    EXPECT_EQ(core.term(), 2u);
    core.step(append_reply(2, 2, true, 1));
    EXPECT_EQ(core.commit_index(), 0u);
    Output out = core.step(append_reply(2, 2, true, 2));
    EXPECT_EQ(core.commit_index(), 2u);
    EXPECT_EQ(out.committed.size(), 2u);
}

TEST(Leader, FailureBacksOffAndResends)
{
    Core core = make_leader(make_config(25), state_with_log(1, 3, 1));
    EXPECT_EQ(core.next_index(2), 4u);
    Output out = core.step(append_reply(2, 2, false, 1));
    EXPECT_EQ(core.next_index(2), 2u);
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].to, 2u);
    EXPECT_EQ(out.messages[0].prev_log_index, 1u);
    EXPECT_EQ(out.messages[0].entries.size(), 3u);
}

TEST(Leader, BackoffNeverGoesBelowOne)
{
    Core core = make_leader(make_config(26), DurableState());
    core.step(append_reply(2, 1, false, 0));
    core.step(append_reply(2, 1, false, 0));
    EXPECT_EQ(core.next_index(2), 1u);
}

TEST(Leader, OldReplyDoesNotMoveMatchBack)
{
    Core core = make_leader(make_config(27), state_with_log(1, 2, 1));
    core.step(append_reply(2, 2, true, 3));
    core.step(append_reply(2, 2, true, 1));
    EXPECT_EQ(core.match_index(2), 3u);
    EXPECT_EQ(core.next_index(2), 4u);
}

TEST(Leader, HigherTermReplyStepsDown)
{
    Core core = make_leader(make_config(28), DurableState());
    core.step(append_reply(2, 9, false, 0));
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.term(), 9u);
}

TEST(Leader, ReplyFromAnOldTermIsIgnored)
{
    Core core = make_leader(make_config(29), state_with_log(1, 1, 1));
    core.step(append_reply(2, 1, true, 1));
    EXPECT_EQ(core.match_index(2), 0u);
}

TEST(Append, AStaleRequestNeverLowersTheCommitIndex)
{
    DurableState state = state_with_log(1, 5, 1);
    Core core(make_config(1), state);
    core.step(append_request(1, 4, 1, 1, 1, 5));
    ASSERT_EQ(core.commit_index(), 5u);

    Output out = core.step(append_request(1, 1, 1, 1, 1, 7));
    EXPECT_EQ(core.commit_index(), 5u);
    EXPECT_TRUE(out.committed.empty());

    out = core.step(append_request(1, 5, 1, 0, 1, 9));
    EXPECT_EQ(core.commit_index(), 5u);
    EXPECT_TRUE(out.committed.empty());
}

TEST(Leader, ReplyFromAnUnknownNodeIsIgnored)
{
    Core core = make_leader(make_config(30), DurableState());
    Output out = core.step(append_reply(9, 1, true, 1));
    EXPECT_TRUE(out.messages.empty());
    EXPECT_EQ(core.commit_index(), 0u);
}

TEST(Leader, BatchesAreLimited)
{
    Config config = make_config(31);
    config.max_entries_per_message = 2;
    Core core = make_leader(config, state_with_log(1, 4, 1));
    Output out = core.step(append_reply(2, 2, false, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].entries.size(), 2u);
}

TEST(Leader, CatchUpContinuesAfterASuccess)
{
    Config config = make_config(32);
    config.max_entries_per_message = 2;
    Core core = make_leader(config, state_with_log(1, 4, 1));
    core.step(append_reply(2, 2, false, 0));
    Output out = core.step(append_reply(2, 2, true, 2));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].prev_log_index, 2u);
    EXPECT_EQ(out.messages[0].entries.size(), 2u);
    EXPECT_EQ(out.messages[0].entries[0].index, 3u);
}

TEST(Leader, HeartbeatsCarryTheCommitIndex)
{
    Core core = make_leader(make_config(33), DurableState());
    core.step(append_reply(2, 1, true, 1));
    Output out;
    for (int i = 0; i < 3; i++)
    {
        out = core.tick();
    }
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].leader_commit, 1u);
}

namespace
{

Config make_config(std::uint64_t seed, int size)
{
    Config config;
    config.id = 1;
    for (int i = 2; i <= size; i++)
    {
        config.peers.push_back(i);
    }
    config.seed = seed;
    return config;
}

LogEntry make_entry(std::uint64_t index, std::uint64_t term)
{
    LogEntry entry;
    entry.index = index;
    entry.term = term;
    entry.command = "c" + std::to_string(index);
    return entry;
}

DurableState state_with_log(std::uint64_t term, int count,
                            std::uint64_t entry_term)
{
    DurableState state;
    state.term = term;
    for (int i = 1; i <= count; i++)
    {
        state.log.push_back(make_entry(i, entry_term));
    }
    return state;
}

Message append_request(std::uint64_t term, std::uint64_t prev_index,
                       std::uint64_t prev_term, int count,
                       std::uint64_t entry_term, std::uint64_t commit)
{
    Message m;
    m.type = MessageType::AppendEntries;
    m.from = 2;
    m.to = 1;
    m.term = term;
    m.prev_log_index = prev_index;
    m.prev_log_term = prev_term;
    m.leader_commit = commit;
    for (int i = 1; i <= count; i++)
    {
        m.entries.push_back(make_entry(prev_index + i, entry_term));
    }
    return m;
}

Message append_reply(std::uint64_t from, std::uint64_t term,
                     bool success, std::uint64_t match)
{
    Message m;
    m.type = MessageType::AppendEntriesReply;
    m.from = from;
    m.to = 1;
    m.term = term;
    m.success = success;
    m.match_index = match;
    return m;
}

Message vote_reply(std::uint64_t from, std::uint64_t term)
{
    Message m;
    m.type = MessageType::RequestVoteReply;
    m.from = from;
    m.to = 1;
    m.term = term;
    m.success = true;
    return m;
}

Core make_leader(const Config &config, const DurableState &state)
{
    Core core(config, state);
    for (int i = 0; i < 100; i++)
    {
        Output out = core.tick();
        if (out.persist_term_vote)
        {
            break;
        }
    }
    for (std::uint64_t peer : config.peers)
    {
        core.step(vote_reply(peer, core.term()));
    }
    return core;
}

} // namespace
