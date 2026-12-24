#include <gtest/gtest.h>

#include <cstdint>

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
Message vote_request(std::uint64_t from, std::uint64_t term,
                     std::uint64_t last_index,
                     std::uint64_t last_term);
Message vote_reply(std::uint64_t from, std::uint64_t term,
                   bool granted);
LogEntry make_entry(std::uint64_t index, std::uint64_t term);
DurableState state_with_log(std::uint64_t term, int count,
                            std::uint64_t entry_term);
void make_candidate(Core &core);
void make_leader(Core &core);

} // namespace

TEST(Vote, GrantsFirstCandidate)
{
    Core core(make_config(1), DurableState());
    Output out = core.step(vote_request(2, 1, 0, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].type, MessageType::RequestVoteReply);
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].to, 2u);
    EXPECT_EQ(out.messages[0].from, 1u);
    EXPECT_EQ(out.messages[0].term, 1u);
    EXPECT_EQ(core.voted_for(), 2u);
    EXPECT_EQ(core.term(), 1u);
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Vote, GrantingInTheCurrentTermMustBeSaved)
{
    DurableState state;
    state.term = 4;
    Core core(make_config(2), state);
    Output out = core.step(vote_request(2, 4, 0, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(core.voted_for(), 2u);
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Vote, RejectingInTheCurrentTermSavesNothing)
{
    DurableState state;
    state.term = 4;
    state.voted_for = 3;
    Core core(make_config(2), state);
    Output out = core.step(vote_request(2, 4, 0, 0));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_FALSE(out.persist_term_vote);
}

TEST(Vote, RejectsStaleTerm)
{
    DurableState state;
    state.term = 5;
    Core core(make_config(2), state);
    Output out = core.step(vote_request(2, 3, 0, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].term, 5u);
    EXPECT_EQ(core.term(), 5u);
    EXPECT_FALSE(out.persist_term_vote);
}

TEST(Vote, SecondCandidateInSameTermIsRejected)
{
    Core core(make_config(3), DurableState());
    core.step(vote_request(2, 1, 0, 0));
    Output out = core.step(vote_request(3, 1, 0, 0));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(core.voted_for(), 2u);
}

TEST(Vote, SameCandidateAskingAgainIsGranted)
{
    Core core(make_config(4), DurableState());
    core.step(vote_request(2, 1, 0, 0));
    Output out = core.step(vote_request(2, 1, 0, 0));
    EXPECT_TRUE(out.messages[0].success);
}

TEST(Vote, HigherTermClearsOldVote)
{
    Core core(make_config(5), DurableState());
    core.step(vote_request(2, 1, 0, 0));
    Output out = core.step(vote_request(3, 2, 0, 0));
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(core.term(), 2u);
    EXPECT_EQ(core.voted_for(), 3u);
}

TEST(Vote, RejectsCandidateWithOlderLastTerm)
{
    Core core(make_config(6), state_with_log(3, 2, 3));
    Output out = core.step(vote_request(2, 4, 5, 2));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(core.term(), 4u);
    EXPECT_EQ(core.voted_for(), 0u);
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Vote, RejectsCandidateWithShorterLogInSameTerm)
{
    Core core(make_config(7), state_with_log(3, 3, 3));
    Output out = core.step(vote_request(2, 4, 2, 3));
    EXPECT_FALSE(out.messages[0].success);
}

TEST(Vote, GrantsCandidateWithEqualLog)
{
    Core core(make_config(8), state_with_log(3, 3, 3));
    Output out = core.step(vote_request(2, 4, 3, 3));
    EXPECT_TRUE(out.messages[0].success);
}

TEST(Vote, GrantsCandidateWithLongerLog)
{
    Core core(make_config(9), state_with_log(3, 3, 3));
    Output out = core.step(vote_request(2, 4, 9, 3));
    EXPECT_TRUE(out.messages[0].success);
}

TEST(Vote, HigherLastTermBeatsLongerLog)
{
    Core core(make_config(10), state_with_log(3, 5, 2));
    Output out = core.step(vote_request(2, 4, 1, 3));
    EXPECT_TRUE(out.messages[0].success);
}

TEST(Vote, GrantingResetsElectionTimer)
{
    Core core(make_config(11), DurableState());
    core.tick();
    core.tick();
    EXPECT_EQ(core.quiet_ticks(), 2u);
    core.step(vote_request(2, 1, 0, 0));
    EXPECT_EQ(core.quiet_ticks(), 0u);
}

TEST(Vote, RefusingDoesNotResetElectionTimer)
{
    DurableState state;
    state.term = 5;
    Core core(make_config(12), state);
    core.tick();
    core.tick();
    core.step(vote_request(2, 3, 0, 0));
    EXPECT_EQ(core.quiet_ticks(), 2u);
}

TEST(Vote, CandidateRefusesOtherCandidateInSameTerm)
{
    Core core(make_config(13), DurableState());
    make_candidate(core);
    Output out = core.step(vote_request(2, 1, 0, 0));
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(core.role(), Role::Candidate);
}

TEST(Vote, CandidateGrantsHigherTermAndStepsDown)
{
    Core core(make_config(14), DurableState());
    make_candidate(core);
    Output out = core.step(vote_request(2, 2, 0, 0));
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.term(), 2u);
    EXPECT_EQ(core.voted_for(), 2u);
}

TEST(Vote, MessageForAnotherNodeIsIgnored)
{
    Core core(make_config(15), DurableState());
    Message m = vote_request(2, 7, 0, 0);
    m.to = 3;
    Output out = core.step(m);
    EXPECT_TRUE(out.messages.empty());
    EXPECT_EQ(core.term(), 0u);
}

TEST(Election, OneVoteOfTwoPeersWins)
{
    Core core(make_config(16), DurableState());
    make_candidate(core);
    Output out = core.step(vote_reply(2, 1, true));
    EXPECT_EQ(core.role(), Role::Leader);
    EXPECT_EQ(core.leader_id(), 1u);
    EXPECT_EQ(out.messages.size(), 2u);
    for (const auto &m : out.messages)
    {
        EXPECT_EQ(m.type, MessageType::AppendEntries);
        EXPECT_EQ(m.term, 1u);
    }
}

TEST(Election, DeniedVotesDoNotCount)
{
    Core core(make_config(17), DurableState());
    make_candidate(core);
    core.step(vote_reply(2, 1, false));
    core.step(vote_reply(3, 1, false));
    EXPECT_EQ(core.role(), Role::Candidate);
}

TEST(Election, SamePeerCountsOnce)
{
    Core core(make_config(18, 5), DurableState());
    make_candidate(core);
    core.step(vote_reply(2, 1, true));
    core.step(vote_reply(2, 1, true));
    EXPECT_EQ(core.role(), Role::Candidate);
    core.step(vote_reply(3, 1, true));
    EXPECT_EQ(core.role(), Role::Leader);
}

TEST(Election, FiveNodesNeedThreeVotesIncludingSelf)
{
    Core core(make_config(19, 5), DurableState());
    make_candidate(core);
    core.step(vote_reply(2, 1, true));
    EXPECT_EQ(core.role(), Role::Candidate);
    core.step(vote_reply(3, 1, true));
    EXPECT_EQ(core.role(), Role::Leader);
}

TEST(Election, ReplyFromOlderTermIsIgnored)
{
    Core core(make_config(20), DurableState());
    make_candidate(core);
    make_candidate(core);
    EXPECT_EQ(core.term(), 2u);
    core.step(vote_reply(2, 1, true));
    EXPECT_EQ(core.role(), Role::Candidate);
}

TEST(Election, ReplyWithHigherTermStepsDown)
{
    Core core(make_config(21), DurableState());
    make_candidate(core);
    Output out = core.step(vote_reply(2, 5, false));
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.term(), 5u);
    EXPECT_EQ(core.voted_for(), 0u);
    EXPECT_TRUE(out.persist_term_vote);
}

TEST(Election, LateReplyAfterWinningChangesNothing)
{
    Core core(make_config(22), DurableState());
    make_leader(core);
    Output out = core.step(vote_reply(3, 1, true));
    EXPECT_EQ(core.role(), Role::Leader);
    EXPECT_TRUE(out.messages.empty());
    EXPECT_TRUE(out.append_entries.empty());
}

TEST(Election, ReplyWhenNotACandidateIsIgnored)
{
    Core core(make_config(23), DurableState());
    Output out = core.step(vote_reply(2, 0, true));
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_TRUE(out.messages.empty());
}

TEST(Election, LeaderAppendsNoopAtNextIndex)
{
    Core core(make_config(24), state_with_log(1, 2, 1));
    make_candidate(core);
    Output out = core.step(vote_reply(2, 2, true));
    ASSERT_EQ(out.append_entries.size(), 1u);
    EXPECT_EQ(out.append_entries[0].index, 3u);
    EXPECT_EQ(out.append_entries[0].term, 2u);
    EXPECT_EQ(out.append_entries[0].command, "");
    EXPECT_EQ(core.last_log_index(), 3u);
}

TEST(Election, LeaderStartsPeerTrackingAtItsOwnLog)
{
    Core core(make_config(25), state_with_log(1, 2, 1));
    make_candidate(core);
    core.step(vote_reply(2, 2, true));
    EXPECT_EQ(core.next_index(2), 3u);
    EXPECT_EQ(core.next_index(3), 3u);
    EXPECT_EQ(core.match_index(2), 0u);
}

TEST(Election, FirstAppendEntriesCarriesTheNoop)
{
    Core core(make_config(26), state_with_log(1, 2, 1));
    make_candidate(core);
    Output out = core.step(vote_reply(2, 2, true));
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].prev_log_index, 2u);
    EXPECT_EQ(out.messages[0].prev_log_term, 1u);
    ASSERT_EQ(out.messages[0].entries.size(), 1u);
    EXPECT_EQ(out.messages[0].entries[0].index, 3u);
}

TEST(Election, SingleNodeWinsAtOnceAndCommitsItsNoop)
{
    Config config = make_config(27);
    config.peers.clear();
    Core core(config, DurableState());
    Output out;
    for (int i = 0; i < 50 && core.role() != Role::Leader; i++)
    {
        out = core.tick();
    }
    EXPECT_EQ(core.role(), Role::Leader);
    EXPECT_EQ(core.commit_index(), 1u);
    ASSERT_EQ(out.committed.size(), 1u);
}

TEST(Heartbeat, LeaderSendsOnTheConfiguredInterval)
{
    Core core(make_config(28), DurableState());
    make_leader(core);
    EXPECT_TRUE(core.tick().messages.empty());
    EXPECT_TRUE(core.tick().messages.empty());
    Output third = core.tick();
    EXPECT_EQ(third.messages.size(), 2u);
    EXPECT_TRUE(core.tick().messages.empty());
    EXPECT_TRUE(core.tick().messages.empty());
    EXPECT_EQ(core.tick().messages.size(), 2u);
}

TEST(Heartbeat, LeaderNeverStartsAnElection)
{
    Core core(make_config(29), DurableState());
    make_leader(core);
    for (int i = 0; i < 200; i++)
    {
        core.tick();
    }
    EXPECT_EQ(core.role(), Role::Leader);
    EXPECT_EQ(core.term(), 1u);
}

TEST(Heartbeat, LeaderStepsDownOnHigherTermRequest)
{
    Core core(make_config(30), DurableState());
    make_leader(core);
    Output out = core.step(vote_request(2, 4, 9, 4));
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_EQ(core.term(), 4u);
    EXPECT_TRUE(out.messages[0].success);
}

TEST(Heartbeat, LeaderRefusesSameTermRequest)
{
    Core core(make_config(31), DurableState());
    make_leader(core);
    Output out = core.step(vote_request(2, 1, 9, 1));
    EXPECT_EQ(core.role(), Role::Leader);
    EXPECT_FALSE(out.messages[0].success);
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

Message vote_request(std::uint64_t from, std::uint64_t term,
                     std::uint64_t last_index,
                     std::uint64_t last_term)
{
    Message m;
    m.type = MessageType::RequestVote;
    m.from = from;
    m.to = 1;
    m.term = term;
    m.last_log_index = last_index;
    m.last_log_term = last_term;
    return m;
}

Message vote_reply(std::uint64_t from, std::uint64_t term,
                   bool granted)
{
    Message m;
    m.type = MessageType::RequestVoteReply;
    m.from = from;
    m.to = 1;
    m.term = term;
    m.success = granted;
    return m;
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

void make_candidate(Core &core)
{
    for (int i = 0; i < 100; i++)
    {
        Output out = core.tick();
        if (out.persist_term_vote)
        {
            return;
        }
    }
}

void make_leader(Core &core)
{
    make_candidate(core);
    core.step(vote_reply(2, core.term(), true));
}

} // namespace
