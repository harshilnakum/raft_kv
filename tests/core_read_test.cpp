#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "raft_kv/core.h"

using raft_kv::Config;
using raft_kv::Core;
using raft_kv::DurableState;
using raft_kv::Message;
using raft_kv::MessageType;
using raft_kv::Output;
using raft_kv::ReadResult;
using raft_kv::Role;

namespace
{

Config make_config(std::uint64_t seed, int size)
{
    Config config;
    config.id = 1;
    config.seed = seed;
    for (int id = 2; id <= size; id++)
    {
        config.peers.push_back(static_cast<std::uint64_t>(id));
    }
    return config;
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

Message append_reply(std::uint64_t from, std::uint64_t term,
                     bool success, std::uint64_t match,
                     std::uint64_t read_seq)
{
    Message m;
    m.type = MessageType::AppendEntriesReply;
    m.from = from;
    m.to = 1;
    m.term = term;
    m.success = success;
    m.match_index = match;
    m.read_seq = read_seq;
    return m;
}

Core elected(const Config &config)
{
    Core core(config, DurableState());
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

Core ready_leader(const Config &config)
{
    Core core = elected(config);
    std::uint64_t noop = core.last_log_index();
    for (std::uint64_t peer : config.peers)
    {
        core.step(append_reply(peer, core.term(), true, noop, 0));
    }
    return core;
}

bool has_result(const Output &out, std::uint64_t id, bool ok)
{
    for (const ReadResult &result : out.reads)
    {
        if (result.id == id && result.ok == ok)
        {
            return true;
        }
    }
    return false;
}

} // namespace

TEST(ReadIndex, AFollowerRefusesARead)
{
    Core core(make_config(1, 3), DurableState());
    Output out = core.read_index(7);
    ASSERT_EQ(out.reads.size(), 1u);
    EXPECT_EQ(out.reads[0].id, 7u);
    EXPECT_FALSE(out.reads[0].ok);
    EXPECT_TRUE(out.messages.empty());
}

TEST(ReadIndex, ALeaderWithNothingCommittedInItsTermRefuses)
{
    Core core = elected(make_config(2, 3));
    ASSERT_EQ(core.role(), Role::Leader);
    EXPECT_EQ(core.commit_index(), 0u);
    Output out = core.read_index(7);
    EXPECT_TRUE(has_result(out, 7, false));
    EXPECT_TRUE(out.messages.empty());
}

TEST(ReadIndex, TheReadWaitsForAHeartbeatRound)
{
    Core core = ready_leader(make_config(3, 3));
    Output out = core.read_index(7);
    EXPECT_TRUE(out.reads.empty());
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].read_seq, 1u);
    EXPECT_EQ(out.messages[1].read_seq, 1u);
}

TEST(ReadIndex, OneAcknowledgementIsEnoughInAThreeNodeCluster)
{
    Core core = ready_leader(make_config(4, 3));
    std::uint64_t commit = core.commit_index();
    core.read_index(7);
    Output out =
        core.step(append_reply(2, core.term(), true, commit, 1));
    ASSERT_EQ(out.reads.size(), 1u);
    EXPECT_EQ(out.reads[0].id, 7u);
    EXPECT_TRUE(out.reads[0].ok);
    EXPECT_EQ(out.reads[0].index, commit);
}

TEST(ReadIndex, AnOlderSequenceDoesNotConfirmTheRead)
{
    Core core = ready_leader(make_config(5, 3));
    core.read_index(7);
    Output out = core.step(append_reply(2, core.term(), true, 1, 0));
    EXPECT_TRUE(out.reads.empty());
}

TEST(ReadIndex, ARejectionInTheCurrentTermStillConfirms)
{
    Core core = ready_leader(make_config(6, 3));
    core.read_index(7);
    Output out = core.step(append_reply(3, core.term(), false, 0, 1));
    EXPECT_TRUE(has_result(out, 7, true));
}

TEST(ReadIndex, AReplyFromAnOlderTermDoesNotConfirm)
{
    Core core = ready_leader(make_config(7, 3));
    core.read_index(7);
    Output out =
        core.step(append_reply(2, core.term() - 1, true, 1, 1));
    EXPECT_TRUE(out.reads.empty());
    EXPECT_EQ(core.role(), Role::Leader);
}

TEST(ReadIndex, ASingleNodeConfirmsAtOnce)
{
    Core core = elected(make_config(8, 1));
    ASSERT_EQ(core.role(), Role::Leader);
    ASSERT_EQ(core.commit_index(), 1u);
    Output out = core.read_index(7);
    EXPECT_TRUE(has_result(out, 7, true));
    EXPECT_TRUE(out.messages.empty());
}

TEST(ReadIndex, EachReadWaitsForItsOwnRound)
{
    Core core = ready_leader(make_config(9, 3));
    core.read_index(7);
    core.read_index(8);
    Output first =
        core.step(append_reply(2, core.term(), true, 1, 1));
    EXPECT_TRUE(has_result(first, 7, true));
    EXPECT_FALSE(has_result(first, 8, true));
    Output second =
        core.step(append_reply(2, core.term(), true, 1, 2));
    EXPECT_TRUE(has_result(second, 8, true));
}

TEST(ReadIndex, ALaterSequenceConfirmsEarlierReads)
{
    Core core = ready_leader(make_config(10, 3));
    core.read_index(7);
    core.read_index(8);
    Output out = core.step(append_reply(2, core.term(), true, 1, 2));
    EXPECT_TRUE(has_result(out, 7, true));
    EXPECT_TRUE(has_result(out, 8, true));
}

TEST(ReadIndex, TheReadKeepsTheCommitIndexFromWhenItStarted)
{
    Core core = ready_leader(make_config(11, 3));
    std::uint64_t at_start = core.commit_index();
    core.read_index(7);
    core.propose("later");
    core.step(append_reply(2, core.term(), true, at_start + 1, 0));
    ASSERT_GT(core.commit_index(), at_start);
    Output out = core.step(
        append_reply(3, core.term(), true, at_start + 1, 1));
    ASSERT_EQ(out.reads.size(), 1u);
    EXPECT_EQ(out.reads[0].index, at_start);
}

TEST(ReadIndex, TheReadStopsAtTheCommitIndexNotTheLastIndex)
{
    Core core = ready_leader(make_config(20, 3));
    std::uint64_t at_start = core.commit_index();
    core.propose("not committed yet");
    ASSERT_GT(core.last_log_index(), at_start);
    core.read_index(7);
    Output out = core.step(append_reply(2, core.term(), true, 0, 1));
    ASSERT_EQ(out.reads.size(), 1u);
    EXPECT_EQ(out.reads[0].index, at_start);
}

TEST(ReadIndex, ALateReplyCannotLowerAnAcknowledgement)
{
    Core core = ready_leader(make_config(21, 5));
    core.read_index(7);
    core.read_index(8);
    Output ahead =
        core.step(append_reply(2, core.term(), true, 1, 2));
    EXPECT_TRUE(ahead.reads.empty());
    Output late = core.step(append_reply(2, core.term(), true, 1, 1));
    EXPECT_TRUE(late.reads.empty());
    Output out = core.step(append_reply(3, core.term(), true, 1, 2));
    EXPECT_TRUE(has_result(out, 7, true));
    EXPECT_TRUE(has_result(out, 8, true));
}

TEST(ReadIndex, AFiveNodeClusterNeedsTwoOtherNodes)
{
    Core core = ready_leader(make_config(12, 5));
    core.read_index(7);
    Output one = core.step(append_reply(2, core.term(), true, 1, 1));
    EXPECT_TRUE(one.reads.empty());
    Output again =
        core.step(append_reply(2, core.term(), true, 1, 1));
    EXPECT_TRUE(again.reads.empty());
    Output two = core.step(append_reply(3, core.term(), true, 1, 1));
    EXPECT_TRUE(has_result(two, 7, true));
}

TEST(ReadIndex, LosingLeadershipFailsThePendingReads)
{
    Core core = ready_leader(make_config(13, 3));
    core.read_index(7);
    core.read_index(8);
    Message higher = append_reply(2, core.term() + 1, false, 0, 0);
    Output out = core.step(higher);
    EXPECT_EQ(core.role(), Role::Follower);
    EXPECT_TRUE(has_result(out, 7, false));
    EXPECT_TRUE(has_result(out, 8, false));
}

TEST(ReadIndex, AReadAfterAnotherElectionNeedsFreshAcknowledgements)
{
    Config config = make_config(14, 3);
    Core core = ready_leader(config);
    core.read_index(7);
    core.step(append_reply(2, core.term() + 1, false, 0, 0));
    for (int i = 0; i < 100; i++)
    {
        Output out = core.tick();
        if (out.persist_term_vote)
        {
            break;
        }
    }
    core.step(vote_reply(2, core.term()));
    ASSERT_EQ(core.role(), Role::Leader);
    std::uint64_t noop = core.last_log_index();
    core.step(append_reply(2, core.term(), true, noop, 0));
    Output out = core.read_index(9);
    EXPECT_TRUE(out.reads.empty());
}

TEST(ReadIndex, AFollowerEchoesTheSequenceInItsReply)
{
    Core core(make_config(15, 3), DurableState());
    Message m;
    m.type = MessageType::AppendEntries;
    m.from = 2;
    m.to = 1;
    m.term = 1;
    m.read_seq = 42;
    Output out = core.step(m);
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].read_seq, 42u);
}

TEST(ReadIndex, AFollowerEchoesTheSequenceWhenItRefusesAStaleLeader)
{
    DurableState state;
    state.term = 5;
    Core core(make_config(16, 3), state);
    Message m;
    m.type = MessageType::AppendEntries;
    m.from = 2;
    m.to = 1;
    m.term = 1;
    m.read_seq = 9;
    Output out = core.step(m);
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].read_seq, 9u);
    EXPECT_FALSE(out.messages[0].success);
}

TEST(ReadIndex, AFollowerEchoesTheSequenceForASnapshot)
{
    Core core(make_config(17, 3), DurableState());
    Message m;
    m.type = MessageType::InstallSnapshot;
    m.from = 2;
    m.to = 1;
    m.term = 1;
    m.read_seq = 7;
    m.snapshot.index = 3;
    m.snapshot.term = 1;
    Output out = core.step(m);
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].read_seq, 7u);
}

TEST(ReadIndex, HeartbeatsAfterTheReadCarryTheLatestSequence)
{
    Core core = ready_leader(make_config(18, 3));
    core.read_index(7);
    core.read_index(8);
    Output out;
    for (int i = 0; i < 20 && out.messages.empty(); i++)
    {
        out = core.tick();
    }
    ASSERT_FALSE(out.messages.empty());
    EXPECT_EQ(out.messages[0].read_seq, 2u);
}

TEST(ReadIndex, ASnapshotMessageCarriesTheSequenceToo)
{
    Core core = ready_leader(make_config(19, 3));
    for (int i = 1; i <= 4; i++)
    {
        core.propose("c");
    }
    core.step(append_reply(2, core.term(), true, 5, 0));
    ASSERT_GE(core.commit_index(), 5u);
    core.compact(core.commit_index(), "state");
    core.read_index(7);
    core.step(append_reply(3, core.term(), false, 0, 0));
    Output out;
    for (int i = 0; i < 20 && out.messages.empty(); i++)
    {
        out = core.tick();
    }
    bool found = false;
    for (const Message &m : out.messages)
    {
        if (m.type == MessageType::InstallSnapshot)
        {
            found = true;
            EXPECT_EQ(m.read_seq, 1u);
        }
    }
    EXPECT_TRUE(found);
}
