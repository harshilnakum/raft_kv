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
DurableState snapshot_state(std::uint64_t term, std::uint64_t index,
                            std::uint64_t snapshot_term, int count,
                            std::uint64_t entry_term);
Message append_request(std::uint64_t term, std::uint64_t prev_index,
                       std::uint64_t prev_term, int count,
                       std::uint64_t entry_term,
                       std::uint64_t commit);
Message vote_request(std::uint64_t term, std::uint64_t last_index,
                     std::uint64_t last_term);
Message append_reply(std::uint64_t from, std::uint64_t term,
                     bool success, std::uint64_t match);
Message vote_reply(std::uint64_t from, std::uint64_t term);
Core make_leader(const Config &config, const DurableState &state);

} // namespace

TEST(SnapshotOffset, ACoreStartsFromItsSnapshot)
{
    Core core(make_config(1), snapshot_state(3, 5, 2, 2, 3));
    EXPECT_EQ(core.snapshot_index(), 5u);
    EXPECT_EQ(core.snapshot_term(), 2u);
    EXPECT_EQ(core.commit_index(), 5u);
    EXPECT_EQ(core.last_log_index(), 7u);
    EXPECT_EQ(core.log().size(), 2u);
}

TEST(SnapshotOffset, ASnapshotWithNoLogEndsAtTheSnapshot)
{
    Core core(make_config(2), snapshot_state(3, 5, 2, 0, 0));
    EXPECT_EQ(core.last_log_index(), 5u);
    EXPECT_EQ(core.commit_index(), 5u);
    EXPECT_TRUE(core.log().empty());
}

TEST(SnapshotOffset, AnElectionAsksWithTheSnapshotPosition)
{
    Core core(make_config(3), snapshot_state(3, 5, 2, 0, 0));
    for (int i = 0; i < 100; i++)
    {
        Output out = core.tick();
        if (out.messages.empty() == false)
        {
            EXPECT_EQ(out.messages[0].last_log_index, 5u);
            EXPECT_EQ(out.messages[0].last_log_term, 2u);
            return;
        }
    }
    FAIL() << "no election started";
}

TEST(SnapshotOffset, AVoterComparesWithTheSnapshotPosition)
{
    Core behind(make_config(4), snapshot_state(3, 5, 2, 0, 0));
    Output refused = behind.step(vote_request(4, 4, 2));
    ASSERT_EQ(refused.messages.size(), 1u);
    EXPECT_FALSE(refused.messages[0].success);

    Core same(make_config(5), snapshot_state(3, 5, 2, 0, 0));
    Output granted = same.step(vote_request(4, 5, 2));
    ASSERT_EQ(granted.messages.size(), 1u);
    EXPECT_TRUE(granted.messages[0].success);

    Core older(make_config(6), snapshot_state(3, 5, 2, 0, 0));
    Output newer_term = older.step(vote_request(4, 1, 3));
    ASSERT_EQ(newer_term.messages.size(), 1u);
    EXPECT_TRUE(newer_term.messages[0].success);
}

TEST(SnapshotOffset, AFollowerAcceptsEntriesAfterTheSnapshot)
{
    Core core(make_config(7), snapshot_state(3, 5, 2, 0, 0));
    Output out = core.step(append_request(3, 5, 2, 2, 3, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 7u);
    EXPECT_EQ(core.last_log_index(), 7u);
    ASSERT_EQ(out.append_entries.size(), 2u);
    EXPECT_EQ(out.append_entries[0].index, 6u);
    EXPECT_EQ(core.log()[0].index, 6u);
}

TEST(SnapshotOffset, ASnapshotTermMismatchIsRejected)
{
    Core core(make_config(8), snapshot_state(3, 5, 2, 0, 0));
    Output out = core.step(append_request(3, 5, 1, 1, 3, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_FALSE(out.messages[0].success);
    EXPECT_EQ(core.last_log_index(), 5u);
}

TEST(SnapshotOffset, EntriesInsideTheSnapshotAreSkipped)
{
    Core core(make_config(9), snapshot_state(3, 5, 2, 0, 0));
    Output out = core.step(append_request(3, 3, 2, 4, 2, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_EQ(out.messages[0].match_index, 7u);
    ASSERT_EQ(out.append_entries.size(), 2u);
    EXPECT_EQ(out.append_entries[0].index, 6u);
    EXPECT_EQ(out.truncate_from, 0u);
    EXPECT_EQ(core.log().size(), 2u);
}

TEST(SnapshotOffset, AMessageEntirelyInsideTheSnapshotChangesNothing)
{
    Core core(make_config(10), snapshot_state(3, 5, 2, 1, 3));
    Output out = core.step(append_request(3, 1, 2, 3, 2, 0));
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_TRUE(out.messages[0].success);
    EXPECT_TRUE(out.append_entries.empty());
    EXPECT_EQ(out.truncate_from, 0u);
    EXPECT_EQ(core.last_log_index(), 6u);
}

TEST(SnapshotOffset, AConflictReplacesTheTailAboveTheSnapshot)
{
    Core core(make_config(11), snapshot_state(3, 5, 2, 3, 3));
    Message m = append_request(4, 6, 3, 1, 4, 0);
    Output out = core.step(m);
    EXPECT_EQ(out.truncate_from, 7u);
    ASSERT_EQ(out.append_entries.size(), 1u);
    EXPECT_EQ(out.append_entries[0].index, 7u);
    EXPECT_EQ(core.log().size(), 2u);
    EXPECT_EQ(core.log()[1].term, 4u);
    EXPECT_EQ(core.last_log_index(), 7u);
}

TEST(SnapshotOffset,
     MatchingEntriesAboveTheSnapshotAreNotWrittenAgain)
{
    Core core(make_config(12), snapshot_state(3, 5, 2, 2, 3));
    Output out = core.step(append_request(3, 5, 2, 2, 3, 0));
    EXPECT_TRUE(out.append_entries.empty());
    EXPECT_EQ(out.truncate_from, 0u);
}

TEST(SnapshotOffset, OnlyNewEntriesAreHandedOverForCommit)
{
    Core core(make_config(13), snapshot_state(3, 5, 2, 0, 0));
    Output out = core.step(append_request(3, 5, 2, 3, 3, 7));
    ASSERT_EQ(out.committed.size(), 2u);
    EXPECT_EQ(out.committed[0].index, 6u);
    EXPECT_EQ(out.committed[1].index, 7u);
    EXPECT_EQ(core.commit_index(), 7u);
}

TEST(SnapshotOffset, ACommitInsideTheSnapshotHandsOverNothing)
{
    Core core(make_config(14), snapshot_state(3, 5, 2, 1, 3));
    Output out = core.step(append_request(3, 5, 2, 0, 3, 4));
    EXPECT_TRUE(out.committed.empty());
    EXPECT_EQ(core.commit_index(), 5u);
}

TEST(SnapshotOffset, ALeaderSendsFromTheEndOfItsLog)
{
    Config config = make_config(15);
    Core core = make_leader(config, snapshot_state(3, 5, 2, 2, 3));
    ASSERT_EQ(core.role(), Role::Leader);
    EXPECT_EQ(core.next_index(2), 8u);
    Output out = core.propose("x");
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].prev_log_index, 7u);
    EXPECT_EQ(out.messages[0].prev_log_term, 3u);
    ASSERT_EQ(out.messages[0].entries.size(), 2u);
    EXPECT_EQ(out.messages[0].entries[0].index, 8u);
    EXPECT_EQ(out.messages[0].entries[1].index, 9u);
    EXPECT_EQ(out.messages[0].entries[1].command, "x");
}

TEST(SnapshotOffset, ALeaderWithOnlyASnapshotUsesItsTerm)
{
    Config config = make_config(16);
    Core core = make_leader(config, snapshot_state(3, 5, 2, 0, 0));
    ASSERT_EQ(core.role(), Role::Leader);
    EXPECT_EQ(core.next_index(2), 6u);
    Output out = core.propose("x");
    ASSERT_EQ(out.messages.size(), 2u);
    EXPECT_EQ(out.messages[0].prev_log_index, 5u);
    EXPECT_EQ(out.messages[0].prev_log_term, 2u);
    ASSERT_EQ(out.messages[0].entries.size(), 2u);
    EXPECT_EQ(out.messages[0].entries[1].index, 7u);
}

TEST(SnapshotOffset, ALeaderResendsEntriesAboveTheSnapshot)
{
    Config config = make_config(17);
    Core core = make_leader(config, snapshot_state(3, 5, 2, 2, 3));
    ASSERT_EQ(core.role(), Role::Leader);
    Output out = core.step(append_reply(2, core.term(), true, 7));
    EXPECT_EQ(core.match_index(2), 7u);
    ASSERT_EQ(out.messages.size(), 1u);
    EXPECT_EQ(out.messages[0].prev_log_index, 7u);
    EXPECT_EQ(out.messages[0].prev_log_term, 3u);
    ASSERT_EQ(out.messages[0].entries.size(), 1u);
    EXPECT_EQ(out.messages[0].entries[0].index, 8u);
}

TEST(SnapshotOffset, ALeaderCommitsEntriesAboveTheSnapshot)
{
    Config config = make_config(18);
    Core core = make_leader(config, snapshot_state(3, 5, 2, 2, 3));
    ASSERT_EQ(core.role(), Role::Leader);
    Output out = core.step(append_reply(2, core.term(), true, 8));
    ASSERT_EQ(out.committed.size(), 3u);
    EXPECT_EQ(out.committed[0].index, 6u);
    EXPECT_EQ(out.committed[2].index, 8u);
    EXPECT_EQ(core.commit_index(), 8u);
}

namespace
{

Config make_config(std::uint64_t seed, int size)
{
    Config config;
    config.id = 1;
    config.seed = seed;
    for (int id = 2; id <= size; id++)
    {
        config.peers.push_back(id);
    }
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

DurableState snapshot_state(std::uint64_t term, std::uint64_t index,
                            std::uint64_t snapshot_term, int count,
                            std::uint64_t entry_term)
{
    DurableState state;
    state.term = term;
    state.snapshot.index = index;
    state.snapshot.term = snapshot_term;
    state.snapshot.data = "data";
    for (int i = 1; i <= count; i++)
    {
        state.log.push_back(make_entry(index + i, entry_term));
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

Message vote_request(std::uint64_t term, std::uint64_t last_index,
                     std::uint64_t last_term)
{
    Message m;
    m.type = MessageType::RequestVote;
    m.from = 2;
    m.to = 1;
    m.term = term;
    m.last_log_index = last_index;
    m.last_log_term = last_term;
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
