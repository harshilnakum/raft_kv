#include <gtest/gtest.h>

#include <string>

#include "raft_kv/rpc_convert.h"

using raft_kv::LogEntry;
using raft_kv::Message;
using raft_kv::MessageType;

namespace
{

Message full_message(MessageType type)
{
    Message m;
    m.type = type;
    m.from = 1;
    m.to = 2;
    m.term = 3;
    m.last_log_index = 4;
    m.last_log_term = 5;
    m.prev_log_index = 6;
    m.prev_log_term = 7;
    m.leader_commit = 8;
    m.success = true;
    m.match_index = 9;
    m.read_seq = 10;
    LogEntry first;
    first.index = 11;
    first.term = 12;
    first.command = std::string("a\0b", 3);
    LogEntry second;
    second.index = 12;
    second.term = 12;
    second.command = "";
    m.entries.push_back(first);
    m.entries.push_back(second);
    m.snapshot.index = 13;
    m.snapshot.term = 14;
    m.snapshot.data = std::string("x\0y\xff", 4);
    return m;
}

void expect_same(const Message &a, const Message &b)
{
    EXPECT_EQ(a.type, b.type);
    EXPECT_EQ(a.from, b.from);
    EXPECT_EQ(a.to, b.to);
    EXPECT_EQ(a.term, b.term);
    EXPECT_EQ(a.last_log_index, b.last_log_index);
    EXPECT_EQ(a.last_log_term, b.last_log_term);
    EXPECT_EQ(a.prev_log_index, b.prev_log_index);
    EXPECT_EQ(a.prev_log_term, b.prev_log_term);
    EXPECT_EQ(a.leader_commit, b.leader_commit);
    EXPECT_EQ(a.success, b.success);
    EXPECT_EQ(a.match_index, b.match_index);
    EXPECT_EQ(a.read_seq, b.read_seq);
    ASSERT_EQ(a.entries.size(), b.entries.size());
    for (std::size_t i = 0; i < a.entries.size(); i++)
    {
        EXPECT_EQ(a.entries[i].index, b.entries[i].index);
        EXPECT_EQ(a.entries[i].term, b.entries[i].term);
        EXPECT_EQ(a.entries[i].command, b.entries[i].command);
    }
    EXPECT_EQ(a.snapshot.index, b.snapshot.index);
    EXPECT_EQ(a.snapshot.term, b.snapshot.term);
    EXPECT_EQ(a.snapshot.data, b.snapshot.data);
}

} // namespace

class ConvertType : public ::testing::TestWithParam<MessageType>
{
};

TEST_P(ConvertType, ARoundTripKeepsEveryField)
{
    Message before = full_message(GetParam());
    raft_kv::rpc::Envelope envelope;
    raft_kv::to_proto(before, envelope);
    Message after;
    ASSERT_TRUE(raft_kv::from_proto(envelope, after));
    expect_same(before, after);
}

INSTANTIATE_TEST_SUITE_P(
    AllTypes, ConvertType,
    ::testing::Values(MessageType::RequestVote,
                      MessageType::RequestVoteReply,
                      MessageType::AppendEntries,
                      MessageType::AppendEntriesReply,
                      MessageType::InstallSnapshot));

TEST(Convert, ADefaultMessageRoundTrips)
{
    Message before;
    raft_kv::rpc::Envelope envelope;
    raft_kv::to_proto(before, envelope);
    Message after = full_message(MessageType::AppendEntries);
    ASSERT_TRUE(raft_kv::from_proto(envelope, after));
    expect_same(before, after);
}

TEST(Convert, ABytesRoundTripSurvivesTheWire)
{
    Message before = full_message(MessageType::InstallSnapshot);
    raft_kv::rpc::Envelope envelope;
    raft_kv::to_proto(before, envelope);
    std::string wire = envelope.SerializeAsString();
    raft_kv::rpc::Envelope parsed;
    ASSERT_TRUE(parsed.ParseFromString(wire));
    Message after;
    ASSERT_TRUE(raft_kv::from_proto(parsed, after));
    expect_same(before, after);
}

TEST(Convert, AnUnknownTypeIsRefusedAndLeavesTheMessageAlone)
{
    raft_kv::rpc::Envelope envelope;
    envelope.set_type(static_cast<raft_kv::rpc::Envelope::Type>(99));
    Message target = full_message(MessageType::RequestVote);
    EXPECT_FALSE(raft_kv::from_proto(envelope, target));
    expect_same(target, full_message(MessageType::RequestVote));
}

TEST(Convert, ToProtoReplacesWhatWasThereBefore)
{
    raft_kv::rpc::Envelope envelope;
    raft_kv::to_proto(full_message(MessageType::AppendEntries),
                      envelope);
    Message small;
    small.type = MessageType::RequestVote;
    raft_kv::to_proto(small, envelope);
    EXPECT_EQ(envelope.entries_size(), 0);
    EXPECT_EQ(envelope.term(), 0u);
}

TEST(Convert, ALargeCommandSurvives)
{
    Message before = full_message(MessageType::AppendEntries);
    before.entries[0].command = std::string(3 * 1024 * 1024, 'z');
    raft_kv::rpc::Envelope envelope;
    raft_kv::to_proto(before, envelope);
    Message after;
    ASSERT_TRUE(raft_kv::from_proto(envelope, after));
    EXPECT_EQ(after.entries[0].command.size(),
              before.entries[0].command.size());
}
