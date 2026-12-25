#include <gtest/gtest.h>

#include <string>

#include "kv_helpers.h"
#include "raft_kv/state_machine.h"

using raft_kv::Reply;
using raft_kv::StateMachine;
using raft_kv::Status;
using raft_kv_test::del;
using raft_kv_test::get;
using raft_kv_test::put;

TEST(StateMachine, PutThenGetReturnsTheValue)
{
    StateMachine machine;
    EXPECT_EQ(machine.apply(put(1, 1, "k", "v")).status, Status::Ok);
    Reply reply = machine.apply(get(1, 2, "k"));
    EXPECT_EQ(reply.status, Status::Ok);
    EXPECT_EQ(reply.value, "v");
    EXPECT_FALSE(reply.duplicate);
}

TEST(StateMachine, GetOfMissingKeyIsNotFound)
{
    StateMachine machine;
    Reply reply = machine.apply(get(1, 1, "none"));
    EXPECT_EQ(reply.status, Status::NotFound);
    EXPECT_EQ(reply.value, "");
}

TEST(StateMachine, PutOverwritesTheOldValue)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "old"));
    machine.apply(put(1, 2, "k", "new"));
    std::string value;
    ASSERT_TRUE(machine.lookup("k", value));
    EXPECT_EQ(value, "new");
    EXPECT_EQ(machine.size(), 1u);
}

TEST(StateMachine, DeleteRemovesTheKey)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "v"));
    EXPECT_EQ(machine.apply(del(1, 2, "k")).status, Status::Ok);
    std::string value;
    EXPECT_FALSE(machine.lookup("k", value));
    EXPECT_EQ(machine.size(), 0u);
}

TEST(StateMachine, DeleteOfMissingKeyIsNotFound)
{
    StateMachine machine;
    EXPECT_EQ(machine.apply(del(1, 1, "k")).status, Status::NotFound);
}

TEST(StateMachine, EmptyCommandIsANoOp)
{
    StateMachine machine;
    Reply reply = machine.apply("");
    EXPECT_EQ(reply.status, Status::NoOp);
    EXPECT_EQ(machine.size(), 0u);
    EXPECT_EQ(machine.session_count(), 0u);
}

TEST(StateMachine, GarbageIsABadCommandAndChangesNothing)
{
    StateMachine machine;
    Reply reply = machine.apply("not a command");
    EXPECT_EQ(reply.status, Status::BadCommand);
    EXPECT_EQ(machine.size(), 0u);
    EXPECT_EQ(machine.session_count(), 0u);
}

TEST(StateMachine, ClientIdZeroIsABadCommand)
{
    StateMachine machine;
    EXPECT_EQ(machine.apply(put(0, 1, "k", "v")).status,
              Status::BadCommand);
    EXPECT_EQ(machine.size(), 0u);
}

TEST(StateMachine, SequenceZeroIsABadCommand)
{
    StateMachine machine;
    EXPECT_EQ(machine.apply(put(1, 0, "k", "v")).status,
              Status::BadCommand);
    EXPECT_EQ(machine.session_count(), 0u);
}

TEST(StateMachine, RepeatedCommandRunsOnlyOnce)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "a"));
    machine.apply(put(2, 1, "k", "b"));
    Reply reply = machine.apply(put(1, 1, "k", "a"));
    EXPECT_TRUE(reply.duplicate);
    EXPECT_EQ(reply.status, Status::Ok);
    std::string value;
    ASSERT_TRUE(machine.lookup("k", value));
    EXPECT_EQ(value, "b");
}

TEST(StateMachine, RepeatedGetReturnsTheFirstAnswer)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "first"));
    Reply original = machine.apply(get(2, 1, "k"));
    machine.apply(put(1, 2, "k", "second"));
    Reply again = machine.apply(get(2, 1, "k"));
    EXPECT_EQ(original.value, "first");
    EXPECT_EQ(again.value, "first");
    EXPECT_TRUE(again.duplicate);
}

TEST(StateMachine, RepeatedDeleteKeepsTheFirstAnswer)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "v"));
    EXPECT_EQ(machine.apply(del(1, 2, "k")).status, Status::Ok);
    Reply again = machine.apply(del(1, 2, "k"));
    EXPECT_EQ(again.status, Status::Ok);
    EXPECT_TRUE(again.duplicate);
}

TEST(StateMachine, RepeatedFailureStaysAFailure)
{
    StateMachine machine;
    machine.apply(get(1, 1, "none"));
    machine.apply(put(2, 1, "none", "now here"));
    Reply again = machine.apply(get(1, 1, "none"));
    EXPECT_EQ(again.status, Status::NotFound);
    EXPECT_TRUE(again.duplicate);
}

TEST(StateMachine, OlderSequenceIsStaleAndIgnored)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "a"));
    machine.apply(put(1, 2, "k", "b"));
    Reply reply = machine.apply(put(1, 1, "k", "a"));
    EXPECT_EQ(reply.status, Status::Stale);
    std::string value;
    ASSERT_TRUE(machine.lookup("k", value));
    EXPECT_EQ(value, "b");
}

TEST(StateMachine, SequenceMayJumpForward)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "a"));
    EXPECT_EQ(machine.apply(put(1, 5, "k", "b")).status, Status::Ok);
    EXPECT_EQ(machine.last_sequence(1), 5u);
}

TEST(StateMachine, ClientsKeepSeparateSequences)
{
    StateMachine machine;
    EXPECT_FALSE(machine.apply(put(1, 1, "a", "x")).duplicate);
    EXPECT_FALSE(machine.apply(put(2, 1, "b", "y")).duplicate);
    EXPECT_EQ(machine.size(), 2u);
    EXPECT_EQ(machine.session_count(), 2u);
}

TEST(StateMachine, LastSequenceOfUnknownClientIsZero)
{
    StateMachine machine;
    EXPECT_EQ(machine.last_sequence(42), 0u);
}

TEST(StateMachine, SameLogGivesEqualMachines)
{
    StateMachine a;
    StateMachine b;
    std::string log[] = {put(1, 1, "x", "1"), put(2, 1, "y", "2"),
                         del(1, 2, "x"), put(1, 1, "x", "1")};
    for (const std::string &command : log)
    {
        a.apply(command);
        b.apply(command);
    }
    EXPECT_TRUE(a == b);
}

TEST(StateMachine, DifferentDataGivesDifferentMachines)
{
    StateMachine a;
    StateMachine b;
    a.apply(put(1, 1, "x", "1"));
    b.apply(put(1, 1, "x", "2"));
    EXPECT_FALSE(a == b);
}

TEST(StateMachine, SameDataButDifferentSessionsAreDifferent)
{
    StateMachine a;
    StateMachine b;
    a.apply(put(1, 1, "x", "1"));
    b.apply(put(2, 1, "x", "1"));
    EXPECT_FALSE(a == b);
}

TEST(StateMachine, ReplayingTheWholeLogAgainChangesNothing)
{
    StateMachine machine;
    std::string log[] = {put(1, 1, "x", "1"), get(2, 1, "x"),
                         put(1, 2, "x", "3"), del(2, 2, "x")};
    for (const std::string &command : log)
    {
        machine.apply(command);
    }
    StateMachine again = machine;
    for (const std::string &command : log)
    {
        again.apply(command);
    }
    EXPECT_TRUE(again == machine);
}

TEST(StateMachine, BinaryKeysAndValuesWork)
{
    StateMachine machine;
    std::string key("a\0b", 3);
    std::string value("\0\n\0", 3);
    machine.apply(put(1, 1, key, value));
    std::string found;
    ASSERT_TRUE(machine.lookup(key, found));
    EXPECT_EQ(found, value);
}

TEST(StateMachineSnapshot, RestoreGivesAnEqualMachine)
{
    StateMachine machine;
    machine.apply(put(1, 1, "a", "1"));
    machine.apply(put(2, 1, "b", "two"));
    machine.apply(del(1, 2, "a"));
    machine.apply(get(3, 1, "missing"));

    StateMachine copy;
    ASSERT_TRUE(copy.restore(machine.snapshot()));
    EXPECT_TRUE(copy == machine);
    EXPECT_EQ(copy.size(), machine.size());
    EXPECT_EQ(copy.session_count(), 3u);
}

TEST(StateMachineSnapshot, EmptyMachineRoundTrips)
{
    StateMachine machine;
    StateMachine copy;
    copy.apply(put(1, 1, "k", "v"));
    ASSERT_TRUE(copy.restore(machine.snapshot()));
    EXPECT_TRUE(copy == machine);
    EXPECT_EQ(copy.size(), 0u);
}

TEST(StateMachineSnapshot, SameStateGivesSameBytes)
{
    StateMachine first;
    StateMachine second;
    first.apply(put(1, 1, "a", "1"));
    first.apply(put(2, 1, "b", "2"));
    second.apply(put(2, 1, "b", "2"));
    second.apply(put(1, 1, "a", "1"));
    EXPECT_EQ(first.snapshot(), second.snapshot());
}

TEST(StateMachineSnapshot, DifferentStateGivesDifferentBytes)
{
    StateMachine first;
    StateMachine second;
    first.apply(put(1, 1, "a", "1"));
    second.apply(put(1, 1, "a", "2"));
    EXPECT_NE(first.snapshot(), second.snapshot());
}

TEST(StateMachineSnapshot, ARestoredMachineKeepsAnswersForResends)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "v"));
    Reply original = machine.apply(get(1, 2, "k"));

    StateMachine copy;
    ASSERT_TRUE(copy.restore(machine.snapshot()));
    Reply resent = copy.apply(get(1, 2, "k"));
    EXPECT_TRUE(resent.duplicate);
    EXPECT_EQ(resent.value, original.value);
    EXPECT_EQ(copy.apply(put(1, 1, "k", "x")).status, Status::Stale);
    EXPECT_EQ(copy.last_sequence(1), 2u);
}

TEST(StateMachineSnapshot, ARestoredMachineKeepsWorking)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "old"));
    StateMachine copy;
    ASSERT_TRUE(copy.restore(machine.snapshot()));
    EXPECT_EQ(copy.apply(put(1, 2, "k", "new")).status, Status::Ok);
    std::string value;
    ASSERT_TRUE(copy.lookup("k", value));
    EXPECT_EQ(value, "new");
}

TEST(StateMachineSnapshot, RestoreReplacesWhatWasThere)
{
    StateMachine machine;
    machine.apply(put(1, 1, "kept", "yes"));
    StateMachine other;
    other.apply(put(9, 1, "gone", "no"));
    ASSERT_TRUE(other.restore(machine.snapshot()));
    std::string value;
    EXPECT_FALSE(other.lookup("gone", value));
    EXPECT_TRUE(other.lookup("kept", value));
    EXPECT_EQ(other.last_sequence(9), 0u);
}

TEST(StateMachineSnapshot, ValuesWithBinaryBytesSurvive)
{
    std::string value("a\0b\xff", 4);
    StateMachine machine;
    machine.apply(put(1, 1, "k", value));
    StateMachine copy;
    ASSERT_TRUE(copy.restore(machine.snapshot()));
    std::string found;
    ASSERT_TRUE(copy.lookup("k", found));
    EXPECT_EQ(found, value);
}

TEST(StateMachineSnapshot, EveryCutOfASnapshotIsRejected)
{
    StateMachine machine;
    machine.apply(put(1, 1, "key", "value"));
    machine.apply(put(2, 1, "other", "x"));
    std::string data = machine.snapshot();
    for (std::size_t size = 0; size < data.size(); size++)
    {
        StateMachine copy;
        EXPECT_FALSE(copy.restore(data.substr(0, size)))
            << "size " << size;
    }
}

TEST(StateMachineSnapshot, TrailingBytesAreRejected)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "v"));
    StateMachine copy;
    EXPECT_FALSE(copy.restore(machine.snapshot() + "x"));
}

TEST(StateMachineSnapshot, AnUnknownVersionIsRejected)
{
    StateMachine machine;
    std::string data = machine.snapshot();
    data[0] = 9;
    StateMachine copy;
    EXPECT_FALSE(copy.restore(data));
}

TEST(StateMachineSnapshot, AFailedRestoreLeavesTheMachineAlone)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "v"));
    StateMachine before = machine;
    std::string data = machine.snapshot();
    EXPECT_FALSE(machine.restore(data.substr(0, data.size() - 1)));
    EXPECT_TRUE(machine == before);
}

TEST(StateMachineSnapshot, AnUnknownStatusIsRejected)
{
    StateMachine machine;
    machine.apply(put(1, 1, "k", "v"));
    std::string data = machine.snapshot();
    std::size_t status_at = data.size() - 6;
    data[status_at] = 9;
    StateMachine copy;
    EXPECT_FALSE(copy.restore(data));
}

TEST(StateMachineSnapshot, ADuplicateKeyIsRejected)
{
    std::string data;
    data.push_back(1);
    std::string pair;
    pair.push_back(1);
    pair.append(3, '\0');
    pair += "k";
    pair.push_back(1);
    pair.append(3, '\0');
    pair += "v";
    std::string count("\x02\0\0\0", 4);
    data += count + pair + pair + std::string(4, '\0');
    StateMachine copy;
    EXPECT_FALSE(copy.restore(data));
}

namespace
{

std::string number32(std::uint32_t value)
{
    std::string out;
    for (int i = 0; i < 4; i++)
    {
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
    return out;
}

std::string number64(std::uint64_t value)
{
    std::string out;
    for (int i = 0; i < 8; i++)
    {
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
    return out;
}

std::string session_bytes(std::uint64_t client,
                          std::uint64_t sequence, char status,
                          char duplicate)
{
    std::string out = number64(client) + number64(sequence);
    out.push_back(status);
    out.push_back(duplicate);
    return out + number32(0);
}

std::string snapshot_with_sessions(const std::string &sessions,
                                   std::uint32_t count)
{
    std::string out;
    out.push_back(1);
    return out + number32(0) + number32(count) + sessions;
}

} // namespace

TEST(StateMachineSnapshot, ADuplicateSessionIsRejected)
{
    std::string one = session_bytes(7, 1, 0, 0);
    StateMachine copy;
    EXPECT_FALSE(copy.restore(snapshot_with_sessions(one + one, 2)));
    EXPECT_TRUE(copy.restore(snapshot_with_sessions(one, 1)));
}

TEST(StateMachineSnapshot, ADuplicateFlagOfOneIsKeptAndTwoIsRejected)
{
    std::string kept =
        snapshot_with_sessions(session_bytes(7, 1, 0, 1), 1);
    StateMachine copy;
    ASSERT_TRUE(copy.restore(kept));
    EXPECT_EQ(copy.snapshot(), kept);

    StateMachine other;
    EXPECT_FALSE(other.restore(
        snapshot_with_sessions(session_bytes(7, 1, 0, 2), 1)));
}

TEST(StateMachineSnapshot, ATextLongerThanTheDataIsRejected)
{
    std::string data;
    data.push_back(1);
    data += number32(1) + number32(0xffffffffu) + "k";
    StateMachine copy;
    EXPECT_FALSE(copy.restore(data));
}
