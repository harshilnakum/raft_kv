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
