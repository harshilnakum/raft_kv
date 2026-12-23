#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "raft_kv/history.h"
#include "raft_kv/linearizability.h"

using raft_kv::check_linearizable;
using raft_kv::CommandType;
using raft_kv::describe;
using raft_kv::History;
using raft_kv::max_operations_per_key;
using raft_kv::Operation;
using raft_kv::Status;
using raft_kv::Verdict;

namespace
{

Operation make_op(CommandType type, std::uint64_t client,
                  std::uint64_t sequence, const std::string &key,
                  std::uint64_t invoke);
Operation put(std::uint64_t client, std::uint64_t sequence,
              const std::string &key, const std::string &value,
              std::uint64_t invoke, std::uint64_t response);
Operation get(std::uint64_t client, std::uint64_t sequence,
              const std::string &key, std::uint64_t invoke,
              std::uint64_t response, Status status,
              const std::string &output);
Operation del(std::uint64_t client, std::uint64_t sequence,
              const std::string &key, std::uint64_t invoke,
              std::uint64_t response, Status status);
Operation pending_put(std::uint64_t client, std::uint64_t sequence,
                      const std::string &key,
                      const std::string &value, std::uint64_t invoke);
Operation pending_get(std::uint64_t client, std::uint64_t sequence,
                      const std::string &key, std::uint64_t invoke);
bool ok(const History &history);

} // namespace

TEST(Linearizability, EmptyHistoryIsFine)
{
    EXPECT_TRUE(ok(History()));
}

TEST(Linearizability, ReadAfterWriteSeesTheWrite)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 2));
    h.push_back(get(2, 1, "k", 3, 4, Status::Ok, "a"));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, ReadOfAnEmptyKeyIsNotFound)
{
    History h;
    h.push_back(get(1, 1, "k", 1, 2, Status::NotFound, ""));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, ReadOfAnEmptyKeyCannotSeeAValue)
{
    History h;
    h.push_back(get(1, 1, "k", 1, 2, Status::Ok, "ghost"));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, AnEmptyValueIsNotTheSameAsNotFound)
{
    History h;
    h.push_back(put(1, 1, "k", "", 1, 2));
    h.push_back(get(2, 1, "k", 3, 4, Status::NotFound, ""));
    EXPECT_FALSE(ok(h));

    History good;
    good.push_back(put(1, 1, "k", "", 1, 2));
    good.push_back(get(2, 1, "k", 3, 4, Status::Ok, ""));
    EXPECT_TRUE(ok(good));
}

TEST(Linearizability, ReadingAnOldValueAfterANewerWriteFinishedFails)
{
    History h;
    h.push_back(put(1, 1, "k", "old", 1, 2));
    h.push_back(put(1, 2, "k", "new", 3, 4));
    h.push_back(get(2, 1, "k", 5, 6, Status::Ok, "old"));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, ReadingTheNewValueAfterThatWriteIsFine)
{
    History h;
    h.push_back(put(1, 1, "k", "old", 1, 2));
    h.push_back(put(1, 2, "k", "new", 3, 4));
    h.push_back(get(2, 1, "k", 5, 6, Status::Ok, "new"));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, ReadDuringAWriteMaySeeEitherValue)
{
    for (std::string seen : {"old", "new"})
    {
        History h;
        h.push_back(put(1, 1, "k", "old", 1, 2));
        h.push_back(put(1, 2, "k", "new", 3, 10));
        h.push_back(get(2, 1, "k", 5, 6, Status::Ok, seen));
        EXPECT_TRUE(ok(h)) << seen;
    }
}

TEST(Linearizability, ReadsCannotGoBackwardsInTime)
{
    History h;
    h.push_back(put(1, 1, "k", "old", 1, 2));
    h.push_back(put(1, 2, "k", "new", 3, 20));
    h.push_back(get(2, 1, "k", 5, 6, Status::Ok, "new"));
    h.push_back(get(3, 1, "k", 7, 8, Status::Ok, "old"));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, TouchingOperationsAreConcurrent)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 5));
    h.push_back(get(2, 1, "k", 5, 6, Status::NotFound, ""));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, AnOperationEndingBeforeAnotherStartsComesFirst)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 4));
    h.push_back(get(2, 1, "k", 5, 6, Status::NotFound, ""));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, DeleteRemovesTheValue)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 2));
    h.push_back(del(1, 2, "k", 3, 4, Status::Ok));
    h.push_back(get(2, 1, "k", 5, 6, Status::NotFound, ""));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, DeleteOfAMissingKeyIsNotFound)
{
    History h;
    h.push_back(del(1, 1, "k", 1, 2, Status::NotFound));
    EXPECT_TRUE(ok(h));

    History bad;
    bad.push_back(del(1, 1, "k", 1, 2, Status::Ok));
    EXPECT_FALSE(ok(bad));
}

TEST(Linearizability, DeleteOfAPresentKeyCannotBeNotFound)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 2));
    h.push_back(del(1, 2, "k", 3, 4, Status::NotFound));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, APutAlwaysReturnsOk)
{
    Operation op = put(1, 1, "k", "a", 1, 2);
    op.status = Status::NotFound;
    History h;
    h.push_back(op);
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, OtherStatusesAreRejected)
{
    for (Status status :
         {Status::Stale, Status::BadCommand, Status::NoOp})
    {
        History h;
        h.push_back(get(1, 1, "k", 1, 2, status, ""));
        EXPECT_FALSE(ok(h));
    }
}

TEST(Linearizability, APendingWriteMayHaveHappened)
{
    History h;
    h.push_back(pending_put(1, 1, "k", "a", 1));
    h.push_back(get(2, 1, "k", 5, 6, Status::Ok, "a"));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, APendingWriteMayHaveBeenLost)
{
    History h;
    h.push_back(pending_put(1, 1, "k", "a", 1));
    h.push_back(get(2, 1, "k", 5, 6, Status::NotFound, ""));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, APendingWriteCannotFlipFlop)
{
    History h;
    h.push_back(pending_put(1, 1, "k", "a", 1));
    h.push_back(get(2, 1, "k", 5, 6, Status::Ok, "a"));
    h.push_back(get(3, 1, "k", 7, 8, Status::NotFound, ""));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, APendingWriteCannotAppearBeforeItStarted)
{
    History h;
    h.push_back(get(2, 1, "k", 1, 2, Status::Ok, "a"));
    h.push_back(pending_put(1, 1, "k", "a", 5));
    EXPECT_FALSE(ok(h));
}

TEST(Linearizability, APendingReadChangesNothing)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 2));
    h.push_back(pending_get(2, 1, "k", 3));
    h.push_back(get(3, 1, "k", 4, 5, Status::Ok, "a"));
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, KeysAreCheckedOneByOne)
{
    History h;
    h.push_back(put(1, 1, "a", "1", 1, 2));
    h.push_back(get(1, 2, "a", 3, 4, Status::Ok, "1"));
    h.push_back(put(2, 1, "b", "2", 1, 2));
    h.push_back(get(2, 2, "b", 3, 4, Status::Ok, "wrong"));
    raft_kv::CheckResult result = check_linearizable(h);
    EXPECT_EQ(result.verdict, Verdict::NotLinearizable);
    EXPECT_EQ(result.key, "b");
    EXPECT_NE(result.detail.find("key b"), std::string::npos);
}

TEST(Linearizability, TenOverlappingWritesAreCheckedQuickly)
{
    History h;
    for (std::uint64_t i = 1; i <= 10; i++)
    {
        h.push_back(put(i, 1, "k", "v" + std::to_string(i), 1, 100));
    }
    h.push_back(get(99, 1, "k", 101, 102, Status::Ok, "v7"));
    EXPECT_TRUE(ok(h));

    History bad = h;
    bad.back().output = "never written";
    EXPECT_FALSE(ok(bad));
}

TEST(Linearizability, OverlappingReadsAndWritesStillNeedOneOrder)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 50));
    h.push_back(put(2, 1, "k", "b", 1, 50));
    h.push_back(get(3, 1, "k", 10, 20, Status::Ok, "a"));
    h.push_back(get(4, 1, "k", 30, 40, Status::Ok, "b"));
    EXPECT_TRUE(ok(h));

    History bad = h;
    bad.push_back(get(5, 1, "k", 41, 45, Status::Ok, "a"));
    EXPECT_FALSE(ok(bad));
}

TEST(Linearizability, TooManyOperationsOnOneKeyIsReported)
{
    History h;
    for (std::uint64_t i = 0; i <= max_operations_per_key; i++)
    {
        h.push_back(put(1, i + 1, "k", "v", 2 * i + 1, 2 * i + 2));
    }
    raft_kv::CheckResult result = check_linearizable(h);
    EXPECT_EQ(result.verdict, Verdict::TooLarge);
    EXPECT_EQ(result.key, "k");

    h.pop_back();
    EXPECT_TRUE(ok(h));
}

TEST(Linearizability, TheFailureTextNamesTheStuckOperation)
{
    History h;
    h.push_back(put(1, 1, "k", "a", 1, 2));
    h.push_back(get(2, 7, "k", 3, 4, Status::Ok, "b"));
    raft_kv::CheckResult result = check_linearizable(h);
    EXPECT_EQ(result.verdict, Verdict::NotLinearizable);
    EXPECT_NE(result.detail.find("client 2 seq 7 GET k"),
              std::string::npos);
    EXPECT_NE(result.detail.find("placed 1 of 2"), std::string::npos);
}

TEST(Linearizability, DescribeShowsTheInterestingFields)
{
    EXPECT_EQ(describe(put(1, 2, "k", "v", 3, 4)),
              "client 1 seq 2 PUT k=v [3,4] -> OK");
    EXPECT_EQ(describe(get(1, 2, "k", 3, 4, Status::Ok, "v")),
              "client 1 seq 2 GET k [3,4] -> OK v");
    EXPECT_EQ(describe(del(1, 2, "k", 3, 4, Status::NotFound)),
              "client 1 seq 2 DELETE k [3,4] -> NOT_FOUND");
    EXPECT_EQ(describe(pending_put(1, 2, "k", "v", 3)),
              "client 1 seq 2 PUT k=v [3, pending)");
}

namespace
{

Operation make_op(CommandType type, std::uint64_t client,
                  std::uint64_t sequence, const std::string &key,
                  std::uint64_t invoke)
{
    Operation op;
    op.type = type;
    op.client_id = client;
    op.sequence = sequence;
    op.key = key;
    op.invoke = invoke;
    return op;
}

Operation put(std::uint64_t client, std::uint64_t sequence,
              const std::string &key, const std::string &value,
              std::uint64_t invoke, std::uint64_t response)
{
    Operation op =
        make_op(CommandType::Put, client, sequence, key, invoke);
    op.input = value;
    op.completed = true;
    op.response = response;
    return op;
}

Operation get(std::uint64_t client, std::uint64_t sequence,
              const std::string &key, std::uint64_t invoke,
              std::uint64_t response, Status status,
              const std::string &output)
{
    Operation op =
        make_op(CommandType::Get, client, sequence, key, invoke);
    op.completed = true;
    op.response = response;
    op.status = status;
    op.output = output;
    return op;
}

Operation del(std::uint64_t client, std::uint64_t sequence,
              const std::string &key, std::uint64_t invoke,
              std::uint64_t response, Status status)
{
    Operation op =
        make_op(CommandType::Delete, client, sequence, key, invoke);
    op.completed = true;
    op.response = response;
    op.status = status;
    return op;
}

Operation pending_put(std::uint64_t client, std::uint64_t sequence,
                      const std::string &key,
                      const std::string &value, std::uint64_t invoke)
{
    Operation op =
        make_op(CommandType::Put, client, sequence, key, invoke);
    op.input = value;
    return op;
}

Operation pending_get(std::uint64_t client, std::uint64_t sequence,
                      const std::string &key, std::uint64_t invoke)
{
    return make_op(CommandType::Get, client, sequence, key, invoke);
}

bool ok(const History &history)
{
    return check_linearizable(history).verdict ==
           Verdict::Linearizable;
}

} // namespace
