#include <gtest/gtest.h>
#include <stdlib.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

#include "raft_kv/wal.h"
#include "raft_kv/wal_record.h"

using raft_kv::DurableState;
using raft_kv::LogEntry;
using raft_kv::Record;
using raft_kv::RecordType;
using raft_kv::ReplayResult;
using raft_kv::Snapshot;
using raft_kv::TailStatus;
using raft_kv::Wal;

class WalSnapshotTest : public ::testing::Test
{
  protected:
    void SetUp() override
    {
        char pattern[] = "/tmp/raft_kv_snap_XXXXXX";
        char *made = mkdtemp(pattern);
        ASSERT_NE(made, nullptr);
        dir_ = made;
        path_ = dir_ + "/wal.log";
    }

    void TearDown() override
    {
        std::filesystem::remove_all(dir_);
    }

    std::string dir_;
    std::string path_;
};

namespace
{

LogEntry entry_at(std::uint64_t index, std::uint64_t term,
                  const std::string &command)
{
    LogEntry entry;
    entry.index = index;
    entry.term = term;
    entry.command = command;
    return entry;
}

Snapshot snapshot_at(std::uint64_t index, std::uint64_t term,
                     const std::string &data)
{
    Snapshot snapshot;
    snapshot.index = index;
    snapshot.term = term;
    snapshot.data = data;
    return snapshot;
}

void put_number(std::string &out, std::uint64_t value)
{
    for (int shift = 0; shift < 64; shift += 8)
    {
        out.push_back(static_cast<char>((value >> shift) & 0xFFu));
    }
}

std::string read_bytes(const std::string &path)
{
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in),
                       std::istreambuf_iterator<char>());
}

void write_bytes(const std::string &path, const std::string &data)
{
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out << data;
}

std::string raw_snapshot(std::uint64_t index, std::uint64_t term,
                         const std::string &data)
{
    Record record;
    record.type = RecordType::Snapshot;
    put_number(record.payload, index);
    put_number(record.payload, term);
    record.payload += data;
    return raft_kv::encode_record(record);
}

std::string raw_entry(std::uint64_t index, std::uint64_t term)
{
    Record record;
    record.type = RecordType::Entry;
    put_number(record.payload, index);
    put_number(record.payload, term);
    record.payload += "x";
    return raft_kv::encode_record(record);
}

} // namespace

TEST_F(WalSnapshotTest, SnapshotDropsTheEntriesItCovers)
{
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        for (std::uint64_t i = 1; i <= 5; i++)
        {
            ASSERT_TRUE(wal.append_entry(entry_at(i, 1, "c")));
        }
        ASSERT_TRUE(wal.save_snapshot(snapshot_at(3, 1, "state")));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(result.state.snapshot.index, 3u);
    EXPECT_EQ(result.state.snapshot.term, 1u);
    EXPECT_EQ(result.state.snapshot.data, "state");
    ASSERT_EQ(result.state.log.size(), 2u);
    EXPECT_EQ(result.state.log[0].index, 4u);
    EXPECT_EQ(result.state.log[1].index, 5u);
}

TEST_F(WalSnapshotTest, SnapshotBeyondTheLogClearsIt)
{
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.append_entry(entry_at(1, 1, "a")));
        ASSERT_TRUE(wal.append_entry(entry_at(2, 1, "b")));
        ASSERT_TRUE(wal.save_snapshot(snapshot_at(9, 2, "far")));
        ASSERT_TRUE(wal.append_entry(entry_at(10, 2, "next")));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(result.state.snapshot.index, 9u);
    ASSERT_EQ(result.state.log.size(), 1u);
    EXPECT_EQ(result.state.log[0].index, 10u);
}

TEST_F(WalSnapshotTest, AppendMustFollowTheSnapshotIndex)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    ASSERT_TRUE(wal.save_snapshot(snapshot_at(4, 1, "s")));
    EXPECT_FALSE(wal.append_entry(entry_at(1, 1, "old")));
    EXPECT_FALSE(wal.append_entry(entry_at(6, 1, "gap")));
    EXPECT_TRUE(wal.append_entry(entry_at(5, 1, "next")));
}

TEST_F(WalSnapshotTest, OlderSnapshotIsRefused)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    ASSERT_TRUE(wal.save_snapshot(snapshot_at(5, 1, "s")));
    EXPECT_FALSE(wal.save_snapshot(snapshot_at(4, 1, "old")));
    EXPECT_EQ(wal.last_error(),
              "snapshot is older than the saved one");
}

TEST_F(WalSnapshotTest, TruncateWorksAboveTheSnapshotAndSurvives)
{
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        for (std::uint64_t i = 1; i <= 6; i++)
        {
            ASSERT_TRUE(wal.append_entry(entry_at(i, 1, "c")));
        }
        ASSERT_TRUE(wal.save_snapshot(snapshot_at(2, 1, "s")));
        ASSERT_TRUE(wal.truncate_from(5));
        ASSERT_TRUE(wal.append_entry(entry_at(5, 2, "new")));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    ASSERT_EQ(result.state.log.size(), 3u);
    EXPECT_EQ(result.state.log[2].index, 5u);
    EXPECT_EQ(result.state.log[2].term, 2u);
}

TEST_F(WalSnapshotTest, TruncateAtOrBelowTheSnapshotIsRefused)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    for (std::uint64_t i = 1; i <= 4; i++)
    {
        ASSERT_TRUE(wal.append_entry(entry_at(i, 1, "c")));
    }
    ASSERT_TRUE(wal.save_snapshot(snapshot_at(3, 1, "s")));
    EXPECT_FALSE(wal.truncate_from(3));
    EXPECT_FALSE(wal.truncate_from(1));
}

TEST_F(WalSnapshotTest, ReplayRefusesAnEntryThatSkipsTheSnapshotBase)
{
    std::string bytes = raw_snapshot(4, 1, "s") + raw_entry(1, 1);
    write_bytes(path_, bytes);
    Wal wal;
    ReplayResult result = wal.open(path_);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error.find("invalid record"), std::string::npos);
}

TEST_F(WalSnapshotTest, ReplayRefusesAnOlderSnapshot)
{
    std::string bytes =
        raw_snapshot(5, 1, "a") + raw_snapshot(4, 1, "b");
    write_bytes(path_, bytes);
    Wal wal;
    EXPECT_FALSE(wal.open(path_).ok);
}

TEST_F(WalSnapshotTest, ReplayRefusesAShortSnapshotPayload)
{
    Record record;
    record.type = RecordType::Snapshot;
    record.payload = "short";
    write_bytes(path_, raft_kv::encode_record(record));
    Wal wal;
    EXPECT_FALSE(wal.open(path_).ok);
}

TEST_F(WalSnapshotTest, TornSnapshotRecordLeavesTheOldStateIntact)
{
    std::string head = raw_entry(1, 1) + raw_entry(2, 1);
    std::string snap = raw_snapshot(2, 1, "state");
    for (std::size_t cut = 1; cut < snap.size(); cut++)
    {
        write_bytes(path_, head + snap.substr(0, cut));
        Wal wal;
        ReplayResult result = wal.open(path_);
        ASSERT_TRUE(result.ok) << "cut " << cut;
        EXPECT_EQ(result.tail, TailStatus::TornTail);
        EXPECT_EQ(result.state.snapshot.index, 0u);
        EXPECT_EQ(result.state.log.size(), 2u);
    }
}

TEST_F(WalSnapshotTest, RewriteShrinksTheFileAndKeepsTheState)
{
    DurableState before;
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.save_term_vote(3, 2));
        for (std::uint64_t i = 1; i <= 50; i++)
        {
            ASSERT_TRUE(wal.append_entry(
                entry_at(i, 1, std::string(100, 'x'))));
        }
        ASSERT_TRUE(wal.save_snapshot(snapshot_at(45, 1, "state")));
    }
    std::size_t big = read_bytes(path_).size();

    Wal wal;
    ReplayResult first = wal.open(path_);
    ASSERT_TRUE(first.ok);
    ASSERT_TRUE(wal.rewrite(first.state));
    EXPECT_LT(read_bytes(path_).size(), big / 4);

    Wal again;
    ReplayResult second = again.open(path_);
    ASSERT_TRUE(second.ok);
    EXPECT_EQ(second.state.term, 3u);
    EXPECT_EQ(second.state.voted_for, 2u);
    EXPECT_EQ(second.state.snapshot.index, 45u);
    EXPECT_EQ(second.state.snapshot.data, "state");
    ASSERT_EQ(second.state.log.size(), 5u);
    EXPECT_EQ(second.state.log[0].index, 46u);
}

TEST_F(WalSnapshotTest, AppendsContinueAfterARewrite)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    for (std::uint64_t i = 1; i <= 4; i++)
    {
        ASSERT_TRUE(wal.append_entry(entry_at(i, 1, "c")));
    }
    ASSERT_TRUE(wal.save_snapshot(snapshot_at(2, 1, "s")));
    ReplayResult now = wal.open(path_);
    ASSERT_TRUE(now.ok);
    ASSERT_TRUE(wal.rewrite(now.state));
    EXPECT_FALSE(wal.append_entry(entry_at(4, 1, "dup")));
    ASSERT_TRUE(wal.append_entry(entry_at(5, 1, "next")));
    wal.close();

    Wal reopened;
    ReplayResult result = reopened.open(path_);
    ASSERT_TRUE(result.ok);
    ASSERT_EQ(result.state.log.size(), 3u);
    EXPECT_EQ(result.state.log[2].command, "next");
}

TEST_F(WalSnapshotTest, RewriteWithoutASnapshotKeepsTheWholeLog)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    ASSERT_TRUE(wal.append_entry(entry_at(1, 1, "a")));
    ASSERT_TRUE(wal.append_entry(entry_at(2, 1, "b")));
    ReplayResult now = wal.open(path_);
    ASSERT_TRUE(wal.rewrite(now.state));
    wal.close();

    Wal reopened;
    ReplayResult result = reopened.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(result.state.snapshot.index, 0u);
    EXPECT_EQ(result.state.log.size(), 2u);
}

TEST_F(WalSnapshotTest, RewriteOnAClosedWalFails)
{
    Wal wal;
    DurableState state;
    EXPECT_FALSE(wal.rewrite(state));
    EXPECT_EQ(wal.last_error(), "wal is not open");
}

TEST_F(WalSnapshotTest, AStaleTempFileIsRemovedOnOpen)
{
    write_bytes(path_ + ".tmp", "half written rewrite");
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    EXPECT_FALSE(std::filesystem::exists(path_ + ".tmp"));
}

TEST_F(WalSnapshotTest, RewriteLeavesNoTempFile)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    ASSERT_TRUE(wal.append_entry(entry_at(1, 1, "a")));
    ReplayResult now = wal.open(path_);
    ASSERT_TRUE(wal.rewrite(now.state));
    EXPECT_FALSE(std::filesystem::exists(path_ + ".tmp"));
}

TEST_F(WalSnapshotTest, RewriteFailsWhenTheDirectoryIsGone)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    ReplayResult now = wal.open(path_);
    std::filesystem::remove_all(dir_);
    EXPECT_FALSE(wal.rewrite(now.state));
}
