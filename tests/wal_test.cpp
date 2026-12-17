#include <gtest/gtest.h>
#include <stdlib.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

#include "raft_kv/wal.h"

using raft_kv::LogEntry;
using raft_kv::ReplayResult;
using raft_kv::TailStatus;
using raft_kv::Wal;

class WalTest : public ::testing::Test
{
  protected:
    void SetUp() override
    {
        char pattern[] = "/tmp/raft_kv_wal_XXXXXX";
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

std::string read_file(const std::string &path);
void write_file(const std::string &path, const std::string &data);
LogEntry make_entry(std::uint64_t index, std::uint64_t term,
                    const std::string &command);
void append_numbered(const std::string &path, std::size_t total);
std::string entry_payload(std::uint64_t index, std::uint64_t term);

TEST_F(WalTest, NewFileReplaysEmpty)
{
    Wal wal;
    ReplayResult result = wal.open(path_);
    EXPECT_TRUE(result.ok);
    EXPECT_EQ(result.tail, TailStatus::Clean);
    EXPECT_EQ(result.state.term, 0u);
    EXPECT_EQ(result.state.voted_for, 0u);
    EXPECT_TRUE(result.state.log.empty());
    EXPECT_TRUE(std::filesystem::exists(path_));
}

TEST_F(WalTest, EntriesSurviveReopen)
{
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.append_entry(make_entry(1, 1, "set a 1")));
        ASSERT_TRUE(wal.append_entry(make_entry(2, 1, "set b 2")));
        ASSERT_TRUE(wal.append_entry(make_entry(3, 2, "")));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    ASSERT_EQ(result.state.log.size(), 3u);
    EXPECT_EQ(result.state.log[0].command, "set a 1");
    EXPECT_EQ(result.state.log[1].index, 2u);
    EXPECT_EQ(result.state.log[2].term, 2u);
    EXPECT_EQ(result.state.log[2].command, "");
}

TEST_F(WalTest, LargeCommandSurvivesReopen)
{
    std::string big(1024 * 1024, 'x');
    big[1000] = '\0';
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.append_entry(make_entry(1, 1, big)));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    ASSERT_EQ(result.state.log.size(), 1u);
    EXPECT_EQ(result.state.log[0].command, big);
}

TEST_F(WalTest, LatestTermAndVoteWin)
{
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.save_term_vote(1, 2));
        ASSERT_TRUE(wal.save_term_vote(3, 0));
        ASSERT_TRUE(wal.save_term_vote(3, 1));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(result.state.term, 3u);
    EXPECT_EQ(result.state.voted_for, 1u);
}

TEST_F(WalTest, TruncateThenAppendReplaysNewSuffix)
{
    append_numbered(path_, 3);
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.truncate_from(2));
        ASSERT_TRUE(wal.append_entry(make_entry(2, 5, "new")));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    ASSERT_EQ(result.state.log.size(), 2u);
    EXPECT_EQ(result.state.log[0].term, 1u);
    EXPECT_EQ(result.state.log[1].term, 5u);
    EXPECT_EQ(result.state.log[1].command, "new");
}

TEST_F(WalTest, TruncateFromOneEmptiesTheLog)
{
    append_numbered(path_, 3);
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.truncate_from(1));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_TRUE(result.state.log.empty());
}

TEST_F(WalTest, AppendRejectsIndexGap)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    EXPECT_FALSE(wal.append_entry(make_entry(2, 1, "x")));
    ASSERT_TRUE(wal.append_entry(make_entry(1, 1, "x")));
    EXPECT_FALSE(wal.append_entry(make_entry(1, 1, "x")));
    EXPECT_FALSE(wal.append_entry(make_entry(3, 1, "x")));
    EXPECT_FALSE(wal.last_error().empty());
}

TEST_F(WalTest, TruncateRejectsIndexOutsideLog)
{
    Wal wal;
    ASSERT_TRUE(wal.open(path_).ok);
    ASSERT_TRUE(wal.append_entry(make_entry(1, 1, "x")));
    EXPECT_FALSE(wal.truncate_from(0));
    EXPECT_FALSE(wal.truncate_from(3));
    EXPECT_TRUE(wal.truncate_from(2));
    EXPECT_TRUE(wal.truncate_from(1));
}

TEST_F(WalTest, WritesFailWhenNotOpen)
{
    Wal wal;
    EXPECT_FALSE(wal.append_entry(make_entry(1, 1, "x")));
    EXPECT_FALSE(wal.save_term_vote(1, 1));
    EXPECT_FALSE(wal.last_error().empty());
}

TEST_F(WalTest, OpenFailsForMissingDirectory)
{
    Wal wal;
    ReplayResult result = wal.open(dir_ + "/missing/wal.log");
    EXPECT_FALSE(result.ok);
    EXPECT_FALSE(result.error.empty());
}

TEST_F(WalTest, TornTailIsDroppedAtEveryCutPoint)
{
    append_numbered(path_, 2);
    std::size_t two_size = read_file(path_).size();
    append_numbered(path_, 3);
    std::string full = read_file(path_);

    for (std::size_t cut = two_size + 1; cut < full.size(); cut++)
    {
        write_file(path_, full.substr(0, cut));
        Wal wal;
        ReplayResult result = wal.open(path_);
        ASSERT_TRUE(result.ok) << "cut at " << cut;
        EXPECT_EQ(result.tail, TailStatus::TornTail);
        EXPECT_EQ(result.state.log.size(), 2u);
        EXPECT_EQ(result.valid_bytes, two_size);
        EXPECT_EQ(result.dropped_bytes, cut - two_size);
        EXPECT_EQ(read_file(path_).size(), two_size);
    }
}

TEST_F(WalTest, AppendAfterTornTailContinuesTheLog)
{
    append_numbered(path_, 2);
    std::size_t two_size = read_file(path_).size();
    append_numbered(path_, 3);
    std::string full = read_file(path_);
    write_file(path_, full.substr(0, two_size + 5));
    {
        Wal wal;
        ASSERT_TRUE(wal.open(path_).ok);
        ASSERT_TRUE(wal.append_entry(make_entry(3, 9, "again")));
    }

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(result.tail, TailStatus::Clean);
    ASSERT_EQ(result.state.log.size(), 3u);
    EXPECT_EQ(result.state.log[2].term, 9u);
    EXPECT_EQ(result.state.log[2].command, "again");
}

TEST_F(WalTest, BadChecksumOnLastRecordIsDropped)
{
    append_numbered(path_, 2);
    std::size_t two_size = read_file(path_).size();
    append_numbered(path_, 3);
    std::string full = read_file(path_);
    full[full.size() - 1] ^= 0x01;
    write_file(path_, full);

    Wal wal;
    ReplayResult result = wal.open(path_);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(result.tail, TailStatus::BadLastRecord);
    EXPECT_EQ(result.state.log.size(), 2u);
    EXPECT_EQ(result.dropped_bytes, full.size() - two_size);
    EXPECT_EQ(read_file(path_).size(), two_size);
}

TEST_F(WalTest, BadChecksumInTheMiddleIsAnError)
{
    append_numbered(path_, 3);
    std::string full = read_file(path_);
    full[12] ^= 0x01;
    write_file(path_, full);

    Wal wal;
    ReplayResult result = wal.open(path_);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error.find("corrupt record at offset 0"),
              std::string::npos);
    EXPECT_EQ(read_file(path_).size(), full.size());
}

TEST_F(WalTest, ImpossibleLengthAfterGoodRecordsIsAnError)
{
    append_numbered(path_, 2);
    std::string full = read_file(path_);
    full += std::string(8, '\xFF');
    write_file(path_, full);

    Wal wal;
    ReplayResult result = wal.open(path_);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(read_file(path_).size(), full.size());
}

TEST_F(WalTest, ValidChecksumWithWrongIndexIsAnError)
{
    std::string bytes = raft_kv::encode_record(
        {raft_kv::RecordType::Entry, entry_payload(5, 1)});
    write_file(path_, bytes);

    Wal wal;
    ReplayResult result = wal.open(path_);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(result.error.find("invalid record"), std::string::npos);
}

std::string read_file(const std::string &path)
{
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in),
                       std::istreambuf_iterator<char>());
}

void write_file(const std::string &path, const std::string &data)
{
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out << data;
}

LogEntry make_entry(std::uint64_t index, std::uint64_t term,
                    const std::string &command)
{
    LogEntry entry;
    entry.index = index;
    entry.term = term;
    entry.command = command;
    return entry;
}

void append_numbered(const std::string &path, std::size_t total)
{
    Wal wal;
    ReplayResult result = wal.open(path);
    ASSERT_TRUE(result.ok);
    std::size_t have = result.state.log.size();
    for (std::size_t i = have + 1; i <= total; i++)
    {
        std::string command = "cmd" + std::to_string(i);
        ASSERT_TRUE(wal.append_entry(make_entry(i, 1, command)));
    }
}

std::string entry_payload(std::uint64_t index, std::uint64_t term)
{
    std::string payload;
    for (int shift = 0; shift < 64; shift += 8)
    {
        payload.push_back(static_cast<char>((index >> shift) & 0xFF));
    }
    for (int shift = 0; shift < 64; shift += 8)
    {
        payload.push_back(static_cast<char>((term >> shift) & 0xFF));
    }
    return payload;
}
