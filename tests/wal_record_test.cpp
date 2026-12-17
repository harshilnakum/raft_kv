#include <gtest/gtest.h>
#include <string>

#include "raft_kv/wal_record.h"

using raft_kv::DecodeStatus;
using raft_kv::Record;
using raft_kv::RecordType;

TEST(Crc32c, MatchesStandardCheckValue)
{
    EXPECT_EQ(raft_kv::crc32c("123456789"), 0xE3069283u);
}

TEST(Crc32c, EmptyInputIsZero)
{
    EXPECT_EQ(raft_kv::crc32c(""), 0u);
}

TEST(WalRecord, RoundTrip)
{
    Record record{RecordType::Entry, "set a 1"};
    std::string bytes = raft_kv::encode_record(record);
    auto result = raft_kv::decode_record(bytes, 0);
    EXPECT_EQ(result.status, DecodeStatus::Ok);
    EXPECT_EQ(result.record.type, RecordType::Entry);
    EXPECT_EQ(result.record.payload, "set a 1");
    EXPECT_EQ(result.consumed, bytes.size());
}

TEST(WalRecord, EmptyPayloadRoundTrips)
{
    Record record{RecordType::Truncate, ""};
    std::string bytes = raft_kv::encode_record(record);
    auto result = raft_kv::decode_record(bytes, 0);
    EXPECT_EQ(result.status, DecodeStatus::Ok);
    EXPECT_EQ(result.record.payload, "");
}

TEST(WalRecord, ReadsRecordsBackToBack)
{
    std::string bytes;
    bytes += raft_kv::encode_record({RecordType::Entry, "one"});
    bytes += raft_kv::encode_record({RecordType::TermVote, "two"});

    auto first = raft_kv::decode_record(bytes, 0);
    auto second = raft_kv::decode_record(bytes, first.consumed);
    EXPECT_EQ(first.record.payload, "one");
    EXPECT_EQ(second.record.payload, "two");
    EXPECT_EQ(second.record.type, RecordType::TermVote);
    EXPECT_EQ(first.consumed + second.consumed, bytes.size());
}

TEST(WalRecord, TornTailNeedsMoreData)
{
    std::string bytes =
        raft_kv::encode_record({RecordType::Entry, "payload"});
    for (std::size_t cut = 0; cut < bytes.size(); cut++)
    {
        std::string torn = bytes.substr(0, cut);
        auto result = raft_kv::decode_record(torn, 0);
        EXPECT_EQ(result.status, DecodeStatus::NeedMoreData)
            << "cut at " << cut;
    }
}

TEST(WalRecord, FlippedPayloadByteIsCorrupt)
{
    std::string bytes =
        raft_kv::encode_record({RecordType::Entry, "payload"});
    bytes[bytes.size() - 1] ^= 0x01;
    auto result = raft_kv::decode_record(bytes, 0);
    EXPECT_EQ(result.status, DecodeStatus::Corrupt);
}

TEST(WalRecord, EveryFlippedBitIsDetected)
{
    std::string bytes =
        raft_kv::encode_record({RecordType::Entry, "abc"});
    for (std::size_t i = 0; i < bytes.size(); i++)
    {
        for (int bit = 0; bit < 8; bit++)
        {
            std::string damaged = bytes;
            damaged[i] ^= static_cast<char>(1 << bit);
            auto result = raft_kv::decode_record(damaged, 0);
            EXPECT_NE(result.status, DecodeStatus::Ok)
                << "byte " << i << " bit " << bit;
        }
    }
}

TEST(WalRecord, AbsurdLengthIsCorrupt)
{
    std::string bytes(8, '\xFF');
    auto result = raft_kv::decode_record(bytes, 0);
    EXPECT_EQ(result.status, DecodeStatus::Corrupt);
}

TEST(WalRecord, BadChecksumReportsRecordSize)
{
    std::string bytes =
        raft_kv::encode_record({RecordType::Entry, "payload"});
    bytes[bytes.size() - 1] ^= 0x01;
    auto result = raft_kv::decode_record(bytes, 0);
    EXPECT_EQ(result.status, DecodeStatus::Corrupt);
    EXPECT_EQ(result.consumed, bytes.size());
}

TEST(WalRecord, AbsurdLengthReportsNoSize)
{
    std::string bytes(8, '\xFF');
    auto result = raft_kv::decode_record(bytes, 0);
    EXPECT_EQ(result.consumed, 0u);
}
