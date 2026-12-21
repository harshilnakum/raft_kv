#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "kv_helpers.h"
#include "raft_kv/command.h"

using raft_kv::Command;
using raft_kv::CommandType;
using raft_kv::decode_command;
using raft_kv::encode_command;
using raft_kv_test::del;
using raft_kv_test::get;
using raft_kv_test::put;

TEST(CommandCodec, PutRoundTrips)
{
    Command command;
    ASSERT_TRUE(decode_command(put(7, 3, "name", "bob"), command));
    EXPECT_EQ(command.type, CommandType::Put);
    EXPECT_EQ(command.client_id, 7u);
    EXPECT_EQ(command.sequence, 3u);
    EXPECT_EQ(command.key, "name");
    EXPECT_EQ(command.value, "bob");
}

TEST(CommandCodec, GetRoundTrips)
{
    Command command;
    ASSERT_TRUE(decode_command(get(1, 2, "k"), command));
    EXPECT_EQ(command.type, CommandType::Get);
    EXPECT_EQ(command.key, "k");
    EXPECT_EQ(command.value, "");
}

TEST(CommandCodec, DeleteRoundTrips)
{
    Command command;
    ASSERT_TRUE(decode_command(del(1, 2, "k"), command));
    EXPECT_EQ(command.type, CommandType::Delete);
}

TEST(CommandCodec, KeepsBinaryBytesInKeyAndValue)
{
    std::string key("a\0b\nc", 5);
    std::string value("\0\xff\r\n\0", 5);
    Command command;
    ASSERT_TRUE(decode_command(put(1, 1, key, value), command));
    EXPECT_EQ(command.key, key);
    EXPECT_EQ(command.value, value);
}

TEST(CommandCodec, AllowsEmptyValueInPut)
{
    Command command;
    ASSERT_TRUE(decode_command(put(1, 1, "k", ""), command));
    EXPECT_EQ(command.value, "");
}

TEST(CommandCodec, KeepsLargeNumbersExactly)
{
    std::uint64_t big = 0xfedcba9876543210ull;
    Command command;
    ASSERT_TRUE(decode_command(put(big, big - 1, "k", "v"), command));
    EXPECT_EQ(command.client_id, big);
    EXPECT_EQ(command.sequence, big - 1);
}

TEST(CommandCodec, AllowsLargestKeyAndValue)
{
    std::string key(raft_kv::max_key_size, 'k');
    std::string value(raft_kv::max_value_size, 'v');
    Command command;
    ASSERT_TRUE(decode_command(put(1, 1, key, value), command));
    EXPECT_EQ(command.key.size(), raft_kv::max_key_size);
    EXPECT_EQ(command.value.size(), raft_kv::max_value_size);
}

TEST(CommandCodec, RejectsTooLongKey)
{
    std::string key(raft_kv::max_key_size + 1, 'k');
    Command command;
    EXPECT_FALSE(decode_command(put(1, 1, key, "v"), command));
}

TEST(CommandCodec, RejectsTooLongValue)
{
    std::string value(raft_kv::max_value_size + 1, 'v');
    Command command;
    EXPECT_FALSE(decode_command(put(1, 1, "k", value), command));
}

TEST(CommandCodec, RejectsEmptyKey)
{
    Command command;
    EXPECT_FALSE(decode_command(put(1, 1, "", "v"), command));
}

TEST(CommandCodec, RejectsEmptyInput)
{
    Command command;
    EXPECT_FALSE(decode_command("", command));
}

TEST(CommandCodec, RejectsUnknownType)
{
    std::string data = put(1, 1, "k", "v");
    Command command;
    data[0] = 0;
    EXPECT_FALSE(decode_command(data, command));
    data[0] = 4;
    EXPECT_FALSE(decode_command(data, command));
}

TEST(CommandCodec, RejectsEveryShortenedInput)
{
    std::string data = put(9, 4, "key", "value");
    Command command;
    for (std::size_t len = 0; len < data.size(); len++)
    {
        EXPECT_FALSE(decode_command(data.substr(0, len), command))
            << "length " << len;
    }
}

TEST(CommandCodec, RejectsTrailingBytes)
{
    std::string data = put(1, 1, "k", "v") + "x";
    Command command;
    EXPECT_FALSE(decode_command(data, command));
}

TEST(CommandCodec, RejectsValueOnGet)
{
    raft_kv::Command source;
    source.type = CommandType::Get;
    source.client_id = 1;
    source.sequence = 1;
    source.key = "k";
    source.value = "oops";
    Command command;
    EXPECT_FALSE(decode_command(encode_command(source), command));
}

TEST(CommandCodec, RejectsValueOnDelete)
{
    raft_kv::Command source;
    source.type = CommandType::Delete;
    source.client_id = 1;
    source.sequence = 1;
    source.key = "k";
    source.value = "oops";
    Command command;
    EXPECT_FALSE(decode_command(encode_command(source), command));
}

TEST(CommandCodec, RejectsLengthThatPointsPastTheEnd)
{
    std::string data = put(1, 1, "k", "v");
    data[17] = 100;
    Command command;
    EXPECT_FALSE(decode_command(data, command));
}

TEST(CommandCodec, FailedDecodeLeavesCommandUntouched)
{
    Command command;
    command.key = "keep";
    EXPECT_FALSE(decode_command("junk", command));
    EXPECT_EQ(command.key, "keep");
}

TEST(CommandCodec, EncodingIsStable)
{
    std::string data = put(1, 2, "ab", "c");
    std::string expected;
    expected += '\x01';
    expected += std::string("\x01\0\0\0\0\0\0\0", 8);
    expected += std::string("\x02\0\0\0\0\0\0\0", 8);
    expected += std::string("\x02\0\0\0", 4);
    expected += "ab";
    expected += std::string("\x01\0\0\0", 4);
    expected += "c";
    EXPECT_EQ(data, expected);
}
