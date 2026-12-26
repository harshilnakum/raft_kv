#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace raft_kv
{

enum class RecordType : std::uint8_t
{
    Entry = 1,
    TermVote = 2,
    Truncate = 3,
    Snapshot = 4,
};

struct Record
{
    RecordType type;
    std::string payload;
};

enum class DecodeStatus
{
    Ok,
    NeedMoreData,
    Corrupt,
};

struct DecodeResult
{
    DecodeStatus status;
    Record record;
    std::size_t consumed;
};

std::uint32_t crc32c(const std::string &data);

std::string encode_record(const Record &record);

DecodeResult decode_record(const std::string &buffer,
                           std::size_t offset);

} // namespace raft_kv
