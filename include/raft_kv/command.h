#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace raft_kv
{

enum class CommandType : std::uint8_t
{
    Put = 1,
    Get = 2,
    Delete = 3,
};

struct Command
{
    CommandType type = CommandType::Put;
    std::uint64_t client_id = 0;
    std::uint64_t sequence = 0;
    std::string key;
    std::string value;
};

constexpr std::size_t max_key_size = 1024;
constexpr std::size_t max_value_size = 1024 * 1024;

std::string encode_command(const Command &command);

bool decode_command(const std::string &data, Command &command);

} // namespace raft_kv
