#include "raft_kv/command.h"

namespace raft_kv
{

namespace
{

constexpr std::size_t client_offset = 1;
constexpr std::size_t sequence_offset = 9;
constexpr std::size_t key_size_offset = 17;
constexpr std::size_t key_offset = 21;
constexpr std::size_t min_size = 25;

void write_u32(std::string &out, std::uint32_t value);
void write_u64(std::string &out, std::uint64_t value);
std::uint32_t read_u32(const std::string &data, std::size_t at);
std::uint64_t read_u64(const std::string &data, std::size_t at);
bool is_known_type(std::uint8_t value);

} // namespace

bool decode_command(const std::string &data, Command &command)
{
    if (data.size() < min_size)
    {
        return false;
    }
    std::uint8_t type = static_cast<std::uint8_t>(data[0]);
    if (is_known_type(type) == false)
    {
        return false;
    }

    std::uint32_t key_size = read_u32(data, key_size_offset);
    if (key_size == 0 || key_size > max_key_size)
    {
        return false;
    }
    std::size_t value_size_offset = key_offset + key_size;
    if (value_size_offset + 4 > data.size())
    {
        return false;
    }
    std::uint32_t value_size = read_u32(data, value_size_offset);
    if (value_size > max_value_size)
    {
        return false;
    }
    std::size_t value_offset = value_size_offset + 4;
    if (value_offset + value_size != data.size())
    {
        return false;
    }
    bool is_put = type == static_cast<std::uint8_t>(CommandType::Put);
    if (is_put == false && value_size != 0)
    {
        return false;
    }

    command.type = static_cast<CommandType>(type);
    command.client_id = read_u64(data, client_offset);
    command.sequence = read_u64(data, sequence_offset);
    command.key = data.substr(key_offset, key_size);
    command.value = data.substr(value_offset, value_size);
    return true;
}

std::string encode_command(const Command &command)
{
    std::string out;
    out.push_back(static_cast<char>(command.type));
    write_u64(out, command.client_id);
    write_u64(out, command.sequence);
    write_u32(out, command.key.size());
    out += command.key;
    write_u32(out, command.value.size());
    out += command.value;
    return out;
}

namespace
{

void write_u32(std::string &out, std::uint32_t value)
{
    for (int i = 0; i < 4; i++)
    {
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
}

void write_u64(std::string &out, std::uint64_t value)
{
    for (int i = 0; i < 8; i++)
    {
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
}

std::uint32_t read_u32(const std::string &data, std::size_t at)
{
    std::uint32_t value = 0;
    for (int i = 0; i < 4; i++)
    {
        std::uint32_t byte = static_cast<std::uint8_t>(data[at + i]);
        value |= byte << (8 * i);
    }
    return value;
}

std::uint64_t read_u64(const std::string &data, std::size_t at)
{
    std::uint64_t value = 0;
    for (int i = 0; i < 8; i++)
    {
        std::uint64_t byte = static_cast<std::uint8_t>(data[at + i]);
        value |= byte << (8 * i);
    }
    return value;
}

bool is_known_type(std::uint8_t value)
{
    return value >= 1 && value <= 3;
}

} // namespace

} // namespace raft_kv
