#include "raft_kv/wal_record.h"

#include <array>

namespace raft_kv
{

namespace
{

constexpr std::size_t header_size = 8;
constexpr std::size_t max_body_size = 16 * 1024 * 1024;

std::array<std::uint32_t, 256> make_crc_table();
void write_u32(std::string &out, std::uint32_t value);
std::uint32_t read_u32(const std::string &buffer, std::size_t offset);
bool is_known_type(std::uint8_t value);

} // namespace

DecodeResult decode_record(const std::string &buffer,
                           std::size_t offset)
{
    DecodeResult result;
    result.status = DecodeStatus::NeedMoreData;
    result.consumed = 0;

    if (offset + header_size > buffer.size())
    {
        return result;
    }

    std::uint32_t body_size = read_u32(buffer, offset);
    std::uint32_t expected_crc = read_u32(buffer, offset + 4);
    if (body_size < 1 || body_size > max_body_size)
    {
        result.status = DecodeStatus::Corrupt;
        return result;
    }

    std::size_t body_start = offset + header_size;
    if (body_start + body_size > buffer.size())
    {
        return result;
    }

    std::string body = buffer.substr(body_start, body_size);
    if (crc32c(body) != expected_crc)
    {
        result.status = DecodeStatus::Corrupt;
        result.consumed = header_size + body_size;
        return result;
    }

    std::uint8_t type_byte = static_cast<std::uint8_t>(body[0]);
    if (!is_known_type(type_byte))
    {
        result.status = DecodeStatus::Corrupt;
        return result;
    }

    result.status = DecodeStatus::Ok;
    result.record.type = static_cast<RecordType>(type_byte);
    result.record.payload = body.substr(1);
    result.consumed = header_size + body_size;
    return result;
}

std::string encode_record(const Record &record)
{
    std::string body;
    body.push_back(static_cast<char>(record.type));
    body += record.payload;

    std::string out;
    write_u32(out, static_cast<std::uint32_t>(body.size()));
    write_u32(out, crc32c(body));
    out += body;
    return out;
}

std::uint32_t crc32c(const std::string &data)
{
    static const std::array<std::uint32_t, 256> table =
        make_crc_table();

    std::uint32_t crc = 0xFFFFFFFFu;
    for (char c : data)
    {
        std::uint8_t byte = static_cast<std::uint8_t>(c);
        crc = table[(crc ^ byte) & 0xFFu] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFu;
}

namespace
{

std::array<std::uint32_t, 256> make_crc_table()
{
    const std::uint32_t polynomial = 0x82F63B78u;
    std::array<std::uint32_t, 256> table;
    for (std::uint32_t i = 0; i < 256; i++)
    {
        std::uint32_t value = i;
        for (int bit = 0; bit < 8; bit++)
        {
            if (value & 1u)
            {
                value = (value >> 1) ^ polynomial;
            }
            else
            {
                value = value >> 1;
            }
        }
        table[i] = value;
    }
    return table;
}

void write_u32(std::string &out, std::uint32_t value)
{
    for (int shift = 0; shift < 32; shift += 8)
    {
        out.push_back(static_cast<char>((value >> shift) & 0xFFu));
    }
}

std::uint32_t read_u32(const std::string &buffer, std::size_t offset)
{
    std::uint32_t value = 0;
    for (int i = 3; i >= 0; i--)
    {
        std::uint8_t byte = static_cast<std::uint8_t>(
            buffer[offset + static_cast<std::size_t>(i)]);
        value = (value << 8) | byte;
    }
    return value;
}

bool is_known_type(std::uint8_t value)
{
    return value >= 1 && value <= 3;
}

} // namespace

} // namespace raft_kv
