#pragma once

#include <cstdint>
#include <string>

#include "raft_kv/command.h"

namespace raft_kv_test
{

inline std::string make_command(raft_kv::CommandType type,
                                std::uint64_t client_id,
                                std::uint64_t sequence,
                                const std::string &key,
                                const std::string &value)
{
    raft_kv::Command command;
    command.type = type;
    command.client_id = client_id;
    command.sequence = sequence;
    command.key = key;
    command.value = value;
    return raft_kv::encode_command(command);
}

inline std::string put(std::uint64_t client_id,
                       std::uint64_t sequence, const std::string &key,
                       const std::string &value)
{
    return make_command(raft_kv::CommandType::Put, client_id,
                        sequence, key, value);
}

inline std::string get(std::uint64_t client_id,
                       std::uint64_t sequence, const std::string &key)
{
    return make_command(raft_kv::CommandType::Get, client_id,
                        sequence, key, "");
}

inline std::string del(std::uint64_t client_id,
                       std::uint64_t sequence, const std::string &key)
{
    return make_command(raft_kv::CommandType::Delete, client_id,
                        sequence, key, "");
}

} // namespace raft_kv_test
