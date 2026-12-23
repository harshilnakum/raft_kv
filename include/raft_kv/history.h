#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "raft_kv/command.h"
#include "raft_kv/state_machine.h"

namespace raft_kv
{

struct Operation
{
    std::uint64_t client_id = 0;
    std::uint64_t sequence = 0;
    CommandType type = CommandType::Put;
    std::string key;
    std::string input;
    std::uint64_t invoke = 0;
    bool completed = false;
    std::uint64_t response = 0;
    Status status = Status::Ok;
    std::string output;
};

using History = std::vector<Operation>;

std::string describe(const Operation &op);

} // namespace raft_kv
