#pragma once

#include <cstddef>
#include <string>

#include "raft_kv/history.h"

namespace raft_kv
{

enum class Verdict
{
    Linearizable,
    NotLinearizable,
    TooLarge
};

struct CheckResult
{
    Verdict verdict = Verdict::Linearizable;
    std::string key;
    std::string detail;
};

constexpr std::size_t max_operations_per_key = 60;

CheckResult check_linearizable(const History &history);

} // namespace raft_kv
