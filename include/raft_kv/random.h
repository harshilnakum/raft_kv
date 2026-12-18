#pragma once

#include <cstdint>

namespace raft_kv
{

class Random
{
  public:
    explicit Random(std::uint64_t seed);

    std::uint64_t next();
    std::uint64_t range(std::uint64_t low, std::uint64_t high);

  private:
    std::uint64_t state_;
};

} // namespace raft_kv
