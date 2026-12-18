#include "raft_kv/random.h"

namespace raft_kv
{

Random::Random(std::uint64_t seed) : state_(seed)
{
}

std::uint64_t Random::next()
{
    state_ += 0x9E3779B97F4A7C15ULL;
    std::uint64_t z = state_;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

std::uint64_t Random::range(std::uint64_t low, std::uint64_t high)
{
    if (high <= low)
    {
        return low;
    }

    std::uint64_t size = high - low + 1;
    return low + next() % size;
}

} // namespace raft_kv
