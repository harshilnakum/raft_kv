#include <gtest/gtest.h>

#include <cstdint>
#include <set>

#include "raft_kv/random.h"

using raft_kv::Random;

TEST(Random, MatchesKnownSequenceForSeedZero)
{
    Random random(0);
    EXPECT_EQ(random.next(), 0xE220A8397B1DCDAFULL);
    EXPECT_EQ(random.next(), 0x6E789E6AA1B965F4ULL);
    EXPECT_EQ(random.next(), 0x06C45D188009454FULL);
}

TEST(Random, MatchesKnownSequenceForOtherSeed)
{
    Random random(12345);
    EXPECT_EQ(random.next(), 0x22118258A9D111A0ULL);
    EXPECT_EQ(random.next(), 0x346EDCE5F713F8EDULL);
    EXPECT_EQ(random.next(), 0x1E9A57BC80E6721DULL);
}

TEST(Random, SameSeedGivesSameSequence)
{
    Random a(77);
    Random b(77);
    for (int i = 0; i < 1000; i++)
    {
        EXPECT_EQ(a.next(), b.next());
    }
}

TEST(Random, DifferentSeedsGiveDifferentSequences)
{
    Random a(1);
    Random b(2);
    EXPECT_NE(a.next(), b.next());
}

TEST(Random, RangeStaysInsideBounds)
{
    Random random(5);
    for (int i = 0; i < 10000; i++)
    {
        std::uint64_t x = random.range(10, 20);
        EXPECT_GE(x, 10u);
        EXPECT_LE(x, 20u);
    }
}

TEST(Random, RangeReachesEveryValue)
{
    Random random(9);
    std::set<std::uint64_t> seen;
    for (int i = 0; i < 2000; i++)
    {
        seen.insert(random.range(10, 20));
    }
    EXPECT_EQ(seen.size(), 11u);
}

TEST(Random, RangeWithEqualBoundsReturnsThatValue)
{
    Random random(3);
    EXPECT_EQ(random.range(7, 7), 7u);
}

TEST(Random, RangeWithReversedBoundsReturnsLow)
{
    Random random(3);
    EXPECT_EQ(random.range(9, 4), 9u);
}
