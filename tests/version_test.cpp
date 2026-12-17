#include <gtest/gtest.h>
#include <string>

#include "raft_kv/version.h"

TEST(Version, IsSet)
{
    EXPECT_EQ(std::string(raft_kv::version()), "0.0.1");
}
