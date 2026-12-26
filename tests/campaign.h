#pragma once

#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "raft_kv/history.h"
#include "raft_kv/random.h"
#include "raft_kv/simulator.h"

namespace raft_kv_test
{

struct Client
{
    std::uint64_t id = 0;
    std::uint64_t sequence = 0;
    std::string command;
    std::string previous;
};

int seed_count(int base);
std::vector<Client> make_clients(int count);
const raft_kv::Operation *find_op(const raft_kv::History &history,
                                  std::uint64_t client,
                                  std::uint64_t sequence);
void drive_clients(raft_kv::Simulator &sim,
                   std::vector<Client> &clients,
                   raft_kv::Random &random, int rounds,
                   const raft_kv::FaultPlan &plan,
                   std::uint64_t stale_retry_per_mille = 0,
                   std::uint64_t read_per_mille = 0);

} // namespace raft_kv_test
