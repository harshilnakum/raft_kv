#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "raft_kv/node.h"

namespace raft_kv
{

class KvClient
{
  public:
    KvClient(const std::vector<std::string> &servers,
             std::uint64_t client_id,
             std::uint64_t timeout_ms = 5000);

    KvResult put(const std::string &key, const std::string &value);
    KvResult get(const std::string &key);
    KvResult remove(const std::string &key);

  private:
    KvResult run(const Command &command);

    std::vector<std::string> servers_;
    std::uint64_t client_id_;
    std::uint64_t sequence_ = 0;
    std::uint64_t timeout_ms_;
    std::size_t current_ = 0;
};

} // namespace raft_kv
