#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>

#include "raft_kv/message.h"

namespace raft_kv
{

constexpr int max_rpc_bytes = 64 * 1024 * 1024;

class GrpcServer
{
  public:
    using Handler = std::function<void(const Message &)>;

    explicit GrpcServer(Handler handler);
    GrpcServer(const GrpcServer &) = delete;
    GrpcServer &operator=(const GrpcServer &) = delete;
    ~GrpcServer();

    bool start(const std::string &address);
    void stop();
    int port() const;
    std::uint64_t received() const;
    std::uint64_t rejected() const;

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

class GrpcClient
{
  public:
    GrpcClient(const std::map<std::uint64_t, std::string> &peers,
               std::uint64_t timeout_ms = 200);
    GrpcClient(const GrpcClient &) = delete;
    GrpcClient &operator=(const GrpcClient &) = delete;
    ~GrpcClient();

    void send(const Message &message);
    std::uint64_t sent() const;
    std::uint64_t failed() const;
    std::uint64_t dropped() const;

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace raft_kv
