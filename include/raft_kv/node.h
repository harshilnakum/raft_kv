#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "raft_kv/command.h"
#include "raft_kv/core.h"
#include "raft_kv/grpc_transport.h"
#include "raft_kv/state_machine.h"
#include "raft_kv/wal.h"

namespace raft_kv
{

enum class KvCode
{
    Ok,
    NotFound,
    NotLeader,
    Timeout,
    BadRequest
};

struct KvResult
{
    KvCode code = KvCode::Ok;
    std::string value;
    std::uint64_t leader_id = 0;
};

struct NodeOptions
{
    std::uint64_t id = 0;
    std::map<std::uint64_t, std::string> raft_addresses;
    std::map<std::uint64_t, std::string> client_addresses;
    std::string data_dir;
    std::uint64_t tick_ms = 25;
    std::uint64_t seed = 0;
    std::uint64_t snapshot_every = 1000;
    std::uint64_t request_timeout_ms = 3000;
};

class Node
{
  public:
    explicit Node(const NodeOptions &options);
    Node(const Node &) = delete;
    Node &operator=(const Node &) = delete;
    ~Node();

    bool start(std::string &error);
    void stop();
    KvResult execute(const Command &command);

    int raft_port() const;
    int client_port() const;
    std::uint64_t term();
    Role role();
    std::uint64_t applied_index();
    std::uint64_t snapshots_taken();

  private:
    struct Write
    {
        std::uint64_t term = 0;
        bool done = false;
        bool lost = false;
        Reply reply;
    };

    struct Read
    {
        bool confirmed = false;
        bool refused = false;
        bool done = false;
        std::uint64_t index = 0;
        Reply reply;
    };

    void run_ticks();
    bool write_ready(std::uint64_t index);
    bool read_ready(std::uint64_t id);
    void receive(const Message &message);
    bool handle(const Output &output);
    void apply_committed(const Output &output);
    void finish_reads(const Output &output);
    void compact_if_needed();
    bool write_disk(const Output &output);
    KvResult run_write(const Command &command);
    KvResult run_read(const Command &command);
    KvResult make_result(const Reply &reply) const;

    NodeOptions options_;
    std::mutex mutex_;
    std::condition_variable changed_;
    Wal wal_;
    StateMachine machine_;
    std::unique_ptr<Core> core_;
    std::unique_ptr<GrpcClient> sender_;
    std::unique_ptr<GrpcServer> raft_server_;
    struct KvService;
    std::unique_ptr<KvService> kv_service_;
    std::thread ticker_;
    std::atomic<bool> running_{false};
    std::uint64_t applied_ = 0;
    std::uint64_t snapshots_taken_ = 0;
    std::uint64_t disk_snapshot_index_ = 0;
    std::uint64_t next_read_id_ = 0;
    std::map<std::uint64_t, Write> writes_;
    std::map<std::uint64_t, Read> reads_;
    std::string disk_error_;
    bool failed_ = false;
};

} // namespace raft_kv
