#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "raft_kv/wal_record.h"

namespace raft_kv
{

struct LogEntry
{
    std::uint64_t index;
    std::uint64_t term;
    std::string command;
};

struct Snapshot
{
    std::uint64_t index = 0;
    std::uint64_t term = 0;
    std::string data;
};

struct DurableState
{
    std::uint64_t term = 0;
    std::uint64_t voted_for = 0;
    std::vector<LogEntry> log;
    Snapshot snapshot;
};

enum class TailStatus
{
    Clean,
    TornTail,
    BadLastRecord,
};

struct ReplayResult
{
    bool ok = false;
    std::string error;
    DurableState state;
    TailStatus tail = TailStatus::Clean;
    std::size_t valid_bytes = 0;
    std::size_t dropped_bytes = 0;
};

class Wal
{
  public:
    Wal() = default;
    Wal(const Wal &) = delete;
    Wal &operator=(const Wal &) = delete;
    ~Wal();

    ReplayResult open(const std::string &path);
    bool append_entry(const LogEntry &entry);
    bool save_term_vote(std::uint64_t term, std::uint64_t voted_for);
    bool truncate_from(std::uint64_t index);
    bool save_snapshot(const Snapshot &snapshot);
    bool rewrite(const DurableState &state);
    void close();
    const std::string &last_error() const;

  private:
    bool write_record(const Record &record);

    int fd_ = -1;
    std::string path_;
    std::uint64_t snapshot_index_ = 0;
    std::uint64_t last_index_ = 0;
    std::string error_;
};

} // namespace raft_kv
