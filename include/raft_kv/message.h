#pragma once

#include <cstdint>
#include <vector>

#include "raft_kv/wal.h"

namespace raft_kv
{

enum class MessageType
{
    RequestVote,
    RequestVoteReply,
    AppendEntries,
    AppendEntriesReply,
    InstallSnapshot
};

struct Message
{
    MessageType type = MessageType::RequestVote;
    std::uint64_t from = 0;
    std::uint64_t to = 0;
    std::uint64_t term = 0;
    std::uint64_t last_log_index = 0;
    std::uint64_t last_log_term = 0;
    std::uint64_t prev_log_index = 0;
    std::uint64_t prev_log_term = 0;
    std::uint64_t leader_commit = 0;
    std::vector<LogEntry> entries;
    bool success = false;
    std::uint64_t match_index = 0;
    std::uint64_t read_seq = 0;
    Snapshot snapshot;
};

} // namespace raft_kv
