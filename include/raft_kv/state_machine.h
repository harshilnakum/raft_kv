#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>

#include "raft_kv/command.h"

namespace raft_kv
{

enum class Status : std::uint8_t
{
    Ok = 0,
    NotFound = 1,
    BadCommand = 2,
    Stale = 3,
    NoOp = 4,
};

struct Reply
{
    Status status = Status::Ok;
    std::string value;
    bool duplicate = false;

    bool operator==(const Reply &other) const = default;
};

struct Session
{
    std::uint64_t sequence = 0;
    Reply reply;

    bool operator==(const Session &other) const = default;
};

class StateMachine
{
  public:
    Reply apply(const std::string &command);

    std::string snapshot() const;
    bool restore(const std::string &data);

    bool lookup(const std::string &key, std::string &value) const;
    std::uint64_t last_sequence(std::uint64_t client_id) const;
    std::size_t size() const;
    std::size_t session_count() const;

    bool operator==(const StateMachine &other) const = default;

  private:
    Reply execute(const Command &command);

    std::map<std::string, std::string> data_;
    std::map<std::uint64_t, Session> sessions_;
};

} // namespace raft_kv
