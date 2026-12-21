#include "raft_kv/state_machine.h"

namespace raft_kv
{

Reply StateMachine::apply(const std::string &data)
{
    Reply reply;
    if (data.empty())
    {
        reply.status = Status::NoOp;
        return reply;
    }

    Command command;
    bool valid = decode_command(data, command);
    if (valid == false || command.client_id == 0 ||
        command.sequence == 0)
    {
        reply.status = Status::BadCommand;
        return reply;
    }

    auto found = sessions_.find(command.client_id);
    if (found != sessions_.end())
    {
        const Session &session = found->second;
        if (command.sequence < session.sequence)
        {
            reply.status = Status::Stale;
            return reply;
        }
        if (command.sequence == session.sequence)
        {
            reply = session.reply;
            reply.duplicate = true;
            return reply;
        }
    }

    reply = execute(command);
    Session session;
    session.sequence = command.sequence;
    session.reply = reply;
    sessions_[command.client_id] = session;
    return reply;
}

bool StateMachine::lookup(const std::string &key,
                          std::string &value) const
{
    auto found = data_.find(key);
    if (found == data_.end())
    {
        return false;
    }
    value = found->second;
    return true;
}

std::uint64_t
StateMachine::last_sequence(std::uint64_t client_id) const
{
    auto found = sessions_.find(client_id);
    if (found == sessions_.end())
    {
        return 0;
    }
    return found->second.sequence;
}

std::size_t StateMachine::size() const
{
    return data_.size();
}

std::size_t StateMachine::session_count() const
{
    return sessions_.size();
}

Reply StateMachine::execute(const Command &command)
{
    Reply reply;
    if (command.type == CommandType::Put)
    {
        data_[command.key] = command.value;
        return reply;
    }
    if (command.type == CommandType::Get)
    {
        auto found = data_.find(command.key);
        if (found == data_.end())
        {
            reply.status = Status::NotFound;
            return reply;
        }
        reply.value = found->second;
        return reply;
    }
    if (data_.erase(command.key) == 0)
    {
        reply.status = Status::NotFound;
    }
    return reply;
}

} // namespace raft_kv
