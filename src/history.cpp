#include "raft_kv/history.h"

namespace raft_kv
{

namespace
{

std::string type_name(CommandType type);
std::string status_name(Status status);

} // namespace

std::string describe(const Operation &op)
{
    std::string text = "client " + std::to_string(op.client_id) +
                       " seq " + std::to_string(op.sequence) + " " +
                       type_name(op.type) + " " + op.key;
    if (op.type == CommandType::Put)
    {
        text += "=" + op.input;
    }
    text += " [" + std::to_string(op.invoke) + ",";
    if (op.completed == false)
    {
        return text + " pending)";
    }
    text += std::to_string(op.response) + "] -> " +
            status_name(op.status);
    if (op.type == CommandType::Get && op.status == Status::Ok)
    {
        text += " " + op.output;
    }
    return text;
}

namespace
{

std::string type_name(CommandType type)
{
    if (type == CommandType::Put)
    {
        return "PUT";
    }
    if (type == CommandType::Get)
    {
        return "GET";
    }
    return "DELETE";
}

std::string status_name(Status status)
{
    if (status == Status::Ok)
    {
        return "OK";
    }
    if (status == Status::NotFound)
    {
        return "NOT_FOUND";
    }
    if (status == Status::BadCommand)
    {
        return "BAD_COMMAND";
    }
    if (status == Status::Stale)
    {
        return "STALE";
    }
    return "NO_OP";
}

} // namespace

} // namespace raft_kv
