#include "raft_kv/kv_client.h"

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <thread>

#include "kv.grpc.pb.h"

namespace raft_kv
{

namespace
{

rpc::KvRequest::Type to_type(CommandType type)
{
    if (type == CommandType::Put)
    {
        return rpc::KvRequest::PUT;
    }
    if (type == CommandType::Get)
    {
        return rpc::KvRequest::GET;
    }
    return rpc::KvRequest::DELETE;
}

KvCode to_code(rpc::KvReply::Code code)
{
    if (code == rpc::KvReply::OK)
    {
        return KvCode::Ok;
    }
    if (code == rpc::KvReply::NOT_FOUND)
    {
        return KvCode::NotFound;
    }
    if (code == rpc::KvReply::NOT_LEADER)
    {
        return KvCode::NotLeader;
    }
    if (code == rpc::KvReply::TIMEOUT)
    {
        return KvCode::Timeout;
    }
    return KvCode::BadRequest;
}

} // namespace

KvClient::KvClient(const std::vector<std::string> &servers,
                   std::uint64_t client_id, std::uint64_t timeout_ms)
    : servers_(servers), client_id_(client_id),
      timeout_ms_(timeout_ms)
{
    auto now = std::chrono::system_clock::now().time_since_epoch();
    sequence_ =
        std::chrono::duration_cast<std::chrono::microseconds>(now)
            .count();
}

KvResult KvClient::put(const std::string &key,
                       const std::string &value)
{
    Command command;
    command.type = CommandType::Put;
    command.key = key;
    command.value = value;
    command.client_id = client_id_;
    command.sequence = ++sequence_;
    return run(command);
}

KvResult KvClient::get(const std::string &key)
{
    Command command;
    command.type = CommandType::Get;
    command.key = key;
    return run(command);
}

KvResult KvClient::remove(const std::string &key)
{
    Command command;
    command.type = CommandType::Delete;
    command.key = key;
    command.client_id = client_id_;
    command.sequence = ++sequence_;
    return run(command);
}

KvResult KvClient::run(const Command &command)
{
    rpc::KvRequest request;
    request.set_type(to_type(command.type));
    request.set_client_id(command.client_id);
    request.set_sequence(command.sequence);
    request.set_key(command.key);
    request.set_value(command.value);

    KvResult last;
    last.code = KvCode::Timeout;
    auto end = std::chrono::steady_clock::now() +
               std::chrono::milliseconds(timeout_ms_);
    while (std::chrono::steady_clock::now() < end)
    {
        auto channel = grpc::CreateChannel(
            servers_[current_], grpc::InsecureChannelCredentials());
        auto stub = rpc::Kv::NewStub(channel);
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() +
                             std::chrono::milliseconds(4000));
        rpc::KvReply reply;
        grpc::Status status =
            stub->Execute(&context, request, &reply);
        bool retry = status.ok() == false;
        if (status.ok())
        {
            last.code = to_code(reply.code());
            last.value = reply.value();
            last.leader_id = reply.leader_id();
            retry = last.code == KvCode::NotLeader ||
                    last.code == KvCode::Timeout;
        }
        if (retry == false)
        {
            return last;
        }
        current_ = (current_ + 1) % servers_.size();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return last;
}

} // namespace raft_kv
