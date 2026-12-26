#include "raft_kv/grpc_transport.h"

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

#include "raft.grpc.pb.h"
#include "raft_kv/rpc_convert.h"

namespace raft_kv
{

namespace
{

constexpr std::size_t max_queued = 1024;

} // namespace

struct GrpcServer::Impl : public rpc::Raft::Service
{
    explicit Impl(Handler handler_in) : handler(std::move(handler_in))
    {
    }

    grpc::Status Send(grpc::ServerContext *,
                      const rpc::Envelope *request,
                      rpc::Ack *) override
    {
        Message message;
        if (from_proto(*request, message) == false)
        {
            rejected_count++;
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                "unknown message type");
        }
        received_count++;
        handler(message);
        return grpc::Status::OK;
    }

    Handler handler;
    std::unique_ptr<grpc::Server> server;
    int bound_port = 0;
    std::atomic<std::uint64_t> received_count{0};
    std::atomic<std::uint64_t> rejected_count{0};
};

GrpcServer::GrpcServer(Handler handler)
    : impl_(new Impl(std::move(handler)))
{
}

GrpcServer::~GrpcServer()
{
    stop();
}

bool GrpcServer::start(const std::string &address)
{
    if (impl_->server != nullptr)
    {
        return false;
    }
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address,
                             grpc::InsecureServerCredentials(),
                             &impl_->bound_port);
    builder.SetMaxReceiveMessageSize(max_rpc_bytes);
    builder.RegisterService(impl_.get());
    impl_->server = builder.BuildAndStart();
    return impl_->server != nullptr && impl_->bound_port != 0;
}

void GrpcServer::stop()
{
    if (impl_->server != nullptr)
    {
        impl_->server->Shutdown();
        impl_->server.reset();
    }
}

int GrpcServer::port() const
{
    return impl_->bound_port;
}

std::uint64_t GrpcServer::received() const
{
    return impl_->received_count;
}

std::uint64_t GrpcServer::rejected() const
{
    return impl_->rejected_count;
}

namespace
{

struct Lane
{
    std::shared_ptr<grpc::Channel> channel;
    std::unique_ptr<rpc::Raft::Stub> stub;
    std::deque<Message> queue;
    std::thread worker;
};

} // namespace

struct GrpcClient::Impl
{
    std::uint64_t timeout_ms = 200;
    std::map<std::uint64_t, std::unique_ptr<Lane>> lanes;
    std::mutex lock;
    std::condition_variable wake;
    bool closing = false;
    std::atomic<std::uint64_t> sent_count{0};
    std::atomic<std::uint64_t> failed_count{0};
    std::atomic<std::uint64_t> dropped_count{0};

    void run(Lane &lane)
    {
        while (true)
        {
            Message message;
            {
                std::unique_lock<std::mutex> guard(lock);
                while (closing == false && lane.queue.empty())
                {
                    wake.wait(guard);
                }
                if (closing)
                {
                    return;
                }
                message = lane.queue.front();
                lane.queue.pop_front();
            }
            deliver(lane, message);
        }
    }

    void deliver(Lane &lane, const Message &message)
    {
        rpc::Envelope envelope;
        to_proto(message, envelope);
        rpc::Ack ack;
        grpc::ClientContext context;
        auto limit = std::chrono::system_clock::now() +
                     std::chrono::milliseconds(timeout_ms);
        context.set_deadline(limit);
        grpc::Status status =
            lane.stub->Send(&context, envelope, &ack);
        if (status.ok())
        {
            sent_count++;
        }
        else
        {
            failed_count++;
        }
    }
};

GrpcClient::GrpcClient(
    const std::map<std::uint64_t, std::string> &peers,
    std::uint64_t timeout_ms)
    : impl_(new Impl())
{
    impl_->timeout_ms = timeout_ms;
    grpc::ChannelArguments args;
    args.SetMaxReceiveMessageSize(max_rpc_bytes);
    args.SetMaxSendMessageSize(max_rpc_bytes);
    for (const auto &peer : peers)
    {
        std::unique_ptr<Lane> lane(new Lane());
        lane->channel = grpc::CreateCustomChannel(
            peer.second, grpc::InsecureChannelCredentials(), args);
        lane->stub = rpc::Raft::NewStub(lane->channel);
        Lane *raw = lane.get();
        lane->worker = std::thread(&GrpcClient::Impl::run,
                                   impl_.get(), std::ref(*raw));
        impl_->lanes[peer.first] = std::move(lane);
    }
}

GrpcClient::~GrpcClient()
{
    {
        std::lock_guard<std::mutex> guard(impl_->lock);
        impl_->closing = true;
    }
    impl_->wake.notify_all();
    for (auto &entry : impl_->lanes)
    {
        entry.second->worker.join();
    }
}

void GrpcClient::send(const Message &message)
{
    std::lock_guard<std::mutex> guard(impl_->lock);
    auto found = impl_->lanes.find(message.to);
    if (found == impl_->lanes.end() || impl_->closing)
    {
        impl_->dropped_count++;
        return;
    }
    Lane &lane = *found->second;
    if (lane.queue.size() >= max_queued)
    {
        impl_->dropped_count++;
        return;
    }
    lane.queue.push_back(message);
    impl_->wake.notify_all();
}

std::uint64_t GrpcClient::sent() const
{
    return impl_->sent_count;
}

std::uint64_t GrpcClient::failed() const
{
    return impl_->failed_count;
}

std::uint64_t GrpcClient::dropped() const
{
    return impl_->dropped_count;
}

} // namespace raft_kv
