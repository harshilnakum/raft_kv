#include "raft_kv/node.h"

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <system_error>

#include "kv.grpc.pb.h"

namespace raft_kv
{

struct Node::KvService final : public rpc::Kv::Service
{
    explicit KvService(Node &node) : node(node)
    {
    }

    grpc::Status Execute(grpc::ServerContext *,
                         const rpc::KvRequest *request,
                         rpc::KvReply *reply) override;

    Node &node;
    std::unique_ptr<grpc::Server> server;
    int port = 0;
};

namespace
{

bool to_command(const rpc::KvRequest &request, Command &command)
{
    if (request.type() == rpc::KvRequest::PUT)
    {
        command.type = CommandType::Put;
    }
    else if (request.type() == rpc::KvRequest::GET)
    {
        command.type = CommandType::Get;
    }
    else if (request.type() == rpc::KvRequest::DELETE)
    {
        command.type = CommandType::Delete;
    }
    else
    {
        return false;
    }
    command.client_id = request.client_id();
    command.sequence = request.sequence();
    command.key = request.key();
    command.value = request.value();
    return true;
}

rpc::KvReply::Code to_code(KvCode code)
{
    if (code == KvCode::Ok)
    {
        return rpc::KvReply::OK;
    }
    if (code == KvCode::NotFound)
    {
        return rpc::KvReply::NOT_FOUND;
    }
    if (code == KvCode::NotLeader)
    {
        return rpc::KvReply::NOT_LEADER;
    }
    if (code == KvCode::Timeout)
    {
        return rpc::KvReply::TIMEOUT;
    }
    return rpc::KvReply::BAD_REQUEST;
}

} // namespace

grpc::Status Node::KvService::Execute(grpc::ServerContext *,
                                      const rpc::KvRequest *request,
                                      rpc::KvReply *reply)
{
    Command command;
    if (to_command(*request, command) == false)
    {
        reply->set_code(rpc::KvReply::BAD_REQUEST);
        return grpc::Status::OK;
    }
    KvResult result = node.execute(command);
    reply->set_code(to_code(result.code));
    reply->set_value(result.value);
    reply->set_leader_id(result.leader_id);
    auto found =
        node.options_.client_addresses.find(result.leader_id);
    if (found != node.options_.client_addresses.end())
    {
        reply->set_leader_address(found->second);
    }
    return grpc::Status::OK;
}

Node::Node(const NodeOptions &options) : options_(options)
{
}

Node::~Node()
{
    stop();
}

bool Node::start(std::string &error)
{
    std::error_code ignored;
    std::filesystem::create_directories(options_.data_dir, ignored);
    ReplayResult replay = wal_.open(options_.data_dir + "/wal.log");
    if (replay.ok == false)
    {
        error = "cannot open the log: " + replay.error;
        return false;
    }
    const DurableState &state = replay.state;
    if (state.snapshot.index > 0)
    {
        if (machine_.restore(state.snapshot.data) == false)
        {
            error = "the saved snapshot is damaged";
            return false;
        }
    }
    applied_ = state.snapshot.index;
    disk_snapshot_index_ = state.snapshot.index;

    Config config;
    config.id = options_.id;
    for (const auto &entry : options_.raft_addresses)
    {
        if (entry.first != options_.id)
        {
            config.peers.push_back(entry.first);
        }
    }
    config.seed = options_.seed;
    if (config.seed == 0)
    {
        config.seed = options_.id * 7919 + 17;
    }
    core_ = std::make_unique<Core>(config, state);

    std::map<std::uint64_t, std::string> others;
    for (const auto &entry : options_.raft_addresses)
    {
        if (entry.first != options_.id)
        {
            others[entry.first] = entry.second;
        }
    }
    sender_ = std::make_unique<GrpcClient>(others);

    raft_server_ = std::make_unique<GrpcServer>(
        std::bind_front(&Node::receive, this));
    auto own = options_.raft_addresses.find(options_.id);
    auto client = options_.client_addresses.find(options_.id);
    if (own == options_.raft_addresses.end() ||
        client == options_.client_addresses.end())
    {
        error = "this node has no address in the cluster lists";
        return false;
    }
    if (raft_server_->start(own->second) == false)
    {
        error = "cannot listen on " + own->second;
        return false;
    }

    kv_service_ = std::make_unique<KvService>(*this);
    grpc::ServerBuilder builder;
    builder.AddListeningPort(client->second,
                             grpc::InsecureServerCredentials(),
                             &kv_service_->port);
    builder.RegisterService(kv_service_.get());
    builder.SetMaxReceiveMessageSize(max_rpc_bytes);
    kv_service_->server = builder.BuildAndStart();
    if (kv_service_->server == nullptr)
    {
        error = "cannot listen on " + client->second;
        return false;
    }

    running_ = true;
    ticker_ = std::thread(&Node::run_ticks, this);
    return true;
}

void Node::stop()
{
    if (running_.exchange(false) == false)
    {
        return;
    }
    changed_.notify_all();
    if (ticker_.joinable())
    {
        ticker_.join();
    }
    if (kv_service_ != nullptr && kv_service_->server != nullptr)
    {
        kv_service_->server->Shutdown();
    }
    if (raft_server_ != nullptr)
    {
        raft_server_->stop();
    }
    sender_.reset();
}

int Node::raft_port() const
{
    return raft_server_ == nullptr ? 0 : raft_server_->port();
}

int Node::client_port() const
{
    return kv_service_ == nullptr ? 0 : kv_service_->port;
}

std::uint64_t Node::term()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return core_->term();
}

Role Node::role()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return core_->role();
}

std::uint64_t Node::applied_index()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return applied_;
}

std::uint64_t Node::snapshots_taken()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return snapshots_taken_;
}

void Node::run_ticks()
{
    while (running_)
    {
        std::this_thread::sleep_for(
            std::chrono::milliseconds(options_.tick_ms));
        std::lock_guard<std::mutex> lock(mutex_);
        handle(core_->tick());
    }
}

void Node::receive(const Message &message)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_ == false)
    {
        return;
    }
    handle(core_->step(message));
}

bool Node::write_disk(const Output &output)
{
    bool ok = true;
    if (output.persist_term_vote)
    {
        ok = ok &&
             wal_.save_term_vote(core_->term(), core_->voted_for());
    }
    if (ok && output.truncate_from > disk_snapshot_index_)
    {
        ok = wal_.truncate_from(output.truncate_from);
    }
    if (ok && output.save_snapshot)
    {
        ok = wal_.save_snapshot(output.snapshot);
        disk_snapshot_index_ = output.snapshot.index;
    }
    for (const LogEntry &entry : output.append_entries)
    {
        ok = ok && wal_.append_entry(entry);
    }
    if (ok == false)
    {
        std::fprintf(stderr, "node %llu: disk write failed: %s\n",
                     static_cast<unsigned long long>(options_.id),
                     wal_.last_error().c_str());
        std::abort();
    }
    return ok;
}

bool Node::handle(const Output &output)
{
    write_disk(output);
    if (output.install_snapshot)
    {
        if (machine_.restore(output.snapshot.data) == false)
        {
            std::fprintf(stderr, "bad snapshot received\n");
            std::abort();
        }
        applied_ = output.snapshot.index;
    }
    for (const Message &message : output.messages)
    {
        sender_->send(message);
    }
    apply_committed(output);
    finish_reads(output);
    compact_if_needed();
    changed_.notify_all();
    return true;
}

void Node::apply_committed(const Output &output)
{
    for (const LogEntry &entry : output.committed)
    {
        Reply reply = machine_.apply(entry.command);
        applied_ = entry.index;
        auto found = writes_.find(entry.index);
        if (found == writes_.end())
        {
            continue;
        }
        found->second.done = true;
        found->second.lost = found->second.term != entry.term;
        found->second.reply = reply;
    }
}

void Node::finish_reads(const Output &output)
{
    for (const ReadResult &result : output.reads)
    {
        auto found = reads_.find(result.id);
        if (found == reads_.end())
        {
            continue;
        }
        if (result.ok == false)
        {
            found->second.refused = true;
            continue;
        }
        found->second.confirmed = true;
        found->second.index = result.index;
    }
    for (auto &entry : reads_)
    {
        Read &read = entry.second;
        if (read.confirmed && read.done == false &&
            applied_ >= read.index)
        {
            read.done = true;
        }
    }
}

bool Node::write_ready(std::uint64_t index)
{
    return writes_[index].done || running_ == false;
}

bool Node::read_ready(std::uint64_t id)
{
    const Read &read = reads_[id];
    return read.done || read.refused || running_ == false;
}

void Node::compact_if_needed()
{
    if (applied_ < core_->snapshot_index() + options_.snapshot_every)
    {
        return;
    }
    Output out = core_->compact(applied_, machine_.snapshot());
    if (out.save_snapshot == false)
    {
        return;
    }
    DurableState state;
    state.term = core_->term();
    state.voted_for = core_->voted_for();
    state.log = core_->log();
    state.snapshot = out.snapshot;
    if (wal_.rewrite(state) == false)
    {
        std::fprintf(stderr, "node %llu: rewrite failed: %s\n",
                     static_cast<unsigned long long>(options_.id),
                     wal_.last_error().c_str());
        std::abort();
    }
    disk_snapshot_index_ = out.snapshot.index;
    snapshots_taken_++;
}

KvResult Node::make_result(const Reply &reply) const
{
    KvResult result;
    result.value = reply.value;
    if (reply.status == Status::NotFound)
    {
        result.code = KvCode::NotFound;
    }
    else if (reply.status == Status::BadCommand ||
             reply.status == Status::Stale)
    {
        result.code = KvCode::BadRequest;
    }
    return result;
}

KvResult Node::execute(const Command &command)
{
    bool too_big = command.key.size() > max_key_size ||
                   command.value.size() > max_value_size;
    if (too_big || command.key.empty())
    {
        KvResult bad;
        bad.code = KvCode::BadRequest;
        return bad;
    }
    if (command.type == CommandType::Get)
    {
        return run_read(command);
    }
    return run_write(command);
}

KvResult Node::run_write(const Command &command)
{
    std::unique_lock<std::mutex> lock(mutex_);
    KvResult refused;
    refused.code = KvCode::NotLeader;
    refused.leader_id = core_->leader_id();
    if (core_->role() != Role::Leader)
    {
        return refused;
    }
    Output out = core_->propose(encode_command(command));
    if (out.proposed_index == 0)
    {
        return refused;
    }
    std::uint64_t index = out.proposed_index;
    Write write;
    write.term = core_->term();
    writes_[index] = write;
    handle(out);

    auto limit =
        std::chrono::milliseconds(options_.request_timeout_ms);
    changed_.wait_for(
        lock, limit,
        std::bind_front(&Node::write_ready, this, index));
    Write finished = writes_[index];
    writes_.erase(index);
    if (finished.done == false)
    {
        KvResult late;
        late.code = KvCode::Timeout;
        late.leader_id = core_->leader_id();
        return late;
    }
    if (finished.lost)
    {
        refused.leader_id = core_->leader_id();
        return refused;
    }
    return make_result(finished.reply);
}

KvResult Node::run_read(const Command &command)
{
    std::unique_lock<std::mutex> lock(mutex_);
    KvResult refused;
    refused.code = KvCode::NotLeader;
    refused.leader_id = core_->leader_id();
    if (core_->role() != Role::Leader)
    {
        return refused;
    }
    std::uint64_t id = ++next_read_id_;
    reads_[id] = Read();
    handle(core_->read_index(id));

    auto limit =
        std::chrono::milliseconds(options_.request_timeout_ms);
    changed_.wait_for(lock, limit,
                      std::bind_front(&Node::read_ready, this, id));
    Read finished = reads_[id];
    reads_.erase(id);
    if (finished.refused)
    {
        refused.leader_id = core_->leader_id();
        return refused;
    }
    if (finished.done == false)
    {
        KvResult late;
        late.code = KvCode::Timeout;
        late.leader_id = core_->leader_id();
        return late;
    }
    KvResult result;
    if (machine_.lookup(command.key, result.value) == false)
    {
        result.code = KvCode::NotFound;
    }
    return result;
}

} // namespace raft_kv
