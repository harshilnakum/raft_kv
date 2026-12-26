#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "raft.grpc.pb.h"
#include "raft_kv/grpc_transport.h"

using raft_kv::GrpcClient;
using raft_kv::GrpcServer;
using raft_kv::Message;
using raft_kv::MessageType;

namespace
{

class Inbox
{
  public:
    void put(const Message &m)
    {
        std::lock_guard<std::mutex> guard(lock_);
        items_.push_back(m);
        wake_.notify_all();
    }

    bool wait_for(std::size_t count)
    {
        std::unique_lock<std::mutex> guard(lock_);
        auto limit = std::chrono::steady_clock::now() +
                     std::chrono::seconds(10);
        while (items_.size() < count)
        {
            if (wake_.wait_until(guard, limit) ==
                std::cv_status::timeout)
            {
                break;
            }
        }
        return items_.size() >= count;
    }

    std::vector<Message> items()
    {
        std::lock_guard<std::mutex> guard(lock_);
        return items_;
    }

  private:
    std::mutex lock_;
    std::condition_variable wake_;
    std::vector<Message> items_;
};

Message numbered(std::uint64_t to, std::uint64_t term)
{
    Message m;
    m.type = MessageType::AppendEntries;
    m.from = 1;
    m.to = to;
    m.term = term;
    return m;
}

bool wait_sent(const GrpcClient &client, std::uint64_t count)
{
    auto limit =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (client.sent() < count &&
           std::chrono::steady_clock::now() < limit)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return client.sent() >= count;
}

std::string local(int port)
{
    return "127.0.0.1:" + std::to_string(port);
}

} // namespace

TEST(GrpcTransport, AServerGetsAFreePort)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    EXPECT_GT(server.port(), 0);
}

TEST(GrpcTransport, AServerCannotStartTwice)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    EXPECT_FALSE(server.start("127.0.0.1:0"));
}

TEST(GrpcTransport, MessagesArriveInOrder)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    GrpcClient client({{2, local(server.port())}});
    for (std::uint64_t term = 1; term <= 20; term++)
    {
        client.send(numbered(2, term));
    }
    ASSERT_TRUE(inbox.wait_for(20));
    std::vector<Message> got = inbox.items();
    for (std::uint64_t i = 0; i < 20; i++)
    {
        EXPECT_EQ(got[i].term, i + 1);
    }
    ASSERT_TRUE(wait_sent(client, 20));
    EXPECT_EQ(client.sent(), 20u);
    EXPECT_EQ(client.failed(), 0u);
    EXPECT_EQ(server.received(), 20u);
}

TEST(GrpcTransport, EveryFieldCrossesTheNetwork)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    GrpcClient client({{2, local(server.port())}});
    Message m = numbered(2, 5);
    m.read_seq = 77;
    m.snapshot.index = 3;
    m.snapshot.data = std::string("a\0b", 3);
    raft_kv::LogEntry entry;
    entry.index = 4;
    entry.term = 5;
    entry.command = "set";
    m.entries.push_back(entry);
    client.send(m);
    ASSERT_TRUE(inbox.wait_for(1));
    Message got = inbox.items()[0];
    EXPECT_EQ(got.read_seq, 77u);
    EXPECT_EQ(got.snapshot.data, std::string("a\0b", 3));
    ASSERT_EQ(got.entries.size(), 1u);
    EXPECT_EQ(got.entries[0].command, "set");
}

TEST(GrpcTransport, ALargeSnapshotFitsInOneMessage)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    GrpcClient client({{2, local(server.port())}}, 5000);
    Message m = numbered(2, 1);
    m.type = MessageType::InstallSnapshot;
    m.snapshot.data = std::string(6 * 1024 * 1024, 'q');
    client.send(m);
    ASSERT_TRUE(inbox.wait_for(1));
    EXPECT_EQ(inbox.items()[0].snapshot.data.size(),
              6u * 1024 * 1024);
}

TEST(GrpcTransport, ASendToADeadPeerFailsWithoutBlockingForever)
{
    GrpcClient client({{2, "127.0.0.1:1"}}, 100);
    client.send(numbered(2, 1));
    auto limit =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (client.failed() == 0 &&
           std::chrono::steady_clock::now() < limit)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(client.failed(), 1u);
    EXPECT_EQ(client.sent(), 0u);
}

TEST(GrpcTransport, AMessageForAnUnknownPeerIsDropped)
{
    GrpcClient client({});
    client.send(numbered(9, 1));
    EXPECT_EQ(client.dropped(), 1u);
}

TEST(GrpcTransport, AFullQueueDropsTheNewMessages)
{
    GrpcClient client({{2, "127.0.0.1:1"}}, 2000);
    for (int i = 0; i < 3000; i++)
    {
        client.send(numbered(2, 1));
    }
    EXPECT_GT(client.dropped(), 1500u);
}

TEST(GrpcTransport, ASendAfterTheServerStoppedFails)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    GrpcClient client({{2, local(server.port())}}, 200);
    client.send(numbered(2, 1));
    ASSERT_TRUE(inbox.wait_for(1));
    server.stop();
    client.send(numbered(2, 2));
    auto limit =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (client.failed() == 0 &&
           std::chrono::steady_clock::now() < limit)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(client.failed(), 1u);
    EXPECT_EQ(inbox.items().size(), 1u);
}

TEST(GrpcTransport, TwoNodesTalkBothWays)
{
    Inbox first;
    Inbox second;
    GrpcServer one([&first](const Message &m) { first.put(m); });
    GrpcServer two([&second](const Message &m) { second.put(m); });
    ASSERT_TRUE(one.start("127.0.0.1:0"));
    ASSERT_TRUE(two.start("127.0.0.1:0"));
    GrpcClient to_two({{2, local(two.port())}});
    GrpcClient to_one({{1, local(one.port())}});
    to_two.send(numbered(2, 10));
    to_one.send(numbered(1, 20));
    ASSERT_TRUE(second.wait_for(1));
    ASSERT_TRUE(first.wait_for(1));
    EXPECT_EQ(second.items()[0].term, 10u);
    EXPECT_EQ(first.items()[0].term, 20u);
}

TEST(GrpcTransport, APeerThatComesUpLaterReceivesNewMessages)
{
    Inbox inbox;
    GrpcServer probe([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(probe.start("127.0.0.1:0"));
    int port = probe.port();
    probe.stop();

    GrpcClient client({{2, local(port)}}, 100);
    client.send(numbered(2, 1));
    auto limit =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (client.failed() == 0 &&
           std::chrono::steady_clock::now() < limit)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(client.failed(), 1u);

    GrpcServer again([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(again.start(local(port)));
    for (int i = 0; i < 100 && inbox.items().empty(); i++)
    {
        client.send(numbered(2, 2));
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    EXPECT_FALSE(inbox.items().empty());
}

TEST(GrpcTransport, ASlowPeerIsGivenUpOnAtTheDeadline)
{
    GrpcServer server(
        [](const Message &) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(800));
        });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    GrpcClient client({{2, local(server.port())}}, 100);
    client.send(numbered(2, 1));
    auto limit =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (client.failed() == 0 &&
           std::chrono::steady_clock::now() < limit)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(client.failed(), 1u);
    EXPECT_EQ(client.sent(), 0u);
}

TEST(GrpcTransport, ABadMessageTypeIsRejectedByTheServer)
{
    Inbox inbox;
    GrpcServer server([&inbox](const Message &m) { inbox.put(m); });
    ASSERT_TRUE(server.start("127.0.0.1:0"));
    auto channel = grpc::CreateChannel(
        local(server.port()), grpc::InsecureChannelCredentials());
    auto stub = raft_kv::rpc::Raft::NewStub(channel);
    raft_kv::rpc::Envelope envelope;
    envelope.set_type(static_cast<raft_kv::rpc::Envelope::Type>(42));
    raft_kv::rpc::Ack ack;
    grpc::ClientContext context;
    grpc::Status status = stub->Send(&context, envelope, &ack);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.error_code(),
              grpc::StatusCode::INVALID_ARGUMENT);
    EXPECT_EQ(server.rejected(), 1u);
    EXPECT_EQ(server.received(), 0u);
    EXPECT_TRUE(inbox.items().empty());
}

TEST(GrpcTransport, MessagesToTwoPeersGoToTheRightOne)
{
    Inbox first;
    Inbox second;
    GrpcServer one([&first](const Message &m) { first.put(m); });
    GrpcServer two([&second](const Message &m) { second.put(m); });
    ASSERT_TRUE(one.start("127.0.0.1:0"));
    ASSERT_TRUE(two.start("127.0.0.1:0"));
    GrpcClient client(
        {{2, local(one.port())}, {3, local(two.port())}});
    client.send(numbered(2, 1));
    client.send(numbered(3, 2));
    client.send(numbered(3, 3));
    ASSERT_TRUE(first.wait_for(1));
    ASSERT_TRUE(second.wait_for(2));
    EXPECT_EQ(first.items().size(), 1u);
    EXPECT_EQ(second.items().size(), 2u);
    EXPECT_EQ(first.items()[0].term, 1u);
}
