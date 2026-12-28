#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <thread>

#include "raft_kv/kv_client.h"
#include "raft_kv/node.h"

using namespace raft_kv;

namespace
{

int free_port()
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address));
    socklen_t size = sizeof(address);
    getsockname(fd, reinterpret_cast<sockaddr *>(&address), &size);
    int port = ntohs(address.sin_port);
    close(fd);
    return port;
}

struct Cluster
{
    explicit Cluster(int size, std::uint64_t snapshot_every = 1000)
    {
        dir = std::filesystem::temp_directory_path() /
              ("raft_kv_node_" + std::to_string(getpid()) + "_" +
               std::to_string(counter++));
        std::filesystem::remove_all(dir);
        for (int id = 1; id <= size; id++)
        {
            options.raft_addresses[id] =
                "127.0.0.1:" + std::to_string(free_port());
            options.client_addresses[id] =
                "127.0.0.1:" + std::to_string(free_port());
        }
        options.snapshot_every = snapshot_every;
        options.tick_ms = 10;
        nodes.resize(size + 1);
        for (int id = 1; id <= size; id++)
        {
            start(id);
        }
    }

    ~Cluster()
    {
        nodes.clear();
        std::filesystem::remove_all(dir);
    }

    void start(int id)
    {
        NodeOptions mine = options;
        mine.id = id;
        mine.data_dir = (dir / std::to_string(id)).string();
        nodes[id] = std::make_unique<Node>(mine);
        std::string error;
        ASSERT_TRUE(nodes[id]->start(error)) << error;
    }

    void stop(int id)
    {
        nodes[id].reset();
    }

    std::vector<std::string> addresses() const
    {
        std::vector<std::string> list;
        for (const auto &entry : options.client_addresses)
        {
            list.push_back(entry.second);
        }
        return list;
    }

    int leader()
    {
        auto limit = std::chrono::steady_clock::now() +
                     std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < limit)
        {
            for (std::size_t id = 1; id < nodes.size(); id++)
            {
                if (nodes[id] != nullptr &&
                    nodes[id]->role() == Role::Leader)
                {
                    return static_cast<int>(id);
                }
            }
            std::this_thread::sleep_for(
                std::chrono::milliseconds(20));
        }
        return 0;
    }

    static int counter;
    std::filesystem::path dir;
    NodeOptions options;
    std::vector<std::unique_ptr<Node>> nodes;
};

int Cluster::counter = 0;

Command make_command(CommandType type, const std::string &key,
                     const std::string &value = "")
{
    Command command;
    command.type = type;
    command.client_id = 7;
    command.sequence = 1;
    command.key = key;
    command.value = value;
    return command;
}

} // namespace

TEST(Node, ASingleNodeServesWritesAndReads)
{
    Cluster cluster(1);
    ASSERT_EQ(cluster.leader(), 1);
    KvClient client(cluster.addresses(), 1);
    EXPECT_EQ(client.put("a", "1").code, KvCode::Ok);
    KvResult got = client.get("a");
    EXPECT_EQ(got.code, KvCode::Ok);
    EXPECT_EQ(got.value, "1");
    EXPECT_EQ(client.get("missing").code, KvCode::NotFound);
    EXPECT_EQ(client.remove("a").code, KvCode::Ok);
    EXPECT_EQ(client.get("a").code, KvCode::NotFound);
}

TEST(Node, ADataDirectoryKeepsDataAcrossARestart)
{
    Cluster cluster(1);
    ASSERT_EQ(cluster.leader(), 1);
    {
        KvClient client(cluster.addresses(), 1);
        ASSERT_EQ(client.put("k", "v").code, KvCode::Ok);
    }
    cluster.stop(1);
    cluster.start(1);
    ASSERT_EQ(cluster.leader(), 1);
    KvClient client(cluster.addresses(), 2);
    KvResult got = client.get("k");
    EXPECT_EQ(got.code, KvCode::Ok);
    EXPECT_EQ(got.value, "v");
}

TEST(Node, RestartAfterSnapshotsKeepsEveryKey)
{
    Cluster cluster(1, 10);
    ASSERT_EQ(cluster.leader(), 1);
    {
        KvClient client(cluster.addresses(), 1);
        for (int i = 0; i < 55; i++)
        {
            ASSERT_EQ(client
                          .put("k" + std::to_string(i),
                               std::to_string(i * 3))
                          .code,
                      KvCode::Ok);
        }
    }
    EXPECT_GE(cluster.nodes[1]->snapshots_taken(), 4u);
    EXPECT_LE(cluster.nodes[1]->snapshots_taken(), 6u);
    cluster.stop(1);
    cluster.start(1);
    ASSERT_EQ(cluster.leader(), 1);
    KvClient client(cluster.addresses(), 2);
    for (int i = 0; i < 55; i++)
    {
        KvResult got = client.get("k" + std::to_string(i));
        ASSERT_EQ(got.code, KvCode::Ok) << i;
        EXPECT_EQ(got.value, std::to_string(i * 3));
    }
}

TEST(Node, ABadRequestIsRefused)
{
    Cluster cluster(1);
    ASSERT_EQ(cluster.leader(), 1);
    EXPECT_EQ(cluster.nodes[1]
                  ->execute(make_command(CommandType::Put, ""))
                  .code,
              KvCode::BadRequest);
    std::string big(max_key_size + 1, 'x');
    EXPECT_EQ(cluster.nodes[1]
                  ->execute(make_command(CommandType::Get, big))
                  .code,
              KvCode::BadRequest);
}

TEST(Node, AFollowerRefusesAndNamesTheLeader)
{
    Cluster cluster(3);
    int leader = cluster.leader();
    ASSERT_NE(leader, 0);
    KvClient client(cluster.addresses(), 1);
    ASSERT_EQ(client.put("x", "y").code, KvCode::Ok);
    int follower = leader == 1 ? 2 : 1;
    KvResult refused = cluster.nodes[follower]->execute(
        make_command(CommandType::Put, "z", "1"));
    EXPECT_EQ(refused.code, KvCode::NotLeader);
    EXPECT_EQ(refused.leader_id, static_cast<std::uint64_t>(leader));
}

TEST(Node, AThreeNodeClusterSurvivesLosingItsLeader)
{
    Cluster cluster(3);
    int leader = cluster.leader();
    ASSERT_NE(leader, 0);
    KvClient client(cluster.addresses(), 1);
    for (int i = 0; i < 20; i++)
    {
        ASSERT_EQ(client.put("a" + std::to_string(i), "1").code,
                  KvCode::Ok);
    }
    cluster.stop(leader);
    for (int i = 0; i < 20; i++)
    {
        ASSERT_EQ(client.put("b" + std::to_string(i), "2").code,
                  KvCode::Ok);
    }
    for (int i = 0; i < 20; i++)
    {
        KvResult first = client.get("a" + std::to_string(i));
        ASSERT_EQ(first.code, KvCode::Ok) << i;
        EXPECT_EQ(first.value, "1");
        KvResult second = client.get("b" + std::to_string(i));
        ASSERT_EQ(second.code, KvCode::Ok) << i;
        EXPECT_EQ(second.value, "2");
    }
}

TEST(Node, ARestartedNodeCatchesUpAndTheDataSurvivesTheNextLeaderLoss)
{
    Cluster cluster(3, 15);
    int first = cluster.leader();
    ASSERT_NE(first, 0);
    KvClient client(cluster.addresses(), 1);
    for (int i = 0; i < 30; i++)
    {
        ASSERT_EQ(client.put("a" + std::to_string(i), "1").code,
                  KvCode::Ok);
    }
    cluster.stop(first);
    for (int i = 0; i < 40; i++)
    {
        ASSERT_EQ(client.put("b" + std::to_string(i), "2").code,
                  KvCode::Ok);
    }
    cluster.start(first);
    ASSERT_EQ(client.put("c", "3").code, KvCode::Ok);
    std::uint64_t target = 0;
    int other = 0;
    for (int id = 1; id <= 3; id++)
    {
        if (id != first && cluster.nodes[id]->role() == Role::Leader)
        {
            other = id;
            target = cluster.nodes[id]->applied_index();
        }
    }
    ASSERT_NE(other, 0);
    auto limit =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (cluster.nodes[first]->applied_index() < target &&
           std::chrono::steady_clock::now() < limit)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_GE(cluster.nodes[first]->applied_index(), target);
    cluster.stop(other);
    for (int i = 0; i < 30; i++)
    {
        KvResult got = client.get("a" + std::to_string(i));
        ASSERT_EQ(got.code, KvCode::Ok) << i;
        EXPECT_EQ(got.value, "1");
    }
    EXPECT_EQ(client.get("b39").value, "2");
    EXPECT_EQ(client.get("c").value, "3");
}

TEST(Node, ARepeatedWriteWithTheSameSequenceRunsOnce)
{
    Cluster cluster(1);
    ASSERT_EQ(cluster.leader(), 1);
    Command add = make_command(CommandType::Put, "n", "first");
    ASSERT_EQ(cluster.nodes[1]->execute(add).code, KvCode::Ok);
    Command again = add;
    again.value = "second";
    ASSERT_EQ(cluster.nodes[1]->execute(again).code, KvCode::Ok);
    Command read = make_command(CommandType::Get, "n");
    EXPECT_EQ(cluster.nodes[1]->execute(read).value, "first");
}

TEST(Node, TwoClientObjectsWithTheSameIdDoNotCollide)
{
    Cluster cluster(1);
    ASSERT_EQ(cluster.leader(), 1);
    {
        KvClient first(cluster.addresses(), 5);
        ASSERT_EQ(first.put("p", "1").code, KvCode::Ok);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    {
        KvClient second(cluster.addresses(), 5);
        ASSERT_EQ(second.put("q", "2").code, KvCode::Ok);
    }
    KvClient reader(cluster.addresses(), 6);
    EXPECT_EQ(reader.get("p").value, "1");
    EXPECT_EQ(reader.get("q").value, "2");
}
