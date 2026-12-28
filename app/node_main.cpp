#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <sstream>
#include <string>
#include <thread>

#include "raft_kv/node.h"

namespace
{

volatile std::sig_atomic_t stop_flag = 0;

void on_signal(int)
{
    stop_flag = 1;
}

bool parse_list(const std::string &text,
                std::map<std::uint64_t, std::string> &result)
{
    std::stringstream stream(text);
    std::string item;
    while (std::getline(stream, item, ','))
    {
        std::size_t eq = item.find('=');
        if (eq == std::string::npos || eq == 0)
        {
            return false;
        }
        result[std::stoull(item.substr(0, eq))] = item.substr(eq + 1);
    }
    return result.empty() == false;
}

} // namespace

int main(int argc, char **argv)
{
    raft_kv::NodeOptions options;
    for (int i = 1; i + 1 < argc; i += 2)
    {
        std::string name = argv[i];
        std::string value = argv[i + 1];
        bool ok = true;
        if (name == "--id")
        {
            options.id = std::stoull(value);
        }
        else if (name == "--peers")
        {
            ok = parse_list(value, options.raft_addresses);
        }
        else if (name == "--clients")
        {
            ok = parse_list(value, options.client_addresses);
        }
        else if (name == "--data")
        {
            options.data_dir = value;
        }
        else if (name == "--snapshot-every")
        {
            options.snapshot_every = std::stoull(value);
        }
        else
        {
            ok = false;
        }
        if (ok == false)
        {
            std::fprintf(stderr, "bad argument: %s\n", name.c_str());
            return 2;
        }
    }
    if (options.id == 0 || options.data_dir.empty())
    {
        std::fprintf(stderr,
                     "need --id, --peers, --clients, --data\n");
        return 2;
    }

    raft_kv::Node node(options);
    std::string error;
    if (node.start(error) == false)
    {
        std::fprintf(stderr, "start failed: %s\n", error.c_str());
        return 1;
    }
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    std::printf("node %llu ready\n",
                static_cast<unsigned long long>(options.id));
    std::fflush(stdout);
    while (stop_flag == 0)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    node.stop();
    return 0;
}
