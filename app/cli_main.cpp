#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
#include <vector>

#include "raft_kv/kv_client.h"

int main(int argc, char **argv)
{
    if (argc < 4)
    {
        std::fprintf(stderr,
                     "usage: raft_kv_cli ADDRS CLIENT_ID put K V | "
                     "get K | del K\n");
        return 2;
    }
    std::vector<std::string> servers;
    std::stringstream stream(argv[1]);
    std::string item;
    while (std::getline(stream, item, ','))
    {
        servers.push_back(item);
    }
    raft_kv::KvClient client(servers, std::stoull(argv[2]));
    std::string verb = argv[3];
    raft_kv::KvResult result;
    if (verb == "put" && argc == 6)
    {
        result = client.put(argv[4], argv[5]);
    }
    else if (verb == "get" && argc == 5)
    {
        result = client.get(argv[4]);
    }
    else if (verb == "del" && argc == 5)
    {
        result = client.remove(argv[4]);
    }
    else
    {
        std::fprintf(stderr, "bad command\n");
        return 2;
    }
    if (result.code == raft_kv::KvCode::Ok)
    {
        std::printf("%s\n", result.value.c_str());
        return 0;
    }
    if (result.code == raft_kv::KvCode::NotFound)
    {
        std::printf("not found\n");
        return 3;
    }
    std::fprintf(stderr, "failed\n");
    return 1;
}
