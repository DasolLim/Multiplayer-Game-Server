#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <unistd.h>

#include <chrono>
#include <cmath>
#include <cstring>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

int connect_tcp(const std::string &host, int port)
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
    {
        perror("socket");
        return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0)
    {
        perror("inet_pton");
        close(fd);
        return -1;
    }
    if (connect(fd, (sockaddr *)&addr, sizeof(addr)) < 0)
    {
        perror("connect");
        close(fd);
        return -1;
    }
    int flag = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, (char *)&flag, sizeof(int));
    return fd;
}

void run_bot(const std::string &host, int port, const std::string &playerId)
{
    int fd = connect_tcp(host, port);
    if (fd < 0)
        return;
    std::string join = "JOIN " + playerId + "\n";
    send(fd, join.data(), join.size(), 0);

    std::mt19937 rng(std::random_device{}());
    std::uniform_real_distribution<float> d(-1.0f, 1.0f);

    char buf[2048];
    std::string pending;
    auto next = std::chrono::steady_clock::now();
    while (true)
    {
        // send random input at ~10 Hz
        if (std::chrono::steady_clock::now() >= next)
        {
            float dx = d(rng), dy = d(rng);
            std::ostringstream oss;
            oss << "INPUT " << playerId << " " << dx << " " << dy << "\n";
            send(fd, oss.str().c_str(), oss.str().size(), 0);
            next += std::chrono::milliseconds(100);
        }
        // read snapshots (non-blocking-ish)
        ssize_t n = recv(fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n > 0)
        {
            pending.append(buf, buf + n);
            size_t pos;
            while ((pos = pending.find('\n')) != std::string::npos)
            {
                std::string line = pending.substr(0, pos);
                pending.erase(0, pos + 1);
                if (line.rfind("SNAPSHOT", 0) == 0)
                {
                    std::cout << "[" << playerId << "] " << line << std::endl;
                }
            }
        }
        else
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
}

int main(int argc, char **argv)
{
    if (argc < 5)
    {
        std::cerr << "Usage: bot <host> <port> <playerIdPrefix> <numBots>\n";
        return 1;
    }
    std::string host = argv[1];
    int port = std::stoi(argv[2]);
    std::string prefix = argv[3];
    int n = std::stoi(argv[4]);
    std::vector<std::thread> threads;
    for (int i = 0; i < n; ++i)
    {
        std::ostringstream pid;
        pid << prefix << i;
        threads.emplace_back(run_bot, host, port, pid.str());
    }
    for (auto &t : threads)
        t.join();
    return 0;
}
