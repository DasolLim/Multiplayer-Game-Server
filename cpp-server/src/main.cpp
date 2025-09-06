#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using Clock = std::chrono::steady_clock;

struct Player
{
    std::string id;
    float x{0.f}, y{0.f};
    float dx{0.f}, dy{0.f};
    int sock{-1};
};

struct Msg
{
    enum Type
    {
        JOIN,
        INPUT,
        LEAVE,
        UNKNOWN
    } type;
    std::string playerId;
    float dx{0}, dy{0};
};

static std::atomic<bool> g_running{true};
void handle_sigint(int) { g_running = false; }

// Parse simple line protocol
Msg parse_line(const std::string &line)
{
    std::istringstream iss(line);
    std::string cmd;
    iss >> cmd;
    if (cmd == "JOIN")
    {
        Msg m;
        m.type = Msg::JOIN;
        iss >> m.playerId;
        return m;
    }
    else if (cmd == "INPUT")
    {
        Msg m;
        m.type = Msg::INPUT;
        iss >> m.playerId >> m.dx >> m.dy;
        return m;
    }
    else if (cmd == "LEAVE")
    {
        Msg m;
        m.type = Msg::LEAVE;
        iss >> m.playerId;
        return m;
    }
    return {Msg::UNKNOWN, "", 0, 0};
}

int create_listen_socket(int port)
{
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
    {
        perror("socket");
        std::exit(1);
    }
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);
    if (bind(fd, (sockaddr *)&addr, sizeof(addr)) < 0)
    {
        perror("bind");
        std::exit(1);
    }
    if (listen(fd, 128) < 0)
    {
        perror("listen");
        std::exit(1);
    }
    return fd;
}

struct ServerState
{
    std::string regionId{"rA"};
    std::mutex mtx;
    std::unordered_map<std::string, Player> players; // by id
    std::unordered_map<int, std::string> sockToPlayer;
    std::set<int> sockets; // connected client sockets
    uint64_t tick{0};
};

void client_thread(int client_fd, ServerState *state)
{
    char buf[1024];
    std::string pending;
    while (g_running.load())
    {
        ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
        if (n <= 0)
            break;
        pending.append(buf, buf + n);
        size_t pos;
        while ((pos = pending.find('\n')) != std::string::npos)
        {
            std::string line = pending.substr(0, pos);
            pending.erase(0, pos + 1);
            auto msg = parse_line(line);
            std::lock_guard<std::mutex> lk(state->mtx);
            if (msg.type == Msg::JOIN)
            {
                Player p;
                p.id = msg.playerId;
                p.x = 50.f;
                p.y = 50.f;
                p.dx = 0;
                p.dy = 0;
                p.sock = client_fd;
                state->players[p.id] = p;
                state->sockToPlayer[client_fd] = p.id;
            }
            else if (msg.type == Msg::INPUT)
            {
                auto it = state->players.find(msg.playerId);
                if (it != state->players.end())
                {
                    it->second.dx = msg.dx;
                    it->second.dy = msg.dy;
                }
            }
            else if (msg.type == Msg::LEAVE)
            {
                state->players.erase(msg.playerId);
            }
        }
    }
    // cleanup
    {
        std::lock_guard<std::mutex> lk(state->mtx);
        auto it = state->sockToPlayer.find(client_fd);
        if (it != state->sockToPlayer.end())
        {
            state->players.erase(it->second);
            state->sockToPlayer.erase(it);
        }
        state->sockets.erase(client_fd);
    }
    close(client_fd);
}

void accept_loop(int listen_fd, ServerState *state)
{
    while (g_running.load())
    {
        sockaddr_in caddr{};
        socklen_t clen = sizeof(caddr);
        int cfd = ::accept(listen_fd, (sockaddr *)&caddr, &clen);
        if (cfd < 0)
        {
            if (errno == EINTR)
                continue;
            perror("accept");
            break;
        }
        int flag = 1;
        setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, (char *)&flag, sizeof(int));
        {
            std::lock_guard<std::mutex> lk(state->mtx);
            state->sockets.insert(cfd);
        }
        std::thread(client_thread, cfd, state).detach();
    }
}

void simulation_loop(ServerState *state, int hz)
{
    using namespace std::chrono;
    auto frame = milliseconds(1000 / hz);
    auto next = Clock::now() + frame;
    while (g_running.load())
    {
        {
            std::lock_guard<std::mutex> lk(state->mtx);
            // update positions
            for (auto &kv : state->players)
            {
                auto &p = kv.second;
                p.x += p.dx;
                p.y += p.dy;
                if (p.x < 0)
                    p.x = 0;
                if (p.x > 100)
                    p.x = 100;
                if (p.y < 0)
                    p.y = 0;
                if (p.y > 100)
                    p.y = 100;
            }
            // broadcast snapshot
            std::ostringstream oss;
            oss << "SNAPSHOT " << state->tick << " " << state->players.size() << "\n";
            for (auto &kv : state->players)
            {
                const auto &p = kv.second;
                oss << "P " << p.id << " " << p.x << " " << p.y << "\n";
            }
            oss << "END\n";
            const auto &data = oss.str();
            std::vector<int> toClose;
            for (int fd : state->sockets)
            {
                ssize_t n = ::send(fd, data.data(), data.size(), MSG_NOSIGNAL);
                if (n <= 0)
                {
                    toClose.push_back(fd);
                }
            }
            for (int fd : toClose)
            {
                ::close(fd);
                state->sockets.erase(fd);
                auto it = state->sockToPlayer.find(fd);
                if (it != state->sockToPlayer.end())
                {
                    state->players.erase(it->second);
                    state->sockToPlayer.erase(it);
                }
            }
            state->tick++;
        }
        std::this_thread::sleep_until(next);
        next += frame;
    }
}

int main(int argc, char **argv)
{
    std::signal(SIGINT, handle_sigint);
    if (argc < 3)
    {
        std::cerr << "Usage: server <port> <regionId>\n";
        return 1;
    }
    int port = std::stoi(argv[1]);
    std::string regionId = argv[2];
    std::cout << "Starting server on port " << port << " region " << regionId << std::endl;
    int listen_fd = create_listen_socket(port);

    ServerState state;
    state.regionId = regionId;

    std::thread acc(accept_loop, listen_fd, &state);
    std::thread sim(simulation_loop, &state, 30);

    acc.join();
    sim.join();
    close(listen_fd);
    return 0;
}
