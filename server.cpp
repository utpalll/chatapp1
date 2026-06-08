// =============================================================================
//  Chat Server
// =============================================================================
//
//  A multi-client TCP chat server written in C++ using POSIX sockets.
//
//  Architecture
//  ------------
//   * One acceptor loop (main thread) waits for incoming connections.
//   * Each accepted client is handled on its own detached worker thread.
//   * A shared, mutex-protected registry of connected clients lets the
//     server broadcast every message to all *other* connected clients.
//
//  Protocol
//  --------
//   Newline-terminated UTF-8 text. The first line a client sends is treated
//   as its display name; every subsequent line is broadcast as a chat
//   message prefixed with that name.
//
//  Build
//  -----
//   g++ -std=c++17 -pthread server.cpp -o server
//
//  Run
//  ---
//   ./server [port]
//
// =============================================================================

#include "common.h"

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <thread>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {

// -----------------------------------------------------------------------------
//  Connected-client registry
// -----------------------------------------------------------------------------
//
// Maps a client socket file descriptor to that client's display name.
// Guarded by `g_clients_mutex` because worker threads read and write it
// concurrently.
std::map<int, std::string> g_clients;
std::mutex                 g_clients_mutex;

// Flips to false when the server is shutting down (e.g. on SIGINT).
std::atomic<bool> g_running{true};

// Writes the entire contents of `data` to `fd`, retrying on partial writes.
// Returns true on success, false if the socket failed.
bool send_all(int fd, const std::string& data) {
    size_t total_sent = 0;
    while (total_sent < data.size()) {
        ssize_t sent = ::send(fd, data.data() + total_sent,
                              data.size() - total_sent, MSG_NOSIGNAL);
        if (sent <= 0) {
            return false;
        }
        total_sent += static_cast<size_t>(sent);
    }
    return true;
}

// Sends `message` to every connected client except `exclude_fd`.
// Pass exclude_fd = -1 to broadcast to absolutely everyone.
void broadcast(const std::string& message, int exclude_fd) {
    std::lock_guard<std::mutex> lock(g_clients_mutex);
    for (const auto& [fd, name] : g_clients) {
        if (fd != exclude_fd) {
            send_all(fd, message);
        }
    }
}

// Adds a client to the registry.
void register_client(int fd, const std::string& name) {
    std::lock_guard<std::mutex> lock(g_clients_mutex);
    g_clients[fd] = name;
}

// Removes a client from the registry and returns its last known name.
std::string unregister_client(int fd) {
    std::lock_guard<std::mutex> lock(g_clients_mutex);
    auto it = g_clients.find(fd);
    if (it == g_clients.end()) {
        return {};
    }
    std::string name = it->second;
    g_clients.erase(it);
    return name;
}

// Returns the current number of connected clients.
size_t client_count() {
    std::lock_guard<std::mutex> lock(g_clients_mutex);
    return g_clients.size();
}

// -----------------------------------------------------------------------------
//  Per-client worker thread
// -----------------------------------------------------------------------------
//
// Reads newline-delimited lines from a single client, treating the first line
// as the display name and broadcasting the rest. Cleans up on disconnect.
void handle_client(int client_fd, std::string peer_address) {
    char   buffer[chat::RECV_BUFFER_SIZE];
    std::string inbox;          // Accumulates bytes until a full line arrives.
    std::string display_name;   // Empty until the client sends its name.

    while (g_running.load()) {
        ssize_t received = ::recv(client_fd, buffer, sizeof(buffer), 0);
        if (received <= 0) {
            // 0  => client closed the connection cleanly.
            // <0 => socket error.
            break;
        }

        inbox.append(buffer, static_cast<size_t>(received));

        // Pull every complete line out of the inbox buffer.
        size_t newline_pos;
        while ((newline_pos = inbox.find(chat::MESSAGE_DELIMITER)) != std::string::npos) {
            std::string line = inbox.substr(0, newline_pos);
            inbox.erase(0, newline_pos + 1);

            // Strip a trailing carriage return (handles CRLF clients).
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }

            if (display_name.empty()) {
                // First line = the client's chosen name.
                display_name = line.empty() ? peer_address : line;
                register_client(client_fd, display_name);

                std::cout << "[server] " << display_name << " joined from "
                          << peer_address << " (" << client_count()
                          << " online)\n";

                broadcast("*** " + display_name + " has joined the chat ***\n",
                          client_fd);
                send_all(client_fd,
                         "*** Welcome, " + display_name +
                         "! You are now connected. ***\n");
            } else {
                if (line.empty()) {
                    continue;
                }
                std::string formatted = display_name + ": " + line + "\n";
                std::cout << formatted;          // Echo to server console.
                broadcast(formatted, client_fd); // Relay to everyone else.
            }
        }
    }

    // ---- Cleanup on disconnect ----
    std::string name = unregister_client(client_fd);
    ::close(client_fd);

    if (!name.empty()) {
        std::cout << "[server] " << name << " disconnected ("
                  << client_count() << " online)\n";
        broadcast("*** " + name + " has left the chat ***\n", -1);
    }
}

} // namespace

int main(int argc, char* argv[]) {
    // Port selection priority:
    //   1. Command-line argument (e.g. ./server 6000)
    //   2. The PORT environment variable (injected by Railway and most PaaS)
    //   3. The compiled-in default (chat::DEFAULT_PORT)
    uint16_t port = chat::DEFAULT_PORT;
    if (const char* env_port = std::getenv("PORT")) {
        if (*env_port) {
            port = static_cast<uint16_t>(std::stoi(env_port));
        }
    }
    if (argc >= 2) {
        port = static_cast<uint16_t>(std::stoi(argv[1]));
    }

    // ---- Create the listening socket ----
    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        std::perror("socket");
        return 1;
    }

    // Allow quick restart of the server without "address already in use".
    int opt = 1;
    ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in server_addr{};
    server_addr.sin_family      = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;   // Listen on all interfaces.
    server_addr.sin_port        = htons(port);

    if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&server_addr),
               sizeof(server_addr)) < 0) {
        std::perror("bind");
        ::close(listen_fd);
        return 1;
    }

    if (::listen(listen_fd, chat::LISTEN_BACKLOG) < 0) {
        std::perror("listen");
        ::close(listen_fd);
        return 1;
    }

    std::cout << "[server] Chat server listening on port " << port << "\n";
    std::cout << "[server] Press Ctrl+C to stop.\n";

    // ---- Acceptor loop ----
    while (g_running.load()) {
        sockaddr_in client_addr{};
        socklen_t   client_len = sizeof(client_addr);

        int client_fd = ::accept(listen_fd,
                                 reinterpret_cast<sockaddr*>(&client_addr),
                                 &client_len);
        if (client_fd < 0) {
            if (g_running.load()) {
                std::perror("accept");
            }
            continue;
        }

        // Build a "ip:port" string for logging.
        char ip_str[INET_ADDRSTRLEN];
        ::inet_ntop(AF_INET, &client_addr.sin_addr, ip_str, sizeof(ip_str));
        std::string peer = std::string(ip_str) + ":" +
                           std::to_string(ntohs(client_addr.sin_port));

        // Hand the client off to a detached worker thread.
        std::thread(handle_client, client_fd, peer).detach();
    }

    ::close(listen_fd);
    return 0;
}
