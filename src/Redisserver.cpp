
#include "Redisserver.h"
#include "RedisCommandHandler.h"
#include <iostream>
#include <cstring>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <thread>
using namespace std;

// Constructor
RedisServer::RedisServer(int port)
    : port(port), server_socket(-1), running(false) {
}

// Start the server
void RedisServer::run() {

    // Create TCP socket
    server_socket = socket(AF_INET, SOCK_STREAM, 0);

    if (server_socket == -1) {
        cerr << "Socket creation failed\n";
        return;
    }

    // Allow address reuse
    int opt = 1;
    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR,
               &opt, sizeof(opt));

    // Configure server address
    sockaddr_in server_addr{};

    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    // Bind socket
  if (::bind(server_socket, (struct sockaddr*)&server_addr,
           sizeof(server_addr)) < 0)  {
        cerr << "Bind failed\n";
        close(server_socket);
        server_socket = -1;
        return;
    }

     if (listen(server_socket, 10) < 0) {
        cerr << "Listen failed\n";
        close(server_socket);
        server_socket = -1;
        return;
    }
   

    running = true;

    cout << "Redis server listening on port " << port << "\n";

    // Accept client connections
     while(running){
        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_socket = accept(server_socket, (struct sockaddr*)&client_addr, &client_len);

        if (client_socket < 0) {
            if (running) {
                cerr << "Accept failed\n";
            }
            continue;
        }

        // Handle client in a separate thread
        thread([this, client_socket]() {
            char buffer[1024];
            while (true) {
                memset(buffer, 0, sizeof(buffer));
                ssize_t bytes_received = recv(client_socket, buffer, sizeof(buffer) - 1, 0);
                if (bytes_received <= 0) {
                    break; // Client disconnected or error
                }

                string command(buffer);
                RedisCommandHandler handler;
                string response = handler.handleCommand(command);

                send(client_socket, response.c_str(), response.size(), 0);
            }
            close(client_socket);
        }).detach();
     }
}


// Shutdown server
void RedisServer::shutdown() {

    running = false;

    if (server_socket != -1) {
        ::shutdown(server_socket, SHUT_RDWR);
        close(server_socket);
        server_socket = -1;
    }


    cout << "Redis server stopped\n";
}
