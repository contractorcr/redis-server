#include "../include/Redisserver.h"
#include <iostream>
#include <string>
#include <cstdlib>
#include <string>
#include <thread>
#include <chrono>
#include "../include/RedisDataBase.h"
using namespace std;

int main(int argc, char *argv[])
{

    int port = 6379; // default port

    if (argc >= 2)
    {
        port = stoi(argv[1]);
    }

    RedisServer server(port);
    auto &db = RedisDataBase::getInstance();
    if (db.load("dump.rdb"))
        cout << "Loaded dump.rdb\n";

    thread([&db]() { // autosave every 30s
        while (true)
        {
            this_thread::sleep_for(chrono::seconds(30));
            db.dump("dump.rdb");
        }
    })
        .detach();

    server.run();
    // connect database with server
   
    // test get and set and del
    db.set("test_key", "test_value");
    auto value = db.get("test_key");
    if (value)
    {
        std::cout << "Retrieved value: " << *value << std::endl;
    }
    db.del("test_key");

    return 0;
}
