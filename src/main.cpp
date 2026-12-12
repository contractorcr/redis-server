#include "../include/Redisserver.h"
#include <iostream>
#include <string>
#include <cstdlib>
#include <string>

#include "../include/RedisDataBase.h"
using namespace std;

int main(int argc, char* argv[]) {



    int port =  6379; // default port

    if (argc >= 2) {
        port = stoi(argv[1]);
    }

    RedisServer server(port);

     server.run();
    //connect database with server
    auto& db = RedisDataBase::getInstance();
    //test get and set and del
    db.set("test_key", "test_value");
    auto value = db.get("test_key");
    if (value) {
        std::cout << "Retrieved value: " << *value << std::endl;
    }
    db.del("test_key");

    return 0;
}
