#ifndef REDIS_COMMAND_HANDLER_H
#define REDIS_COMMAND_HANDLER_H

#pragma once
#include <optional>
#include <string>
#include <unordered_map>
#include <mutex>
#include <string>
#include <vector>
using namespace std;
 
class RedisCommandHandler {
public: 
     //command handler for redis commands
     string handleCommand(const string& command);
       
private:
       
};





#endif