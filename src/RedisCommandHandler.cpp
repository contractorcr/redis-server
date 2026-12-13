#include "RedisCommandHandler.h"
#include "Redisserver.h"
#include "RedisDataBase.h"
#include <iostream>
#include <cstring>
#include <optional>
#include <mutex>
#include <algorithm>
#include <vector>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sstream>

using namespace std;

// function to handle redis commands
vector<std::string> parseresp(const string &command)
{
    // parse resp command and return the response in string format
    vector<std::string> tokens;
    if (command.empty())
        return tokens;

    // If it doesnt strart with '*', fallback to splitting by whitespace.
    if (command[0] != '*')
    {
        istringstream iss(command);
        string token;
        while (iss >> token)
            tokens.push_back(token);
        return tokens;
    }
    size_t pos = 0;
    // Expect '*' followed by number of elements
    if (command[pos] != '*')
        return tokens;
    pos++; // skip '*'

    // crlf = Carriage Return (\r), Line Feed (\n)
    size_t crlf = command.find("\r\n", pos);
    if (crlf == std::string::npos)
        return tokens;

    int numElements = std::stoi(command.substr(pos, crlf - pos));
    pos = crlf + 2;

    for (int i = 0; i < numElements; i++)
    {
        if (pos >= command.size() || command[pos] != '$')
            break; // format error
        pos++;     // skip '$'

        crlf = command.find("\r\n", pos);
        if (crlf == std::string::npos)
            break;
        int len = std::stoi(command.substr(pos, crlf - pos));
        pos = crlf + 2;

        if (pos + len > command.size())
            break;
        std::string token = command.substr(pos, len);
        tokens.push_back(token);
        pos += len + 2; // skip token and CRLF
    }
    return tokens;
}
// SET
string handleSetCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
    {
        return "-ERR wrong number of arguments for 'set' command\r\n";
    }
    db.set(tokens[1], tokens[2]);
    return "+OK\r\n";
}

// GET
string handleGetCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
    {
        return "-ERR wrong number of arguments for 'get' command\r\n";
    }
    std::optional<string> value = db.get(tokens[1]);
    if (!value.has_value())
    {
        return "$-1\r\n";
    }
    return "$" + to_string(value->size()) + "\r\n" + *value + "\r\n";
}

// DEL
string handleDelCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
    {
        return "-ERR wrong number of arguments for 'del' command\r\n";
    }
    return db.del(tokens[1]) ? ":1\r\n" : ":0\r\n";
}
// Lrange command handler
string handleLRangeCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 4)
        return "-ERR wrong number of arguments for 'lrange' command\r\n";
    long long start, stop;
    try
    {
        start = stoll(tokens[2]);
        stop = stoll(tokens[3]);
    }
    catch (...)
    {
        return "-ERR value is not an integer or out of range\r\n";
    }
    auto items = db.lrange(tokens[1], start, stop);
    string reply = "*" + to_string(items.size()) + "\r\n";
    for (const auto &item : items)
        reply += "$" + to_string(item.size()) + "\r\n" + item + "\r\n";
    return reply;
}
// LPUSH key value
string handleLPushCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
    {
        return "-ERR wrong number of arguments for 'lpush' command\r\n";
    }
    size_t len = db.lpush(tokens[1], tokens[2]);
    return ":" + to_string(len) + "\r\n";
}

// RPUSH key value
string handleRPushCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
    {
        return "-ERR wrong number of arguments for 'rpush' command\r\n";
    }
    size_t len = db.rpush(tokens[1], tokens[2]);
    return ":" + to_string(len) + "\r\n";
}

// LLEN key
string handleLLenCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
    {
        return "-ERR wrong number of arguments for 'llen' command\r\n";
    }
    return ":" + to_string(db.llen(tokens[1])) + "\r\n";
}

// LPOP key
string handleLPopCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
    {
        return "-ERR wrong number of arguments for 'lpop' command\r\n";
    }
    optional<string> value = db.lpop(tokens[1]);
    if (!value.has_value())
        return "$-1\r\n";
    return "$" + to_string(value->size()) + "\r\n" + *value + "\r\n";
}

// RPOP key
string handleRPopCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
    {
        return "-ERR wrong number of arguments for 'rpop' command\r\n";
    }
    optional<string> value = db.rpop(tokens[1]);
    if (!value.has_value())
        return "$-1\r\n";
    return "$" + to_string(value->size()) + "\r\n" + *value + "\r\n";
}

// LRANGE key start stop

// LINDEX key index
string handleLIndexCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
    {
        return "-ERR wrong number of arguments for 'lindex' command\r\n";
    }
    long long index;
    try
    {
        index = stoll(tokens[2]);
    }
    catch (...)
    {
        return "-ERR value is not an integer or out of range\r\n";
    }
    optional<string> value = db.lindex(tokens[1], index);
    if (!value.has_value())
        return "$-1\r\n";
    return "$" + to_string(value->size()) + "\r\n" + *value + "\r\n";
}

// LSET key index value
string handleLSetCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 4)
    {
        return "-ERR wrong number of arguments for 'lset' command\r\n";
    }
    long long index;
    try
    {
        index = stoll(tokens[2]);
    }
    catch (...)
    {
        return "-ERR value is not an integer or out of range\r\n";
    }
    if (!db.lset(tokens[1], index, tokens[3]))
    {
        return "-ERR no such key or index out of range\r\n";
    }
    return "+OK\r\n";
}

// LREM key count value
string handleLRemCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 4)
    {
        return "-ERR wrong number of arguments for 'lrem' command\r\n";
    }
    int count;
    try
    {
        count = stoi(tokens[2]);
    }
    catch (...)
    {
        return "-ERR value is not an integer or out of range\r\n";
    }
    int removed = db.lrem(tokens[1], count, tokens[3]);
    return ":" + to_string(removed) + "\r\n";
}
// HSET key field value
string handleHSetCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 4)
        return "-ERR wrong number of arguments for 'hset' command\r\n";
    return db.hset(tokens[1], tokens[2], tokens[3]) ? ":1\r\n" : ":0\r\n";
}

// HGET key field
string handleHGetCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
        return "-ERR wrong number of arguments for 'hget' command\r\n";
    auto v = db.hget(tokens[1], tokens[2]);
    if (!v)
        return "$-1\r\n";
    return "$" + to_string(v->size()) + "\r\n" + *v + "\r\n";
}

// HEXISTS key field
string handleHExistsCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
        return "-ERR wrong number of arguments for 'hexists' command\r\n";
    return db.hexists(tokens[1], tokens[2]) ? ":1\r\n" : ":0\r\n";
}

// HDEL key field
string handleHDelCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
        return "-ERR wrong number of arguments for 'hdel' command\r\n";
    return db.hdel(tokens[1], tokens[2]) ? ":1\r\n" : ":0\r\n";
}

// HLEN key
string handleHLenCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
        return "-ERR wrong number of arguments for 'hlen' command\r\n";
    return ":" + to_string(db.hlen(tokens[1])) + "\r\n";
}

// helper: build an RESP array of bulk strings
static string bulkArray(const vector<string> &items)
{
    string r = "*" + to_string(items.size()) + "\r\n";
    for (const auto &s : items)
        r += "$" + to_string(s.size()) + "\r\n" + s + "\r\n";
    return r;
}

// HKEYS key
string handleHKeysCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
        return "-ERR wrong number of arguments for 'hkeys' command\r\n";
    return bulkArray(db.hkeys(tokens[1]));
}

// HVALS key
string handleHValsCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
        return "-ERR wrong number of arguments for 'hvals' command\r\n";
    return bulkArray(db.hvals(tokens[1]));
}

// HGETALL key  -> flat array: field1, value1, field2, value2 ...
string handleHGetAllCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
        return "-ERR wrong number of arguments for 'hgetall' command\r\n";
    vector<string> flat;
    for (const auto &kv : db.hgetall(tokens[1]))
    {
        flat.push_back(kv.first);
        flat.push_back(kv.second);
    }
    return bulkArray(flat);
}
// EXPIRE key seconds
string handleExpireCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 3)
        return "-ERR wrong number of arguments for 'expire' command\r\n";
    int seconds;
    try
    {
        seconds = stoi(tokens[2]);
    }
    catch (...)
    {
        return "-ERR value is not an integer or out of range\r\n";
    }
    return db.expire(tokens[1], seconds) ? ":1\r\n" : ":0\r\n";
}

// TTL key
string handleTTLCommand(const vector<string> &tokens, RedisDataBase &db)
{
    if (tokens.size() != 2)
        return "-ERR wrong number of arguments for 'ttl' command\r\n";
    return ":" + to_string(db.ttl(tokens[1])) + "\r\n";
}

string RedisCommandHandler::handleCommand(const string &command)
{
    vector<std::string> tokens = parseresp(command);
    // check if the command is empty
    if (tokens.empty())
    {
        return {"Error: Empty command"};
    }
    auto cmd = tokens[0];
    // make cmd uppercase
    for (auto &c : cmd)
        c = toupper(c);
    RedisDataBase &db = RedisDataBase::getInstance();
    if (cmd == "PING")
        return "+PONG\r\n";
    if (cmd == "SET")
    {
        return handleSetCommand(tokens, db);
    }
    else if (cmd == "GET")
    {
        return handleGetCommand(tokens, db);
    }
    else if (cmd == "DEL")
    {
        return handleDelCommand(tokens, db);
    }
    else if (cmd == "FLUSHALL")
    {
        db.flushAll();
        return "+OK\r\n";
    }
    else if (cmd == "LPUSH")
    {
        return handleLPushCommand(tokens, db);
    }
    else if (cmd == "RPUSH")
    {
        return handleRPushCommand(tokens, db);
    }
    else if (cmd == "LLEN")
    {
        return handleLLenCommand(tokens, db);
    }
    else if (cmd == "LPOP")
    {
        return handleLPopCommand(tokens, db);
    }
    else if (cmd == "RPOP")
    {
        return handleRPopCommand(tokens, db);
    }
    else if (cmd == "LRANGE")
    {
        return handleLRangeCommand(tokens, db);
    }
    else if (cmd == "LINDEX")
        return handleLIndexCommand(tokens, db);
    else if (cmd == "LSET")
        return handleLSetCommand(tokens, db);
    else if (cmd == "LREM")
        return handleLRemCommand(tokens, db);
    else if (cmd == "HSET")
        return handleHSetCommand(tokens, db);
    else if (cmd == "HGET")
        return handleHGetCommand(tokens, db);
    else if (cmd == "HEXISTS")
        return handleHExistsCommand(tokens, db);
    else if (cmd == "HDEL")
        return handleHDelCommand(tokens, db);
    else if (cmd == "HLEN")
        return handleHLenCommand(tokens, db);
    else if (cmd == "HKEYS")
        return handleHKeysCommand(tokens, db);
    else if (cmd == "HVALS")
        return handleHValsCommand(tokens, db);
    else if (cmd == "HGETALL")
        return handleHGetAllCommand(tokens, db);
    else if (cmd == "EXPIRE")
        return handleExpireCommand(tokens, db);
    else if (cmd == "TTL")
        return handleTTLCommand(tokens, db);
        else if (cmd == "SAVE") return db.dump("dump.rdb") ? "+OK\r\n" : "-ERR save failed\r\n";
    return "-ERR unknown command\r\n";
}
