#ifndef REDIS_DATABASE_H
#define REDIS_DATABASE_H

#pragma once
#include <optional>
#include <string>
#include <unordered_map>
#include <mutex>
#include <vector>
using namespace std;

class RedisDataBase
{
public:
   static RedisDataBase &getInstance();

   bool flushAll();
   // key value operations
   void set(const string &key, const string &value);
   // optional return type for get
   std::optional<string> get(const string &key);
   // delete key value pair
   bool del(const string &key);
   // List operations
   size_t lpush(const std::string &key, const std::string &value); // returns new length
   size_t rpush(const std::string &key, const std::string &value); // returns new length
   size_t llen(const std::string &key);
   std::optional<std::string> lpop(const std::string &key);
   std::optional<std::string> rpop(const std::string &key);
   vector<std::string> lrange(const std::string &key, long long start, long long stop);
   std::optional<std::string> lindex(const std::string &key, long long index);
   bool lset(const std::string &key, long long index, const std::string &value);
   int lrem(const std::string &key, int count, const std::string &value);
   // Hash operations
   bool hset(const std::string &key, const std::string &field, const std::string &value); // true if new field
   std::optional<std::string> hget(const std::string &key, const std::string &field);
   bool hexists(const std::string &key, const std::string &field);
   bool hdel(const std::string &key, const std::string &field);
   std::unordered_map<std::string, std::string> hgetall(const std::string &key);
   std::vector<std::string> hkeys(const std::string &key);
   std::vector<std::string> hvals(const std::string &key);
   size_t hlen(const std::string &key);
   bool expire(const std::string& key, int seconds);
   long long ttl(const std::string& key);   // -2 no key, -1 no expiry, else seconds left
   bool dump(const std::string& filename);
bool load(const std::string& filename);

private:
   RedisDataBase() = default;
   ~RedisDataBase() = default;
   unordered_map<string, string> kv_store;
   unordered_map<string, vector<string>> list_store;
   unordered_map<string, unordered_map<string, string>> hash_store;
   unordered_map<string, chrono::steady_clock::time_point> expiry_map;
   mutex db_mutex;
   bool isExpiredLocked(const std::string& key);   // caller must hold db_mutex
};
#endif