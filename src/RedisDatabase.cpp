
#include "Redisserver.h"
#include "RedisDataBase.h"
#include <iostream>
#include <cstring>
#include <optional>
#include <mutex>
#include <algorithm>
#include <optional>
#include <vector>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <chrono>

using namespace std;
 
RedisDataBase& RedisDataBase::getInstance() {
    static RedisDataBase instance;
    return instance;
}

bool RedisDataBase::flushAll() {
    std::lock_guard<std::mutex> lock(db_mutex);
    kv_store.clear();
   list_store.clear();
    hash_store.clear();
    expiry_map.clear();
    return true;
}
 void RedisDataBase::set(const string& key, const string& value) {
    //mutex lock to ensure thread safety
    lock_guard<mutex> lock(db_mutex);
    expiry_map.erase(key);
    kv_store[key] = value;
}
std::optional<string> RedisDataBase::get(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    isExpiredLocked(key);
    auto it = kv_store.find(key);
    if (it != kv_store.end()) {
        return it->second;
    }
    return std::nullopt; // Return empty optional if key not found
}
bool RedisDataBase::del(const string& key) {
    lock_guard<mutex> lock(db_mutex);

    isExpiredLocked(key);

    expiry_map.erase(key);

    bool deleted = false;

    deleted |= kv_store.erase(key) > 0;
    deleted |= list_store.erase(key) > 0;
    deleted |= hash_store.erase(key) > 0;

    return deleted;
}
size_t RedisDataBase::lpush(const string& key, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    auto& list = list_store[key];
    list.insert(list.begin(), value);
    return list.size();
}

size_t RedisDataBase::rpush(const string& key, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    auto& list = list_store[key];
    list.push_back(value);
    return list.size();
}

size_t RedisDataBase::llen(const string& key) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = list_store.find(key);
    return it == list_store.end() ? 0 : it->second.size();
}

optional<string> RedisDataBase::lpop(const string& key) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = list_store.find(key);
    if (it == list_store.end() || it->second.empty()) return nullopt;
    string value = it->second.front();
    it->second.erase(it->second.begin());
    if (it->second.empty()) list_store.erase(it);   // Redis removes empty lists
    return value;
}

optional<string> RedisDataBase::rpop(const string& key) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = list_store.find(key);
    if (it == list_store.end() || it->second.empty()) return nullopt;
    string value = it->second.back();
    it->second.pop_back();
    if (it->second.empty()) list_store.erase(it);
    return value;
}

vector<string> RedisDataBase::lrange(const string& key, long long start, long long stop) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = list_store.find(key);
    if (it == list_store.end()) return {};

    const auto& list = it->second;
    long long n = static_cast<long long>(list.size());

    if (start < 0) start += n;      // -1 means last element
    if (stop < 0) stop += n;
    if (start < 0) start = 0;
    if (stop >= n) stop = n - 1;
    if (start > stop || start >= n) return {};

    return vector<string>(list.begin() + start, list.begin() + stop + 1);
}

optional<string> RedisDataBase::lindex(const string& key, long long index) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = list_store.find(key);
    if (it == list_store.end()) return nullopt;

    long long n = static_cast<long long>(it->second.size());
    if (index < 0) index += n;
    if (index < 0 || index >= n) return nullopt;
    return it->second[index];
}

bool RedisDataBase::lset(const string& key, long long index, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    auto it = list_store.find(key);
    if (it == list_store.end()) return false;

    long long n = static_cast<long long>(it->second.size());
    if (index < 0) index += n;
    if (index < 0 || index >= n) return false;
    it->second[index] = value;
    return true;
}

int RedisDataBase::lrem(const string& key, int count, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    auto it = list_store.find(key);
    if (it == list_store.end()) return 0;

    auto& list = it->second;
    int removed = 0;

    if (count == 0) {                       // remove all matches
        auto newEnd = remove(list.begin(), list.end(), value);
        removed = static_cast<int>(list.end() - newEnd);
        list.erase(newEnd, list.end());
    } else if (count > 0) {                 // remove first `count` matches, head to tail
        for (auto i = list.begin(); i != list.end() && removed < count; ) {
            if (*i == value) { i = list.erase(i); removed++; }
            else ++i;
        }
    } else {                                // remove first `-count` matches, tail to head
        for (long long i = static_cast<long long>(list.size()) - 1; i >= 0 && removed < -count; i--) {
            if (list[i] == value) { list.erase(list.begin() + i); removed++; }
        }
    }

    if (list.empty()) list_store.erase(it);
    return removed;
}
bool RedisDataBase::hset(const string& key, const string& field, const string& value) {
    lock_guard<mutex> lock(db_mutex);
    auto& h = hash_store[key];
    bool isNew = h.find(field) == h.end();
    h[field] = value;
    return isNew;
}

optional<string> RedisDataBase::hget(const string& key, const string& field) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = hash_store.find(key);
    if (it == hash_store.end()) return nullopt;
    auto f = it->second.find(field);
    if (f == it->second.end()) return nullopt;
    return f->second;
}

bool RedisDataBase::hexists(const string& key, const string& field) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = hash_store.find(key);
    return it != hash_store.end() && it->second.count(field) > 0;
}

bool RedisDataBase::hdel(const string& key, const string& field) {
    lock_guard<mutex> lock(db_mutex);
    auto it = hash_store.find(key);
    if (it == hash_store.end()) return false;
    bool removed = it->second.erase(field) > 0;
    if (it->second.empty()) hash_store.erase(it);   // Redis deletes empty hashes
    return removed;
}

unordered_map<string, string> RedisDataBase::hgetall(const string& key) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    auto it = hash_store.find(key);
    if (it == hash_store.end()) return {};
    return it->second;
}

vector<string> RedisDataBase::hkeys(const string& key) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    vector<string> out;
    auto it = hash_store.find(key);
    if (it == hash_store.end()) return out;
    for (const auto& kv : it->second) out.push_back(kv.first);
    return out;
}

vector<string> RedisDataBase::hvals(const string& key) {
    lock_guard<mutex> lock(db_mutex);
     isExpiredLocked(key);
    vector<string> out;
    auto it = hash_store.find(key);
    if (it == hash_store.end()) return out;
    for (const auto& kv : it->second) out.push_back(kv.second);
    return out;
}

size_t RedisDataBase::hlen(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    
     isExpiredLocked(key);
    auto it = hash_store.find(key);
    return it == hash_store.end() ? 0 : it->second.size();
}
// Caller must already hold db_mutex. Deletes the key everywhere if expired.
bool RedisDataBase::isExpiredLocked(const string& key) {
    auto it = expiry_map.find(key);
    if (it == expiry_map.end()) return false;
    if (chrono::steady_clock::now() < it->second) return false;
    kv_store.erase(key);
    list_store.erase(key);
    hash_store.erase(key);
    expiry_map.erase(it);
    return true;
}

bool RedisDataBase::expire(const string& key, int seconds) {
    lock_guard<mutex> lock(db_mutex);
    if (isExpiredLocked(key)) return false;
    bool exists = kv_store.count(key) || list_store.count(key) || hash_store.count(key);
    if (!exists) return false;
    expiry_map[key] = chrono::steady_clock::now() + chrono::seconds(seconds);
    return true;
}

long long RedisDataBase::ttl(const string& key) {
    lock_guard<mutex> lock(db_mutex);
    if (isExpiredLocked(key)) return -2;
    bool exists = kv_store.count(key) || list_store.count(key) || hash_store.count(key);
    if (!exists) return -2;
    auto it = expiry_map.find(key);
    if (it == expiry_map.end()) return -1;
    auto left = chrono::duration_cast<chrono::seconds>(it->second - chrono::steady_clock::now());
    return left.count();
}

