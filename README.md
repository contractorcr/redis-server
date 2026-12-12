# Redis Server in C++

A Redis-compatible in-memory key-value server written from scratch in C++17. It speaks the RESP protocol over raw TCP sockets, so the official `redis-cli` and any Redis client library can connect to it.

## Features

- **Strings:** `SET`, `GET`, `DEL`
- **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`
- **Hashes:** `HSET` (multi-field), `HGET`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HGETALL`
- **Expiry:** `EXPIRE`, `TTL` with lazy expiration
- **Other:** `PING`, `FLUSHALL`
- RESP array parsing plus plain-text fallback for `nc`/`telnet`
- Multi-client support: one thread per connection
- Thread-safe database: singleton guarded by a mutex

## Architecture

```
redis-cli  ->  RedisServer  ->  RedisCommandHandler  ->  RedisDatabase
 (client)      (TCP sockets,    (RESP parsing,            (in-memory store,
                threads)         dispatch, replies)        mutex, expiry)
```

## Build and run

```bash
g++ -std=c++17 -Iinclude src/*.cpp -o redis_server
./redis_server            # listens on 6379
./redis_server 6380       # custom port
```

Connect with `redis-cli` (add `-p 6380` for a custom port).

## Example

```
127.0.0.1:6379> SET name shreyas
OK
127.0.0.1:6379> EXPIRE name 10
(integer) 1
127.0.0.1:6379> RPUSH fruits apple banana
(integer) 2
127.0.0.1:6379> LRANGE fruits 0 -1
1) "apple"
2) "banana"
```

## Benchmark

`redis-benchmark -t set,get -n 100000 -c 50 -q`

| | SET (req/s) | GET (req/s) |
|---|---|---|
| This server | _fill in_ | _fill in_ |
| Redis | _fill in_ | _fill in_ |

## Limitations and future work

- No persistence (snapshot dump/load not implemented)
- No type checking across data types (`WRONGTYPE`)
- No per-connection input buffering, so commands larger than the read buffer or pipelined commands are not handled
- Thread-per-client design; real Redis uses an event loop (`epoll`) to scale to many clients
- Single global mutex serializes all database access