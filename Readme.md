# RedWas

RedWas is a C++17 Redis-style server implementing RESP, strings, lists, streams, transactions, persistence, Pub/Sub, sorted sets, authentication, and the foundation for replication.

## Build (WSL)

```bash
cmake -S . -B build
cmake --build build -j
./build/RedWas --requirepass your-password
```

## Persistence

```bash
./build/RedWas --rdb-path dump.rdb --rdb-interval 300 --aof-path aof.log --aof-fsync everysec
```

AOF takes precedence over RDB at startup. `BGSAVE`, `LASTSAVE`, and `BGREWRITEAOF` are available.

## Authentication

Use `--requirepass password`. Unauthenticated clients may use `PING`, `AUTH`, and `QUIT`. Authenticate with `AUTH password`; `ACL WHOAMI` and `ACL GETUSER default` are supported.

## Validation

Run `scripts/demo.sh`, `scripts/benchmark.sh`, and `scripts/stress.py` from WSL after building. The CI workflow builds the project and runs the demo.

## Architecture

TCP server → RESP parser → command dispatcher → datastore. Persistence managers observe successful write commands. Pub/Sub pushes RESP messages through synchronized socket writes. Sorted sets use a hash lookup plus ordered score/member index.
