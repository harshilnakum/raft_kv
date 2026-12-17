# raft_kv

[![CI](https://github.com/harshilnakum/raft_kv/actions/workflows/ci.yml/badge.svg)](https://github.com/harshilnakum/raft_kv/actions/workflows/ci.yml)

Replicated key-value store in C++20 built on the Raft consensus algorithm.

The project includes a write-ahead log with checksums, leader election, log replication, snapshots, read-index reads, a deterministic cluster simulator with fault injection, and a linearizability checker that runs on the simulator's histories.

## Status

In development.

## License

MIT
