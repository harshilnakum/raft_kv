# raft_kv

Replicated key-value store in C++20 built on the Raft consensus algorithm.

The project includes a write-ahead log with checksums, leader election, log replication, snapshots, read-index reads, a deterministic cluster simulator with fault injection, and a linearizability checker that runs on the simulator's histories.

## Status

In development.

## License

MIT
