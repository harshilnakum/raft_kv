# raft_kv design

raft_kv is a replicated key-value store built on the Raft consensus algorithm. It is written in C++20. The goal is a small system that is correct under failures and that can be tested without real time, real disks or real networks.

## Scope

- Leader election, log replication, commit, and a key-value state machine.
- A write-ahead log with checksums, so a node recovers after a crash.
- Client requests that are safe to retry (duplicate detection).
- Snapshots and log compaction.
- Linearizable reads through ReadIndex.
- A deterministic cluster simulator with fault injection, and a linearizability checker.
- A real 3-node cluster over gRPC.

Not in scope: membership changes, multi-key transactions, sharding.

## Architecture

The Raft logic is a pure state machine. It has no clock, no threads, no sockets and no files. Everything it needs comes in through one function, and everything it wants done comes out as data.

```mermaid
flowchart LR
    Driver["Driver (simulator or real node)"] -->|Input| Core["Raft core (pure)"]
    Core -->|Output actions| Driver
    Driver --> Storage["Storage (WAL)"]
    Driver --> Transport["Transport (simulated or gRPC)"]
    Driver --> Machine["KV state machine"]
```

- **Input:** a clock tick, a message from a peer, or a client proposal.
- **Output:** messages to send, log entries and state to persist, entries that are now committed and ready to apply.
- **Driver:** owns time, disk and network. It feeds inputs to the core and carries out the outputs. The simulator and the real node are two different drivers over the same core.

Because the core is deterministic, the same seed and the same sequence of inputs always give the same result. That makes every failure found by the simulator replayable.

## Persistence

Before a node answers any message that depends on its current term, vote or log, the driver writes the change to the write-ahead log and syncs it. The log holds three record types: log entries, term and vote changes, and truncations.

Each record is length-prefixed and carries a CRC32C checksum:

| Field | Size | Meaning |
| --- | --- | --- |
| body length | 4 bytes, little-endian | length of type plus payload |
| checksum | 4 bytes, little-endian | CRC32C of type plus payload |
| type | 1 byte | 1 entry, 2 term and vote, 3 truncate |
| payload | body length minus 1 | record contents |

On recovery the log is read from the start. A record that is cut off at the end of the file is a torn write from a crash and is dropped. A record with a bad checksum is also dropped if it is the last record in the file, because a crash can leave the last write half done. A bad checksum with more data after it, or an impossible length, is corruption and stops recovery with an error. After a drop, the file is cut back to the last good record and synced before new appends start.

## Safety properties

The simulator checks these after every step:

- Election safety: at most one leader per term.
- Leader append-only: a leader never overwrites or deletes its own entries.
- Log matching: two logs with an entry of the same index and term are identical up to that index.
- Leader completeness: a committed entry is in the log of every later leader.
- State machine safety: no two nodes apply different commands at the same index.

## Testing plan

1. Unit tests for each piece, starting with the log format.
2. A simulator with a virtual clock and a virtual network that drops, delays, duplicates and reorders messages, partitions nodes, and kills and restarts them.
3. Seeded campaigns: many random runs, each reproducible from its seed.
4. A linearizability checker run over the recorded client history of each run.
5. A real 3-node cluster with kill -9 failover and benchmarks.
