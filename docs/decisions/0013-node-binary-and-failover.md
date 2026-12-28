# 0013: The node binary and the kill -9 failover test

## Decision

**One process per node.** `Node` owns the Raft core, the WAL, the state machine, the peer client and two gRPC servers. One server takes Raft messages from peers. The other takes client requests. One mutex guards all node state. A ticker thread calls `tick` every 25 ms. The simulator proved the core under this single-threaded contract, so the node keeps it: every call into the core happens under the mutex.

**Disk before network.** For every core output the node writes the WAL first (term and vote, truncate, snapshot, appends, each fsynced by the WAL) and only then sends messages and applies commits. This is the same order the simulator checks.

**Writes.** A client write is proposed on the leader. The caller waits until the entry at that index is applied. If the applied entry has a different term than the proposal, a new leader overwrote it, and the client gets `NOT_LEADER`. After 3 s the client gets `TIMEOUT`. A timed out write may still commit, so the client retries with the same sequence number and the state machine session table answers it without running it twice.

**Reads.** A read goes through ReadIndex. The node answers only after it has applied up to the read index, so a read never sees a state older than the commit point when it started. This closes the weak spot named in decision 0011.

**Client.** `KvClient` tries the servers in turn and retries on `NOT_LEADER` or `TIMEOUT`. Its sequence numbers start at the wall clock in microseconds, so a new client process with the same id does not collide with its earlier requests. I found this the hard way: the first version started at zero, and the state machine correctly treated the second process's first put as a repeat of the first.

**Compaction.** Every 1000 applied entries (configurable) the node takes a snapshot and calls `rewrite`, which writes a new WAL file with the snapshot and the remaining log.

## Measured

- 9 node tests (in-process clusters of 1 and 3 nodes) and 426 tests in total. `make check` passes.
- `scripts/failover.sh` starts 3 real processes, writes 100 keys, kills node 1 with kill -9, writes 100 more, restarts node 1, kills node 2 with kill -9, then reads all 201 keys. It passed 4 runs out of 4 on this machine, about 15 s each. CI runs it as `make failover`.
- 7 hand-made bugs in `node.cpp`: 3 were caught by the node tests (not sending messages, never compacting, compacting on every apply). 4 survived. Two of those are equivalent: the leader check in the read path repeats a check the core makes, and resetting the applied index after a restore is overwritten by the next commit. Two are real gaps, listed below.

## Not done

- No test for a leader that loses its leadership with a write in flight (the `lost` path), and none for serving a read before the node has applied up to the read index. Both need fault injection in the node, not only the simulator.
- A disk write failure calls `abort`. That is safe for Raft and crude for an operator.
- No TLS, no authentication, no client request limit.
- The kill -9 test kills processes, not the machine. It does not test power loss with a disk that lies about fsync.
- Timing numbers in the script come from one 2-core machine. They say nothing about throughput. The benchmarks are on Day 12.
