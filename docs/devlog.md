# Devlog

## Day 1, Dec 17

- Set up CMake, GoogleTest, clang-format and CI.
- Wrote the design doc and two decision records.
- Built the WAL record format: encode, decode, CRC32C.
- Tests check the standard CRC32C value, round trips, torn tails, and that every single flipped bit is detected.
- Next: append and replay on a real file, then persistent term, vote and log.

## Day 2, Dec 17

- Added the file-backed WAL: append entry, save term and vote, truncate from an index.
- Open replays the file and rebuilds term, vote and log.
- Torn tails and a bad last record are cut off and the file is synced. Mid-file corruption returns an error.
- Tests cut the file at every byte of the last record and check the result each time.
- Next: the Raft core state machine with terms and elections.

## Day 3, Dec 19

- Added the message type for the four Raft RPCs as one flat struct.
- Added the seeded random generator and tests that pin its first values.
- Added the core skeleton: roles, config, a tick counter and the election timer.
- A follower that waits the full timeout becomes a candidate, adds one to its term, votes for itself and asks every peer for a vote. The term and vote are marked to be saved before the messages are sent.
- Tests cover the exact tick of the election, the timeout range, repeat elections, restored state and same-seed replay.
- Next: handle incoming messages, grant votes, win elections and send heartbeats.

## Day 4, Dec 19

- The core now handles all four messages: it grants and counts votes, wins elections, sends heartbeats and replicates the log.
- A new leader appends a no-op. Entries commit on a majority, and only entries from the leader's own term are committed by counting.
- Followers truncate only on a real conflict and reply with a hint so the leader can back up in one step.
- Output now lists entries to save, an index to truncate from, committed entries and the index of a proposal.
- Added an in-memory cluster in the tests. It delivers messages, isolates nodes and checks safety: one leader per term, agreeing committed logs, and matching entries at the same index and term.
- A randomized test runs 60 seeds with isolations and proposals, and checks safety after every tick.
- To check the tests catch bugs, I removed the log freshness vote rule and the current-term commit rule on purpose. Tests failed each time.
- 128 tests pass.
- Next: key-value state machine, client dedupe and a commit index for reads.

## Day 5, Dec 20

- Added the command format and its decoder, with checks for every kind of bad input, including each shortened prefix of a valid command.
- Added the key-value state machine with Put, Get and Delete. Get goes through the log.
- Added the session table. A repeated command returns the first reply and does not run again, and an older sequence is ignored.
- Cluster tests feed each node's applied log into a state machine. They check that every replica ends equal, that a retry after another client's write is skipped, and that a retry after a failover still runs once.
- A random test with 40 seeds sends retries of old commands while nodes are cut off, then checks that all replicas are equal and that replaying the whole log again changes nothing.
- Breaking the repeat check fails 7 tests.
- 175 tests pass. The commit index and the committed-entry output were already done on Day 4.
- Next: the simulator with a virtual network and fault injection.

## Day 6, Dec 21 (raft_kv)

- Added `Simulator` to the library. It runs the cluster on ticks with a virtual network: random delay per message, drops, duplicates, and arrival order by tick.
- Added partitions, and crash with restart. A restarted node keeps only its term, vote and log.
- Added a fault plan with per-tick chances for partition, heal, crash and restart, and a limit on how many nodes can be down. Network and fault randomness use separate seeded generators.
- The simulator checks one leader per term, that no index is applied with two different entries, and log matching.
- Campaign tests run 100 three-node and 40 five-node seeds with faults, then heal everything and check that all logs agree and a new command commits.
- 198 tests pass. Breaking the vote rule fails 11 tests. Ignoring partitions fails 3, and restarting without saved state fails 1. Breaking the current-term commit rule is not caught by the simulator.
- Next: more tests of ReadIndex later, and the linearizability checker and invariants on Day 7.

## Day 7, Dec 23 (raft_kv)

- Added `History` and `check_linearizable`. The checker splits by key and runs a Wing and Gong search with a memo. Pending operations are optional, and a key with more than 60 operations is reported as too large.
- Added `InvariantTracker` and wired it into the simulator. After every tick it checks term, vote, commit index, committed entries and leader completeness for each node that is up.
- The simulator records the history. An operation starts when a leader accepts the command and ends when its index is first applied, with the reply taken from a reference state machine. Retries of the same client and sequence stay one operation.
- The invariant checks found a real bug in the core. A stale AppendEntries could lower a follower's commit index and cause entries to be handed to the state machine again. Fixed, with a unit test that fails without the fix.
- Campaigns with 3 or 4 clients, retries and faults run over 100 three-node and 40 five-node seeds, and every history is linearizable. A hand-built stale read is rejected.
- 257 tests pass. Breaking the vote rule or the quorum count fails campaign tests. Breaking the current-term commit rule is still missed by the random campaigns and caught by a core unit test.
- Next: bug triage and seeded campaigns on Day 8.


## Day 8, Dec 24 (raft_kv)

- Added a mutation runner (`tools/mutants.py`) with 31 seeded bugs in the core and state machine. The whole suite kills 31. The Day 6 and 7 campaigns alone killed 22.
- Found a gap: a crash copied the whole in-memory state, so a core that forgot to save something looked correct. The simulator now has a disk that changes only through the core's save flags, entries and truncation point. Added two vote tests for the save flag in the current term, which the old tests missed.
- Added node settings and a leader-crash fault to the simulator, and three hunt campaigns: tiny batches with leader crashes, a slow network, and stale retries. The leader-crash hunt now catches the Figure 8 commit rule bug, which no earlier campaign did. It does so at 2 seeds of 300.
- Added two liveness campaigns: a healthy cluster keeps its leader for 1000 ticks, and three nodes with one down still commit.
- Campaign seed counts scale with `RAFT_KV_SEED_SCALE`. At 20 times the seeds all campaigns pass on the real core. A long run showed a timing flaw in the end-of-run checks, which now wait for a leader and equal logs.
- 265 tests pass. Campaigns alone kill 26 of 31 seeded bugs. The five that only unit tests catch are listed in decision 0009. The stale-reply bug is the one real gap.
- Next: snapshots and log compaction on Day 9.

## Day 9, Dec 25 (raft_kv)

- Added snapshot and restore to the state machine. The bytes are deterministic and restore rejects every malformed input without changing the machine.
- Changed the core to hold only the log after a snapshot, added `compact`, `InstallSnapshot` and the follower side (keep the tail when the term matches, drop the log otherwise).
- Gave every simulated node a state machine, a disk snapshot and a restore on restart. The simulator now checks that two nodes never hold different snapshots at one index, that entries are applied in order, and that machines at the same index are equal.
- Made the invariant tracker read compacted logs through the offset.
- Added two snapshot campaigns. Over 20 seeds of each: 2235 snapshots taken, 580 installed, 190 restarts. Both pass at 20 times the seeds. A first scaled run failed only because the linearizability checker refuses a key with more than 60 operations, so the campaigns were shortened.
- 340 tests pass. The mutation list has 46 bugs. The whole suite kills 46. The simulator and campaigns alone kill 36. The ten survivors are listed in decision 0010.
- The real WAL has no snapshot record yet. That starts the next step.
- Next: WAL snapshot record, ReadIndex reads and the gRPC transport on Day 10.


## Day 10, Dec 26 (raft_kv)

- Added the WAL snapshot record. Replay drops the entries it covers, so the snapshot and the log cut are one atomic write on disk. Entry and truncate checks count from the snapshot index.
- Added `rewrite`, which builds a new file, fsyncs it, renames it over the log and syncs the directory. A stale temp file is removed on open.
- Added ReadIndex. A leader confirms with a sequence number on a heartbeat round, the follower echoes it, and a majority releases the read. The read index is the commit index at the start. A step down fails every pending read.
- The simulator holds a confirmed read until the node has applied up to the read index, then answers from the state machine and writes it into the history.
- Two new campaigns send client reads through ReadIndex to a random node that thinks it is the leader. Both pass at 3000 seeds each.
- 393 tests pass. The mutation list has 76 bugs. All 30 new ones are killed by the whole suite. The campaigns alone kill 7 of the 20 read mutants. One simulator mutant was equivalent and was removed.
- Decision 0011 has the details and the weak spots.
- Next: the gRPC transport (below).


## Day 10, Dec 26 (raft_kv transport)

- Added a protobuf schema for the five Raft messages plus the snapshot payload, and two conversion functions between `Message` and the wire type. An unknown type is rejected and leaves the target untouched.
- Added `GrpcServer` and `GrpcClient`. The client keeps one worker thread and one queue per peer. A send never blocks the Raft loop. Every call has a deadline.
- The transport is built only when `RAFT_KV_GRPC` is on (default). The main test binary does not link gRPC.
- 24 new tests, 417 in total. `make check` passes. 14 transport and conversion mutants were tried by hand, 1 first survived (the call deadline) and got a test.
- The transport has not run inside a real cluster yet. That is Day 11.
- Decision 0012 has the details and the weak spots.
- Next: the node binary, a 3-node cluster and a kill -9 failover test.


## Day 11, Dec 28 (raft_kv)

- Added `Node`, the node binary (`raft_kv_node`), a client library and a small CLI (`raft_kv_cli`).
- Disk is written before any message goes out, writes wait for the apply, and reads use ReadIndex and wait for the apply.
- A client with a fresh process and the same id was silently treated as a repeat. The fix is to start sequence numbers from the clock. A test covers it.
- 9 node tests, 426 in total. `scripts/failover.sh` runs 3 real processes with two kill -9 failovers and reads back 201 keys. 4 of 4 runs passed.
- Two gaps stay open: losing leadership with a write in flight, and a read served before the apply. Decision 0013 has the list.
- Next: benchmarks and the Maelstrom test.
