# 0011: The WAL snapshot record and ReadIndex reads

## Decision: WAL

**Snapshot record.** A new record type holds the snapshot index, the snapshot term and the state machine bytes. On replay it drops every log entry up to its index and keeps the rest. If the index is past the end of the log, the whole log is dropped. One record does both jobs, so a crash can never leave a snapshot saved with the covered entries still in the log, or the other way round. This closes the weak spot named in decision 0010: the simulator saved the snapshot and the log cut in one step, and the real disk now does too.

**Indexes.** Entry and truncate records are checked against the snapshot index. An entry must have index `snapshot + log size + 1`. A truncate must be above the snapshot index. A snapshot older than the saved one is refused, both when writing and when replaying.

**File rewrite.** The WAL grows forever if only appends are used. `rewrite(state)` writes the term and vote, the snapshot and the remaining entries to `wal.log.tmp`, fsyncs it, renames it over the log, syncs the directory and reopens it. The rename is atomic, so a crash leaves the old file or the new file. A leftover `.tmp` file is removed on open. The host chooses when to call it, normally after a snapshot.

**Not done.** The disk order contract from decision 0010 (truncate first, then snapshot, then appends) is a rule for the host. The WAL checks indexes but does not enforce the order. A snapshot is one record with all its bytes, so a large state means a large record. There is no crash test that kills a real process in the middle of a rewrite. The torn-record cut points and the stale temp file are tested, the rename itself is not.

## Decision: ReadIndex

A read does not go through the log. A leader does this:

1. It refuses unless it has committed an entry in its own term. Before that, its commit index may be behind the truth.
2. It records the commit index as the read index and gives the read a new sequence number.
3. It sends a heartbeat round. Every append message carries the latest sequence number and followers echo it in their reply, whatever the reply says, as long as the term matches.
4. When a majority (the leader counts as one) has echoed the number or a later one, the read is confirmed with its read index.
5. The host answers the read from the state machine once it has applied up to the read index.

A step down fails every pending read. A client retries.

The core only decides when a read is safe. It holds no state machine, so the host answers. The simulator does this and writes the answer into the history, so the linearizability checker sees reads that never touched the log.

## Why

Reads through the log cost a disk write and a full replication round each. ReadIndex needs only one heartbeat round, and one round can serve many reads. It stays linearizable without clocks, which matters because a lease read needs a bound on clock drift that this project cannot prove.

The sequence number is what makes the check sound. An acknowledgement of an old heartbeat proves nothing about leadership now, because that leader may have been replaced since. Only a reply to a message sent after the read started counts.

## Results

- WAL: 17 tests and 10 mutants, all killed by the WAL tests.
- Core: 21 ReadIndex tests and 14 mutants, all killed by those tests.
- Simulator: 12 read tests and 6 mutants, all killed by the whole suite.
- The mutation list has 76 entries, 30 of them new.
- Two campaigns send client reads through ReadIndex to a random node that thinks it is the leader. One has five nodes with partitions, the other three nodes with crashes and snapshots. Both pass at 3000 seeds. Over 20 seeds the first one served more than 200 reads and failed or refused more than 10.
- The campaigns alone, without the unit tests, kill 7 of the 20 core and simulator read mutants. They catch the ones that make a wrong answer visible to the checker: no majority check, no term check, every acknowledgement counted, a sequence number that never grows, serving before confirmation, a found key reported as missing, and ignoring a failed read. The other 13 survive the campaigns and only the unit tests kill them. Examples are a read that survives a step down, a follower that forgets the sequence number and a late reply that lowers an acknowledgement. In the campaigns these cause a slow or lost read, not a wrong one, or they need a rare order of messages.
- One simulator mutant, serving before the node has applied the read index, is equivalent in the simulator, because the simulator applies a committed entry in the same step. It was removed. The real server must keep that check.

## Weak spots to admit

- The random search is weaker than the unit tests for the read code. A fault that only shows up as a rare message order may need more seeds or longer runs than 3000.
- No leader lease and no follower reads. All reads go to the leader.
- The read waits for a heartbeat round, so its latency is one round trip. Batching reads into one round is possible but not done.
- A read that never confirms (a partitioned leader) is not timed out inside the core. The host must time out the client.
- A new leader cannot serve reads until its first entry commits. That is correct, but it adds a delay after an election.

## Options considered

- Read through the log: simplest and obviously correct, slow.
- Leader lease: fastest, but unsafe if clocks drift, and nothing here measures drift.
- Echoing the term only, without a sequence number: a late reply to an old heartbeat could confirm a new read.
- Rewrite the WAL in place: a crash in the middle would lose the log.
