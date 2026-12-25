# 0010: Snapshots and log compaction

## Decision

The state machine can write itself as a byte string and read one back. `StateMachine::snapshot()` writes a version byte, the key-value map and the per-client sessions, in map order, so equal states give equal bytes. `restore()` checks every length, refuses trailing bytes, duplicate keys, duplicate sessions and unknown status values, and leaves the machine alone when it fails. The sessions are part of the snapshot, otherwise a client that resends a command after a restore would run it twice.

The log now holds only the entries after the snapshot. `DurableState` has a `Snapshot` (index, term, data). Every place that read `log[index - 1]` goes through `snapshot.index`. A core built from a snapshot starts with its commit index at the snapshot index. When the log is empty, the last term is the snapshot term.

The host decides when to compact. The core has no state machine, so `Core::compact(index, data)` is called by the host with bytes it made. The core drops the entries up to `index`, keeps the term of the last one, and sets `save_snapshot` in its output. It ignores an index that is not above the current snapshot or is past the commit index.

A leader that needs an entry it no longer has sends `InstallSnapshot` with its snapshot. The follower:

- refuses a snapshot from an older term,
- answers but does not install one that its commit index already covers,
- keeps the log after the snapshot index when its own entry at that index has the same term,
- drops the whole log otherwise (`truncate_from` tells the host to cut the disk log),
- sets its commit index to the snapshot index and sets `install_snapshot`, so the host restores its state machine.

The reply is an ordinary append reply with `match_index` set to the snapshot index, so the leader code that moves `next_index` did not change.

The simulator gives each node a state machine. `NodeSettings::snapshot_every` makes a node compact when it has applied that many entries past its snapshot. The disk keeps the snapshot and the log after it. A restart builds the core from the disk and restores the machine from the disk snapshot. Three checks run all the time:

- two nodes never hold different snapshots at one index,
- a node applies entries in order, one after the other, from its restore point,
- at the end, machines at the same applied index are equal, and a machine at the reference's index equals the reference machine.

The invariant tracker reads compacted logs through the offset, and a snapshot may never be past the commit index.

## Results

Two campaigns run with snapshots on: five nodes with batches of 2, a lossy network, partitions and leader crashes (`snapshot_every` 6), and three nodes with frequent crashes and stale retries (`snapshot_every` 3). Both also check that the history is linearizable. Over 20 seeds of each, the nodes took 2235 snapshots, installed 580 and restarted 190 times. At 20 times the default seed count (4000 seeds each) both pass.

The mutation list grew from 31 to 46 (15 snapshot bugs, and three older ones were pointed at the offset-aware code). Measured with `python3 tools/mutants.py`:

| Tests that run | Killed | Survived |
| --- | --- | --- |
| Whole suite | 46 | 0 |
| Simulator and campaigns only | 36 | 10 |

Five of the ten survivors are the old ones from decision 0009. The other five are snapshot bugs the campaigns cannot reach:

- `compact-past-the-commit-index` and `compact-same-index-again`: the simulator only compacts at the applied index, which is never past the commit index and never equal to the snapshot index. The checks protect a host that does not behave.
- `install-ignores-the-term` only lets a stale leader hand over a snapshot, which holds committed data anyway.
- `log-match-ignores-the-snapshot-term` needs a leader whose term at the snapshot index differs from the follower's, which cannot happen for a committed entry.
- `install-keeps-a-tail-that-does-not-match` needs a follower that holds old uncommitted entries at the snapshot index. No campaign hit it, and later appends would repair the log anyway. `InstallSnapshot.ADifferentTermAtTheIndexDropsTheWholeLog` covers it.

## Why

A log that only grows cannot run for long, and a restarted node that replays millions of entries is slow. A snapshot bounds both. Keeping the core free of the state machine keeps it a pure function of its inputs, so the simulator can still control everything. The snapshot carries the sessions because exactly-once behavior is part of the state, not an extra.

Reusing the append reply for snapshots keeps the leader's bookkeeping in one place.

## Options considered

- The core owns the state machine and snapshots it: simpler for the host, but the core would need to apply commands and break the rule that it does no work except decide.
- Chunked snapshot transfer (as in the Raft paper): needed for big states. The whole snapshot goes in one message here, which is fine for the simulator and small stores.
- Compacting on a byte size instead of an entry count: closer to what a real server wants. A count is deterministic and easy to reason about in the simulator.
- A separate reply type for snapshots: clearer on the wire, but one more message and one more handler for no new information.

## Downsides

- A snapshot goes in one message. A large store would need chunks, and a leader resends the snapshot on every heartbeat until the follower answers.
- The real WAL does not know about snapshots yet. Records for a snapshot and a file rewrite that drops old entries come with the real server on Day 10. Until then compaction only exists in the core and the simulator.
- The simulator saves the snapshot and the log cut in one step. A real disk can crash between the two, so the WAL record has to make them one atomic action.
- Snapshots are taken from the applied state. A node that compacts right after it applies has no say in which index is picked, so snapshots land at uneven indexes on different nodes. That is fine for correctness, but it means a leader can hold a snapshot a follower cannot reuse.
- A follower that installs a snapshot skips the entries before it, so those entries are never shown to the simulator's reference machine from that node. The reference only needs one node to report each index, and the argument for that is by induction, not a test.
