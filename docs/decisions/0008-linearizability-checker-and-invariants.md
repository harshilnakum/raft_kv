# 0008: A per-key linearizability checker and invariants checked every tick

## Decision

The simulator now records a history of client operations. An operation is recorded when a leader accepts its command, and its invoke time is that tick. It is completed when its log index is first applied by any node. The reply comes from a reference state machine that is fed the entries in index order, so the reply does not depend on which node applied first. A retry of the same client and sequence is the same operation, even when the first try went to a leader that lost its place and the retry went to a new one. An operation that never completes stays pending.

`check_linearizable` splits the history by key and searches each key on its own. The search is the Wing and Gong one. It picks an operation that could be next, applies it to the key state (present or not, and the value), and goes on. A memo of (set of done operations, key state) stops it from trying the same state twice. An operation can be next if it started no later than the earliest response among the operations not yet done. A response on the same tick as a start counts as overlapping. A pending operation may have taken effect or not, and its reply is not checked. A completed operation with a status other than Ok or NotFound is a failure. A key with more than 60 operations is reported as too large instead of being searched.

`InvariantTracker` runs after every tick for every node that is up. It checks that a term never goes down (also across a restart), that a node never changes its vote inside a term, that a commit index never goes down while the node stays up and never passes its log, that an entry once committed never changes, and leader completeness. For leader completeness the tracker stores, for each committed index, the lowest term of any node seen holding it as committed. Every leader of a higher term must hold that entry. A leader of an older term that was cut off is not held to entries committed after its term.

## Why

A linearizability check on the whole history is the one test that sees client-visible bugs, such as a stale read or a lost write, that rules about logs can miss. Checking every tick finds the tick where a rule breaks, not only the end state. Both run in the simulator, so every seeded campaign uses them.

## Options considered

- Record the history in the test: each test would need its own copy of the bookkeeping.
- Use an outside checker such as Porcupine or Jepsen's Knossos: they need real clients and a history file, and the project would depend on another tool. Maelstrom is planned for Day 12 for that.
- Check invariants only at the end of a run: gives the end state but not the first bad tick.
- Search the whole history instead of one key at a time: much slower, with no gain, since operations on different keys never affect each other.

## Downsides

- The response time is the first apply anywhere. A real client hears back later, so the windows are tighter than a real client would see. This is the safe side for the checker, but a bug that only shows through slow replies would not appear.
- Reads go through the log today, so they cannot be stale. The stale-read test builds the bad read by hand. Real read tests arrive with ReadIndex on Day 10.
- The search is exponential in the worst case. Ten operations that all overlap on one key are fine, and twenty-four are not. Campaign clients have one operation at a time and spread over 8 keys, so this does not come up there.
- Replies are not simulated, so a client that never hears back is not modeled. A pending operation stands in for it.
- The invariant checks found one real bug on the first run under client load. A stale AppendEntries with a high leader commit but a short match could lower a follower's commit index. It is fixed and has a unit test.
- Breaking the rule that a leader only commits entries from its own term still passes the random campaigns. A unit test on the core catches it.
