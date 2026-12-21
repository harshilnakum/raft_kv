# 0007: A deterministic simulator with a delayed network and faults

## Decision

`Simulator` runs a cluster of `Core` nodes on logical ticks, inside the library, so later work (the linearizability checker, seeded bug campaigns, benchmarks) can use it. Nothing in it reads the clock or the operating system.

Every message gets a random delay of `min_delay` to `max_delay` ticks, so messages can arrive late and out of order. A message can also be dropped or duplicated, with chances given in per mille. Messages wait in a queue ordered by arrival tick and then by send order, and are delivered once the tick is reached.

Faults are partitions and crashes. A partition puts the nodes into groups. It is checked when a message arrives, so messages already in flight across the split are lost. A crashed node stops ticking and its memory is wiped, including its applied entries. On restart it gets back only its term, vote and log, and comes up as a follower. Messages sent to a down node are lost.

A `FaultPlan` gives per-tick chances of a partition, a heal, a crash and a restart, plus a cap on how many nodes may be down. Network randomness and fault randomness use two separate seeded generators, so changing the network settings does not change which faults happen, and the same seed always replays the same run.

The simulator checks three rules while it runs: each term has at most one leader, no log index is ever applied with two different entries (this also covers entries re-applied after a restart), and logs that agree on an index and term hold the same command. The first break is kept as text with its tick.

## Why

Delays and duplicates test the rule that a late or repeated message must not erase good entries, which the instant-delivery test cluster from Day 4 could not. Crash and restart test recovery from saved state. A seeded run that fails can be replayed exactly.

## Options considered

- Fixed delay in order per link: easier to read, but never reorders messages.
- Instant delivery with drops only: cannot test late or duplicate messages.
- Extend the old `tests/cluster` instead of a library class: later days would depend on test code.
- Clock skew between nodes: more cases and flaky-looking failures for little extra safety coverage.

## Downsides

- Saving is instant and always complete. A real server can crash between writing the log and sending a reply, or with a torn WAL tail. That is covered by the WAL tests, not by the simulator.
- Only the 3-node and 5-node cases are tested, with a handful of fault settings.
- The campaign does not catch every bug. Breaking the rule that a leader only commits entries from its own term did not fail any simulator test, because that bug needs the rare timing in Figure 8 of the Raft paper. Day 8's longer seeded campaigns should try to hit it.
- Client replies are not simulated yet. The linearizability checker on Day 7 needs operation start and end times, which this class does not record.
