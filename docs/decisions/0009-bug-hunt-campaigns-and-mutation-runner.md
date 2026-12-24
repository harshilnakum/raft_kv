# 0009: A disk model in the simulator, hunt campaigns and a mutation runner

## Decision

The simulator now keeps a disk for each node. The disk changes only when the core asks for it: `persist_term_vote` saves the term and vote, `truncate_from` cuts the saved log, and `append_entries` adds entries. A crash drops everything else, and a restart builds the node from the disk. Before this change a crash copied the whole in-memory state, so a core that forgot to ask for a save still passed every campaign.

The simulator takes `NodeSettings` (timeouts, heartbeat, entries per message), and the fault plan has `crash_leader_per_mille`, which crashes the current leader. Three hunt campaigns use them:

- Five nodes, one entry per message, many leader crashes and a lossy network (300 seeds). Replication goes one entry at a time, so an entry from an old term can reach a majority before the new leader's own entry does. This is the shape of the Figure 8 bug.
- A slow network with delays up to 60 ticks (100 seeds).
- Clients that resend an older command next to the current one (100 seeds).

Two liveness campaigns check that a healthy cluster keeps its leader and term for 1000 ticks, and that a three-node cluster with one node down still commits ten commands.

`RAFT_KV_SEED_SCALE` multiplies every campaign's seed count, so a long run is `RAFT_KV_SEED_SCALE=20 ./build/raft_kv_tests`. The end of a campaign now waits (up to a limit) for a leader and equal logs instead of checking at one fixed tick.

`tools/mutants.py` applies one source change from `tools/mutants.json` at a time, rebuilds, runs the test binary, and reports killed (a test failed), survived or bad (does not compile or the text was not found). `--filter` limits the run to some tests, so the same list can measure the unit tests, the campaigns, or both. There are 31 changes in the core and the state machine.

## Results

Measured with `python3 tools/mutants.py` on this commit:

| Tests that run | Killed | Survived |
| --- | --- | --- |
| Whole suite | 31 | 0 |
| Campaigns of Day 6 and 7 only | 22 | 9 |
| All campaigns (adds the hunts and liveness tests) | 26 | 5 |

The hunts and the liveness tests add four kills:

- `commit-old-term-by-count` (the Figure 8 rule). The leader-crash hunt catches it at seeds 51 and 206 of its default 300. Over 3000 seeds it is caught 42 times, about 1.4%.
- `old-sequence-runs`, by the clients that resend old commands.
- `heartbeat-does-not-reset-timer` and `quorum-not-counting-self`, by the liveness campaigns.

The five that only the unit tests catch:

- `vote-for-an-old-term` does not break safety. The reply carries the higher term, so the candidate steps down and ignores the vote.
- `match-index-goes-backwards` only slows commits down.
- `leader-without-noop` delays the commit of old entries until the next client command.
- `wrong-backoff-hint` gives the same behavior, because the leader steps back one entry at a time anyway.
- `append-reply-ignores-term` is the real gap. A reply from an earlier term of the same leader must arrive after the node leads again and after another leader cut the follower's log. No campaign hit it in 3000 seeds of the slow-network hunt. `Leader.ReplyFromAnOldTermIsIgnored` covers it.

## Why

Random campaigns only find bugs they can reach. Counting what they miss, with a list of known bugs, shows which classes of fault the generator never builds. Each gap that showed up became a change to the generator: the disk model, leader crashes, tiny batches, old retries and the two liveness checks.

## Options considered

- Compile-time mutant switches in the core: faster runs, but test hooks inside production code.
- A mutation tool such as Mull or Dextool: broader, but heavy to set up for a project of this size. The list here is small and every change has a name and a reason.
- More random seeds only: the Figure 8 mutant needs about 1.4% of seeds with the hunt settings and was never seen at 100 seeds with the old ones.

## Downsides

- The 31 changes are my own list, written after reading the core. A bug outside that list is not measured. The survival numbers say how good the campaigns are against this list only.
- The runner is not part of CI. A full run is about a minute, but it rewrites source files, so it stays a manual command.
- The Figure 8 mutant is caught at about 1 seed in 70 with the hunt settings. If the generator or the random stream changes, the default 300 seeds may stop catching it. A test of that is the mutation run itself.
- The first long run (500 seeds at scale 5) failed once for a reason that was not a bug. A leader change landed on the tick where the campaign checked. Heartbeats can be delayed up to 6 ticks against a 10-tick minimum timeout, so a healthy cluster changes leader now and then. The check now waits instead. The timeouts are tight for that network, and the liveness campaign only uses delays up to 3.
- The disk model saves at the end of each step. A real node must write before it sends messages, and the simulator does not test a crash between the write and the send.
