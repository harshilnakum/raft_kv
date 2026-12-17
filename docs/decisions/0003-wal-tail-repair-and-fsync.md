# 0003: Fsync every append, drop a bad last record only

## Decision

Every append writes the full record and calls fsync before it returns. On open, a torn last record is dropped. A last record with a bad checksum is dropped too. A bad record with more data after it stops recovery with an error.

## Why

Raft promises that a node will not forget a vote or an acknowledged entry. That only holds if the bytes are on disk before the node replies. One fsync per append is the simplest way to keep that promise.

A crash can leave the last write half done, with a full length but wrong bytes. That looks like a bad checksum, but it is not real damage. Data after a bad record is different. It proves the file kept growing, so the bad bytes are real corruption and silent repair would hide it.

## Options considered

- Group commit, one fsync for a batch of appends. Faster, but it needs batching logic and a clear rule for when to reply. Left for later.
- Fsync on a timer. Fastest, but a crash can lose entries that were already acknowledged.
- Stop on any bad checksum, even the last one. Safe, but a normal crash can then block restart by hand.

## Downside

One fsync per append limits write speed to the disk sync rate. The last-record rule can also hide real corruption that happens to hit only the final record. The open result reports a dropped tail, so a caller can log it.
