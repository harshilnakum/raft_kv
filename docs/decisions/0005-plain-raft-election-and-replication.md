# 0005: Plain Raft election and replication, with a leader no-op

## Decision

The core follows the Raft paper. A node that times out adds one to its term, votes for itself and asks for votes. It wins with a majority of the whole cluster, itself included. A vote is granted only for the current term, once per term, and only to a candidate whose log is at least as up to date. Up to date means a higher last term, or an equal last term and an equal or longer log.

A new leader appends one empty entry in its own term and sends it at once. It commits an entry only when a majority holds it and the entry is from its own term. Older entries commit behind it.

A follower that rejects an append sends a hint, the last index it could match. The leader backs up to the hint in one step instead of one entry at a time. Updates that arrive late or twice never move the leader's match index backwards and never cut a follower's log unless an entry really conflicts.

A node with no peers wins its own election at once.

There is no PreVote. A node that was cut off keeps raising its term, and when it returns it forces the leader to step down.

## Why

Plain Raft is the version an interviewer expects to hear explained. The rules that look small are the ones that keep data safe. The up-to-date vote rule stops a stale node from winning and erasing committed entries. The current-term rule, with the leader no-op, avoids the case in the paper where an old entry looks committed and is later overwritten. The hint makes recovery of a far-behind follower fast.

## Options considered

- PreVote, as in etcd, so a returning node cannot disturb a healthy leader. More message types and state. Left as a later fix that the simulator can justify with a before and after result.
- Back up one entry per reply. Simpler, but slow for a follower that is far behind.
- No leader no-op. Smaller, but a new leader could not commit old entries until a client wrote something.

## Downside

A cut-off node disturbs the cluster when it comes back, until PreVote exists. The core has no snapshots or log compaction. Membership is fixed. Reads are not handled yet, so a read still needs a log entry or the ReadIndex work planned for Day 10. The core trusts the driver to save term, vote and entries before sending messages.
