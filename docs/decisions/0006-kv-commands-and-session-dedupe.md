# 0006: Key-value commands and a session table for retries

## Decision

A client command is stored in a log entry as bytes: one type byte, the client id and sequence as 8-byte little-endian numbers, the key with a 4-byte length, then the value with a 4-byte length. The types are Put, Get and Delete. Keys and values may hold any bytes. A key is 1 to 1,024 bytes and a value is at most 1 MiB. Get and Delete must carry an empty value. The decoder rejects anything else: short input, trailing bytes, a length that points past the end, an unknown type.

The state machine applies committed entries in order. An empty command is the leader's no-op and does nothing. A command that cannot be decoded, or has client id 0 or sequence 0, is skipped and changes nothing. Every replica skips the same entries, so they stay equal.

Retries are handled inside the state machine. It keeps one session per client: the highest sequence seen and the reply it produced. A command with the same sequence returns the saved reply and does not run again. A command with a lower sequence is stale and ignored. A higher sequence runs and replaces the session. The sessions are part of the state, so they are rebuilt from the log and every replica agrees on them.

Get goes through the log like the other commands, so it is linearizable without extra work.

## Why

A client that times out will resend. Without dedupe, a resent Put can run after a later write from another client and bring back an old value. Keeping the table in the state machine means a new leader after a failover already has it, because it is built from the same log. A table kept only on the leader would be lost at failover and the retry would run twice.

A length-prefixed binary format has no escaping rules, handles any bytes and decodes with simple checks, in the same style as the WAL record format.

## Options considered

- Dedupe only on the leader in memory. Simpler, but wrong after a failover.
- No dedupe, with commands that are safe to repeat. A repeated Put can still undo a later write.
- Text commands with escaping, or Protobuf. Text needs escape rules. Protobuf adds a build step now, and gRPC is planned for Day 10.

## Downside

The session table never shrinks, so memory grows with the number of clients. The real fix is to expire idle sessions, and that must be done by a log entry so all replicas agree. Each session also keeps a copy of its last reply, which can be a large value for a Get. A client may have only one command in flight, because the table keeps only the last sequence. Reads through the log are slower than ReadIndex reads, which come on Day 10. A skipped bad command is silent, with no error reported to the client yet.
