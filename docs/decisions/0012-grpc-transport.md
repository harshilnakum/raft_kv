# 0012: The gRPC transport

## Decision

**Schema.** `proto/raft.proto` has one service with one call, `Send(Envelope) returns (Ack)`. The envelope has a type enum and every field of `Message`, including `read_seq` and the snapshot. One call for every message type keeps the server small. The core already knows how to read each type.

**Conversion.** `to_proto` and `from_proto` are plain functions in `rpc_convert`. `from_proto` returns false for an unknown type and does not touch the target. The server answers that case with `INVALID_ARGUMENT` and counts it as rejected.

**Fire and forget.** The client does not wait for a reply to mean anything. Raft already survives lost, late and repeated messages, so the transport may drop them. The Ack only tells the sender that the other side took the message. A failed call is counted and forgotten.

**One worker per peer.** Each peer has its own queue and its own thread. A slow or dead peer cannot hold up the others, and `send` never blocks the Raft loop. A queue holds at most 1024 messages. When it is full, the new message is dropped. Old messages are kept, because the core resends on its own timers.

**Deadline.** Every call has a deadline, 200 ms by default. A peer that does not answer in time counts as failed.

**Size.** The server accepts up to 64 MB per message. A snapshot travels in one message. A 6 MB snapshot is tested.

**Build.** The transport sits in its own library and test binary, behind `RAFT_KV_GRPC` (default on). The main test binary does not link gRPC. CI now installs the gRPC and protobuf packages.

## Measured

- 24 new tests, 417 in total, `make check` passes.
- I tried 14 hand-made bugs in the conversion and the transport. All were caught by the end. The call deadline first survived, so I added a slow-peer test.

## Not done

- No TLS. The client uses insecure credentials. Anyone who can reach the port can send messages.
- A message goes out once. There is no retry in the transport, only the core's own resends.
- Drop-new on a full queue means a long outage loses the newest messages, not the oldest.
- One thread per peer is fine for 3 to 5 nodes. It does not scale to many.
- The transport has not run inside a real cluster yet. The node binary and the kill -9 failover test come next.
- The real server must check that the node has applied up to the read index before it answers a read.
