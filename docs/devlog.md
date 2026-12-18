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
