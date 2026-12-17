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
