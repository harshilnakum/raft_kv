# Devlog

## Day 1, Dec 17

- Set up CMake, GoogleTest, clang-format and CI.
- Wrote the design doc and two decision records.
- Built the WAL record format: encode, decode, CRC32C.
- Tests check the standard CRC32C value, round trips, torn tails, and that every single flipped bit is detected.
- Next: append and replay on a real file, then persistent term, vote and log.
