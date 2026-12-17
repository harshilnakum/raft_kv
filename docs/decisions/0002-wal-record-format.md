# 0002: Length-prefixed WAL records with CRC32C

## Decision

Each record is length, CRC32C, type and payload, in that order, with little-endian integers.

## Why

Records have different sizes, so a length prefix is needed. A checksum over type and payload lets recovery tell a good record from a damaged one. A torn write at the end of the file shows up as a record that is shorter than its length says, and recovery drops it. A bad checksum before the end of the file is real corruption and recovery stops with an error. Records larger than 16 MiB are rejected, so a damaged length field cannot trigger a huge read.

## Options considered

- Fixed-size records. Seeking is trivial, but space is wasted and payload size is capped.
- JSON lines with a checksum. Easy to read by eye, but bigger and slower, and a torn last line needs extra handling.

## Downside

The format is binary, so debugging needs a small dump tool. Finding record number N means scanning from the start unless an index is added later.
