#!/usr/bin/env bash
set -u
BIN=${1:-build}
WORK=$(mktemp -d)
PEERS="1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"
CLIENTS="1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203"
ADDRS="127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203"
declare -A PID
fail() { echo "FAIL: $1"; for f in "$WORK"/log*; do tail -n 3 "$f"; done; cleanup; exit 1; }
cleanup() {
  for id in 1 2 3; do
    [ -n "${PID[$id]:-}" ] && kill -9 "${PID[$id]}" 2>/dev/null
  done
  rm -rf "$WORK"
}
start() {
  "$BIN/raft_kv_node" --id "$1" --peers "$PEERS" --clients "$CLIENTS" \
    --data "$WORK/n$1" --snapshot-every 50 >"$WORK/log$1" 2>&1 &
  PID[$1]=$!
}
put() { "$BIN/raft_kv_cli" "$ADDRS" 1 put "$1" "$2" >/dev/null || fail "put $1"; }
check() {
  local got
  got=$("$BIN/raft_kv_cli" "$ADDRS" 2 get "$1" 2>&1); rc=$?
  [ $rc -eq 0 ] || fail "get $1 exit $rc: $got"
  [ "$got" = "$2" ] || fail "get $1 returned '$got', wanted '$2'"
}
for id in 1 2 3; do start "$id"; done
sleep 1
for i in $(seq 1 100); do put "a$i" "$i"; done
echo "wrote 100 keys"
for i in $(seq 1 100); do check "a$i" "$i"; done
echo "read back 100 keys"
kill -9 "${PID[1]}"; wait "${PID[1]}" 2>/dev/null
echo "killed node 1 with kill -9"
for i in $(seq 1 100); do check "a$i" "$i"; done
echo "reads after first kill ok"
for i in $(seq 1 100); do put "b$i" "$i"; done
echo "wrote 100 more keys with node 1 down"
start 1
sleep 2
put "c" "3"
echo "node 1 restarted"
kill -9 "${PID[2]}"; wait "${PID[2]}" 2>/dev/null
echo "killed node 2 with kill -9"
for i in $(seq 1 100); do check "a$i" "$i"; done
for i in $(seq 1 100); do check "b$i" "$i"; done
check c 3
echo "PASS: all 201 keys readable after two kill -9 failovers"
cleanup
