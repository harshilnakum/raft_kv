# Agent instructions

C++20, CMake, GoogleTest. Run everything through `make`.

## Commands

- Build: `make build`
- All tests: `make test`
- One test: `build/raft_kv_tests --gtest_filter=Suite.Name`
- Format: `make format`
- Format check: `make format-check`
- Full gate before a commit: `make check`

## Rules

- Never claim tests pass without running `make check` and showing its output.
- The Raft core is a pure state machine: no clocks, threads, sockets or disk inside it. Time and I/O come in through interfaces so the simulator can control them.
- Safety properties are asserted in the simulator after every step.
- Report numbers in the README only if a command in this repo produces them.
- Keep commits small, one concern each, message format `type(scope): summary`.
- Add a test with every behavior change.
