# 0001: The Raft core is a pure state machine

## Decision

The core takes an input and returns a list of actions. It does not read clocks, touch disk, open sockets or start threads.

## Why

Deterministic testing needs full control of time and failures. If the core calls out to a clock or a network, those calls have to be faked, and hidden state or threads make runs hard to replay. With input in and actions out, a test or the simulator controls everything, and a failing run reproduces from its seed.

## Options considered

- Callback interfaces (Transport, Storage, Clock) called by the core. Easier to read at first, but the core is harder to replay exactly.
- A single-threaded event loop that owns timers, network and disk. Simple to reason about, but the Raft logic is tied to the loop, so testing the logic alone is harder.

## Downside

The driver has more work, because it has to carry out every action in the right order. Persisting before sending is the driver's job, and a mistake there breaks safety. The simulator tests that ordering too.
