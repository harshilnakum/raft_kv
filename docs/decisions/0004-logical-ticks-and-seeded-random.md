# 0004: Logical ticks and a core-owned seeded random generator

## Decision

The core has no clock. The caller sends a tick, and the core counts them. A follower starts an election after it has waited a set number of quiet ticks. That number is drawn between 10 and 20 ticks each time the timer resets.

The core owns a small random generator, splitmix64, and the seed comes from the config. The core never asks the system for random numbers.

## Why

Raft needs randomized timeouts so that two nodes rarely start an election at the same moment. A real clock and a system random source would make every run different. A failed test could not be replayed.

With ticks and a seed, the same seed and the same inputs give the same run. The simulator on Day 6 can then replay any failure exactly. In the real server a timer thread sends one tick every 10 ms or so.

Splitmix64 is written by hand because the standard distributions can give different results on different compilers and platforms. The tests pin the first values of the sequence.

## Options considered

- Pass the current time in every input. More like real life, but the core then has to compare times, and tests must build timestamps.
- Take the random timeout from the driver. Keeps the core free of random code, but the driver then needs a seed per node and the core cannot reset its own timer.
- Use std::mt19937 with std::uniform_int_distribution. The engine is portable but the distribution is not.

## Downside

The modulo step in the range function has a tiny bias. For a range of 11 values out of 2^64 it is far too small to matter. The tick length is chosen by the driver, so a wrong tick length can make the timeout too short for the network, and the core cannot detect that.
