# Benchmarking guide

These rules keep the numbers in this repo honest. They apply to showcase modules and to replays of case studies.

## 1. Fix the contract first

Write down what both designs promise before you measure anything: the outputs, the error behavior, and the durability or consistency guarantee. A speedup that weakens the contract is a different product, not a faster one. In the Order Log module, both designs acknowledge an order only after `fsync`.

## 2. Check correctness in every run

A benchmark that does not check its output can measure a bug. The Order Log benchmark reads the log back after every run and fails if an acknowledged order is missing, duplicated or changed.

## 3. Choose the load shape on purpose

- **Closed loop** — each client sends the next request when the previous one is answered. This finds the maximum throughput.
- **Open loop** — requests arrive on a fixed schedule. Measure latency from the scheduled arrival, not from the moment the request was actually sent, or a backlog will hide in the numbers.

Report both when the design changes how work queues up.

## 4. Pair the runs and alternate the order

Run before and after back to back, and swap which one goes first in every other pair. This spreads out drift from caches, thermal limits and noisy neighbors. Use at least five pairs, report the median and show the range.

## 5. Report the price

Every remodel costs something: latency at light load, memory, write amplification, complexity. Put the cost in the same table as the gain.

## 6. Know your storage

`fsync` is almost free on tmpfs and on some virtual disks that ignore flushes. On such storage, any design that saves fsync calls looks less useful than it is. Measure on the disk you care about. The Order Log benchmark takes `-dir` for that and warns when fsync looks suspiciously fast.

## 7. Publish what you measured

Commit the raw results, the summary, the machine description and the commit hash. Anyone should be able to run the same command and compare.
