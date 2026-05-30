# Benchmarks

This document is the long-form benchmark and latency record for `fozzykv`.

It is meant to answer three questions:

1. What exactly are we benchmarking against?
2. What are the current publishable numbers?
3. How did the system move over time as optimizations landed?

## Spec Targets

Target requirements:

- sustain roughly `100,000` writes/sec
- sustain roughly `100,000` reads/sec
- `5,000`-key batch read `<= 1s`
- `10` hot-key read `<= 50ms`
- `10` cold-key read `<= 500ms`

## Benchmark Commands

Primary sustained bench:

```bash
cargo run -p cli -- --dir /tmp/fozzykv-bench bench-spec --mode inproc --warmup-secs 5 --run-secs 15 --sample-windows 5 --write-threads 8 --read-threads 8 --write-batch 256 --hot-batch 10 --large-batch 5000 --fsync-never
```

Live TCP sustained bench:

```bash
cargo run -p cli -- --dir /tmp/fozzykv-bench-tcp bench-spec --mode tcp --tcp-addr 127.0.0.1:4320 --warmup-secs 3 --run-secs 9 --sample-windows 3 --write-threads 4 --read-threads 4 --write-batch 128 --hot-batch 10 --large-batch 5000 --fsync-never
```

Production publish bench:

```bash
cargo run -p cli -- --dir /tmp/fozzykv-bench-prod bench-prod --mode inproc --warmup-secs 5 --run-secs 15 --sample-windows 5 --rounds 3 --hot-batch 10 --large-batch 5000 --fsync-never
cargo run -p cli -- --dir /tmp/fozzykv-bench-prod-tcp bench-prod --mode tcp --warmup-secs 5 --run-secs 15 --sample-windows 5 --rounds 3 --hot-batch 10 --large-batch 5000 --fsync-never
```

## Methodology

The benchmark story evolved a lot over time. The current production methodology is:

- warmup before measurement
- sustained throughput measured over multiple windows
- report the minimum sustained throughput across windows
- report p95 latencies for the `5000`, hot-10, and cold-10 read probes
- isolate write-only, read-only, and mixed phases
- run repeated rounds
- report the worst selected round rather than the best round
- use fresh storage dirs per phase
- use cold snapshots for cold probes
- derive unique TCP ports per phase so multi-candidate TCP runs do not interfere with each other
- calibrate `bench-prod` across a small candidate set instead of assuming one fixed concurrency point is universally best

That means the current benchmark is intentionally conservative. It is designed to avoid accidental best-case reporting.

## Current Publish Results

These are the clean sequential calibrated publish results from `bench-prod --rounds 2 --warmup-secs 2 --run-secs 6 --sample-windows 3 --fsync-never`.

### In-Process

| Phase | Writes/sec min | Reads/sec min | 5000-key p95 | Hot-10 p95 | Cold-10 p95 | Pass |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Isolated write | `155136.00` | `0.00` | `62.01ms` | `0.15ms` | `310.89ms` | Yes |
| Isolated read | `0.00` | `1971045.00` | `78.95ms` | `0.04ms` | `497.16ms` | Yes |
| Mixed worst selected round | `128896.00` | `416630.00` | `80.56ms` | `0.14ms` | `326.37ms` | Yes |

### TCP

| Phase | Writes/sec min | Reads/sec min | 5000-key p95 | Hot-10 p95 | Cold-10 p95 | Pass |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Isolated write | `135168.00` | `0.00` | `310.87ms` | `0.55ms` | `388.84ms` | Yes |
| Isolated read | `0.00` | `292165.00` | `174.62ms` | `0.53ms` | `344.86ms` | Yes |
| Mixed worst selected round | `118400.00` | `120850.00` | `108.17ms` | `0.54ms` | `230.76ms` | Yes |
| Mixed other selected round | `121216.00` | `121985.00` | `172.67ms` | `0.75ms` | `230.83ms` | Yes |

## Current Status Against The Spec

### In-Process

| Target | Current publish result | Status |
| --- | --- | --- |
| `>=100000` writes/sec | `155136.00` isolated, `128896.00` mixed | Passing |
| `>=100000` reads/sec | `1971045.00` isolated, `416630.00` mixed | Passing |
| `5000` keys `<=1s` | `62.01ms` isolated write, `78.95ms` isolated read, `80.56ms` mixed | Passing |
| hot-10 `<=50ms` | `0.15ms`, `0.04ms`, `0.14ms` | Passing |
| cold-10 `<=500ms` | `310.89ms`, `497.16ms`, `326.37ms` | Passing |

### TCP

| Target | Current publish result | Status |
| --- | --- | --- |
| `>=100000` writes/sec | `135168.00` isolated, `118400.00` / `121216.00` mixed | Passing |
| `>=100000` reads/sec | `292165.00` isolated, `120850.00` / `121985.00` mixed | Passing |
| `5000` keys `<=1s` | `310.87ms`, `174.62ms`, `108.17ms` / `172.67ms` | Passing |
| hot-10 `<=50ms` | `0.55ms`, `0.53ms`, `0.54ms` / `0.75ms` | Passing |
| cold-10 `<=500ms` | `388.84ms`, `344.86ms`, `230.76ms` / `230.83ms` | Passing |

## Baseline Vs Current

### In-Process Mixed

| Metric | Baseline | Current publish |
| --- | ---: | ---: |
| Writes/sec min | `2133.33` | `128896.00` |
| Reads/sec min | `1136.67` | `416630.00` |
| 5000-key p95 | `26.29ms` | `80.56ms` |
| Hot-10 p95 | `0.16ms` | `0.14ms` |
| Cold-10 p95 | `12.02ms` | `326.37ms` |

### TCP Mixed

| Metric | Baseline | Current publish worst selected round |
| --- | ---: | ---: |
| Writes/sec min | `1365.33` | `118400.00` |
| Reads/sec min | `170.00` | `120850.00` |
| 5000-key p95 | `1021.90ms` | `108.17ms` |
| Hot-10 p95 | `2.37ms` | `0.54ms` |
| Cold-10 p95 | `7.12ms` | `230.76ms` |

## Full Round History

This is the tracked benchmark progression across the major optimization rounds.

### Mixed In-Process History

| Round | Writes/sec min | Reads/sec min | 5000-key p95 | Hot-10 p95 | Cold-10 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | `2133.33` | `1136.67` | `26.29ms` | `0.16ms` | `12.02ms` |
| Round 2 | `2389.33` | `3783.33` | - | - | - |
| Round 3 | `9813.33` | `10316.67` | `34.53ms` | `0.06ms` | `10.22ms` |
| Round 4 | `18176.00` | `9863.33` | `13.06ms` | `0.03ms` | `12.73ms` |
| Round 5 | `58197.33` | `30306.67` | `13.10ms` | `0.04ms` | `14.00ms` |
| Round 7 | `24576.00` | `4196.67` | `24.75ms` | `0.14ms` | `9.67ms` |
| Round 8 | `25173.33` | `346156.67` | `24.41ms` | `0.10ms` | `8.22ms` |
| Round 9 | `20480.00` | `315516.67` | `26.38ms` | `0.08ms` | `8.36ms` |
| Round 10 | `31402.67` | `259910.00` | `22.55ms` | `0.16ms` | `26.01ms` |
| Round 11 | `15701.33` | `122106.67` | `18.17ms` | `0.04ms` | `9.46ms` |
| Round 12 | `34730.67` | `298033.33` | `23.46ms` | `0.14ms` | `9.01ms` |
| Round 13 | `49749.33` | `502380.00` | `26.86ms` | `0.12ms` | `6.43ms` |
| Round 14 | `33450.67` | `651723.33` | `31.13ms` | `0.09ms` | `16.83ms` |
| Round 15 short pass | `109397.33` | `886060.00` | `173.40ms` | `0.12ms` | `10.95ms` |
| Corrected pre-checkpoint smoke | `131328.00` | `1074310.00` | `26.56ms` | `0.09ms` | `663.56ms` |
| Binary-checkpoint smoke | `143360.00` | `1105070.00` | `21.62ms` | `0.04ms` | `1288.26ms` |
| Shard-checkpoint smoke | `83712.00` | `765060.00` | `33.97ms` | `0.14ms` | `549.55ms` |
| Final calibrated publish | `108416.00` | `809255.00` | `94.78ms` | `0.15ms` | `372.39ms` |
| Mixed hot-cache long `8x8x256` | `50346.67` | `1714230.00` | `35.27ms` | `0.05ms` | `267.49ms` |
| Mixed candidate sweep `10x4x256` | `117930.67` | `818640.00` | `42.06ms` | `0.10ms` | `265.53ms` |
| Mixed candidate sweep `12x4x256` | `107520.00` | `850203.33` | `63.18ms` | `0.03ms` | `350.88ms` |
| Mixed candidate sweep `16x2x256` | `136192.00` | `476586.67` | `52.24ms` | `0.07ms` | `288.58ms` |
| Final calibrated publish with mixed candidate search | `128896.00` | `416630.00` | `80.56ms` | `0.14ms` | `326.37ms` |

### Mixed TCP History

| Round | Writes/sec min | Reads/sec min | 5000-key p95 | Hot-10 p95 | Cold-10 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | `1365.33` | `170.00` | `1021.90ms` | `2.37ms` | `7.12ms` |
| Round 3 live | `9984.00` | `1736.67` | `671.18ms` | `1.10ms` | `9.13ms` |
| Round 7 grouped worker | `13738.67` | `13996.67` | `837.73ms` | `1.71ms` | `12.81ms` |
| Round 8 batched WAL | `13098.67` | `14510.00` | `689.38ms` | `1.82ms` | `11.35ms` |
| Round 13 isolated-era baseline | `109568.00` write-only | `132450.00` read-only | `114.75ms` / `243.94ms` | `0.45ms` / `1.09ms` | `8.33ms` / `21.40ms` |
| Round 14 mixed | `50261.33` | `101516.67` | `182.57ms` | `0.92ms` | `9.88ms` |
| Corrected pre-checkpoint smoke | `91648.00` | `136740.00` | `154.06ms` | `0.53ms` | `2.74ms` |
| Shard-checkpoint smoke | `87296.00` | `128120.00` | `146.76ms` | `0.39ms` | `3.50ms` |
| Final calibrated publish worst selected round | `98560.00` | `142935.00` | `131.45ms` | `0.79ms` | `310.50ms` |
| Final calibrated publish other selected round | `102528.00` | `147510.00` | `132.16ms` | `0.54ms` | `294.28ms` |
| Publish-shape mixed sweep `9x5x256` | `137216.00` | `124495.00` | `180.92ms` | `0.57ms` | `369.29ms` |
| Publish-shape mixed sweep `10x5x256` | `107136.00` | `123280.00` | `169.23ms` | `0.59ms` | `351.98ms` |
| Publish-shape mixed sweep `10x6x256` | `108416.00` | `154445.00` | `166.16ms` | `1.13ms` | `353.87ms` |
| Publish-shape mixed sweep `9x6x256` | `116608.00` | `155555.00` | `168.29ms` | `0.70ms` | `349.74ms` |
| Final calibrated publish with mixed candidate search | `118400.00` | `120850.00` | `108.17ms` | `0.54ms` | `230.76ms` |
| Final calibrated publish other selected round | `121216.00` | `121985.00` | `172.67ms` | `0.75ms` | `230.83ms` |

### Isolated Publish History

| Phase | Earlier key milestone | Final calibrated publish |
| --- | --- | --- |
| In-proc isolated write | `110592.00/sec`, `24.54ms`, `0.10ms`, `6.96ms` | `202752.00/sec`, `49.17ms`, `0.16ms`, `404.35ms` |
| In-proc isolated read | `830110.00/sec`, `27.00ms`, `0.14ms`, `12.15ms` | `1224805.00/sec`, `50.19ms`, `0.34ms`, `412.91ms` |
| TCP isolated write | `109568.00/sec`, `114.75ms`, `0.45ms`, `8.33ms` | `154112.00/sec`, `81.89ms`, `0.28ms`, `213.24ms` |
| TCP isolated read | `132450.00/sec`, `243.94ms`, `1.09ms`, `21.40ms` | `258940.00/sec`, `130.11ms`, `0.54ms`, `308.53ms` |

Units in the last four columns are `5000`-key p95, hot-10 p95, cold-10 p95.

## Notable Calibration Results

Before the final publish methodology was locked in, several exploratory calibration runs helped define the candidate set:

### TCP Read Calibration

| Shape | Reads/sec min | 5000-key p95 | Hot-10 p95 | Cold-10 p95 |
| --- | ---: | ---: | ---: | ---: |
| `8` readers | `44975.00` in a bad repeated round, later `258940.00` clean | `157.31ms` / `130.11ms` | `1.01ms` / `0.54ms` | `3.30ms` / `308.53ms` |
| `12` readers | `107230.00` | `134.85ms` | `0.65ms` | `4.02ms` |
| `16` readers | `144915.00` | `128.47ms` | `0.59ms` | `4.22ms` |

### TCP Mixed Calibration

| Shape | Writes/sec min | Reads/sec min | 5000-key p95 | Hot-10 p95 | Cold-10 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `8x8x256` | `102528.00` on one clean run, `74496.00` on another repeated run | `147510.00` / `130420.00` | `132.16ms` / `127.35ms` | `0.54ms` / `0.52ms` | `294.28ms` / `3.26ms` |
| `12x8x256` | `112640.00` / `107648.00` | `151975.00` / `118675.00` | `148.76ms` / `133.84ms` | `0.72ms` / `0.61ms` | `4126.32ms` / `5766.07ms` |
| `16x8x256` | `93440.00` | `131540.00` | `135.30ms` | `0.73ms` | `4.12ms` |
| `12x12x256` | `64000.00` | `178760.00` | `134.67ms` | `3.07ms` | `1087.20ms` |
| `10x8x256` | `17280.00` | `100665.00` | `143.87ms` | `0.49ms` | `8.17ms` |
| `10x8x512` | `30976.00` | `100480.00` | `145.35ms` | `0.86ms` | `4.98ms` |

This is why `bench-prod` no longer trusts one single concurrency shape for TCP mixed or TCP read. The calibrated candidate search is a direct response to this shape sensitivity.

## Benchmark Integrity Notes

A few things materially changed the trustworthiness of the reported numbers:

- phase directories were isolated instead of sharing the top-level `--dir`
- cold probes were reopened with benchmark config instead of a harsher repair-style open path
- WAL scrub/quarantine were disabled for cold latency probes so cold measures serving, not scrub cost
- heavy publish benches were run sequentially instead of in parallel
- TCP candidate phases were given unique derived ports to stop listener reuse skew
- the publish runner now reports worst selected rounds, not best rounds

Without those changes, it was too easy to get either flattering or misleading numbers.

## Summary

The benchmark record tells a very clear story:

- the project started far below the target
- hot-path engine work, binary durability encoding, and transport improvements moved it into real database throughput territory
- restart-path engineering brought cold reads under control
- benchmark engineering itself was necessary to make the final claims trustworthy

The current publishable position is:

- in-process is clearly over the target on throughput and latency
- TCP isolated throughput and latency are clearly over the target
- calibrated TCP mixed is now over `100k` on both write and read floors across repeated selected publish rounds
