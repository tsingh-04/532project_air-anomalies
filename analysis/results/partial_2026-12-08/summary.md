# Results summary

Warm-up dropped: first 10 s of every run. Values are the median over repeats,
with the range (min–max) in brackets. Latency in ms; rates in messages/second.

## Latency: passthrough_latency

| Parallelism | Rate | Repeats | p50 | p95 | p99 | max | Drop/order check |
|---|---|---|---|---|---|---|---|
| 1 | 500 | 1 | 7.1 | 7.8 | 8.1 | 26.9 | PASS |
| 1 | 2,000 | 1 | 4.9 | 7.9 | 8.8 | 37.6 | PASS |
| 1 | 8,000 | 1 | 4.6 | 7.2 | 8.0 | 19.9 | PASS |
| 2 | 500 | 1 | 7.4 | 8.2 | 8.5 | 36.1 | PASS |

