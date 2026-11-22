# Evaluation of the Course Registration Network

The network model completed the 24-setting study. 14 settings met all three targets based on their mean results. The baseline exceeded the limits for response time and loss. The request log and the comparisons with queueing theory check the behavior of the simulator under the workload defined in Phase 1.

## Request handling and conservation

The client creates one future when each request enters the network. A completion or rejection resolves that future once. A second outcome for the same request raises an error. Futures for unfinished requests are cancelled after the last events at the end of the run.

At the network and at each station, the simulator checks this count at the end of every run.

```text
Population at warm-up + arrivals = completions + rejections + final population
```

The observation window excludes the warm-up boundary when warm-up is positive. The population at warm-up includes every request still present after events at that boundary. The final population includes requests waiting or in service at the end.

The sample run used seed 42, warm-up 5, and end time 20. The log checks the order of entries, arrivals, service starts, service completions, and outcomes for each request. It covers 164 entries, including 147 completions, 3 rejections, and 14 unfinished requests. The observation-window counts balance as `13 + 116 = 114 + 1 + 14`. A separate test sends one request through an empty network with five fixed service times of 0.125 each and checks that it completes in 0.625 time units. [Sample event log](results/course_registration_event_log.json)

## Comparison with queueing theory

The reference values were calculated from the queueing formulas used in the Phase 1 report. The intervals use the mean and standard deviation across independent runs with the normal approximation for 95% confidence. Each table cell with two values shows the simulation mean first and the theory value second. [Full comparisons, intervals, and seeds](results/course_registration_verification.json)

### Table 3 baseline network

The baseline uses 30 runs from the factorial study with `c = 1`, `K = 10`, `p = 0.8`, warm-up 0, and end time 1,000. All 11 exact reference values at S1 and S2 fall inside their 95% intervals. S3 through S6 use the traffic rates from the preceding stages as a decomposition approximation.

| Station         | Arrivals per unit |             L |               W |             X |        Blocking |               U |
| --------------- | ----------------: | ------------: | --------------: | ------------: | --------------: | --------------: |
| S1 Network      |     8.016 / 8.000 | 0.803 / 0.800 | 0.1002 / 0.1000 | 8.016 / 8.000 |         0% / 0% |             n/a |
| S2 Gateway      |     8.016 / 8.000 | 0.796 / 0.794 | 0.1001 / 0.1000 | 7.956 / 7.939 | 0.735% / 0.768% | 19.91% / 19.85% |
| S3 Main pool    |     6.365 / 6.351 | 1.651 / 1.665 | 0.2604 / 0.2632 | 6.340 / 6.326 | 0.368% / 0.392% | 63.31% / 63.26% |
| S4 Fallback     |     1.591 / 1.588 | 0.189 / 0.189 | 0.1191 / 0.1189 | 1.591 / 1.588 |  0% / <0.00001% | 15.91% / 15.88% |
| S5 Database     |     7.931 / 7.914 | 3.700 / 3.793 | 0.4665 / 0.4793 | 7.928 / 7.914 |         0% / 0% | 79.17% / 79.14% |
| S6 Audit logger |     7.928 / 7.914 | 3.900 / 3.793 | 0.4918 / 0.4793 | 7.924 / 7.914 |         0% / 0% | 79.20% / 79.14% |

Mean response time at every station is within 2.7% of its reference value. The end-to-end response time is 1.3906 in the simulation and 1.3929 in the approximation. Network loss is 1.027% in the simulation and 1.079% in the approximation. The S3 blocking estimate differs from its approximation by 0.024 percentage points, or 6.1% relative to the reference. S4 recorded zero rejections, consistent with the very low loss estimated for that station.

### Table 8 standalone queues

Each model used 30 runs, warm-up 100, and end time 1,000. Seventeen of the 21 exact reference values were inside the initial 95% intervals.

| Queue    |               L |               W |               X |          Blocking |
| -------- | --------------: | --------------: | --------------: | ----------------: |
| M/M/1    | 3.8612 / 4.0000 | 0.4848 / 0.5000 | 7.9614 / 8.0000 |               n/a |
| M/M/1/10 | 2.9874 / 2.9663 | 0.3807 / 0.3797 | 7.8431 / 7.8121 | 2.4222% / 2.3493% |
| M/M/inf  | 0.7994 / 0.8000 | 0.0999 / 0.1000 | 8.0022 / 8.0000 |               n/a |
| M/M/4/4  | 0.7932 / 0.7939 | 0.1000 / 0.1000 | 7.9287 / 7.9386 | 0.7479% / 0.7679% |
| M/M/2    | 0.9575 / 0.9524 | 0.1194 / 0.1190 | 8.0160 / 8.0000 |               n/a |
| M/M/2/10 | 0.9550 / 0.9517 | 0.1191 / 0.1190 | 8.0140 / 7.9993 | 0.0079% / 0.0090% |

The four reference values outside the initial intervals were `L`, `W`, and `X` for M/M/1 and `X` for M/M/1/10. The largest difference among those four was 3.47% for mean system population `L` in M/M/1. The `L`, `W`, and `X` estimates from one queue use the same set of runs and are related.

A follow-up used 30 new runs per affected queue, warm-up 100, and end time 4,000. Six of the seven reference values for these two queues fell inside the new intervals.

| Initially missed metric | Theory | Follow-up mean | Follow-up 95% interval |
| ----------------------- | -----: | -------------: | ---------------------: |
| M/M/1 L                 | 4.0000 |         3.9806 |       [3.9060, 4.0552] |
| M/M/1 W                 | 0.5000 |         0.4984 |       [0.4895, 0.5074] |
| M/M/1 X                 | 8.0000 |         7.9833 |       [7.9699, 7.9968] |
| M/M/1/10 X              | 7.8121 |         7.8068 |       [7.7920, 7.8216] |

The M/M/1 throughput reference remained outside its interval by a small margin. In those runs, the measured arrival rate averaged 7.9834 and the change in population averaged 0.00004 requests per unit time. Their difference gives the observed throughput of 7.9833. This agrees with the request counts in the simulation and is about 0.21% below the steady-state reference of 8.0000.

### Table 9 Jackson network

This network uses unlimited waiting space at S2, S3, and S4 and keeps the same servers, routing, and service rates as the baseline. It used 30 runs with warm-up 100 and end time 1,000. All 27 comparisons were inside their 95% intervals, including the additional checks of total throughput and loss.

| Station         | Arrivals per unit |               L |               W |               U |
| --------------- | ----------------: | --------------: | --------------: | --------------: |
| S1 Network      |     7.991 / 8.000 |   0.800 / 0.800 | 0.1001 / 0.1000 |             n/a |
| S2 Gateway      |     7.991 / 8.000 |   0.801 / 0.802 | 0.1002 / 0.1003 | 19.96% / 20.00% |
| S3 Main pool    |     6.390 / 6.400 |   1.802 / 1.778 | 0.2818 / 0.2778 | 64.04% / 64.00% |
| S4 Fallback     |     1.601 / 1.600 |   0.188 / 0.190 | 0.1174 / 0.1190 | 15.86% / 16.00% |
| S5 Database     |     7.992 / 8.000 |   3.990 / 4.000 | 0.4990 / 0.5000 | 80.10% / 80.00% |
| S6 Audit logger |     7.992 / 8.000 |   4.052 / 4.000 | 0.5067 / 0.5000 | 80.27% / 80.00% |
| Whole network   |               n/a | 11.633 / 11.571 | 1.4548 / 1.4463 |             n/a |

The network response time interval was `[1.4211, 1.4884]`. Throughput was 7.991 compared with 8.000 in theory, and the measured loss rate was zero.

## Factorial experiment

The study varied the number of S3 servers (`c`), S3 capacity (`K`), and the probability of routing a request to S3 (`p`). It used 30 measured runs and three pilot runs per setting. Each run ended at time 1,000. The arrival rate, service rate per server, and gateway size were fixed at 8, 10, and 4. The warm-up check used a 2% tolerance for the pilot mean response time. It selected 0 for 19 settings, 50 for three settings, and 100 for two settings. [Study data and seeds](results/course_registration_study.json)

![Response time, throughput, and loss by routing probability, main-pool capacity, and server count](results/course_registration_study.svg)

The dashed lines mark the targets of at most 1.35 time units for `W`, at least 7.6 requests per time unit for `X`, and at most 1% loss. The error bars show approximate 95% confidence intervals from the 30 measured runs. The chart uses a logarithmic scale for loss.

| Setting                          | Mean W | Mean X | Mean loss | Targets met |
| -------------------------------- | -----: | -----: | --------: | ----------- |
| Baseline, c = 1, K = 10, p = 0.8 | 1.3906 | 7.9243 |    1.027% | Throughput  |
| c = 1, K = 10, p = 0.5           | 1.3008 | 7.9175 |    0.804% | All three   |
| c = 2, K = 10, p = 0.8           | 1.2704 | 7.9465 |    0.773% | All three   |

- **Routing.** With one server and capacity 10, changing `p` from 0.8 to 0.5 reduced mean response time from 1.3906 to 1.3008 and loss from 1.027% to 0.804%.
- **Capacity.** With `c = 1` and `p = 0.9`, increasing `K` from 5 to 20 reduced loss from 6.043% to 0.807% and raised mean response time from 1.1693 to 1.4732. More requests were admitted and could spend time waiting.
- **Servers.** Three of the 12 settings with one S3 server met all targets by their means. Eleven of the 12 settings with two S3 servers did so. The database and audit logger still accounted for about 69% of the baseline response time and were each busy about 79% of the observation period.

Two settings passed by their mean values with a 95% interval for `W` above the limit at its upper end. For `(c, K, p) = (1, 10, 0.7)`, the interval was `[1.3143, 1.3720]`. For `(1, 20, 0.5)`, it was `[1.3041, 1.3520]`. The pass count uses the means, so the report gives both intervals to show the uncertainty near the limit.

These results test the simulator under the Phase 1 workload. They describe the behavior of the model with Poisson arrivals and exponential service times. The study uses synthetic workload data.
