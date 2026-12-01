# BkiTevSim User Manual

BkiTevSim simulates queues and a course registration network. Use it to measure waiting time, response time, throughput, and request loss. Run the commands in this guide from the project folder that contains `pyproject.toml`.

## 1. Choose a run mode

| Mode               | Use it to                                                            |
| ------------------ | -------------------------------------------------------------------- |
| Standalone queue   | Run one queue model or try all six models separately                 |
| Single network run | See how one setting behaves in the course registration network       |
| Full network study | Compare all 24 settings and check which meet the performance targets |

### 1.1 Standalone queue

The example runs an M/M/1/K queue with 10 arrivals per time unit, a service rate of 12 per time unit, and space for 66 requests in total.

```powershell
uv run python -m scenarios.single_queue --model mm1k --lambda-rate 10 --mu 12 --K 66
```

| `--model` value | Queue   | Servers   | Total capacity |
| --------------- | ------- | --------- | -------------- |
| `mm1`           | M/M/1   | 1         | Unlimited      |
| `mm1k`          | M/M/1/K | 1         | `K`            |
| `mminf`         | M/M/inf | Unlimited | Unlimited      |
| `mmnn`          | M/M/n/n | `n`       | `n`            |
| `mmc`           | M/M/c   | `c`       | Unlimited      |
| `mmck`          | M/M/c/K | `c`       | `K`            |

Total capacity includes waiting requests and requests in service. In the example, `K=66` gives one place in service and 65 waiting places. With `mmnn`, a request starts service if a server is free and is rejected otherwise.

Use `--c` for the server count in `mmc` and `mmck`. Use `--n` for the server count and capacity in `mmnn`. The default values for `c`, `n`, and `K` are 2, 2, and 10. To match the M/M/4/4 reference in Table 8 of the report, add `--n 4`.

Select `all` to run each model separately. This is the default choice.

```powershell
python -m scenarios.single_queue --model all
```

### 1.2 Single network run

Requests pass through the network and gateway, then go to either the main pool or the fallback. They join at the database and finish at the audit logger. A full gateway, main pool, or fallback can reject a request.

```powershell
python -m scenarios.course_registration_network --c 2 --K 10 --p 0.8
```

Here, `--c 2` sets two servers at the main pool (S3) and `--K 10` sets its total capacity to 10. `--p 0.8` sends about 80% of requests leaving the gateway to the main pool and 20% to the fallback. The fallback (S4) has one server and a total capacity of 10. The database (S5) has one server. Run the command without options to use the baseline with `c=1`, `K=10`, `p=0.8`, and four gateway servers.

### 1.3 Full network study

```powershell
python -m scenarios.course_registration_study --jobs 4
```

The study tries every combination of `c` values 1 and 2, `K` values 5, 10, and 20, and `p` values 0.5, 0.7, 0.8, and 0.9. By default, it runs 24 settings with 30 measured runs and 3 pilot runs per setting. Each run ends at simulation time 1,000.

The pilot runs help choose the warm-up period for each setting. At the default duration, the program tries cutoffs of 0, 25, 50, 100, and 200. It picks the earliest cutoff where the mean response time at that cutoff and every later usable cutoff is within 2% of the last usable estimate. If the file shows `stability_met` as `false`, the study used the last usable cutoff.

Use this shorter run to check the command and output.

```powershell
python -m scenarios.course_registration_study --duration 20 --replications 2 --pilot-replications 2 --jobs 4 --output results/study_quick.json
```

## 2. Change common options

These options apply to standalone queues and network runs. The full study sets the arrival rate and service rate for the experiment and chooses warm-up from the pilots.

| Option          | Meaning                                                      | Default       |
| --------------- | ------------------------------------------------------------ | ------------- |
| `--alpha`       | External arrival rate $\alpha$ for a network run             | `8`           |
| `--lambda-rate` | Arrival rate $\lambda$ for a standalone queue                | `8`           |
| `--mu`          | Service rate per server. Mean service time is `1 / mu`       | `10`          |
| `--c2`          | Gateway servers $c_2$ for a network run                      | `4`           |
| `--n`           | Servers and capacity of the standalone `mmnn` queue          | `2`           |
| `--duration`    | Time when the simulation ends                                | `1000`        |
| `--warmup`      | Initial period before measurements begin                     | `100`         |
| `--seed`        | Random seed. Reuse it with the same settings to repeat a run | `42`          |
| `--json`        | Print results as JSON                                        | Print a table |

Use `--warmup 0` to include time zero. With a positive warm-up, measurements start just after the warm-up time and include the end time. For example, `--warmup 100 --duration 1000` gives 900 time units of measurements. All times are in simulation time units.

Use `--help` to see the options for a command.

```powershell
python -m scenarios.course_registration_study --help
```

## 3. Read and save results

The station row identifies the index $i$. For example, `E[r]` in row S3 is $E[r_3]$.

| Metric    | Meaning                                                                   |
| --------- | ------------------------------------------------------------------------- |
| `E[n]`    | Average number of requests waiting or in service                          |
| `E[n_q]`  | Average number of requests waiting                                        |
| `E[r]`    | Average time from arrival to completion, including waiting and service    |
| `E[w]`    | Average time spent waiting for service                                    |
| `X`       | Completed requests per time unit                                          |
| `P_block` | Rejections divided by arrivals at a station during the observation period |
| `P_loss`  | Rejections divided by external arrivals during the observation period     |
| `U`       | Share of time a server is busy. For example, `0.80` means 80%             |
| `E[n_s]`  | Average number of busy servers                                            |

## 4. Run test for verification

Network conservation:

```powershell
python -m unittest tests.test_course_registration_network.NetworkTests.test_network_conservation -v
```

Path consistency:

```powershell
python -m unittest tests.test_course_registration_network.NetworkTests.test_path_consistency -v
```

Little's law:

```powershell
python -m unittest tests.test_course_registration_network.NetworkTests.test_littles_law -v
```
