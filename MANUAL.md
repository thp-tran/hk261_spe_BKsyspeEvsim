# BkiTevSim User Manual

BkiTevSim simulates queues and a course registration network. Use it to measure waiting time, response time, throughput, and request loss. Run the commands in this guide from the project folder that contains `pyproject.toml`.

## 1. Set up the project

Install `uv` and use Python 3.10 or later. The project README links to the `uv` installation guide. [Setup instructions](README.md#using-uv)

Set up the project environment with this command.

```powershell
uv sync
```

Use `uv run` before each Python command to run it in the project environment.

## 2. Choose a run mode

| Mode | Use it to |
| --- | --- |
| Standalone queue | Run one queue model or try all six models separately |
| Single network run | See how one setting behaves in the course registration network |
| Repeated network runs | Estimate average results and confidence intervals for one setting |
| Full network study | Compare all 24 settings and check which meet the performance targets |

### 2.1 Standalone queue

The example runs an M/M/1/K queue with 10 arrivals per time unit, a service rate of 12 per time unit, and space for 66 requests in total.

```powershell
uv run python -m scenarios.single_queue --model mm1k --lambda-rate 10 --mu 12 --K 66
```

| `--model` value | Queue | Servers | Total capacity |
| --- | --- | --- | --- |
| `mm1` | M/M/1 | 1 | Unlimited |
| `mm1k` | M/M/1/K | 1 | `K` |
| `mminf` | M/M/inf | Unlimited | Unlimited |
| `mmnn` | M/M/n/n | `n` | `n` |
| `mmc` | M/M/c | `c` | Unlimited |
| `mmck` | M/M/c/K | `c` | `K` |

Total capacity includes waiting requests and requests in service. In the example, `K=66` gives one place in service and 65 waiting places. With `mmnn`, a request starts service if a server is free and is rejected otherwise.

Use `--c` for the server count in `mmc` and `mmck`. Use `--n` for the server count and capacity in `mmnn`. The default values for `c`, `n`, and `K` are 2, 2, and 10.

Select `all` to run each model separately. This is the default choice.

```powershell
uv run python -m scenarios.single_queue --model all
```

### 2.2 Single network run

Requests pass through the network and gateway, then go to either the main pool or the fallback. They join at the database and finish at the audit logger. A full gateway, main pool, or fallback can reject a request.

```powershell
uv run python -m scenarios.course_registration_network --c 2 --K 10 --p 0.8
```

Here, `--c 2` sets two servers at the main pool (S3) and `--K 10` sets its total capacity to 10. `--p 0.8` sends about 80% of requests leaving the gateway to the main pool and 20% to the fallback. The fallback (S4) has one server and a total capacity of 10. The database (S5) has one server. Run the command without options to use the baseline with `c=1`, `K=10`, `p=0.8`, and four gateway servers.

### 2.3 Repeated network runs

Add `--replications` to run the same setting with different seeds. The result includes the average for each metric and an approximate 95% confidence interval for the network's `W`, `X`, and `P_block`.

```powershell
uv run python -m scenarios.course_registration_network --c 2 --K 10 --p 0.8 --replications 30
```

The program shows each interval as a half-width. For example, a mean `W` of 1.30 with a half-width of 0.04 gives an interval from 1.26 to 1.34.

### 2.4 Full network study

```powershell
uv run python -m scenarios.course_registration_study --jobs 4
```

The study tries every combination of `c` values 1 and 2, `K` values 5, 10, and 20, and `p` values 0.5, 0.7, 0.8, and 0.9. By default, it runs 24 settings with 30 measured runs and 3 pilot runs per setting. Each run ends at simulation time 1,000. `--jobs 4` allows up to four settings to run at the same time.

The pilot runs help choose the warm-up period for each setting. At the default duration, the program tries cutoffs of 0, 25, 50, 100, and 200. It picks the earliest cutoff where the mean response time at that cutoff and every later usable cutoff is within 2% of the last usable estimate. If the file shows `stability_met` as `false`, the study used the last usable cutoff.

Use this shorter run to check the command and output.

```powershell
uv run python -m scenarios.course_registration_study --duration 20 --replications 2 --pilot-replications 2 --jobs 4 --output results/study_quick.json
```

## 3. Change common options

These options apply to standalone queues and network runs. The full study sets the arrival rate and service rate for the experiment and chooses warm-up from the pilots.

| Option | Meaning | Default |
| --- | --- | --- |
| `--lambda-rate` | Average requests arriving per time unit | `8` |
| `--mu` | Service rate per server. Mean service time is `1 / mu` | `10` |
| `--duration` | Time when the simulation ends | `1000` |
| `--warmup` | Initial period before measurements begin | `100` |
| `--seed` | Random seed. Reuse it with the same settings to repeat a run | `42` |
| `--json` | Print results as JSON | Print a table |

Use `--warmup 0` to include time zero. With a positive warm-up, measurements start just after the warm-up time and include the end time. For example, `--warmup 100 --duration 1000` gives 900 time units of measurements. All times are in simulation time units.

Use `--help` to see the options for a command.

```powershell
uv run python -m scenarios.course_registration_study --help
```

## 4. Read and save results

| Metric | Meaning |
| --- | --- |
| `L` | Average number of requests waiting or in service |
| `Lq` | Average number of requests waiting |
| `W` | Average time from arrival to completion, including waiting and service |
| `Wq` | Average time spent waiting for service |
| `X` | Completed requests per time unit |
| `P_block` | Rejected requests divided by arrivals during the observation period. For the whole network, this is the loss rate |
| `U` | Share of time a server is busy. For example, `0.80` means 80% |
| `B_mean` | Average number of busy servers |

At a station, `W` uses requests that arrive and finish during the observation period. `Wq` uses requests that arrive and start service during that period. For the whole network, `Wq` is the total waiting time across all stations, averaged over requests that arrive and complete during the period. A `blocked` request was rejected. An `unfinished` request is still waiting or in service at the end. For M/M/inf, `U` is shown as `n/a` because there is no fixed server count.

To save a network run as JSON in PowerShell, use this command.

```powershell
uv run python -m scenarios.course_registration_network --json | Set-Content -Encoding utf8 network_run.json
```

The study saves directly to `results/course_registration_study.json`. Use `--output` with a new path to keep results from separate runs. The file is updated after each setting finishes. Look for `complete` to check whether all settings finished.

| Study field | What it contains |
| --- | --- |
| `warmup_selection` | The chosen cutoff and results from the pilots |
| `runs` | The seed, settings, and metrics for each measured run |
| `summary` | Average metrics, confidence interval half-widths, and target results |
| `summary.all_targets_met` | `true` when the averages meet all three targets |

The three targets are `W` at most 1.35, `X` at least 7.6, and network loss at most 1%. The study compares the averages with these limits.

## 5. Fix common problems

| Problem | What to check |
| --- | --- |
| `uv` is missing | Install `uv`, then open a new terminal and run `uv sync` |
| Python cannot find a `scenarios` module | Run the command from the folder that contains `pyproject.toml` |
| The command rejects the warm-up value | Use a warm-up of zero or more and keep it below the duration |
| The command rejects the capacity | Use `K >= c` for the M/M/c/K standalone queue or for S3 in the network |
| A delay metric is `n/a` | Check that requests reach the station and have time to start or finish service |
| The study file has not appeared | Wait for the first setting to finish. Watch the console for progress |
