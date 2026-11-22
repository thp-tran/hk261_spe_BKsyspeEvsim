# BkSys - BkiTevSim Simulation Framework

**BkiTevSim - System Performance Evaluation Simulation for Course CO3007**

---

## Overview

BkitEvsim is a simulation framework designed for system performance evaluation and simulation. Built for HCMC University of Technology (VNU-HCM) Course CO3007, this framework provides both synchronous and coroutine-based simulation capabilities with multiple dispatcher options.

## Using uv

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) if it is not already available. From the project root, run:

```bash
uv sync
uv run python -m scenarios.single_queue
uv run python -m scenarios.coroutine_network_sim
uv run python -m apps.distributed_sequential_app
uv run python -m apps.synchronous_sequential_app
```

## Standalone queueing models

Use `--model` to run a single queue under one of the six configurations.
The default, `--model all`, runs each configuration with its own queue state
and the same seed.

| Model | `--model` | Servers | Total capacity |
| --- | --- | ---: | ---: |
| M/M/1 | `mm1` | 1 | Unlimited |
| M/M/1/K | `mm1k` | 1 | `K` |
| M/M/∞ | `mminf` | Unlimited | Unlimited |
| M/M/n/n | `mmnn` | `n` | `n` |
| M/M/c | `mmc` | `c` | Unlimited |
| M/M/c/K | `mmck` | `c` | `K` |

```bash
uv run python -m scenarios.single_queue --model all
uv run python -m scenarios.single_queue --model mmck --c 3 --K 8 --json
uv run python -m scenarios.single_queue --model mmnn --n 4 --duration 50 --warmup 0
```

The models use Poisson arrivals, independent exponential service times, and
FCFS service wherever requests can wait. Capacity includes both waiting
requests and requests in service. The defaults are `lambda=8`, `mu=10` per
server, `c=2`, `n=2`, and `K=10`. Set `--lambda-rate`, `--mu`, or `--seed` to
change the workload. The default observation window is `(100, 1000]`. Set
`--duration` and `--warmup` to change it.

The output includes mean population `L`, mean queue length `Lq`, mean response
time `W`, mean waiting time `Wq`, throughput `X`, blocking probability
`P_block`, utilization `U`, and mean busy servers `B_mean`. `W` uses requests
that arrived and completed during the observation window. `Wq` uses requests
that arrived and started service during the window.
Utilization is reported as `n/a` for M/M/∞. JSON also includes the seed,
effective capacity and server count, event count, and request counts.

## Extension: Course registration queueing network

The six-station scenario runs on the coroutine event loop:

```text
Clients -> S1 Network (M/M/inf) -> S2 Gateway (M/M/n/n) -> Router
    -> S3 Main pool (M/M/c/K) ----\
    -> S4 Fallback (M/M/1/10) ----+-> S5 Database (M/M/1)
                                     -> S6 Audit logger (M/M/1) -> Response
```

The router sends each admitted request to S3 with probability `p` and to S4
with probability `1-p`. A full S2, S3, or S4 rejects the request.

Run the network extension:

```bash
uv run python -m scenarios.course_registration_network
uv run python -m scenarios.course_registration_network --replications 30 --json
```

The baseline uses `c=1`, `K=10`, `lambda=8`, and `mu=10` per server. The
default gateway has `n=4` servers and the main routing probability is `p=0.8`.
`--c` and `--K` configure S3. The fallback has one server and a total capacity
of 10, and the database has one server and an unlimited waiting queue.
Set gateway size and routing probability with `--n` and `--p`. Other options
include `--duration`, `--warmup`, `--seed`, `--lambda-rate`, and `--mu`.
All rates use the same simulation-time unit. The finite capacities include
requests in service and waiting. A seeded Poisson source creates arrivals;
each service duration is sampled independently from an exponential law.
Only the external source is explicitly Poisson. After loss and routing,
downstream arrival streams need not be exactly Poisson; their metrics are
estimated by the network simulation rather than single-queue formulas.
When a service completion and an arrival share a timestamp, the completion
has priority and frees capacity before the arrival is tested.

The output reports `L`, `Lq`, `W`, `Wq`, `X`, `P_block`, `U`, and `B_mean` for
each station and the network. `L`, `Lq`, and `B_mean` are time averages over
the observation window `(warmup, duration]`, which includes time zero when
`--warmup 0` is used. `W` uses requests that arrived and completed within the
window. Station `Wq` uses requests that arrived and started service within the
window. End-to-end `Wq` sums the waits of each request that arrived and reached
S6 completion within the window before averaging them. `X` counts completions
per observed time unit. `P_block` divides rejections that occur within the window
by the number of arrivals within it. S1 has no defined utilization
percentage, so its `U` is `n/a`. Network `U` is the average utilization of
finite workers S2-S6; network `B_mean` includes all six stations.
Requests still in the system at the horizon are counted as unfinished, rather
than assigned a zero response time. The `--replications` option changes the
seed for each run and reports mean metrics plus 95% confidence interval
half-widths for network `W`, `X`, and `P_block`.

### Factorial experiment

```bash
uv run python -m scenarios.course_registration_study --jobs 4
```

The study varies S3 servers `c={1,2}`, S3 capacity `K={5,10,20}`, and the main
routing probability `p={0.5,0.7,0.8,0.9}`. The default design runs 30 measured
replications for each of the 24 configurations, with a duration of 1,000
simulation-time units. `--jobs` runs configurations in separate processes.

Three pilot replications per configuration use seeds separate from the
measured runs. Each pilot supplies response-time observations for all candidate
cutoffs. The default cutoffs are `0`, `25`, `50`, `100`, and `200` at duration
1,000, scaled proportionally by `--duration`. The study selects the earliest
cutoff for which its mean `W` and all later usable estimates stay within 2%
of the last usable estimate. If that check fails, it uses the last usable
cutoff and records `stability_met: false` in the result. Set
`--pilot-replications`, `--warmup-candidates`, or `--warmup-tolerance` to adjust
the pilot design.

`results/course_registration_study.json` records the pilot candidates, seeds,
per-replication metrics, and summaries with approximate 95% confidence
intervals for the three network metrics. Each summary evaluates the sample
means against `W <= 1.35`, `X >= 7.6`, and `P_loss <= 0.01`. `P_loss` is the
network metric `P_block` in individual runs. The study updates the JSON after
each configuration and sets `complete` to `true` after the last one.

### Request checks and theoretical verification

The client holds a future for each request. Completion and rejection resolve
it once. At the end of each run, the network and each station check that the
population at warm-up plus observed arrivals equals observed completions,
rejections, and the final population. A traced run also checks the route and
event order of each request.

```bash
uv run python -m scenarios.course_registration_network --duration 20 --warmup 5 --event-log results/course_registration_event_log.json
uv run python -m scenarios.course_registration_verification --jobs 10
uv run python -m scenarios.course_registration_verification --follow-up-duration 4000 --seed 2027 --jobs 10
uv run --no-project --with matplotlib python -m scenarios.course_registration_charts
```

The verification command uses the baseline results from the factorial study
for Phase 1 Table 3. It runs the standalone reference queues for Table 8 and
the Jackson network for Table 9. The follow-up command repeats the standalone
cases that fell outside their initial intervals. To run the Jackson model
directly, use `uv run python -m scenarios.course_registration_network --jackson`.
See [Evaluation](EVALUATION.md) for the comparisons and the study findings.

Run the simulation checks with:

```bash
uv run python -m unittest discover -s tests
```

`uv sync` creates the local `.venv` environment from `pyproject.toml` and `uv.lock`. The project currently has no third-party dependencies. To add one later, use `uv add <package>`; to remove it, use `uv remove <package>`. Commit `pyproject.toml` and `uv.lock` so everyone uses the same resolved dependencies. Keep `.venv` and Python caches out of Git.

## Coroutine scheduling

The event queue sorts by timestamp, then by `Event.priority` (smaller numbers
first), then by insertion order. A matching `wait_for` or `wait_for_multiple`
consumes the event. If there is no matching waiter, `handle_event` receives it.
The default handler buffers the event for a later wait.

Use `wait_until` and `advance_time` for simulation delays. Event wait timeouts
use simulation time and raise `TIMEOUT_ERROR`. A matching event at the
deadline takes precedence. A timeout of zero checks the buffer immediately.
`cancel_lp` cancels a coroutine, and the scheduler cancels remaining waits
at shutdown. A send to an unknown receiver raises `CommunicationError`.

Set `workers` on `BkSysCoEventLoop` or `SimulationOptions` to enable conservative
parallel dispatch. At each timestamp and priority, the coordinator can run
handlers for distinct LPs with positive `lookahead` together. Each such handler
can access its own LP state and publish events at or after the handler's event
timestamp plus its lookahead. The coordinator joins the workers and publishes
their events in queue order before advancing time. A send before the allowed
time raises `CausalityError`. LPs with zero lookahead and coroutine continuations
run on the coordinator. The course registration CLI accepts `--workers`, and
its immediate transfers between stations use zero lookahead.

### Make targets
```bash
# Run all examples
make samples

# Run coroutine network simulation
make scenario-coroutine

# Run distributed sequential dispatcher app
make app-distributed

# Run simple synchronous app (no asyncio)
make app-synchronous
```

### Individual Example Commands
```bash
# Network simulation (coroutine-based)
python3 -m scenarios.coroutine_network_sim

# Distributed sequential dispatcher (coroutine)
python3 -m apps.distributed_sequential_app

# Synchronous sequential dispatcher (sync)
python3 -m apps.synchronous_sequential_app
```

## Usage Examples

### Creating a Synchronous LP
```python
from bkitevsim.core import Event, BkSysLogicalProcess, BkSysLogicalProcessState

class MyLP(BkSysLogicalProcess):
    def initialize(self):
        event = Event(timestamp=0.0, sender_id=self.lp_id, 
                     receiver_id=self.lp_id, event_type="COMPUTE", payload={"step": 0})
        self.send_event(event)
    
    def handle_event(self, event):
        self.local_virt_time = event.timestamp
        # Process event...
```

### Creating a Coroutine LP
```python
from bkitevsim.core import Event, BkSysCoLogicalProcess, BkSysLogicalProcessState

class MyCoLP(BkSysCoLogicalProcess):
    async def coroutine_run(self):
        event = Event(timestamp=0.0, sender_id=self.lp_id, 
                     receiver_id=self.lp_id, event_type="START", payload={})
        self.send_event(event)
        
        while self._event_loop and self._event_loop.current_time < self._event_loop.end_time:
            event = await self.wait_for("COMPUTE")
            # Process event...
            await self.advance_time(0.1)
```

## License

This project is licensed under the terms specified in [LICENSE](LICENSE) - educational use only for course CO3007 at HCMC University of Technology.

---

**Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM**

*BkitEvsim - System Performance Evaluation Simulation for Course CO3007*
