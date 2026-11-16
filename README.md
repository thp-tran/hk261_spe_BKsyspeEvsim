# BkSys - BkiTevSim Simulation Framework

**BkiTevSim - System Performance Evaluation Simulation for Course CO3007**

---

## Overview

BkitEvsim is a simulation framework designed for system performance evaluation and simulation. Built for HCMC University of Technology (VNU-HCM) Course CO3007, this framework provides both synchronous and coroutine-based simulation capabilities with multiple dispatcher options.

## Using uv

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) if it is not already available. From the project root, run:

```bash
uv sync
uv run python -m scenarios.coroutine_network_sim
uv run python -m apps.distributed_sequential_app
uv run python -m apps.synchronous_sequential_app
```

## Course registration queueing network

The six-station scenario runs on the existing coroutine event loop:

```text
Clients -> S1 Network (M/M/inf) -> S2 Gateway (M/M/n/n) -> Router
    -> S3 Main pool (M/M/c/K) ----\
    -> S4 Fallback (M/M/1/K) -----+-> S5 Database (M/M/c)
                                     -> S6 Audit logger (M/M/1) -> Response
```

The router sends each admitted request to S3 with probability `p` and to S4
with probability `1-p`. A full S2, S3, or S4 rejects the request. The S4 route
is a probabilistic secondary path, not an overflow retry from a full S3.

Run the requested baseline:

```bash
uv run python -m scenarios.course_registration_network
uv run python -m scenarios.course_registration_network --replications 30 --json
```

The baseline uses `c=1`, `K=10`, `lambda=8`, and `mu=10` per server at **each**
station. The original Phase 1 report does not specify gateway server count or
routing probability for this network, so the scenario explicitly assumes
`n=4` and `p=0.8`. Change them with `--n` and `--p`. Other options include
`--duration`, `--warmup`, `--seed`, `--c`, `--K`, `--lambda-rate`, and `--mu`.
All rates use the same simulation-time unit. The finite capacities include
requests in service and waiting. A seeded Poisson source creates arrivals;
each service duration is sampled independently from an exponential law.
Only the external source is explicitly Poisson. After loss and routing,
downstream arrival streams need not be exactly Poisson; their metrics are
estimated by the network simulation rather than single-queue formulas.

The output reports `L`, `Lq`, `W`, `Wq`, `X`, `P_block`, `U`, and `B_mean` for
each station and the network. `L`, `Lq`, and `B_mean` are time averages over
`[warmup, duration]`; `W` and `Wq` use completed requests that entered the
scope during that window. `X` counts completions per observed time unit and
`P_block` divides rejections by offered arrivals. S1 has no defined utilization
percentage, so its `U` is `n/a`. Network `U` is the average utilization of
finite workers S2-S6; network `B_mean` includes all six stations.
Requests still in the system at the horizon are counted as unfinished, rather
than assigned a zero response time. The `--replications` option changes the
seed for each run and reports mean metrics plus 95% confidence interval
half-widths for network `W`, `X`, and `P_block`.

Run the network checks with:

```bash
uv run python -m unittest discover -s tests
```

`uv sync` creates the local `.venv` environment from `pyproject.toml` and `uv.lock`. The project currently has no third-party dependencies. To add one later, use `uv add <package>`; to remove it, use `uv remove <package>`. Commit `pyproject.toml` and `uv.lock` so everyone uses the same resolved dependencies. Keep `.venv` and Python caches out of Git.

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
