"""Steady-state reference metrics for the queues used in the verification study."""

from math import fsum


def queue_theory(
    arrival_rate: float, service_rate: float, servers: int | None, capacity: int | None,
) -> dict[str, float | None]:
    """Use birth-death weights, with an exact geometric tail for an unlimited queue."""
    if arrival_rate <= 0 or service_rate <= 0:
        raise ValueError("Reference rates must be positive")

    offered_load = arrival_rate / service_rate
    if servers is None:
        return {"arrival_rate": arrival_rate, "L": offered_load, "W": 1 / service_rate,
                "X": arrival_rate, "P_block": 0.0, "U": None}

    if servers < 1 or (capacity is not None and capacity < servers):
        raise ValueError("Require 1 <= servers <= capacity for a finite queue")
    weights = [1.0]
    last_state = servers if capacity is None else capacity
    for customers in range(1, last_state + 1):
        weights.append(weights[-1] * offered_load / min(customers, servers))

    if capacity is None:
        rho = offered_load / servers
        if rho >= 1:
            raise ValueError("An unlimited queue requires arrival_rate < servers * service_rate")
        normalizer = fsum(weights[:-1]) + weights[-1] / (1 - rho)
        queued = weights[-1] / normalizer * rho / (1 - rho) ** 2
        blocking = 0.0
    else:
        normalizer = fsum(weights)
        blocking = weights[-1] / normalizer
        queued = fsum((state - servers) * weights[state] / normalizer for state in range(servers + 1, capacity + 1))

    throughput = arrival_rate * (1 - blocking)
    busy = throughput / service_rate
    population = queued + busy
    return {"arrival_rate": arrival_rate, "L": population, "W": population / throughput, "X": throughput,
            "P_block": blocking, "U": busy / servers}
