"""Steady-state reference metrics for the queues used in the verification study."""

from math import fsum


def queue_theory(
    arrival_rate: float, service_rate: float, servers: int | None, capacity: int | None,
) -> dict[str, float | None]:
    """Use birth-death weights, with an exact geometric tail for an unlimited queue."""
    if arrival_rate < 0 or service_rate <= 0:
        raise ValueError("Require a nonnegative arrival rate and a positive service rate")

    if servers is None:
        mean_n_s = arrival_rate / service_rate
        return {
            "lambda_i": arrival_rate, "E[n]": mean_n_s, "E[n_q]": 0.0, "E[n_s]": mean_n_s,
            "E[r]": 1 / service_rate if arrival_rate else None, "E[w]": 0.0 if arrival_rate else None,
            "X": arrival_rate, "P_block": 0.0,
            "rho": None, "U": None,
        }

    if servers < 1 or (capacity is not None and capacity < servers):
        raise ValueError("Require 1 <= servers <= capacity for a finite queue")
    weights = [1.0]
    last_state = servers if capacity is None else capacity
    for n in range(1, last_state + 1):
        # The birth rate lambda_{n-1} is the offered rate below capacity.
        mu_n = min(n, servers) * service_rate
        weights.append(weights[-1] * (arrival_rate / mu_n))

    rho = arrival_rate / (servers * service_rate)
    if capacity is None:
        if rho >= 1:
            raise ValueError("An unlimited queue requires arrival_rate < servers * service_rate")
        normalizer = fsum(weights[:-1]) + weights[-1] / (1 - rho)
        mean_n_q = weights[-1] / normalizer * rho / (1 - rho) ** 2
        blocking = 0.0
    else:
        normalizer = fsum(weights)
        blocking = weights[-1] / normalizer
        mean_n_q = fsum((n - servers) * weights[n] / normalizer for n in range(servers + 1, capacity + 1))

    throughput = arrival_rate * (1 - blocking)
    mean_n_s = throughput / service_rate
    mean_n = mean_n_q + mean_n_s
    return {
        "lambda_i": arrival_rate, "E[n]": mean_n, "E[n_q]": mean_n_q, "E[n_s]": mean_n_s,
        "E[r]": mean_n / throughput if throughput else None,
        "E[w]": mean_n_q / throughput if throughput else None, "X": throughput,
        "P_block": blocking, "rho": rho, "U": throughput / (servers * service_rate),
    }
