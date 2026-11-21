import unittest

from bkitevsim.core import BkSysCoEventLoop, Event
from bkitevsim.queues import LadderQueue
from scenarios.course_registration_network import (
    DATABASE,
    GATEWAY,
    MAIN,
    NETWORK,
    SINK,
    NetworkConfig,
    QueueStation,
    Request,
    ResultSink,
    run_once,
)


class QueueStationTests(unittest.TestCase):
    def test_finite_capacity_counts_service_and_waiting(self):
        config = NetworkConfig(duration=2, warmup=0)
        station = QueueStation(MAIN, servers=1, capacity=2, service_rate=10, next_lp=DATABASE, config=config)
        outgoing = []
        station.emit = lambda when, receiver, kind, payload=None: outgoing.append((when, receiver, kind, payload))
        requests = [Request(i, 0.1 * i) for i in range(3)]
        for i, request in enumerate(requests):
            station.handle_event(Event(0.1 * i, 0, MAIN, "ARRIVAL", request))

        self.assertEqual(len(station.active), 1)
        self.assertEqual(len(station.waiting), 1)
        self.assertEqual(station.blocked, 1)
        self.assertEqual([event[2] for event in outgoing].count("REJECT"), 1)

        station.handle_event(Event(0.5, MAIN, MAIN, "SERVICE_DONE", requests[0]))
        self.assertIn(requests[1].request_id, station.active)
        self.assertEqual(len(station.waiting), 0)
        self.assertAlmostEqual(requests[1].total_wait, 0.4)

    def test_loss_station_never_queues(self):
        config = NetworkConfig(duration=2, warmup=0)
        station = QueueStation(GATEWAY, servers=2, capacity=2, service_rate=10, next_lp=DATABASE, config=config)
        station.emit = lambda *args: None
        for i in range(3):
            station.handle_event(Event(0.1 * i, 0, GATEWAY, "ARRIVAL", Request(i, 0.1 * i)))
        self.assertEqual(len(station.active), 2)
        self.assertEqual(len(station.waiting), 0)
        self.assertEqual(station.blocked, 1)

    def test_infinite_server_starts_every_arrival(self):
        config = NetworkConfig(duration=2, warmup=0)
        station = QueueStation(NETWORK, servers=None, capacity=None, service_rate=10, next_lp=GATEWAY, config=config)
        station.emit = lambda *args: None
        for i in range(20):
            station.handle_event(Event(0.01 * i, 0, NETWORK, "ARRIVAL", Request(i, 0.01 * i)))
        self.assertEqual(len(station.active), 20)
        self.assertEqual(len(station.waiting), 0)
        self.assertEqual(station.metrics()["Wq"], None)  # No departure cohort yet.
        self.assertEqual(station.metrics()["Lq"], 0)


class EventQueueTests(unittest.TestCase):
    def test_events_remain_ordered_past_original_bucket_range(self):
        queue = LadderQueue(bucket_width=0.1, num_buckets=1024)
        for time in (205.0, 0.1, 102.5, 102.3):
            queue.push(Event(time, 0, 1, "TEST"))
        self.assertEqual([queue.pop().timestamp for _ in range(4)], [0.1, 102.3, 102.5, 205.0])


class NetworkTests(unittest.TestCase):
    def test_service_completion_frees_capacity_before_same_time_arrival(self):
        config = NetworkConfig(duration=1, warmup=0)
        loop = BkSysCoEventLoop(end_time=config.duration)
        station = QueueStation(MAIN, servers=1, capacity=1, service_rate=10, next_lp=SINK, config=config)
        station.rng.expovariate = lambda rate: 1
        loop.register_lp(station)
        loop.register_lp(ResultSink(config))
        for request_id in (0, 1):
            loop.schedule_event(Event(request_id, 0, MAIN, "ARRIVAL", Request(request_id, request_id)))

        loop.run()

        self.assertEqual(station.blocked, 0)
        self.assertEqual(station.completed, 1)
        self.assertEqual(set(station.active), {1})

    def test_worker_mode_preserves_network_metrics(self):
        config = NetworkConfig(duration=20, warmup=0, seed=7)
        self.assertEqual(run_once(config, workers=4), run_once(config))

    def test_metrics_remain_physical_on_long_run(self):
        result = run_once(NetworkConfig(duration=250, warmup=25, seed=11))
        for row in (result["network"], *result["stages"].values()):
            for key in ("L", "Lq", "W", "Wq", "X", "P_block", "B_mean"):
                if row[key] is not None:
                    self.assertGreaterEqual(row[key], 0, key)
            if row["U"] is not None:
                self.assertGreaterEqual(row["U"], 0)
                self.assertLessEqual(row["U"], 1)

    def test_router_endpoints(self):
        fallback_only = run_once(NetworkConfig(main_probability=0, duration=20, warmup=0))
        main_only = run_once(NetworkConfig(main_probability=1, duration=20, warmup=0))
        self.assertEqual(fallback_only["stages"]["S3 Main pool (M/M/c/K)"]["arrivals"], 0)
        self.assertEqual(main_only["stages"]["S4 Fallback (M/M/1/K)"]["arrivals"], 0)

    def test_request_accounting_and_stage_connections(self):
        result = run_once(NetworkConfig(duration=100, warmup=0, seed=7))
        stages = list(result["stages"].values())
        network, gateway, main, fallback, database, audit = stages
        self.assertEqual(result["network"]["arrivals"],
                         result["network"]["completed"] + result["network"]["blocked"] + result["network"]["unfinished"])
        self.assertEqual(gateway["arrivals"], network["completed"])
        self.assertEqual(main["arrivals"] + fallback["arrivals"], gateway["completed"])
        self.assertEqual(database["arrivals"], main["completed"] + fallback["completed"])
        self.assertEqual(audit["arrivals"], database["completed"])
        self.assertEqual(result["network"]["completed"], audit["completed"])
        self.assertEqual(network["Lq"], 0)
        self.assertEqual(gateway["Lq"], 0)
        self.assertAlmostEqual(result["network"]["L"], result["network"]["Lq"] + result["network"]["B_mean"])


if __name__ == "__main__":
    unittest.main()
