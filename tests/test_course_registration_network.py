import unittest
from unittest.mock import patch

from bkitevsim.core import BkSysCoEventLoop, Event
from bkitevsim.queues import LadderQueue
from scenarios.course_registration_network import (
    AUDIT,
    DATABASE,
    GATEWAY,
    MAIN,
    NETWORK,
    SINK,
    NetworkConfig,
    QueueStation,
    Request,
    RequestSource,
    ResultSink,
    run_once,
    verify_event_log,
)


def register_test_requests(loop, sink, requests):
    futures = {}
    wait_for_shutdown = sink.coroutine_run

    async def register_and_wait():
        for request in requests:
            futures[request.request_id] = sink.register_request(request)
        await wait_for_shutdown()

    sink.coroutine_run = register_and_wait
    loop.register_lp(sink)
    return futures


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
        metrics = station.metrics()
        self.assertIsNone(metrics["E[r]"])
        self.assertEqual(metrics["E[w]"], 0)
        self.assertEqual(metrics["E[n_q]"], 0)

    def test_waiting_time_includes_service_started_at_horizon(self):
        config = NetworkConfig(duration=2, warmup=1)
        loop = BkSysCoEventLoop(end_time=config.duration)
        station = QueueStation(MAIN, servers=1, capacity=4, service_rate=10, next_lp=SINK, config=config)
        services = iter((1.0, 0.75, 1.0))
        station.rng.expovariate = lambda rate: next(services)
        loop.register_lp(station)
        requests = [Request(request_id, when) for request_id, when in enumerate((0.25, 0.5, 1.5, 1.75))]
        futures = register_test_requests(loop, ResultSink(config), requests)
        for request in requests:
            loop.schedule_event(Event(request.created_at, 0, MAIN, "ARRIVAL", request))

        loop.run()

        metrics = station.metrics()
        self.assertEqual(metrics["completed"], 2)
        self.assertEqual(set(station.active), {2})
        self.assertEqual([request.request_id for request in station.waiting], [3])
        self.assertIsNone(metrics["E[r]"])
        self.assertEqual(metrics["E[w]"], 0.5)
        self.assertEqual(futures[0].result().event_type, "RESPONSE")
        self.assertEqual(futures[1].result().event_type, "RESPONSE")
        self.assertTrue(futures[2].cancelled())
        self.assertTrue(futures[3].cancelled())


class EventQueueTests(unittest.TestCase):
    def test_events_remain_ordered_past_original_bucket_range(self):
        queue = LadderQueue(bucket_width=0.1, num_buckets=1024)
        for time in (205.0, 0.1, 102.5, 102.3):
            queue.push(Event(time, 0, 1, "TEST"))
        self.assertEqual([queue.pop().timestamp for _ in range(4)], [0.1, 102.3, 102.5, 205.0])


class NetworkTests(unittest.TestCase):
    def test_main_pool_parameters_leave_other_stations_unchanged(self):
        settings = {"main_probability": 0, "arrival_rate": 20, "duration": 20, "warmup": 0}
        baseline = run_once(NetworkConfig(**settings))
        varied = run_once(NetworkConfig(c=2, capacity=5, **settings))

        self.assertEqual(baseline["stages"], varied["stages"])
        self.assertEqual(baseline["blocked_by_station"], varied["blocked_by_station"])
        self.assertIn("S5 Database (M/M/1)", varied["stages"])
        finite_busy = varied["network"]["E[n_s]"] - varied["stages"]["S1 Network (M/M/inf)"]["E[n_s]"]
        self.assertAlmostEqual(varied["network"]["U"], finite_busy / 9)

    def test_network_loss_uses_rejection_time_inside_observation_window(self):
        config = NetworkConfig(duration=2, warmup=1)
        loop = BkSysCoEventLoop(end_time=config.duration)
        station = QueueStation(GATEWAY, servers=1, capacity=1, service_rate=10, next_lp=SINK, config=config)
        station.rng.expovariate = lambda rate: 3
        sink = ResultSink(config)
        loop.register_lp(station)
        times = (0.25, 0.75, 1, 1.25, 2)
        requests = [Request(request_id, 0) for request_id in range(len(times))]
        futures = register_test_requests(loop, sink, requests)
        for when, request in zip(times, requests):
            loop.schedule_event(Event(when, NETWORK, GATEWAY, "ARRIVAL", request))

        loop.run()

        self.assertEqual(station.arrivals, 2)
        self.assertEqual(station.blocked, 2)
        self.assertEqual(sink.blocked, 2)
        self.assertEqual(sink.blocked_by_station, {GATEWAY: 2})
        self.assertEqual(futures[4].result().event_type, "REJECT")
        with self.assertRaisesRegex(RuntimeError, "duplicate outcome"):
            sink.handle_event(futures[4].result())

    def test_service_completion_frees_capacity_before_same_time_arrival(self):
        config = NetworkConfig(duration=1, warmup=0)
        loop = BkSysCoEventLoop(end_time=config.duration)
        station = QueueStation(MAIN, servers=1, capacity=1, service_rate=10, next_lp=SINK, config=config)
        station.rng.expovariate = lambda rate: 1
        loop.register_lp(station)
        requests = [Request(request_id, request_id) for request_id in (0, 1)]
        register_test_requests(loop, ResultSink(config), requests)
        for request in requests:
            loop.schedule_event(Event(request.created_at, 0, MAIN, "ARRIVAL", request))

        loop.run()

        self.assertEqual(station.blocked, 0)
        self.assertEqual(station.completed, 1)
        self.assertEqual(set(station.active), {1})

    def test_worker_mode_preserves_network_metrics(self):
        config = NetworkConfig(duration=20, warmup=0, seed=7)
        self.assertEqual(run_once(config, workers=4), run_once(config))

    def test_metrics_remain_physical_on_long_run(self):
        result = run_once(NetworkConfig(duration=250, warmup=25, seed=11))
        network = result["network"]
        stages = result["stages"].values()
        self.assertEqual(network["blocked"], sum(row["blocked"] for row in stages))
        self.assertEqual(network["P_loss"], network["blocked"] / network["arrivals"])
        self.assertNotIn("P_block", network)
        for row in stages:
            self.assertEqual(row["P_block"], row["blocked"] / row["arrivals"])
            self.assertNotIn("P_loss", row)
        for row in (network, *stages):
            self.assertEqual(row["arrivals"] + row["warmup_population"],
                             row["completed"] + row["blocked"] + row["unfinished"])
            for key in ("E[n]", "E[n_q]", "E[r]", "E[w]", "X", "E[n_s]"):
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
        self.assertEqual(network["E[n_q]"], 0)
        self.assertEqual(gateway["E[n_q]"], 0)
        self.assertAlmostEqual(result["network"]["E[n]"], result["network"]["E[n_q]"] + result["network"]["E[n_s]"])

    def test_event_log_detects_wrong_route(self):
        result = run_once(NetworkConfig(duration=20, warmup=5), collect_event_log=True)
        events = result["event_log"]
        self.assertEqual(result["trace_verification"], verify_event_log(events))
        entry = next(entry for entry in events if entry["event"] == "ARRIVAL" and entry["lp_id"] == NETWORK)
        entry["lp_id"] = DATABASE
        with self.assertRaisesRegex(RuntimeError, "Invalid event sequence"):
            verify_event_log(events)

    def test_empty_network_trace_contains_five_services(self):
        def schedule_one_arrival(source, now):
            if source.next_id:
                return False
            source.emit(0.25, source.lp_id, "GENERATE")
            return True

        with patch.object(RequestSource, "_schedule_arrival", schedule_one_arrival):
            with patch("models.queueing.random.Random.expovariate", return_value=0.125):
                result = run_once(NetworkConfig(duration=1, warmup=0, main_probability=1), collect_event_log=True)

        completed_stations = [entry["lp_id"] for entry in result["event_log"] if entry["event"] == "SERVICE_DONE"]
        self.assertEqual(completed_stations, [NETWORK, GATEWAY, MAIN, DATABASE, AUDIT])
        self.assertEqual(result["network"]["E[r]"], 5 * 0.125)
        self.assertEqual(result["trace_verification"], {"requests": 1, "completed": 1, "rejected": 0, "unfinished": 0})

    def test_jackson_network_uses_unlimited_buffers(self):
        result = run_once(NetworkConfig(duration=50, warmup=10, unlimited_buffers=True, gateway_servers=1))
        self.assertEqual(result["network"]["blocked"], 0)
        self.assertEqual(result["network"]["P_loss"], 0)
        self.assertGreater(result["stages"]["S2 Gateway (M/M/n)"]["E[n_q]"], 0)


if __name__ == "__main__":
    unittest.main()
