import random
import unittest
from dataclasses import replace
from unittest.mock import patch

from bkitevsim.core import BkSysCoEventLoop, Event
from bkitevsim.queues import LadderQueue
from scenarios.course_registration_network import (
    AUDIT,
    DATABASE,
    FALLBACK,
    GATEWAY,
    MAIN,
    NETWORK,
    SINK,
    NetworkConfig,
    QueueStation,
    Request,
    RequestSource,
    ResultSink,
    SOURCE,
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
    def test_network_conservation(self):
        baseline = NetworkConfig(c=1, capacity=10, main_probability=0.8,
                                 duration=250, warmup=25)
        window_start = "[" if baseline.warmup == 0 else "("
        print(
            "\nNetwork conservation - baseline (c=1, K=10, p=0.8)\n"
            f"Observation window: {window_start}{baseline.warmup:g}, {baseline.duration:g}]\n"
            "Check: requests present at warm-up + new arrivals = "
            "completed + rejected + still in network",
            flush=True,
        )
        seeds = random.Random(11).sample(range(1, 2**32), 10)
        passed = 0
        for run_number, seed in enumerate(seeds, start=1):
            with self.subTest(run=run_number, seed=seed):
                result = run_once(replace(baseline, seed=seed))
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
                print(
                    f"Run {run_number:02d}/10 (seed={seed})\n"
                    f"  Present at warm-up: {network['warmup_population']:,}; "
                    f"new arrivals: {network['arrivals']:,}\n"
                    f"  Completed: {network['completed']:,}; "
                    f"rejected: {network['blocked']:,}; "
                    f"still in network: {network['unfinished']:,}\n"
                    f"  Check: {network['warmup_population']:,} + {network['arrivals']:,} = "
                    f"{network['completed']:,} + {network['blocked']:,} + "
                    f"{network['unfinished']:,} "
                    f"({network['warmup_population'] + network['arrivals']:,} = "
                    f"{network['completed'] + network['blocked'] + network['unfinished']:,}) PASS",
                    flush=True,
                )
                passed += 1
        print(f"Network conservation: {passed}/10 random runs passed", flush=True)

    def test_path_consistency(self):
        config = NetworkConfig(c=1, capacity=10, main_probability=0.8,
                               duration=50, warmup=0, seed=11)
        schedule_arrival = RequestSource._schedule_arrival

        def schedule_at_most_20(source, now):
            return source.next_id < 20 and schedule_arrival(source, now)

        with patch.object(RequestSource, "_schedule_arrival", schedule_at_most_20):
            result = run_once(config, collect_event_log=True)
        events = result["event_log"]
        counts = verify_event_log(events)
        self.assertEqual(counts["requests"], 20)
        self.assertEqual(result["trace_verification"], counts)
        self.assertEqual(counts["requests"], result["network"]["arrivals"])
        self.assertEqual(counts["completed"], result["network"]["completed"])
        self.assertEqual(counts["rejected"], result["network"]["blocked"])
        self.assertEqual(counts["unfinished"], result["network"]["unfinished"])

        sample_id = next(entry["request_id"] for entry in events if entry["event"] == "RESPONSE")
        route = [entry["lp_id"] for entry in events
                 if entry["request_id"] == sample_id and entry["event"] == "ARRIVAL"]
        self.assertIn(route, ([NETWORK, GATEWAY, MAIN, DATABASE, AUDIT],
                              [NETWORK, GATEWAY, FALLBACK, DATABASE, AUDIT]))
        station_name = {NETWORK: "S1", GATEWAY: "S2", MAIN: "S3", FALLBACK: "S4",
                        DATABASE: "S5", AUDIT: "S6"}

        terminal_events = [entry for entry in events if entry["event"] in ("RESPONSE", "REJECT")]
        self.assertEqual(len(terminal_events), len({entry["request_id"] for entry in terminal_events}))

        wrong_route = events.copy()
        route_index = next(index for index, entry in enumerate(events)
                           if entry["event"] == "ARRIVAL" and entry["lp_id"] == NETWORK)
        wrong_route[route_index] = {**events[route_index], "lp_id": DATABASE}
        with self.assertRaisesRegex(RuntimeError, "Invalid event sequence"):
            verify_event_log(wrong_route)

        wrong_time = events.copy()
        wrong_time[1] = {**events[1], "timestamp": events[0]["timestamp"] - 1}
        with self.assertRaisesRegex(RuntimeError, "timestamp moved backwards"):
            verify_event_log(wrong_time)

        duplicate_terminal = events + [{**terminal_events[0], "timestamp": events[-1]["timestamp"]}]
        with self.assertRaisesRegex(RuntimeError, "Invalid event sequence"):
            verify_event_log(duplicate_terminal)

        sink = ResultSink(config)
        loop = BkSysCoEventLoop(end_time=config.duration)
        request = Request(0, 0)
        futures = register_test_requests(loop, sink, [request])
        outcome = Event(0.1, AUDIT, SINK, "RESPONSE", request)
        loop.schedule_event(outcome)
        loop.run()
        self.assertTrue(futures[0].done())
        with self.assertRaisesRegex(RuntimeError, "duplicate outcome"):
            sink.handle_event(outcome)

        print(
            "\nPath consistency - baseline (c=1, K=10, p=0.8; duration=50; seed=11)\n"
            "Controlled trace: request source stops after 20 arrivals\n"
            f"Requests checked: {counts['requests']:,} "
            f"({counts['completed']:,} completed, {counts['rejected']:,} rejected, "
            f"{counts['unfinished']:,} unfinished)\n"
            f"Example completed request {sample_id}: "
            f"{' -> '.join(station_name[station] for station in route)}\n"
            f"Event timestamps: non-decreasing across {len(events):,} events - PASS\n"
            "Routes follow the topology - PASS\n"
            "Each finished request has one terminal outcome; duplicate future result rejected - PASS\n"
            "Corrupted route, backward timestamp, and duplicate outcome were detected - PASS",
            flush=True,
        )

        events_by_request = {}
        for entry in events:
            events_by_request.setdefault(entry["request_id"], []).append(entry)
        station_name[SOURCE] = "Source"
        print("\nEvent log grouped by request:", flush=True)
        for request_id, request_events in sorted(events_by_request.items()):
            last_event = request_events[-1]["event"]
            status = {"RESPONSE": "COMPLETED", "REJECT": "REJECTED"}.get(last_event, "UNFINISHED")
            request_route = [station_name[entry["lp_id"]] for entry in request_events
                             if entry["event"] == "ARRIVAL"]
            print(f"Request {request_id:02d} - {status} - "
                  f"{' -> '.join(request_route)}", flush=True)
            for entry in request_events:
                print(f"  t={entry['timestamp']:8.4f} | {entry['event']:<13} | "
                      f"{station_name[entry['lp_id']]}", flush=True)

if __name__ == "__main__":
    unittest.main()
