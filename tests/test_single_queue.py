import unittest

from bkitevsim.core import BkSysCoEventLoop
from models.queueing import QueueStation
from scenarios.single_queue import CLIENT, STATION, QueueClient, QueueConfig, run_queue


class SingleQueueTests(unittest.TestCase):
    def test_all_six_models_run_with_their_own_limits(self):
        models = {
            "mm1": (1, None),
            "mm1k": (1, 4),
            "mminf": (None, None),
            "mmnn": (2, 2),
            "mmc": (3, None),
            "mmck": (3, 4),
        }
        for model, (servers, capacity) in models.items():
            with self.subTest(model=model):
                result = run_queue(QueueConfig(model=model, c=3, n=2, capacity=4, duration=20, warmup=0))
                self.assertEqual((result["servers"], result["capacity"]), (servers, capacity))
                metrics = result["metrics"]
                self.assertGreater(metrics["arrivals"], 0)
                self.assertEqual(metrics["arrivals"], metrics["completed"] + metrics["blocked"] + metrics["unfinished"])
                if capacity is None:
                    self.assertEqual(metrics["blocked"], 0)
                if model in ("mmnn", "mminf"):
                    self.assertEqual((metrics["E[n_q]"], metrics["E[w]"]), (0, 0))
                if servers is None:
                    self.assertIsNone(metrics["U"])

    def test_equivalent_models_have_matching_seeded_metrics(self):
        cases = (("mm1", "mmc", 1, 4), ("mm1k", "mmck", 1, 4), ("mmnn", "mmck", 2, 2))
        for left, right, c, capacity in cases:
            with self.subTest(models=(left, right)):
                settings = {"c": c, "n": c, "capacity": capacity, "duration": 10, "warmup": 2}
                self.assertEqual(
                    run_queue(QueueConfig(model=left, **settings))["metrics"],
                    run_queue(QueueConfig(model=right, **settings))["metrics"],
                )

    def test_fcfs_rejection_and_completion_at_the_horizon(self):
        config = QueueConfig(model="mm1k", capacity=2, duration=0.625, warmup=0)
        loop = BkSysCoEventLoop(end_time=config.duration)
        client = QueueClient(config)
        station = QueueStation(STATION, 1, 2, config.service_rate, CLIENT, config, result_lp=CLIENT)
        interarrivals = iter((0.0, 0.125, 0.0625, 0.1875, 1.0))
        services = iter((0.25, 0.25, 0.125))
        client.rng.expovariate = lambda rate: next(interarrivals)
        station.rng.expovariate = lambda rate: next(services)
        loop.register_lp(client)
        loop.register_lp(station)

        loop.run()

        self.assertEqual(client.outcomes, {"RESPONSE": 3, "REJECT": 1})
        self.assertEqual(station.response_samples, [0.25, 0.375, 0.25])
        self.assertEqual(station.wait_samples, [0.0, 0.125, 0.125])
        metrics = station.metrics()
        self.assertEqual(metrics["unfinished"], 0)
        self.assertAlmostEqual(metrics["E[n]"], 1.4)
        self.assertAlmostEqual(metrics["E[n_q]"], 0.4)
        self.assertEqual(metrics["P_block"], 0.25)

    def test_finite_capacity_must_cover_all_servers(self):
        with self.assertRaisesRegex(ValueError, "K >= c"):
            QueueConfig(model="mmck", c=4, capacity=3)


if __name__ == "__main__":
    unittest.main()
