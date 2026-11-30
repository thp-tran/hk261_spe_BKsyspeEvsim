from math import factorial
import unittest

from models.queue_theory import queue_theory
from scenarios.course_registration_network import NetworkConfig
from scenarios.course_registration_verification import network_theory


class QueueTheoryTests(unittest.TestCase):
    def test_independent_reference_models(self):
        finite = queue_theory(8, 10, 1, 10)
        self.assertAlmostEqual(finite["E[n]"], 2.96631, places=5)
        self.assertAlmostEqual(finite["P_block"], 0.02349286, places=8)
        self.assertAlmostEqual(finite["E[n]"], 8 * (1 - finite["P_block"]) * finite["E[r]"])
        self.assertAlmostEqual(finite["U"], finite["rho"] * (1 - finite["P_block"]))
        erlang_weights = [0.8 ** n / factorial(n) for n in range(5)]
        self.assertAlmostEqual(queue_theory(8, 10, 4, 4)["P_block"], erlang_weights[-1] / sum(erlang_weights))
        self.assertAlmostEqual(queue_theory(8, 10, 2, None)["E[r]"], 0.11904762, places=8)

    def test_network_references_match_report_values(self):
        _, baseline = network_theory(NetworkConfig())
        stations, jackson = network_theory(NetworkConfig(unlimited_buffers=True))
        self.assertAlmostEqual(baseline["E[r]"], 1.393, places=3)
        self.assertAlmostEqual(baseline["P_loss"], 0.01079, places=5)
        self.assertAlmostEqual(baseline["X"], 8 * (1 - baseline["P_loss"]))
        self.assertAlmostEqual(baseline["E[r_all]"], baseline["E[n]"] / 8)
        self.assertLess(baseline["E[r_all]"], baseline["E[r]"])
        self.assertAlmostEqual(jackson["E[r]"], 1.446, places=3)
        self.assertEqual(jackson["X"], 8)
        self.assertEqual(jackson["P_loss"], 0)
        self.assertAlmostEqual(jackson["E[r_all]"], jackson["E[r]"])
        self.assertAlmostEqual(stations[4]["E[r]"], 0.5)


if __name__ == "__main__":
    unittest.main()
