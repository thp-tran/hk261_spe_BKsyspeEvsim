from dataclasses import replace
from itertools import product
import unittest

from scenarios.course_registration_network import NetworkConfig, run_once, summarize_replications
from scenarios.course_registration_study import StudyCase, evaluate_targets, run_case, select_warmup, study_cases


class RegistrationStudyTests(unittest.TestCase):
    def test_default_design_covers_factors_with_distinct_recorded_seeds(self):
        cases = study_cases(1000, 3, 30, 42)
        expected = set(product((1, 2), (5, 10, 20), (0.5, 0.7, 0.8, 0.9)))
        self.assertEqual(len(cases), 24)
        self.assertEqual({(case.config.c, case.config.capacity, case.config.main_probability) for case in cases}, expected)
        pilot_seeds = [seed for case in cases for seed in case.pilot_seeds]
        measured_seeds = [seed for case in cases for seed in case.replication_seeds]
        self.assertEqual(len(pilot_seeds), 72)
        self.assertEqual(len(measured_seeds), 720)
        self.assertEqual(len(set(pilot_seeds + measured_seeds)), 792)
        self.assertEqual(cases, study_cases(1000, 3, 30, 42))

    def test_pilot_selects_first_stable_cutoff_or_records_fallback(self):
        candidates = (0, 25, 50, 100, 200)
        self.assertEqual(select_warmup(candidates, [1.0, 1.32, 1.42, 1.405, 1.4], 0.02), (50, True))
        self.assertEqual(select_warmup(candidates, [1.0, 1.2, 1.3, 1.4, None], 0.02), (100, False))

    def test_pilot_trace_matches_cutoff_runs_and_records_measured_seeds(self):
        config = NetworkConfig(duration=20, warmup=0)
        case = StudyCase(config, (12,), (21, 22))
        result = run_case(case, candidates=(0, 2, 4), tolerance=0.02)
        selection = result["warmup_selection"]
        for estimate in selection["candidates"]:
            cutoff_run = run_once(replace(config, warmup=estimate["warmup"], seed=12))
            self.assertAlmostEqual(estimate["E[r]"], cutoff_run["network"]["E[r]"])
            self.assertEqual(estimate["pilots"][0]["seed"], 12)
        self.assertEqual([run["config"]["seed"] for run in result["runs"]], [21, 22])
        self.assertTrue(all(run["config"]["warmup"] == selection["chosen"] for run in result["runs"]))
        self.assertEqual(result["summary"]["replications"], 2)
        self.assertIsNotNone(result["summary"]["network_95pct_halfwidth"]["E[r]"])

    def test_target_thresholds_are_inclusive(self):
        self.assertEqual(evaluate_targets({"E[r]": 1.35, "X": 7.6, "P_loss": 0.01}), {"E[r]": True, "X": True, "P_loss": True})
        self.assertEqual(evaluate_targets({"E[r]": 1.36, "X": 7.59, "P_loss": 0.011}), {"E[r]": False, "X": False, "P_loss": False})

    def test_replication_summary_accepts_legacy_metric_keys(self):
        config = NetworkConfig(duration=20, warmup=5)
        runs = [run_once(config), run_once(replace(config, seed=config.seed + 1))]
        expected = summarize_replications(config, runs)
        network = runs[0]["network"]
        network["P_block"] = network.pop("P_loss")
        for stage in runs[0]["stages"].values():
            stage["P_loss"] = stage.pop("P_block")
        for row in (network, *runs[0]["stages"].values()):
            for old, new in (("L", "E[n]"), ("Lq", "E[n_q]"), ("W", "E[r]"), ("Wq", "E[w]"), ("B_mean", "E[n_s]")):
                row[old] = row.pop(new)

        self.assertEqual(summarize_replications(config, runs), expected)
        self.assertEqual(evaluate_targets(network)["P_loss"], network["P_block"] <= 0.01)
        self.assertEqual(evaluate_targets(network)["E[r]"], network["W"] <= 1.35)
        self.assertIn("P_loss", expected["network_95pct_halfwidth"])
        self.assertNotIn("P_block", expected["network_95pct_halfwidth"])


if __name__ == "__main__":
    unittest.main()
