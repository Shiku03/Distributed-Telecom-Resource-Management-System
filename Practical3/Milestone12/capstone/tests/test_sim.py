"""Sanity tests for the resource-manager model. Run: python3 -m unittest discover -s tests -v"""
import math
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from rm_sim import Cfg, run  # noqa: E402

SHORT = dict(horizon_s=900.0, warmup_s=60.0)


class TestSim(unittest.TestCase):
    def test_deterministic_for_same_seed(self):
        a = run(Cfg(policy="proposed", **SHORT), 3)
        b = run(Cfg(policy="proposed", **SHORT), 3)
        self.assertEqual(a.keys(), b.keys())
        for k in a:                                 # NaN != NaN, so compare NaNs explicitly
            if isinstance(a[k], float) and math.isnan(a[k]):
                self.assertTrue(math.isnan(b[k]), k)
            else:
                self.assertEqual(a[k], b[k], k)

    def test_baseline_never_migrates_or_fails_over(self):
        r = run(Cfg(policy="baseline", **SHORT), 2)
        self.assertEqual(r["migrations"], 0)
        self.assertEqual(r["recovered"], 0)
        self.assertEqual(r["telemetry_msgs"], 0)            # no Kafka feed on the baseline

    def test_kafka_consumer_never_reads_more_than_published(self):
        r = run(Cfg(policy="kafka_view", **SHORT), 4)
        self.assertLessEqual(r["consumed_msgs"], r["telemetry_msgs"])
        self.assertGreater(r["consumed_msgs"], 0.9 * r["telemetry_msgs"])

    def test_metrics_are_in_range(self):
        for p in ("baseline", "kafka_view", "proposed"):
            r = run(Cfg(policy=p, **SHORT), 5)
            self.assertTrue(0.0 <= r["acceptance"] <= 1.0)
            self.assertTrue(0.0 <= r["qos_violation"])
            self.assertGreaterEqual(r["lost"], 0)
            if not math.isnan(r["mean_recovery_s"]):
                self.assertLess(r["mean_recovery_s"], 5.0)   # detection window is ~1.5 s

    def test_proposed_recovers_what_it_can(self):
        r = run(Cfg(policy="proposed", mtbf_s=300.0, **SHORT), 6)
        self.assertGreater(r["failures"], 0)
        self.assertGreater(r["recovered"], 0)


if __name__ == "__main__":
    unittest.main()
