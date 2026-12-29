import tempfile
import unittest
from pathlib import Path

from delivery import apply, state, trial, run, FAULTS


class DeliveryTests(unittest.TestCase):
    def test_duplicate_and_payload_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            self.assertEqual(apply(db, "a", 4), "applied")
            self.assertEqual(apply(db, "a", 4), "duplicate")
            with self.assertRaises(ValueError):
                apply(db, "a", 3)
            self.assertEqual(state(db), {"counter": 4, "events": [["a", 4]]})
            self.assertEqual(apply(db, "b", 7), "applied")
            self.assertEqual(state(db), {"counter": 11, "events": [["a", 4], ["b", 7]]})

    def test_invalid_event(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "ledger.sqlite"
            with self.assertRaises(ValueError):
                apply(p, "", 1)
            with self.assertRaises(ValueError):
                apply(p, "a", False)
            with self.assertRaises(ValueError):
                apply(p, "a", -1)

    def test_atomic_all_faults(self):
        for fault in FAULTS:
            with self.subTest(fault=fault):
                self.assertTrue(trial("atomic", fault)["invariant_holds"])

    def test_marker_first_loses_update(self):
        r = trial("marker_first", "after_first_write")
        self.assertEqual(r["after_replay"], {"counter": 0, "events": [["evt-1", 11]]})
        self.assertFalse(r["invariant_holds"])

    def test_effect_first_duplicates_update(self):
        r = trial("effect_first", "after_first_write")
        self.assertEqual(r["after_replay"], {"counter": 22, "events": [["evt-1", 11]]})
        self.assertFalse(r["invariant_holds"])

    def test_experiment_expected_outcomes(self):
        r = run()
        self.assertEqual(r["trials"], 12)
        summary = {x["variant"]: x["invariant_passes"] for x in r["summary"]}
        self.assertEqual(summary, {"atomic": 4, "marker_first": 2, "effect_first": 2})


if __name__ == "__main__":
    unittest.main()
