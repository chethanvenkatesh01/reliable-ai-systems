import unittest

import concurrent_delivery as lab


class ConcurrentDeliveryTests(unittest.TestCase):
    def test_batch_partition_and_fault_plan(self):
        batches = lab.first_batches(4, "mixed_faults")
        events = [e for batch in batches for e in batch]
        self.assertEqual(len(events), 32)
        self.assertEqual(len({e["id"] for e in events}), 32)
        self.assertEqual([batch[-1]["fault"] for batch in batches], list(lab.MIXED_FAULTS))
        self.assertTrue(all(e["fault"] == "none" for b in batches for e in b[:-1]))
        self.assertEqual([lab.expected_exit(b) for b in batches], [97, 97, 97, 0])

    def test_invalid_parameters(self):
        with self.assertRaises(ValueError):
            lab.first_batches(20, "normal")
        with self.assertRaises(ValueError):
            lab.first_batches(2, "random_fault")
        with self.assertRaises(ValueError):
            lab.source_events(10000)

    def test_atomic_concurrent_recovery(self):
        row = lab.matrix_trial("atomic", 2, "mixed_faults")
        self.assertTrue(row["full_invariant_holds"])
        self.assertEqual(row["observed_counter_error"], 0)
        self.assertEqual(row["initial_phase"]["exit_codes"], [97, 97])
        self.assertEqual(row["initial_state"]["ledger_count"], 14)
        self.assertTrue(row["duplicate_storm_stable"])
        self.assertEqual(row["duplicate_phase"]["reported_duplicates"], 32)

    def test_concurrent_split_controls(self):
        incomplete = sum(b[-1]["amount"] for b in lab.first_batches(2, "mixed_faults"))
        marker = lab.matrix_trial("marker_first", 2, "mixed_faults")
        effect = lab.matrix_trial("effect_first", 2, "mixed_faults")
        self.assertEqual(marker["observed_counter_error"], -incomplete)
        self.assertEqual(effect["observed_counter_error"], incomplete)
        for row in (marker, effect):
            self.assertFalse(row["full_invariant_holds"])
            self.assertTrue(row["exact_ledger_match"])
            self.assertTrue(row["prediction_matches"])

    def test_colliding_first_arrivals(self):
        row = lab.first_delivery_collision(4)
        self.assertTrue(row["full_invariant_holds"])
        self.assertEqual(row["reported_applied"], 8)
        self.assertEqual(row["reported_duplicates"], 24)

    def test_lock_contention_and_recovery(self):
        row = lab.lock_probe()
        self.assertTrue(row["lock_refused"])
        self.assertEqual(row["retry_status"], "applied")
        self.assertTrue(row["full_invariant_holds"])

    def test_projection_keeps_semantics(self):
        value = {"elapsed_seconds": 5, "runtime": {}, "r": [{"wait_seconds": 0.1, "invariant": True}]}
        self.assertEqual(lab.semantic_projection(value), {"r": [{"invariant": True}]})


if __name__ == "__main__":
    unittest.main()
