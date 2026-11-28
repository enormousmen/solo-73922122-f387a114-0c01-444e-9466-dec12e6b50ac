import json
import os
import tempfile
import threading
import unittest

from scheduler_core import Scheduler


class SettlementTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.bill_dir = os.path.join(self.tmp.name, "bills")
        self.s = Scheduler(
            steps_per_tick=1, save_delay_ticks=1, bill_dir=self.bill_dir
        )

    def tearDown(self):
        self.s.wait_for_bill_writes(timeout=5)
        self.tmp.cleanup()

    def _job(self, job_id):
        return self.s.jobs[job_id]

    def test_single_running_node_accrues_one_node_tick_per_tick(self):
        job = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(3)
        self.s.wait_for_bill_writes(timeout=5)

        open_records = [r for r in self.s.usage_ledger if r.bill_id is None]
        self.assertEqual(len(open_records), 3)
        self.assertTrue(all(r.node_id == "node-1" for r in open_records))
        self.assertTrue(all(r.job_id == job["id"] for r in open_records))
        self.assertEqual([r.tick for r in open_records], [1, 2, 3])

    def test_dual_tick_counts_two_node_ticks(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        b = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)
        dual = self.s.submit_job("dual", target_steps=0)
        self.s.tick(1)  # checkpoint tick, dual starts at its end
        self.assertEqual(self._job(dual["id"]).status, "running")

        self.s.tick(2)  # two dual ticks
        self.s.wait_for_bill_writes(timeout=5)
        dual_records = [r for r in self.s.usage_ledger if r.job_id == dual["id"]]
        self.assertEqual(len(dual_records), 4)  # two nodes x two ticks
        self.assertEqual(
            sorted(r.node_id for r in dual_records), ["node-1", "node-1", "node-2", "node-2"]
        )
        # The paused single jobs accrued one node-tick per running tick (ticks
        # 1,2 and the checkpoint tick 3 where saving was still in progress),
        # then nothing once they stopped and the dual ran.
        paused_records = [
            r for r in self.s.usage_ledger if r.job_id in {a["id"], b["id"]}
        ]
        self.assertEqual(len(paused_records), 6)  # 3 running ticks x 2 jobs
        self.assertTrue(all(r.tick <= 3 for r in paused_records))

    def test_save_failure_keeps_metering_but_stopped_and_reserved_do_not(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        b = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)

        # node-2's save fails: its process keeps computing and keeps accruing.
        self.s.simulate_save_failure("node-2", True)
        dual = self.s.submit_job("dual", target_steps=0)
        self.s.tick(1)
        self.assertEqual(self._job(dual["id"]).status, "start_failed")

        node2 = self.s.nodes["node-2"]
        node2_job = node2.job_id
        # Tick 3 was a "saving then failed, keep running" tick and still counted.
        n2_records = [r for r in self.s.usage_ledger if r.node_id == "node-2"]
        self.assertEqual(len(n2_records), 3)
        self.assertTrue(all(r.job_id == node2_job for r in n2_records))

        # Now let node-1 checkpoint successfully: once stopped awaiting receipt,
        # further ticks must not accrue node-ticks.
        self.s.set_hold_receipts("node-1", True)
        dual2 = self.s.submit_job("dual", target_steps=0)
        self.s.tick(1)  # save completes, node-1 stopped, receipt held
        self.assertEqual(self.s.nodes["node-1"].sim_status, "stopped")
        stopped_after = len([r for r in self.s.usage_ledger if r.node_id == "node-1"])
        self.s.tick(2)  # node-1 stays stopped; node-2 was reserved? no, dual preparing
        still = len([r for r in self.s.usage_ledger if r.node_id == "node-1"])
        self.assertEqual(stopped_after, still)

        # The reserved node-2 (idle, reserved for the preparing dual) accrues nothing.
        reserved_records_during_prep = [
            r for r in self.s.usage_ledger
            if r.node_id == "node-2" and r.tick > 3 and r.job_id != b["id"]
        ]
        self.assertEqual(reserved_records_during_prep, [])
        # Clean up so tearDown is tidy.
        self.s.end_job(dual2["id"])
        held = [rid for rid, r in self.s.receipts.items() if r.status == "held"]
        for rid in held:
            self.s.release_receipt(rid)

    def test_settle_creates_one_bill_per_job_and_persists(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)
        b = self.s.submit_job("single", pausable=False, target_steps=0)
        self.s.tick(2)
        self.s.wait_for_bill_writes(timeout=5)

        result = self.s.settle(4)
        self.assertFalse(result["empty"])
        self.assertEqual(len(result["created"]), 2)
        ids = {bill["job_id"]: bill["id"] for bill in result["created"]}
        self.assertEqual(set(ids), {a["id"], b["id"]})

        self.assertTrue(self.s.wait_for_bill_writes(timeout=5))
        for bill in self.s.bills.values():
            self.assertEqual(bill.status, "settled")
            self.assertTrue(os.path.exists(bill.file_path))
            with open(bill.file_path, encoding="utf-8") as handle:
                on_disk = json.load(handle)
            self.assertEqual(on_disk["id"], bill.id)
            self.assertEqual(on_disk["node_ticks"], bill.node_ticks)
            # The persisted file must carry the authoritative settled state.
            self.assertEqual(on_disk["status"], "settled")
            self.assertEqual(on_disk["file_path"], bill.file_path)
            self.assertIsNotNone(on_disk["settled_time"])

        # Everything up to tick 4 is now billed; open usage is zero.
        self.assertEqual(self.s._open_usage_locked(), 0)

    def test_settle_is_bounded_by_up_to_tick(self):
        self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(5)
        self.s.wait_for_bill_writes(timeout=5)

        result = self.s.settle(2)
        bill = result["created"][0]
        self.assertEqual(bill["node_ticks"], 2)
        self.s.wait_for_bill_writes(timeout=5)
        # Ticks 3..5 remain open and can be billed on a later settlement.
        later = self.s.settle(5)
        self.assertEqual(len(later["created"]), 1)
        self.assertEqual(later["created"][0]["node_ticks"], 3)
        self.s.wait_for_bill_writes(timeout=5)
        self.assertEqual(self.s._open_usage_locked(), 0)

    def test_concurrent_settlements_never_double_claim_a_node_tick(self):
        for _ in range(2):
            self.s.submit_job("single", pausable=False, target_steps=0)
        self.s.tick(4)
        self.s.wait_for_bill_writes(timeout=5)
        total_usage = len(self.s.usage_ledger)
        self.assertEqual(total_usage, 8)  # two nodes x four ticks

        results: list[dict] = []
        errors: list[Exception] = []

        def run_settle():
            try:
                results.append(self.s.settle(4))
            except Exception as exc:  # pragma: no cover - failure surfaced
                errors.append(exc)

        threads = [threading.Thread(target=run_settle) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])

        self.s.wait_for_bill_writes(timeout=5)
        created_bills = [bill for res in results for bill in res["created"]]
        # Exactly one call claims all node-ticks; the other finds nothing.
        self.assertEqual(sum(len(res["created"]) for res in results), 2)
        self.assertEqual(sum(bill["node_ticks"] for bill in created_bills), total_usage)

        # Cross-check the persisted files: each record id appears at most once.
        seen_records: set[int] = set()
        for bill in self.s.bills.values():
            self.assertEqual(bill.status, "settled")
            for item in bill.items:
                self.assertNotIn(item["record_id"], seen_records)
                seen_records.add(item["record_id"])
        self.assertEqual(len(seen_records), total_usage)

    def test_failed_write_reports_error_and_usage_stays_settleable(self):
        self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(3)
        self.s.wait_for_bill_writes(timeout=5)

        self.s.set_bill_write_failure(True)
        result = self.s.settle(3)
        bill_id = result["created"][0]["id"]
        self.assertTrue(self.s.wait_for_bill_writes(timeout=5))

        failed = self.s.bills[bill_id]
        self.assertEqual(failed.status, "failed")
        self.assertIsNotNone(failed.error)
        # No file was left behind and the usage remains open (still settleable).
        self.assertFalse(os.path.exists(os.path.join(self.bill_dir, f"{bill_id}.json")))
        self.assertEqual(self.s._open_usage_locked(), 3)

        # Retry without the failure switch: now it settles and persists.
        retry = self.s.settle(3)
        self.assertFalse(retry["empty"])
        retry_id = retry["created"][0]["id"]
        self.assertNotEqual(retry_id, bill_id)
        self.assertTrue(self.s.wait_for_bill_writes(timeout=5))
        self.assertEqual(self.s.bills[retry_id].status, "settled")
        self.assertTrue(os.path.exists(self.s.bills[retry_id].file_path))
        self.assertEqual(self.s._open_usage_locked(), 0)

    def test_empty_settlement_is_reported(self):
        self.s.tick(1)  # no jobs, no usage
        result = self.s.settle(1)
        self.assertTrue(result["empty"])
        self.assertEqual(result["created"], [])
        self.assertEqual(self.s.bills, {})

    def test_settle_rejects_future_and_non_positive_ticks(self):
        self.s.tick(2)
        with self.assertRaises(ValueError):
            self.s.settle(3)
        with self.assertRaises(ValueError):
            self.s.settle(0)

    def test_reset_waits_for_writes_advances_round_and_keeps_old_bills(self):
        self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)
        self.s.wait_for_bill_writes(timeout=5)
        result = self.s.settle(2)
        old_bill_id = result["created"][0]["id"]
        old_round = self.s.meter_round

        # reset blocks until the write finishes, then opens a new meter round.
        self.s.reset()
        self.assertTrue(self.s.wait_for_bill_writes(timeout=5))
        self.assertEqual(self.s.meter_round, old_round + 1)
        self.assertEqual(self.s.usage_ledger, [])
        self.assertEqual(self.s.tick_count, 0)

        # Old bills remain queryable and the file is still on the volume.
        self.assertIn(old_bill_id, self.s.bills)
        self.assertEqual(self.s.bills[old_bill_id].status, "settled")
        self.assertTrue(os.path.exists(self.s.bills[old_bill_id].file_path))

        # New metering belongs to the new round and can be settled independently.
        job2 = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(1)
        self.s.wait_for_bill_writes(timeout=5)
        new_result = self.s.settle(1)
        self.assertEqual(new_result["meter_round"], old_round + 1)
        new_bill = new_result["created"][0]
        self.assertEqual(new_bill["job_id"], job2["id"])
        self.assertTrue(new_bill["id"].startswith(f"B-{old_round + 1:02d}-"))
        self.s.wait_for_bill_writes(timeout=5)
        self.assertEqual(self.s.bills[new_bill["id"]].status, "settled")

    def test_bills_survive_scheduler_restart_from_volume(self):
        self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)
        result = self.s.settle(2)
        bill_id = result["created"][0]["id"]
        self.s.wait_for_bill_writes(timeout=5)
        self.assertEqual(self.s.bills[bill_id].status, "settled")

        reloaded = Scheduler(steps_per_tick=1, save_delay_ticks=1, bill_dir=self.bill_dir)
        self.assertIn(bill_id, reloaded.bills)
        restored = reloaded.bills[bill_id]
        self.assertEqual(restored.status, "settled")
        self.assertEqual(restored.node_ticks, 2)
        # A fresh scheduler without prior bills starts at round 1.
        fresh_dir = os.path.join(self.tmp.name, "fresh")
        fresh = Scheduler(bill_dir=fresh_dir)
        self.assertEqual(fresh.meter_round, 1)
        self.assertEqual(fresh.bills, {})


if __name__ == "__main__":
    unittest.main()
