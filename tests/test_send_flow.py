"""Standard-library tests for pinned/staging send, COW rewrite, recovery."""

import os
import tempfile
import unittest

import receiver_core as rc
import sim_core as sim
from transport import LocalReceiverTransport


class SendFlowTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.sender_path = os.path.join(self.tmp.name, "sender.db")
        self.receiver_path = os.path.join(self.tmp.name, "receiver.db")
        self.conn = sim.connect(self.sender_path)
        sim.init_db(self.conn)
        self.rconn = rc.connect(self.receiver_path)
        rc.init_db(self.rconn)
        self.tx = LocalReceiverTransport(self.rconn)

    def tearDown(self):
        self.conn.close()
        self.rconn.close()
        self.tmp.cleanup()

    # -- helpers -----------------------------------------------------------

    def slot(self, no):
        return dict(
            self.conn.execute("SELECT * FROM slots WHERE slot_no=?", (no,)).fetchone()
        )

    def receiver_seqs(self, uid=None):
        rows = self.tx.receiver_state()["pages"]
        if uid is not None:
            rows = [p for p in rows if p["order_uid"] == uid]
        return rows

    # -- selection / quotas ------------------------------------------------

    def test_selection_requires_one_to_four_distinct_pages(self):
        with self.assertRaises(sim.ValidationError):
            sim.create_order(self.conn, [])
        with self.assertRaises(sim.ValidationError):
            sim.create_order(self.conn, [0, 0])
        with self.assertRaises(sim.ValidationError):
            sim.create_order(self.conn, [0, 1, 2, 3, 4])
        with self.assertRaises(sim.ValidationError):
            sim.create_order(self.conn, [99])

    def test_two_quotas_reject_atomically_with_usage_unchanged(self):
        # Strict mode: four resident pages but pin cap 2 -> reject.
        with self.assertRaises(sim.ValidationError) as ctx:
            sim.create_order(
                self.conn, [0, 1, 2, 4], pin_cap=2, staging_cap=8,
                overflow_to_staging=False,
            )
        self.assertIn("固定槽额度不够", str(ctx.exception))
        self.assertEqual(
            0, self.conn.execute("SELECT COUNT(*) c FROM send_orders").fetchone()["c"]
        )
        self.assertEqual(
            0, self.conn.execute("SELECT COUNT(*) c FROM slots WHERE pinned=1").fetchone()["c"]
        )

        # Default overflow mode with insufficient staging for the extras also
        # rejects atomically: 4 residents, pin 2 -> 2 overflow + cap 0.
        with self.assertRaises(sim.ValidationError) as ctx2:
            sim.create_order(self.conn, [0, 1, 2, 4], pin_cap=2, staging_cap=0)
        self.assertIn("暂存额度不够", str(ctx2.exception))
        self.assertIsNone(sim.get_active_order(self.conn))

        # Two non-resident pages but staging cap 1 -> reject.
        before = sim.get_state(self.conn)["stats"]
        with self.assertRaises(sim.ValidationError) as ctx:
            sim.create_order(self.conn, [14, 15], pin_cap=4, staging_cap=1)
        self.assertIn("暂存额度不够", str(ctx.exception))
        after = sim.get_state(self.conn)["stats"]
        self.assertEqual(before["pinned_slots"], after["pinned_slots"])
        self.assertEqual(before["staging_used"], after["staging_used"])
        self.assertIsNone(sim.get_active_order(self.conn))

    def test_resident_overflow_is_staged_in_send_order(self):
        order = sim.create_order(self.conn, [2, 0, 1], pin_cap=1, staging_cap=2)
        # First resident in send order gets the only pin.
        self.assertEqual([2], [r["slot_no"] for r in self.conn.execute(
            "SELECT slot_no FROM slots WHERE pinned=1 ORDER BY slot_no")])
        kinds = [(i["seq"], i["source_type"]) for i in order["items"]]
        self.assertEqual(kinds, [(0, "slot"), (1, "staging"), (2, "staging")])
        reasons = [r["reason"] for r in self.conn.execute(
            "SELECT reason FROM staging_pages ORDER BY seq")]
        self.assertEqual(["resident_overflow_submit", "resident_overflow_submit"], reasons)
        # Snapshots still send correctly and completion releases everything.
        result = sim.deliver_pending(self.conn, self.tx)
        self.assertEqual("complete", result["order"]["status"])
        self.assertEqual(0, sim.staging_used(self.conn))

    def test_submit_pins_residents_and_stages_nonresidents(self):
        order = sim.create_order(self.conn, [14, 0, 15, 2], pin_cap=3, staging_cap=2)
        self.assertEqual([14, 0, 15, 2], order["page_ids"])
        sources = [(i["page_id"], i["source_type"], i["source_slot_no"]) for i in order["items"]]
        self.assertEqual(
            sources,
            [(14, "staging", None), (0, "slot", 0), (15, "staging", None), (2, "slot", 2)],
        )
        self.assertEqual([0, 2], [n for n in (0, 2) if self.slot(n)["pinned"]])
        self.assertEqual(2, sim.staging_used(self.conn, order["id"]))

    def test_only_one_outstanding_order(self):
        sim.create_order(self.conn, [0], pin_cap=1, staging_cap=0)
        with self.assertRaises(sim.ConflictError):
            sim.create_order(self.conn, [1], pin_cap=1, staging_cap=0)

    # -- snapshot / rewrite -------------------------------------------------

    def test_rewrite_keeps_submit_snapshot_but_guest_reads_new_value_cow(self):
        order = sim.create_order(self.conn, [0, 14], pin_cap=1, staging_cap=2)
        original = self.slot(0)["content"]
        self.assertIn("LIVE-P00", original)

        w = sim.guest_write(self.conn, 0, "BRAND-NEW-VALUE")
        self.assertEqual("hit_dirty_cow_staging", w["mode"])
        self.assertFalse(self.slot(0)["pinned"])  # source moved to staging
        # 1 non-resident submit row + 1 COW row.
        self.assertEqual(2, sim.staging_used(self.conn, order["id"]))
        reasons = [r["reason"] for r in self.conn.execute(
            "SELECT reason FROM staging_pages WHERE order_id=?", (order["id"],))]
        self.assertIn("cow_rewrite", reasons)

        read = sim.guest_read(self.conn, 0)
        self.assertEqual("BRAND-NEW-VALUE", read["content"])

        result = sim.deliver_pending(self.conn, self.tx)
        self.assertEqual("complete", result["order"]["status"])
        rows = {p["seq"]: p for p in self.receiver_seqs(order["order_uid"])}
        self.assertIn("LIVE-P00", rows[0]["content"])      # NIC sent old snapshot
        self.assertEqual("BRAND-NEW-VALUE", self.slot(0)["content"])

    def test_rewrite_with_full_staging_freezes_slot_and_remaps_new_value(self):
        # staging cap 0 and all selected pages resident.
        sim.create_order(self.conn, [0], pin_cap=1, staging_cap=0)
        w = sim.guest_write(self.conn, 0, "NEW-VERSION-WHEN-STAGE-FULL")
        self.assertIn(w["mode"], ("cow_frozen_remap", "cow_frozen_direct"))
        if w["mode"] == "cow_frozen_remap":
            self.assertIn(w["slot_no"], (3, 15))  # any free slot when no target active

        # Frozen slot still serves the NIC snapshot body.
        frozen = self.slot(w["frozen_slot"])
        self.assertEqual(sim.FIXED_OWNER, frozen["owner"])
        self.assertEqual(1, frozen["pinned"])
        self.assertIn("LIVE-P00", frozen["content"])

        # Guest reads the new value from the remapped slot.
        read = sim.guest_read(self.conn, 0)
        self.assertEqual("hit", read["mode"])
        self.assertEqual("NEW-VERSION-WHEN-STAGE-FULL", read["content"])

        result = sim.deliver_pending(self.conn, self.tx)
        self.assertEqual("complete", result["order"]["status"])
        self.assertEqual(0, self.slot(0)["pinned"])
        self.assertIsNone(self.slot(0)["owner"])  # NIC-only slot reclaimed on completion

    def test_nonresident_body_snapshot_then_disk_change_does_not_leak(self):
        order = sim.create_order(self.conn, [14], pin_cap=0, staging_cap=1)
        snap = order["items"][0]["snapshot_content"]
        self.assertIn("DISK-P14", snap)
        # Guest write miss has no free outside slot? slot15 IS free -> recache dirty.
        sim.guest_write(self.conn, 14, "P14-LATER-DIRTY")
        sim.deliver_pending(self.conn, self.tx)
        row = self.receiver_seqs(order["order_uid"])[0]
        self.assertIn("DISK-P14", row["content"])
        self.assertNotIn("P14-LATER-DIRTY", row["content"])

    # -- happy delivery -----------------------------------------------------

    def test_full_send_persists_in_order_then_releases_everything(self):
        order = sim.create_order(self.conn, [0, 1, 14, 2], pin_cap=3, staging_cap=1)
        result = sim.deliver_pending(self.conn, self.tx)
        self.assertEqual("complete", result["order"]["status"])

        rows = sorted(self.receiver_seqs(order["order_uid"]), key=lambda p: p["arrival_no"])
        self.assertEqual([0, 1, 2, 3], [p["seq"] for p in rows])
        self.assertEqual([0, 1, 14, 2], [p["page_id"] for p in rows])
        self.assertEqual([1, 2, 3, 4], [p["arrival_no"] for p in rows])

        self.assertEqual(0, sim.staging_used(self.conn))
        self.assertEqual(
            0, self.conn.execute("SELECT COUNT(*) c FROM slots WHERE pinned=1").fetchone()["c"]
        )
        # Guest data remains readable.
        read = sim.guest_read(self.conn, 0)
        self.assertTrue(read["content"])

    # -- crash window + restart recovery ------------------------------------

    def test_crash_after_receiver_persist_before_ack_then_reopen_recovers(self):
        order = sim.create_order(self.conn, [0, 2, 14, 15], pin_cap=2, staging_cap=4)
        sim.arm_crash(self.conn, seq=1)

        with self.assertRaises(sim.SenderCrashSimulated):
            sim.deliver_pending(self.conn, self.tx)

        # Sender only recorded seq 0; crash arm was one-shot/disarmed.
        fresh = sim.get_order(self.conn, order["id"])
        self.assertEqual([True, False, False, False], [i["acked"] for i in fresh["items"]])
        self.assertIsNone(sim.get_crash_arm(self.conn))

        # Receiver's independent volume already has seq 0 and seq 1.
        recv_seqs = {p["seq"] for p in self.receiver_seqs(order["order_uid"])}
        self.assertEqual({0, 1}, recv_seqs)

        # Simulate process restart: brand new connection to the same file.
        self.conn.close()
        sender2 = sim.connect(self.sender_path)
        sim.init_db(sender2)  # idempotent

        report = sim.recover_active_order(sender2, self.tx)
        self.assertEqual([1], report["reconciled"])
        self.assertEqual([2, 3], [d["seq"] for d in report["delivered"]])
        self.assertEqual("complete", report["status"])

        rows = sorted(self.receiver_seqs(order["order_uid"]), key=lambda p: p["seq"])
        self.assertEqual(4, len(rows))  # delivered exactly once
        self.assertEqual([0, 1, 2, 3], [p["seq"] for p in rows])
        self.assertTrue(all(p["duplicate_posts"] == 0 for p in rows))
        self.assertEqual(
            0, sender2.execute("SELECT COUNT(*) c FROM slots WHERE pinned=1").fetchone()["c"]
        )
        sender2.close()
        self.conn = sim.connect(self.sender_path)  # restore for tearDown close

    def test_lost_ack_redelivery_is_deduped_by_receiver(self):
        order = sim.create_order(self.conn, [0, 1], pin_cap=2, staging_cap=0)
        sim.deliver_pending(self.conn, self.tx, only_one=True)
        # Lose the ack bookkeeping while receiver already has seq 0.
        self.conn.execute(
            "UPDATE send_items SET acked=0 WHERE order_id=? AND seq=0", (order["id"],)
        )
        result = sim.deliver_pending(self.conn, self.tx)
        seq0 = next(d for d in result["delivered"] if d["seq"] == 0)
        self.assertTrue(seq0["duplicate"])
        self.assertTrue(seq0["acked"])
        self.assertEqual("complete", result["order"]["status"])

        rows = self.receiver_seqs(order["order_uid"])
        self.assertEqual(2, len(rows))
        self.assertEqual(1, next(p for p in rows if p["seq"] == 0)["duplicate_posts"])

    # -- paused receipts ----------------------------------------------------

    def test_paused_receipts_keep_pins_but_guest_and_compaction_work(self):
        self.tx.set_pause(True)
        order = sim.create_order(self.conn, [0, 1, 2], pin_cap=3, staging_cap=4)
        sent = sim.deliver_pending(self.conn, self.tx)
        self.assertTrue(all(d["ack_held"] for d in sent["delivered"]))
        active = sim.get_active_order(self.conn)
        self.assertEqual(0, active["acked_count"])
        self.assertEqual(
            3, self.conn.execute("SELECT COUNT(*) c FROM slots WHERE pinned=1").fetchone()["c"]
        )

        # Guest rewrite still completes (COW into remaining staging).
        w = sim.guest_write(self.conn, 0, "DURING-WAIT")
        self.assertEqual("hit_dirty_cow_staging", w["mode"])
        self.assertEqual("DURING-WAIT", sim.guest_read(self.conn, 0)["content"])

        # Compaction still completes: transfer remaining pinned bodies to
        # staging then free target 0..3 and allocate to the new VM.
        batch = sim.create_batch(
            self.conn, 0, stage_quota=3, move_quota=1, writeback_quota=2, run_now=True
        )
        self.assertEqual("allocated", batch["status"])

        # Resume receipts; reconciliation finalizes the order.
        self.tx.set_pause(False)
        poll = sim.poll_receipts(self.conn, self.tx)
        self.assertEqual([0, 1, 2], poll["newly_acked"])
        self.assertIsNotNone(poll["finalized"])
        self.assertIsNone(sim.get_active_order(self.conn))
        self.assertEqual(0, sim.staging_used(self.conn))

    # -- compaction + writeback failure rollback ----------------------------

    def test_writeback_failure_rolls_back_compaction_and_send_occupancy(self):
        order = sim.create_order(self.conn, [0, 1, 2], pin_cap=3, staging_cap=4)
        batch = sim.create_batch(
            self.conn, 0, stage_quota=3, move_quota=1, writeback_quota=2,
            fail_on_writeback_index=1,
        )
        with self.assertRaises(sim.BatchRolledBack):
            sim.execute_batch(self.conn, batch["id"])

        # Send occupancy is back to pre-batch: all sources are slots, no
        # compaction staging rows, pins restored.
        fresh = sim.get_order(self.conn, order["id"])
        self.assertTrue(all(i["source_type"] == "slot" for i in fresh["items"]))
        self.assertEqual(0, sim.staging_used(self.conn, order["id"]))
        self.assertEqual(
            [0, 1, 2],
            [r["slot_no"] for r in self.conn.execute(
                "SELECT slot_no FROM slots WHERE pinned=1 ORDER BY slot_no")],
        )
        self.assertIsNone(self.slot(15)["owner"])
        self.assertIn("LIVE-P00", self.slot(0)["content"])

        # Clear fault and retry: transfer + move/writeback succeeds.
        batch = sim.execute_batch(self.conn, batch["id"], clear_fault=True)
        self.assertEqual("allocated", batch["status"])
        self.assertEqual(3, batch["result"]["actual_stage_transfers"])

        # NIC still sends the correct submit snapshots from staging.
        result = sim.deliver_pending(self.conn, self.tx)
        self.assertEqual("complete", result["order"]["status"])
        bodies = {p["seq"]: p["content"] for p in self.receiver_seqs(order["order_uid"])}
        self.assertIn("LIVE-P00", bodies[0])
        self.assertIn("DISK-P01", bodies[1])
        self.assertIn("LIVE-P02", bodies[2])

    def test_full_staging_cap_blocks_transfer_and_keeps_slots_pinned(self):
        # P14 immediately consumes the only staging slot; P0/P1 stay pinned.
        sim.create_order(self.conn, [0, 1, 14], pin_cap=2, staging_cap=1)
        plan = sim.compute_plan(self.conn, 0, stage_quota=4, move_quota=1, writeback_quota=1)
        self.assertEqual(0, plan["stage_budget"])
        self.assertGreaterEqual(plan["deferred_pinned"], 2)
        self.assertFalse(plan["target_will_be_full"])

        batch = sim.create_batch(self.conn, 0, 0, 1, stage_quota=4, run_now=True)
        self.assertEqual("applied", batch["status"])
        self.assertEqual(1, batch["result"]["actual_writebacks"])  # P2 written back
        self.assertEqual(0, batch["result"]["actual_moves"])
        self.assertEqual(
            [0, 1],
            [r["slot_no"] for r in self.conn.execute(
                "SELECT slot_no FROM slots WHERE pinned=1 ORDER BY slot_no")],
        )

    def test_reject_then_state_page_still_works(self):
        with self.assertRaises(sim.ValidationError):
            sim.create_order(self.conn, [14], pin_cap=1, staging_cap=0)
        state = sim.get_state(self.conn)
        self.assertIsNone(state["active_order"])
        self.assertEqual(16, len(state["slots"]))


if __name__ == "__main__":
    unittest.main()
