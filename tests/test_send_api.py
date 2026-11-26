"""Flask/HTTP tests for the send drill; receiver is an in-process separate DB."""

import importlib.util
import tempfile
import unittest
from pathlib import Path

import receiver_core as rc
from transport import LocalReceiverTransport

flask_spec = importlib.util.find_spec("flask")
if flask_spec:
    import app as flask_app
else:
    flask_app = None


@unittest.skipUnless(flask_app is not None, "Flask is not installed")
class SendApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "sender_api.db")
        self.rconn = rc.connect(str(Path(self.tmp.name) / "receiver_api.db"))
        rc.init_db(self.rconn)
        self.tx = LocalReceiverTransport(self.rconn)

        flask_app.app.config.update(
            TESTING=True, DB_PATH=self.db_path, HARD_CRASH=False
        )
        self._orig_receiver = flask_app.receiver
        flask_app.receiver = lambda timeout=5.0: self.tx
        self.client = flask_app.app.test_client()

    def tearDown(self):
        with flask_app.app.app_context():
            db = flask_app.g.pop("db", None)
            if db is not None:
                db.close()
        flask_app.receiver = self._orig_receiver
        self.rconn.close()
        self.tmp.cleanup()

    def test_index_shows_required_panels(self):
        html = self.client.get("/").data.decode()
        for token in (
            "按发送顺序", "固定槽数上限", "槽外暂存页数上限", "实收顺序",
            "固定槽与槽外暂存用量", "整理", "来宾按页号读写", "接收端",
        ):
            self.assertIn(token, html, token)

    def test_order_send_and_receiver_state_over_http(self):
        resp = self.client.post(
            "/api/orders",
            json={"page_ids": [0, 2, 14], "pin_cap": 2, "staging_cap": 1},
        )
        self.assertEqual(201, resp.status_code)
        uid = resp.json["order"]["order_uid"]

        sent = self.client.post("/api/orders/current/send", json={})
        self.assertEqual(200, sent.status_code)
        self.assertEqual("complete", sent.json["order"]["status"])

        state = self.client.get("/api/state").json
        self.assertTrue(state["receiver"]["connected"])
        self.assertEqual(3, state["receiver"]["stats"]["delivered_pages"])
        self.assertEqual(0, state["stats"]["pinned_slots"])
        self.assertEqual(0, state["stats"]["staging_used"])
        self.assertEqual(
            [0, 1, 2], [p["seq"] for p in state["receiver"]["pages"]]
        )
        self.assertTrue(all(p["order_uid"] == uid for p in state["receiver"]["pages"]))

    def test_quota_rejection_over_http_is_400_and_unchanged(self):
        resp = self.client.post(
            "/api/orders", json={"page_ids": [14, 15], "staging_cap": 1}
        )
        self.assertEqual(400, resp.status_code)
        self.assertIn("暂存额度不够", resp.json["error"])
        state = self.client.get("/api/state").json
        self.assertFalse(state["stats"]["order_active"])
        self.assertEqual(0, state["stats"]["staging_used"])

    def test_rewrite_after_submit_sends_old_body_over_http(self):
        self.client.post("/api/orders", json={"page_ids": [0], "pin_cap": 1})
        w = self.client.post(
            "/api/guest/write", json={"page_id": 0, "content": "HTTP-NEW-VALUE"}
        )
        self.assertEqual(200, w.status_code)
        sent = self.client.post("/api/orders/current/send", json={})
        self.assertEqual("complete", sent.json["order"]["status"])
        page = self.tx.receiver_state()["pages"][0]
        self.assertIn("LIVE-P00", page["content"])
        read = self.client.post("/api/guest/read", json={"page_id": 0})
        self.assertIn("HTTP-NEW-VALUE", read.json["content"])

    def test_compaction_writeback_failure_returns_409_and_rolls_back_staging(self):
        self.client.post("/api/orders", json={"page_ids": [0, 1, 2], "pin_cap": 3})
        created = self.client.post(
            "/api/compactions",
            json={
                "target_start": 0, "stage_quota": 3, "move_quota": 1,
                "writeback_quota": 1, "fail_on_writeback_index": 1,
            },
        )
        bid = created.json["batch"]["id"]
        failed = self.client.post(f"/api/compactions/{bid}/execute", json={})
        self.assertEqual(409, failed.status_code)
        self.assertEqual("rolled_back", failed.json["status"])
        state = failed.json["state"]
        self.assertEqual(3, state["stats"]["pinned_slots"])
        self.assertEqual(0, state["stats"]["staging_used"])
        self.assertTrue(all(i["source_type"] == "slot" for i in
                            state["active_order"]["items"]))

        retried = self.client.post(
            f"/api/batches/{bid}/resume", json={"clear_fault": True}
        )
        self.assertEqual(200, retried.status_code)
        self.assertEqual("allocated", retried.json["batch"]["status"])

    def test_crash_window_http_500_leaves_sender_unacked_receiver_persisted(self):
        self.client.post(
            "/api/orders", json={"page_ids": [0, 1, 14], "pin_cap": 2, "staging_cap": 1}
        )
        arm = self.client.post("/api/crash/arm", json={"seq": 1})
        self.assertEqual(200, arm.status_code)
        crashed = self.client.post("/api/orders/current/send", json={})
        self.assertEqual(500, crashed.status_code)
        self.assertEqual("SenderCrashSimulated", crashed.json["kind"])

        state = self.client.get("/api/state").json
        items = state["active_order"]["items"]
        self.assertEqual([True, False, False], [i["acked"] for i in items])
        # Receiver independent store has seq 0 and seq 1 persisted.
        seqs = {p["seq"] for p in self.tx.receiver_state()["pages"]}
        self.assertEqual({0, 1}, seqs)

        # Recovery endpoint reconciles and sends the rest.
        rec = self.client.post("/api/recover", json={})
        self.assertEqual(200, rec.status_code)
        self.assertEqual("complete", rec.json["status"])
        self.assertEqual(3, len(self.tx.receiver_state()["pages"]))

    def test_pause_acks_endpoint_and_poll(self):
        self.client.post("/api/receiver/acks", json={"paused": True})
        self.client.post("/api/orders", json={"page_ids": [0], "pin_cap": 1})
        sent = self.client.post("/api/orders/current/send", json={})
        self.assertTrue(sent.json["delivered"][0]["ack_held"])
        self.assertEqual(0, self.client.get("/api/state").json["stats"]["order_acked"])

        self.client.post("/api/receiver/acks", json={"paused": False})
        poll = self.client.post("/api/orders/current/poll", json={})
        self.assertEqual([0], poll.json["newly_acked"])
        self.assertEqual("complete", poll.json["order"]["status"])

    def test_html_form_flow_with_redirects(self):
        create = self.client.post(
            "/ui/orders",
            data={"page_ids": "0, 1", "pin_cap": "2", "staging_cap": "1"},
        )
        self.assertEqual(302, create.status_code)
        done = self.client.post("/ui/order/send", data={"mode": "all"},
                                follow_redirects=True)
        self.assertEqual(200, done.status_code)
        self.assertIn("收齐全部回执", done.data.decode())


if __name__ == "__main__":
    unittest.main()
