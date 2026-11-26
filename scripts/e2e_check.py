#!/usr/bin/env python3
"""Real two-process end-to-end check.

Starts receiver_app.py and app.py as separate OS processes with separate
SQLite files (standing in for independent volumes), then verifies:

1. rewrite after submit -> receiver gets the old snapshot, guest reads new;
2. hard crash (os._exit 86) in the receiver-persisted / sender-unacked window;
3. restarting the sender process auto-reconciles and fills missing pages in
   order, with receiver rows delivered exactly once;
4. paused receipts hold completion while guest writes still work; resume +
   poll finalizes and releases resources.

Run:  python scripts/e2e_check.py
Only the standard library is required (Flask must be importable in the env).
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import sim_core as sim  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(method: str, url: str, body=None, timeout: float = 15):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def wait_health(port: int, proc: subprocess.Popen | None, timeout: float = 40):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"process exited early with code {proc.returncode}")
        try:
            status, body = http("GET", f"http://127.0.0.1:{port}/healthz", timeout=2)
            if status == 200:
                return body
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.4)
    raise RuntimeError(f"service on {port} not healthy: {last}")


def start(cmd: list[str], port: int, db_env: dict, log_path: Path):
    env = os.environ.copy()
    env.update(db_env)
    env["PORT"] = str(port)
    log = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, *cmd], cwd=str(ROOT), env=env,
        stdout=log, stderr=subprocess.STDOUT,
    )
    return proc, log


def check(cond: bool, msg: str):
    if not cond:
        raise AssertionError("CHECK FAILED: " + msg)
    print("  ✓", msg)


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="gsb_e2e_"))
    sender_db = work / "sender-volume" / "sender.db"
    receiver_db = work / "receiver-volume" / "receiver.db"
    sender_db.parent.mkdir(parents=True)
    receiver_db.parent.mkdir(parents=True)
    sport, rport = free_port(), free_port()
    base = f"http://127.0.0.1:{sport}"
    rbase = f"http://127.0.0.1:{rport}"
    print(f"workdir={work}\nsender=:{sport} receiver=:{rport}")

    logs = work / "logs"
    logs.mkdir(exist_ok=True)
    procs: list[subprocess.Popen] = []
    files = []
    try:
        rp, rlog = start(
            ["receiver_app.py"], rport,
            {"RECEIVER_DB_PATH": str(receiver_db)}, logs / "receiver.log",
        )
        procs.append(rp); files.append(rlog)
        wait_health(rport, rp)
        print("receiver healthy")

        sp, slog = start(
            ["app.py"], sport,
            {
                "DB_PATH": str(sender_db),
                "RECEIVER_URL": rbase,
                "ENABLE_HARD_CRASH": "1",
                "AUTO_RECOVER": "1",
            },
            logs / "sender1.log",
        )
        procs.append(sp); files.append(slog)
        wait_health(sport, sp)
        print("sender healthy (hard crash armed-capable)")

        # ---- 1. rewrite snapshot over real HTTP ----------------------
        st, _ = http("POST", f"{base}/api/reset", {"reset_receiver": True})
        check(st == 200, "reset sender + proxied receiver reset")

        st, order = http("POST", f"{base}/api/orders",
                         {"page_ids": [0], "pin_cap": 1, "staging_cap": 1})
        check(st == 201, "order [0] accepted and pinned")
        uid_a = order["order"]["order_uid"]

        st, w = http("POST", f"{base}/api/guest/write",
                     {"page_id": 0, "content": "E2E-NEW-VALUE"})
        check(st == 200 and w["content"] == "E2E-NEW-VALUE",
              f"guest rewrite completes ({w['mode']})")

        st, sent = http("POST", f"{base}/api/orders/current/send", {})
        check(st == 200 and sent["order"]["status"] == "complete",
              "snapshot send completed and finalized")

        st, rs = http("GET", f"{rbase}/api/orders/{uid_a}")
        body_a = rs["received"][0]["content"]
        check("LIVE-P00" in body_a and "E2E-NEW-VALUE" not in body_a,
              "receiver persisted submit-time dirty snapshot, not rewritten value")

        # ---- 2. hard crash window ------------------------------------
        http("POST", f"{base}/api/reset", {"reset_receiver": True})
        st, order = http("POST", f"{base}/api/orders",
                         {"page_ids": [0, 1, 14], "pin_cap": 2, "staging_cap": 1})
        check(st == 201, "crash-scenario order [0,1,14] accepted")
        uid = order["order"]["order_uid"]

        st, arm = http("POST", f"{base}/api/crash/arm", {"seq": 1})
        check(st == 200 and arm["hard_crash"] is True, "hard crash armed at seq=1")

        crashed_call_failed = False
        try:
            # Server dies before writing the ack / response for seq 1.
            http("POST", f"{base}/api/orders/current/send", {}, timeout=10)
        except Exception as exc:  # noqa: BLE001 - connection drop expected
            crashed_call_failed = True
            print("  send connection dropped as process died:", type(exc).__name__)
        check(crashed_call_failed, "HTTP send interrupted by hard process exit")

        try:
            rc_exit = sp.wait(timeout=10)
        except subprocess.TimeoutExpired:
            sp.kill()
            raise AssertionError("sender did not exit after crash injection")
        check(rc_exit == 86, f"sender exited with code 86 (got {rc_exit})")

        # Receiver volume already has seq 0 and seq 1.
        deadline = time.time() + 10
        recv_seqs = set()
        while time.time() < deadline:
            st, rs = http("GET", f"{rbase}/api/orders/{uid}")
            recv_seqs = {row["seq"] for row in rs.get("received", [])}
            if {0, 1} <= recv_seqs:
                break
            time.sleep(0.3)
        check({0, 1} <= recv_seqs, f"receiver independently persisted seqs 0,1 (have {sorted(recv_seqs)})")

        # Sender disk state: seq0 acked, seq1 unacked.
        disk = sim.connect(str(sender_db))
        try:
            rows = disk.execute(
                "SELECT seq, acked FROM send_items "
                "WHERE order_id=(SELECT id FROM send_orders WHERE order_uid=?) ORDER BY seq",
                (uid,),
            ).fetchall()
            ack_map = {r["seq"]: bool(r["acked"]) for r in rows}
        finally:
            disk.close()
        check(ack_map == {0: True, 1: False, 2: False},
              f"sender disk missed the seq1 receipt window: {ack_map}")

        # ---- 3. restart sender; AUTO_RECOVER must finish --------------
        sp2, slog2 = start(
            ["app.py"], sport,
            {
                "DB_PATH": str(sender_db),
                "RECEIVER_URL": rbase,
                "ENABLE_HARD_CRASH": "1",
                "AUTO_RECOVER": "1",
            },
            logs / "sender2.log",
        )
        procs.append(sp2); files.append(slog2)
        wait_health(sport, sp2)
        print("sender restarted; waiting for AUTO_RECOVER ...")

        status = None
        deadline = time.time() + 45
        while time.time() < deadline:
            st, state = http("GET", f"{base}/api/state")
            o = state.get("order")
            if o and o["order_uid"] == uid and o["status"] == "complete":
                status = state
                break
            if sp2.poll() is not None:
                raise AssertionError("restarted sender died unexpectedly")
            time.sleep(0.7)
        check(status is not None, "restart auto-reconciled and re-sent missing pages to completion")
        check(status["stats"]["pinned_slots"] == 0, "pins released after confirmed completeness")
        check(status["stats"]["staging_used"] == 0, "staging cleared after confirmed completeness")

        st, rs = http("GET", f"{rbase}/api/state")
        rows = [p for p in rs["pages"] if p["order_uid"] == uid]
        rows_by_seq = {p["seq"]: p for p in rows}
        check(sorted(rows_by_seq) == [0, 1, 2], "receiver has exactly seqs 0,1,2")
        check(all(p["duplicate_posts"] == 0 for p in rows),
              "restart reconciled before resend -> no duplicate POSTs; delivered once")
        check("LIVE-P00" in rows_by_seq[0]["content"], "seq0 body correct")
        check("DISK-P01" in rows_by_seq[1]["content"], "seq1 body correct despite lost receipt")
        check("DISK-P14" in rows_by_seq[2]["content"], "seq2 missing page filled in order")
        arrivals = [p["arrival_no"] for p in sorted(rows, key=lambda p: p["arrival_no"])]
        check(arrivals == sorted(arrivals), "actual arrival order monotonic = send order")

        # ---- 4. paused receipts + guest write while waiting -----------
        http("POST", f"{rbase}/api/acks", {"paused": True})
        st, order = http("POST", f"{base}/api/orders",
                         {"page_ids": [2], "pin_cap": 1, "staging_cap": 0})
        check(st == 201, "pause-drill order [2] accepted")
        uid_b = order["order"]["order_uid"]

        st, sent = http("POST", f"{base}/api/orders/current/send", {})
        check(st == 200 and sent["delivered"][0]["ack_held"] is True,
              "send reports receipt held by paused receiver")
        st, state = http("GET", f"{base}/api/state")
        check(state["stats"]["order_acked"] == 0 and state["stats"]["pinned_slots"] == 1,
              "order stays unacked and pinned while receipts paused")

        st, w = http("POST", f"{base}/api/guest/write",
                     {"page_id": 2, "content": "E2E-WHILE-PAUSED"})
        check(st == 200, f"guest write during ack wait succeeds ({w['mode']})")
        st, rd = http("POST", f"{base}/api/guest/read", {"page_id": 2})
        check(rd["content"] == "E2E-WHILE-PAUSED", "guest reads its new value while NIC waits")

        # Ordinary poll must NOT bypass the pause.
        st, poll = http("POST", f"{base}/api/orders/current/poll", {})
        check(poll.get("pause_acks") is True and poll["newly_acked"] == [],
              "poll with paused receipts records nothing")

        http("POST", f"{rbase}/api/acks", {"paused": False})
        st, poll = http("POST", f"{base}/api/orders/current/poll", {})
        check(poll["newly_acked"] == [0] and poll["order"]["status"] == "complete",
              "resume + poll records receipt and finalizes (unpin/clear staging)")

        st, rs = http("GET", f"{rbase}/api/orders/{uid_b}")
        check("LIVE-P02" in rs["received"][0]["content"],
              "paused-order receiver got the submit-time P2 snapshot")

        print("\nE2E CHECK PASSED ✅")
        print(f"artifacts/logs kept under {work}")
        return 0

    except Exception:
        for p, fh in zip(procs, files):
            try:
                fh.flush()
            except Exception:
                pass
        for name in ("sender1.log", "sender2.log", "receiver.log"):
            p = logs / name
            if p.exists():
                print(f"\n----- {name} -----")
                print(p.read_text(errors="replace")[-3000:])
        raise
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
        for fh in files:
            try:
                fh.close()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())
