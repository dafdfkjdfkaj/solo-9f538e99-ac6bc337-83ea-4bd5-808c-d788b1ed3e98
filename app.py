from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

import sim_core as sim
from transport import HttpReceiverTransport

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DB = BASE_DIR / "sender_drill.db"

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "send-drill-dev-key")
app.config["DB_PATH"] = os.environ.get("DB_PATH", str(DEFAULT_DB))
app.config["RECEIVER_URL"] = os.environ.get("RECEIVER_URL", "http://127.0.0.1:8001")
# In docker compose this is 1: the crash button really kills the process and
# restart policy brings it back.  Left off for unit tests / plain local runs so
# the test runner cannot be killed by the fault injection.
app.config["HARD_CRASH"] = os.environ.get("ENABLE_HARD_CRASH", "0") == "1"
app.config["AUTO_RECOVER"] = os.environ.get("AUTO_RECOVER", "0") == "1"


def get_db():
    if "db" not in g:
        db_path = app.config["DB_PATH"]
        parent = Path(db_path).parent
        if str(parent) not in ("", "."):
            parent.mkdir(parents=True, exist_ok=True)
        g.db = sim.connect(db_path)
        sim.init_db(g.db)
    return g.db


@app.teardown_appcontext
def close_db(exc: BaseException | None) -> None:
    db = g.pop("db", None)
    if db is not None:
        db.close()


def receiver(timeout: float = 5.0) -> HttpReceiverTransport:
    return HttpReceiverTransport(app.config["RECEIVER_URL"], timeout=timeout)


def hard_crash_callback(info: dict[str, Any]) -> None:
    if app.config["HARD_CRASH"]:
        # Flush logs, then die immediately BEFORE the sender records the
        # receipt.  PID 1 in the container -> container exits -> compose
        # `restart: unless-stopped` starts a fresh process on the same volume.
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(86)
    raise sim.SenderCrashSimulated(info)


@app.get("/healthz")
def healthz():
    return {"ok": True, "role": "sender", "hard_crash": app.config["HARD_CRASH"]}


# ---------------------------------------------------------------------------
# Page routes
# ---------------------------------------------------------------------------


def render_dashboard():
    db = get_db()
    state = sim.get_state(db)
    try:
        state["receiver"] = receiver(timeout=1.4).receiver_state()
        state["receiver"]["connected"] = True
    except Exception as exc:  # receiver down must not break the sender page
        state["receiver"] = {"connected": False, "error": str(exc)}
    return render_template("index.html", state=state)


@app.get("/")
def index():
    return render_dashboard()


@app.get("/ui/fragment")
def ui_fragment():
    db = get_db()
    state = sim.get_state(db)
    try:
        state["receiver"] = receiver(timeout=1.4).receiver_state()
        state["receiver"]["connected"] = True
    except Exception as exc:
        state["receiver"] = {"connected": False, "error": str(exc)}
    return render_template("_fragment.html", state=state)


def request_data() -> dict[str, Any]:
    if request.is_json:
        return request.get_json(silent=True) or {}
    return request.form.to_dict(flat=True)


def first_present(data: dict[str, Any], keys: list[str], default: Any = None) -> Any:
    for key in keys:
        if key in data and data[key] not in (None, ""):
            return data[key]
    return default


def pages_from_request(data: dict[str, Any]) -> Any:
    if request.form:
        picks = [v for v in request.form.getlist("pick") if v not in ("", None)]
        if picks:
            return picks
    return first_present(data, ["page_ids", "pages", "page_id", "selected"], [])


def order_kwargs(data: dict[str, Any]) -> dict[str, Any]:
    kwargs = {
        "pin_cap": first_present(
            data,
            ["pin_cap", "fixed_slot_limit", "fixed_slots", "pin_slots",
             "pin_limit", "fixed_slot_cap", "fixed_count"],
            4,
        ),
        "staging_cap": first_present(
            data,
            ["staging_cap", "staging_limit", "staging_pages_cap",
             "stage_cap", "staging_pages_limit"],
            4,
        ),
    }
    if "overflow_to_staging" in data or "overflow" in data:
        raw = first_present(data, ["overflow_to_staging", "overflow"], True)
        if isinstance(raw, str):
            kwargs["overflow_to_staging"] = raw.strip().lower() in (
                "1", "true", "on", "yes", "y", "auto", "overflow",
            )
        else:
            kwargs["overflow_to_staging"] = bool(raw)
    return kwargs


def fail_index_from_data(data: dict[str, Any]) -> int:
    if "fail_on_writeback_index" in data and data.get("fail_on_writeback_index") not in (None, ""):
        value = data.get("fail_on_writeback_index")
        if value is False:
            return 0
        return sim.as_int(value, "写回故障序号", 0, 99)
    enabled = data.get("fail_enabled")
    if enabled in (True, "on", "1", "true", "yes", "y"):
        return sim.as_int(data.get("fail_index", 1), "第几次写回失败", 1, 99)
    return 0


# ---------------------------------------------------------------------------
# HTML form routes (progressive-enhancement / no-JS friendly)
# ---------------------------------------------------------------------------


@app.post("/ui/reset")
def ui_reset():
    sim.reset_sample(get_db())
    if request.form.get("reset_receiver") == "1":
        try:
            receiver().reset_receiver()
            flash("发送端与接收端均已重置为初始状态。", "ok")
        except sim.SimError as exc:
            flash(f"发送端已重置；接收端重置失败：{exc}", "warn")
    else:
        flash("发送端已重置为初始样例（接收端落盘记录保留在独立卷中）。", "ok")
    return redirect(url_for("index") + "#topology")


@app.post("/ui/orders")
def ui_create_order():
    db = get_db()
    data = request.form.to_dict(flat=True)
    try:
        order = sim.create_order(db, pages_from_request(data), **order_kwargs(data))
        flash(
            f"已接单 {order['order_uid']}：{len(order['items'])} 页，"
            f"固定槽 {sum(1 for i in order['items'] if i['source_type']=='slot')} 个，"
            f"暂存 {sum(1 for i in order['items'] if i['source_type']=='staging')} 页。"
            "可在下方按序发送。",
            "ok",
        )
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#send")


@app.post("/ui/order/send")
def ui_order_send():
    db = get_db()
    mode = request.form.get("mode", "all")
    try:
        result = sim.deliver_pending(
            db,
            receiver(),
            only_one=(mode == "next"),
            crash_callback=hard_crash_callback,
        )
        n = len(result["delivered"])
        if result["order"] and result["order"]["status"] == sim.ORDER_COMPLETE:
            flash(f"已发送 {n} 页并收齐全部回执：固定解除、暂存清空。", "ok")
        else:
            held = sum(1 for d in result["delivered"] if d["ack_held"])
            flash(
                f"本次发送 {n} 页"
                + (f"，其中 {held} 页接收端已落盘但回执被暂停。" if held else "。"),
                "info",
            )
    except sim.SenderCrashSimulated as exc:
        flash(str(exc), "error")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#send")


@app.post("/ui/order/poll")
def ui_order_poll():
    try:
        result = sim.poll_receipts(get_db(), receiver())
        if result.get("finalized"):
            flash("已拉取并补记回执，全部收齐：固定解除、暂存清空。", "ok")
        elif result["newly_acked"]:
            flash(f"新补记 {len(result['newly_acked'])} 条回执。", "ok")
        else:
            flash("暂无可补记的新回执。", "info")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#send")


@app.post("/ui/recover")
def ui_recover():
    try:
        report = sim.recover_active_order(get_db(), receiver())
        if not report["active"]:
            flash("没有活动发送单需要恢复。", "info")
        elif report.get("status") == sim.ORDER_COMPLETE:
            flash(
                f"恢复续发完成：补记回执 {report['reconciled']}，"
                f"续发 {len(report['delivered'])} 页，已全部收齐并解除固定/清空暂存。",
                "ok",
            )
        else:
            flash(
                f"恢复处理结束，当前 {report.get('acked_count')}/{report.get('total_count')} "
                "页有回执（可能仍被暂停）。",
                "warn",
            )
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#send")


@app.post("/ui/crash/arm")
def ui_crash_arm():
    seq = request.form.get("seq") or None
    try:
        sim.arm_crash(get_db(), seq)
        if app.config["HARD_CRASH"]:
            flash("已武装：下一次发送将在接收端落盘后、记回执前真正退出本进程（容器会自动重启续发）。", "warn")
        else:
            flash("已武装崩溃窗口；当前为测试模式，将抛出模拟崩溃而不是退出进程（设置 ENABLE_HARD_CRASH=1 才真正退出）。", "warn")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#send")


@app.post("/ui/order/cancel")
def ui_cancel_order():
    try:
        sim.cancel_order(get_db())
        flash("活动发送单已取消，固定与暂存已释放。", "info")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#send")


@app.post("/ui/receiver/pause")
def ui_receiver_pause():
    paused = request.form.get("paused", "1") in ("1", "true", "on", "yes")
    try:
        receiver().set_pause(paused)
        flash("接收端回执已暂停（仍会落盘）。" if paused else "接收端回执已恢复，可拉取/等待对账。", "info")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#receiver")


@app.post("/ui/receiver/reset")
def ui_receiver_reset():
    try:
        receiver().reset_receiver()
        flash("接收端独立卷上的落盘记录已清空。", "info")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#receiver")


@app.post("/ui/compactions")
def ui_create_compaction():
    db = get_db()
    data = request.form.to_dict(flat=True)
    try:
        batch = sim.create_batch(
            db,
            data.get("target_start"),
            data.get("move_quota", 1),
            data.get("writeback_quota", 1),
            fail_index_from_data(data),
            run_now=data.get("action") == "run",
            stage_quota=data.get("stage_quota", sim.TARGET_SIZE),
        )
        if batch["status"] == "allocated":
            flash("整理成功：目标四槽已全部腾出，并立即分配给新虚拟机。", "ok")
        elif data.get("action") == "run":
            flash("本批已执行，但目标尚未全部腾出；可按最新状态继续整理。", "warn")
        else:
            flash("整理方案已选定并暂停；此时来宾读写、发送与等回执都可继续。", "info")
    except sim.BatchRolledBack as exc:
        flash(str(exc), "error")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#compact")


@app.post("/ui/compactions/<int:batch_id>/execute")
def ui_execute_compaction(batch_id: int):
    db = get_db()
    try:
        batch = sim.execute_batch(
            db, batch_id, clear_fault=request.form.get("clear_fault") == "1"
        )
        if batch["status"] == "allocated":
            flash("继续整理成功：四槽腾齐，已分配给新虚拟机。", "ok")
        else:
            r = batch["result"] or {}
            flash(
                f"本批完成：转暂存 {r.get('actual_stage_transfers', 0)}，"
                f"搬页 {r.get('actual_moves', 0)}，写回 {r.get('actual_writebacks', 0)}；尚未腾齐。",
                "warn",
            )
    except sim.BatchRolledBack as exc:
        flash(str(exc), "error")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#compact")


@app.post("/ui/batch/resume")
def ui_legacy_resume():
    batch_id = request.form.get("batch_id", type=int) or sim.get_current_batch_id(get_db())
    if batch_id is None:
        flash("当前没有可继续的批次。", "error")
        return redirect(url_for("index") + "#compact")
    return ui_execute_compaction(batch_id)


@app.post("/ui/cancel-target")
def ui_cancel_target():
    sim.cancel_target(get_db())
    flash("已取消当前整理目标。", "info")
    return redirect(url_for("index") + "#compact")


@app.post("/ui/guest")
def ui_guest():
    db = get_db()
    form = request.form
    try:
        if form.get("op") == "read":
            result = sim.guest_read(db, form.get("page_id"))
        else:
            result = sim.guest_write(
                db,
                form.get("page_id"),
                form.get("content", ""),
                marker=form.get("marker") == "1",
            )
        flash(result["message"], "ok")
    except sim.SimError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index") + "#vm")


# ---------------------------------------------------------------------------
# JSON API
# ---------------------------------------------------------------------------


@app.get("/api/state")
def api_state():
    state = sim.get_state(get_db())
    try:
        state["receiver"] = receiver(timeout=2.0).receiver_state()
        state["receiver"]["connected"] = True
    except Exception as exc:
        state["receiver"] = {"connected": False, "error": str(exc)}
    return jsonify(state)


@app.post("/api/reset")
def api_reset():
    db = get_db()
    body = request_data()
    sim.reset_sample(db)
    if body.get("reset_receiver"):
        receiver().reset_receiver()
    return jsonify(sim.get_state(db))


@app.post("/api/orders")
def api_create_order():
    db = get_db()
    data = request_data()
    order = sim.create_order(db, pages_from_request(data), **order_kwargs(data))
    return jsonify({"order": order, "state": sim.get_state(db)}), 201


@app.get("/api/orders/current")
def api_current_order():
    order = sim.get_active_order(get_db())
    if order is None:
        latest = sim.get_latest_order(get_db())
        return jsonify({"order": latest, "active": False})
    return jsonify({"order": order, "active": True})


@app.post("/api/orders/current/send")
@app.post("/api/orders/send")
@app.post("/api/send")
def api_send():
    data = request_data()
    only_one = bool(data.get("one", data.get("only_one", False)))
    result = sim.deliver_pending(
        get_db(), receiver(), only_one=only_one, crash_callback=hard_crash_callback
    )
    return jsonify(result)


@app.post("/api/orders/current/poll")
def api_poll():
    return jsonify(sim.poll_receipts(get_db(), receiver()))


@app.post("/api/recover")
@app.post("/api/resume")
def api_recover():
    return jsonify(sim.recover_active_order(get_db(), receiver()))


@app.post("/api/crash/arm")
def api_crash_arm():
    data = request_data()
    arm = sim.arm_crash(get_db(), data.get("seq"))
    return jsonify({"armed": arm, "hard_crash": app.config["HARD_CRASH"]})


@app.post("/api/orders/current/cancel")
def api_cancel_order():
    return jsonify(sim.cancel_order(get_db()))


@app.post("/api/receiver/acks")
@app.post("/api/receiver/pause")
def api_receiver_pause():
    data = request_data()
    paused = data.get("paused", data.get("pause", True))
    if isinstance(paused, str):
        paused = paused.lower() in ("1", "true", "on", "yes")
    return jsonify(receiver().set_pause(bool(paused)))


@app.post("/api/receiver/reset")
def api_receiver_reset():
    return jsonify(receiver().reset_receiver())


# --- Compaction JSON API (new names + legacy /api/batches aliases) ---------


def _create_batch_from_json():
    data = request_data()
    return sim.create_batch(
        get_db(),
        data.get("target_start"),
        data.get("move_quota", 1),
        data.get("writeback_quota", 1),
        fail_index_from_data(data),
        run_now=bool(data.get("run_now", False)),
        stage_quota=data.get("stage_quota", sim.TARGET_SIZE),
    )


@app.post("/api/compactions")
def api_create_compaction():
    batch = _create_batch_from_json()
    return jsonify({"batch": batch, "state": sim.get_state(get_db())}), 201


@app.post("/api/batches")
def api_create_batch_legacy():
    return api_create_compaction()


@app.post("/api/compactions/<int:batch_id>/execute")
def api_execute_compaction(batch_id: int):
    data = request_data()
    try:
        batch = sim.execute_batch(
            get_db(), batch_id, clear_fault=bool(data.get("clear_fault", False))
        )
        return jsonify({"batch": batch, "state": sim.get_state(get_db())})
    except sim.BatchRolledBack as exc:
        return _rolled_back_response(exc)


@app.post("/api/batches/<int:batch_id>/resume")
def api_legacy_resume(batch_id: int):
    data = request_data()
    try:
        batch = sim.execute_batch(
            get_db(), batch_id, clear_fault=bool(data.get("clear_fault", False))
        )
        return jsonify({"batch": batch, "state": sim.get_state(get_db())})
    except sim.BatchRolledBack as exc:
        return _rolled_back_response(exc)


def _rolled_back_response(exc: sim.BatchRolledBack):
    response = jsonify(
        {
            "error": str(exc),
            "status": "rolled_back",
            "batch": exc.batch,
            "state": sim.get_state(get_db()),
        }
    )
    response.status_code = 409
    return response


@app.post("/api/batches/<int:batch_id>/fault")
def api_fault(batch_id: int):
    data = request_data()
    return jsonify(
        sim.update_fault(
            get_db(),
            batch_id,
            data.get("fail_on_writeback_index", data.get("fail_index", 0)),
        )
    )


@app.post("/api/cancel-target")
@app.post("/api/cancel")
def api_cancel_target():
    sim.cancel_target(get_db())
    return jsonify(sim.get_state(get_db()))


@app.post("/api/guest/read")
def api_guest_read():
    return jsonify(sim.guest_read(get_db(), request_data().get("page_id")))


@app.post("/api/guest/write")
def api_guest_write():
    data = request_data()
    return jsonify(
        sim.guest_write(
            get_db(),
            data.get("page_id"),
            data.get("content", ""),
            marker=bool(data.get("marker", False)),
        )
    )


@app.errorhandler(sim.SimError)
def handle_sim_error(exc: sim.SimError):
    if request.path.startswith("/api/") or request.is_json:
        return jsonify({"error": str(exc), "kind": exc.__class__.__name__}), getattr(
            exc, "status_code", 400
        )
    flash(str(exc), "error")
    if "/guest" in request.path:
        anchor = "#vm"
    elif "/compaction" in request.path or "/batch" in request.path or "/cancel-target" in request.path:
        anchor = "#compact"
    elif "/receiver" in request.path:
        anchor = "#receiver"
    else:
        anchor = "#send"
    return redirect(url_for("index") + anchor)


# ---------------------------------------------------------------------------
# Background startup recovery for the real container restart demo
# ---------------------------------------------------------------------------


def _background_worker() -> None:
    db_path = app.config["DB_PATH"]
    url = app.config["RECEIVER_URL"]
    time.sleep(1.0)
    # Wait for the receiver service (compose starts both; depends_on only
    # waits for container start, not HTTP readiness).
    probe = HttpReceiverTransport(url, timeout=2.0)
    for _ in range(60):
        try:
            if probe.health():
                break
        except Exception:
            pass
        time.sleep(1.0)

    db = sim.connect(db_path)
    sim.init_db(db)
    tx = HttpReceiverTransport(url, timeout=5.0)

    # One-shot restart recovery: reconcile + send missing in order.
    for _ in range(15):
        try:
            if sim.get_active_order(db) is not None:
                sim.recover_active_order(db, tx)
            break
        except Exception:
            time.sleep(1.0)

    # Then keep polling held receipts so resuming acks completes the order
    # without a manual click.  Never initiates new sends here.
    while True:
        time.sleep(2.0)
        try:
            if sim.get_active_order(db) is not None:
                sim.poll_receipts(db, tx)
        except Exception:
            time.sleep(1.0)


if app.config["AUTO_RECOVER"] or os.environ.get("RUN_BACKGROUND_WORKER") == "1":
    threading.Thread(target=_background_worker, name="recover", daemon=True).start()


# With DB_PATH set (as in the container), initialize the schema early.
if os.environ.get("DB_PATH"):
    with app.app_context():
        get_db()


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        debug=False,
        threaded=True,
        use_reloader=False,
    )
