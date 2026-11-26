from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from flask import Flask, g, jsonify, render_template, request

import receiver_core as rc

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DB = BASE_DIR / "receiver_drill.db"

app = Flask(__name__)
app.config["DB_PATH"] = os.environ.get("RECEIVER_DB_PATH", str(DEFAULT_DB))


def get_db():
    if "db" not in g:
        path = app.config["DB_PATH"]
        parent = Path(path).parent
        if str(parent) not in ("", "."):
            parent.mkdir(parents=True, exist_ok=True)
        g.db = rc.connect(path)
        rc.init_db(g.db)
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


@app.get("/healthz")
def healthz():
    return {"ok": True, "role": "receiver"}


@app.get("/")
def index():
    state = rc.get_state(get_db())
    return render_template("receiver.html", state=state)


def data() -> dict[str, Any]:
    if request.is_json:
        return request.get_json(silent=True) or {}
    return request.form.to_dict(flat=True)


@app.post("/api/receive")
@app.post("/receive")
def api_receive():
    body = data()
    result = rc.persist_page(
        get_db(),
        body.get("order_uid"),
        body.get("seq"),
        body.get("page_id"),
        body.get("content"),
    )
    return jsonify(result), (202 if result["ack_held"] else 200)


@app.get("/api/orders/<order_uid>")
def api_order(order_uid: str):
    return jsonify(rc.order_status(get_db(), order_uid))


@app.get("/api/receipts/<order_uid>")
def api_receipts(order_uid: str):
    return jsonify(rc.receipt_feed(get_db(), order_uid))


@app.get("/api/state")
def api_state():
    return jsonify(rc.get_state(get_db()))


@app.get("/api/received")
def api_received():
    # Convenience alias: the durable list of once-delivered pages.
    return jsonify(rc.get_state(get_db()))


@app.post("/api/acks")
@app.post("/api/pause")
def api_pause():
    body = data()
    paused = body.get("paused", body.get("pause", True))
    if isinstance(paused, str):
        paused = paused.lower() in ("1", "true", "on", "yes")
    return jsonify(rc.set_pause(get_db(), bool(paused)))


@app.post("/api/reset")
def api_reset():
    rc.reset(get_db())
    return jsonify(rc.get_state(get_db()))


@app.errorhandler(rc.ReceiverError)
def handle_error(exc: rc.ReceiverError):
    if request.path.startswith("/api/") or request.is_json:
        return jsonify({"error": str(exc)}), getattr(exc, "status_code", 400)
    return jsonify({"error": str(exc)}), getattr(exc, "status_code", 400)


if os.environ.get("RECEIVER_DB_PATH"):
    with app.app_context():
        get_db()


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8001")),
        debug=False,
        threaded=True,
        use_reloader=False,
    )
