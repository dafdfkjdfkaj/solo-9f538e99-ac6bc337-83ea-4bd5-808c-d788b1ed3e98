"""Transports used by the sender to talk to the receiver.

* :class:`LocalReceiverTransport` calls :mod:`receiver_core` against a separate
  SQLite file — the same durability / independent-volume semantics without
  opening a socket, used by the standard-library tests.
* :class:`HttpReceiverTransport` talks to the standalone receiver service in
  docker compose or the real two-process end-to-end check.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any

import receiver_core
import sim_core


class LocalReceiverTransport:
    def __init__(self, conn):
        self.conn = conn

    def deliver(self, *, order_uid: str, seq: int, page_id: int, content: str) -> dict[str, Any]:
        return receiver_core.persist_page(
            self.conn, order_uid, seq, page_id, content
        )

    def fetch_order(self, order_uid: str) -> dict[str, Any]:
        # Durable reconciliation view (restart recovery); ignores pause.
        return receiver_core.order_status(self.conn, order_uid)

    def fetch_receipts(self, order_uid: str) -> dict[str, Any]:
        # Ordinary receipt channel; withheld while receipts are paused.
        return receiver_core.receipt_feed(self.conn, order_uid)

    def receiver_state(self) -> dict[str, Any]:
        return receiver_core.get_state(self.conn)

    def set_pause(self, paused: bool) -> dict[str, Any]:
        return receiver_core.set_pause(self.conn, paused)

    def reset_receiver(self) -> None:
        receiver_core.reset(self.conn)

    def health(self) -> bool:
        return True


class HttpReceiverTransport:
    def __init__(self, base_url: str, timeout: float = 4.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(self, method: str, path: str, payload: dict[str, Any] | None = None) -> Any:
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
                message = body.get("error") or f"接收端返回 HTTP {exc.code}"
            except Exception:
                message = f"接收端返回 HTTP {exc.code}"
            raise sim_core.ReceiverUnavailable(message) from exc
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise sim_core.ReceiverUnavailable(f"无法连接接收端 {self.base_url}：{exc}") from exc

    def deliver(self, *, order_uid: str, seq: int, page_id: int, content: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/receive",
            {
                "order_uid": order_uid,
                "seq": seq,
                "page_id": page_id,
                "content": content,
            },
        )

    def fetch_order(self, order_uid: str) -> dict[str, Any]:
        return self._request("GET", f"/api/orders/{order_uid}")

    def fetch_receipts(self, order_uid: str) -> dict[str, Any]:
        return self._request("GET", f"/api/receipts/{order_uid}")

    def receiver_state(self) -> dict[str, Any]:
        return self._request("GET", "/api/state")

    def set_pause(self, paused: bool) -> dict[str, Any]:
        return self._request("POST", "/api/acks", {"paused": bool(paused)})

    def reset_receiver(self) -> dict[str, Any]:
        return self._request("POST", "/api/reset", {})

    def health(self) -> bool:
        try:
            self._request("GET", "/healthz")
            return True
        except Exception:
            return False
