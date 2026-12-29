from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, TypeVar
from urllib.parse import unquote, urlsplit

WEBHOOK_SECRET = "whsec_test"
DROPPED_CONNECTION = 0
Decision = dict[str, Any]
T = TypeVar("T")


class FakePushary:
    def __init__(self) -> None:
        self.decisions: dict[str, Decision] = {}
        self.creates = self.reads = self.cancels = 0
        self.create_faults: list[int] = []
        self.read_faults: list[int] = []
        self.cancel_faults: list[int] = []
        self.unrecorded_cancels = 0
        self.lose_create_response = False
        self.created_as: Decision = {"status": "pending", "value": None}
        self.before_request: Callable[[], None] = lambda: None
        self.before_cancel: Callable[[Decision], None] = lambda decision: None
        self.before_create_response: Callable[[Decision], None] = lambda decision: None

        fake = self

        class Handler(BaseHTTPRequestHandler):
            def respond(self) -> None:
                length = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(length)) if length else {}
                status, payload = fake._respond(self.command, urlsplit(self.path).path, body)
                if status == DROPPED_CONNECTION:
                    self.close_connection = True
                    return
                self.send_response(status)
                self.send_header("content-type", "application/json")
                if status == 503:
                    self.send_header("retry-after", "5")
                self.end_headers()
                self.wfile.write(json.dumps(payload).encode())

            do_GET = do_POST = do_DELETE = respond

            def log_message(self, format: str, *args: Any) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_port}"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def answer(self, decision: Decision, value: str) -> None:
        decision.update(status="answered", value=value)

    def _respond(self, method: str, path: str, body: Decision) -> tuple[int, Decision]:
        decision_id = unquote(path.rsplit("/", 1)[-1])
        if method == "POST":
            return self._create(body)
        decision = self.decisions.get(decision_id)
        if method == "DELETE":
            self.cancels += 1
            if decision is None:
                return 404, {"error": "not found"}
            if self.cancel_faults and (fault := self.cancel_faults.pop(0)) != 200:
                return fault, {"error": "cancel refused"}
            if self.unrecorded_cancels:
                self.unrecorded_cancels -= 1
                return 200, {"decisionId": decision_id, "cancelled": False, "status": decision["status"]}
            self.before_cancel(decision)
            if decision["status"] == "pending":
                decision["status"] = "cancelled"
            cancelled = decision["status"] == "cancelled"
            return 200, {"decisionId": decision_id, "cancelled": cancelled, "status": decision["status"]}
        self.reads += 1
        if self.read_faults:
            return self.read_faults.pop(0), {"error": "read refused"}
        if decision is None:
            return 404, {"error": "not found"}
        return 200, {**decision, "answered": decision["status"] == "answered"}

    def _create(self, body: Decision) -> tuple[int, Decision]:
        self.creates += 1
        self.before_request()
        if self.create_faults:
            return self.create_faults.pop(0), {"error": "create refused"}
        decision_id = f"decision-{body['idempotencyKey']}"
        decision = self.decisions.setdefault(decision_id, {**body, "decisionId": decision_id, **self.created_as})
        if self.lose_create_response:
            self.lose_create_response = False
            return 503, {"error": "response lost"}
        opened = {"decisionId": decision_id, "status": decision["status"], "value": decision["value"]}
        self.before_create_response(decision)
        return 200, opened


def sign(decision: Decision, answer: str, secret: str = WEBHOOK_SECRET) -> dict[str, Any]:
    body = json.dumps({"correlationId": decision["decisionId"], "answer": answer, "value": answer}).encode()
    seconds = int(time.time())
    signature = hmac.new(secret.encode(), f"{seconds}.".encode() + body, hashlib.sha256).hexdigest()
    return {"url": decision["callbackUrl"], "body": body, "signature": f"t={seconds},v1={signature}"}


async def until(read: Callable[[], T]) -> T:
    for _ in range(200):
        if value := read():
            return value
        await asyncio.sleep(0.05)
    raise AssertionError("Condition was not met in time")
