from __future__ import annotations

from typing import Any, cast

import pytest
from pushary_temporal import PusharyPlugin, deliver_callback
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from .fake_pushary import WEBHOOK_SECRET, sign

pytestmark = pytest.mark.anyio

DECISION = {
    "decisionId": "decision-1",
    "callbackUrl": "https://app.example.com/pushary?pusharyWorkflowId=order%2F1&pusharyRunId=run-1",
}


class RecordingClient:
    def __init__(self, error: Exception | None = None, *, replaced: bool = False) -> None:
        self.replaced = replaced
        self.error = error
        self.signals: list[tuple[str, str | None, str]] = []

    def get_workflow_handle(self, workflow_id: str, *, run_id: str | None = None) -> Any:
        client = self

        class Handle:
            async def signal(self, name: str) -> None:
                client.signals.append((workflow_id, run_id, name))
                if client.error and (run_id or not client.replaced):
                    raise client.error

        return Handle()


async def deliver(client: RecordingClient, request: dict[str, Any]) -> bool:
    return await deliver_callback(cast(Client, client), **request, webhook_secret=WEBHOOK_SECRET)


async def test_a_callback_wakes_the_exact_run_that_asked() -> None:
    client = RecordingClient()
    assert await deliver(client, sign(DECISION, "yes"))
    assert client.signals == [("order/1", "run-1", "pushary-decision:decision-1")]


async def test_an_unsigned_callback_is_refused() -> None:
    client = RecordingClient()
    assert not await deliver(client, {**sign(DECISION, "yes"), "signature": None})
    assert client.signals == []


async def test_a_callback_that_belongs_to_no_workflow_is_accepted_and_ignored() -> None:
    client = RecordingClient()
    assert await deliver(client, {**sign(DECISION, "yes"), "url": "https://app.example.com/pushary"})
    assert client.signals == []


async def test_a_callback_raises_only_when_temporal_is_unreachable() -> None:
    assert await deliver(RecordingClient(RPCError("done", RPCStatusCode.NOT_FOUND, b"")), sign(DECISION, "yes"))
    with pytest.raises(RPCError):
        await deliver(RecordingClient(RPCError("down", RPCStatusCode.UNAVAILABLE, b"")), sign(DECISION, "yes"))


async def test_a_callback_needs_a_signing_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PUSHARY_WEBHOOK_SECRET", raising=False)
    with pytest.raises(ValueError, match="PUSHARY_WEBHOOK_SECRET"):
        await deliver_callback(cast(Client, RecordingClient()), **sign(DECISION, "yes"))


async def test_the_plugin_refuses_a_missing_key_and_a_callback_pushary_cannot_call(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PUSHARY_API_KEY", raising=False)
    with pytest.raises(ValueError, match="PUSHARY_API_KEY"):
        PusharyPlugin()
    for callback_url in ("/api/pushary", "http://app.example.com/pushary"):
        with pytest.raises(ValueError, match="callback_url"):
            PusharyPlugin(api_key="pk_test.sk_test", callback_url=callback_url)


async def test_a_callback_wakes_the_run_that_replaced_the_one_that_asked() -> None:
    client = RecordingClient(RPCError("reset", RPCStatusCode.NOT_FOUND, b""), replaced=True)
    assert await deliver(client, sign(DECISION, "yes"))
    assert [run_id for _, run_id, _ in client.signals] == ["run-1", None]
