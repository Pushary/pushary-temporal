from __future__ import annotations

import os
from typing import Any
from urllib.parse import parse_qs, urlsplit

from pushary import parse_decision_callback, verify_timestamped_webhook_signature
from temporalio.client import Client, WorkflowHandle
from temporalio.service import RPCError, RPCStatusCode

from ._protocol import RUN_ID_PARAMETER, WORKFLOW_ID_PARAMETER, decision_signal_name


def _require_webhook_secret(webhook_secret: str | None) -> str:
    secret = webhook_secret or os.environ.get("PUSHARY_WEBHOOK_SECRET")
    if not secret:
        raise ValueError("Pushary: set PUSHARY_WEBHOOK_SECRET or pass webhook_secret=... to deliver_callback.")
    return secret


async def _signal_if_running(handle: WorkflowHandle[Any, Any], signal_name: str) -> bool:
    try:
        await handle.signal(signal_name)
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:
            raise
        return False
    return True


async def deliver_callback(
    client: Client,
    *,
    url: str,
    body: bytes,
    signature: str | None,
    webhook_secret: str | None = None,
) -> bool:
    """Check a request to your ``callback_url`` route and wake the Workflow that asked.

    ``signature`` is the ``Pushary-Signature`` header. Returns False when Pushary did not sign the
    request: answer 401. The Workflow then reads the answer from Pushary itself, so a callback
    never carries an approval. Raises when Temporal is unreachable, so Pushary sends it again.
    """

    if not verify_timestamped_webhook_signature(body, signature, _require_webhook_secret(webhook_secret)):
        return False

    query = parse_qs(urlsplit(url).query)
    callback = parse_decision_callback(body)
    workflow_id = query.get(WORKFLOW_ID_PARAMETER, [None])[0]
    if callback is None or workflow_id is None:
        return True

    signal_name = decision_signal_name(callback["correlationId"])
    asking_run = client.get_workflow_handle(workflow_id, run_id=query.get(RUN_ID_PARAMETER, [None])[0])
    if not await _signal_if_running(asking_run, signal_name):
        await _signal_if_running(client.get_workflow_handle(workflow_id), signal_name)
    return True
