from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from http.client import HTTPException
from typing import Any, TypeVar
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pushary import PusharyError, PusharyServer, deterministic_key, is_approved
from temporalio import activity
from temporalio.exceptions import ApplicationError

from ._protocol import (
    ASK_ACTIVITY,
    CLOSE_ACTIVITY,
    READ_ACTIVITY,
    RUN_ID_PARAMETER,
    WORKFLOW_ID_PARAMETER,
    DecisionReference,
    HumanQuestion,
    ObservedDecision,
    OpenedDecision,
)

T = TypeVar("T")

_ERROR_TYPE = "PusharyApiError"
_RETRYABLE_CLIENT_ERRORS = frozenset({408, 425, 429})
_LONGEST_BACKOFF_SECONDS = 100.0
_REQUEST_TIMEOUT_SECONDS = 25.0


def _is_permanent(error: PusharyError) -> bool:
    return error.status is not None and 400 <= error.status < 500 and error.status not in _RETRYABLE_CLIENT_ERRORS


def _next_retry_delay(retry_after_seconds: float | None) -> timedelta:
    backoff = min(2.0 ** (activity.info().attempt - 1), _LONGEST_BACKOFF_SECONDS)
    return timedelta(seconds=max(retry_after_seconds or 0.0, backoff))


def _connection_failure(error: OSError | HTTPException) -> ApplicationError:
    return ApplicationError(
        f"Pushary could not be reached: {error}",
        {"status": None},
        type=_ERROR_TYPE,
        next_retry_delay=_next_retry_delay(None),
    )


def _activity_failure(error: PusharyError) -> ApplicationError:
    return ApplicationError(
        error.message,
        {"status": error.status},
        type=_ERROR_TYPE,
        non_retryable=_is_permanent(error),
        next_retry_delay=_next_retry_delay(error.retry_after_seconds),
    )


async def _request(call: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    try:
        return await asyncio.to_thread(call, *args, **kwargs)
    except PusharyError as error:
        raise _activity_failure(error) from error
    except (OSError, HTTPException) as error:
        raise _connection_failure(error) from error


def _callback_url_for(callback_url: str, workflow_id: str, run_id: str) -> str:
    parts = urlsplit(callback_url)
    query = [*parse_qsl(parts.query, keep_blank_values=True), (WORKFLOW_ID_PARAMETER, workflow_id), (RUN_ID_PARAMETER, run_id)]
    return urlunsplit(parts._replace(query=urlencode(query)))


def _require_https(callback_url: str) -> None:
    parts = urlsplit(callback_url)
    if parts.scheme != "https" or not parts.hostname:
        raise ValueError("Pushary: callback_url must be a full https:// address.")


def _observed(decision: dict[str, Any]) -> ObservedDecision:
    status, value = decision["status"], decision.get("value")
    stopped = decision.get("handoffAction") == "stop"
    return ObservedDecision(
        decision_id=decision["decisionId"],
        status="stopped" if stopped else status,
        approved=not stopped and is_approved(status, decision.get("type"), value),
        answer=value if status == "answered" else None,
        note=decision.get("note"),
    )


class PusharyActivities:
    def __init__(self, client: PusharyServer, *, agent_name: str | None, callback_url: str | None) -> None:
        if callback_url is not None:
            _require_https(callback_url)
        self._client = client
        self._agent_name = agent_name
        self._callback_url = callback_url

    @activity.defn(name=ASK_ACTIVITY)
    async def ask(self, question: HumanQuestion) -> OpenedDecision:
        info = activity.info()
        if info.workflow_id is None or info.workflow_run_id is None:
            raise ApplicationError("Pushary: call ask_human from a Workflow.", non_retryable=True)
        created = await _request(
            self._client.decisions.create,
            question.question,
            **question.details,
            external_id=question.external_id,
            agent_name=self._agent_name,
            expires_in_seconds=question.timeout_seconds,
            callback_url=self._callback_url
            and _callback_url_for(self._callback_url, info.workflow_id, info.workflow_run_id),
            idempotency_key=deterministic_key(
                [info.namespace, info.workflow_id, info.workflow_run_id, info.activity_id]
            ),
            wait=False,
            request_timeout_seconds=_REQUEST_TIMEOUT_SECONDS,
        )
        return OpenedDecision(created["decisionId"], created["status"], self._callback_url is not None)

    @activity.defn(name=READ_ACTIVITY)
    async def read(self, decision: DecisionReference) -> ObservedDecision:
        return _observed(
            await _request(
                self._client.decisions.get, decision.decision_id, request_timeout_seconds=_REQUEST_TIMEOUT_SECONDS
            )
        )

    @activity.defn(name=CLOSE_ACTIVITY)
    async def close(self, decision: DecisionReference) -> ObservedDecision:
        closed = await _request(self._client.decisions.cancel, decision.decision_id)
        observed = await self.read(decision)
        if observed.status == "pending":
            raise ApplicationError(
                "Pushary did not close the question.",
                {"status": None},
                type=_ERROR_TYPE,
                next_retry_delay=_next_retry_delay(None),
            )
        return replace(observed, closed_by_workflow=closed["cancelled"])
