"""Ask a person from Workflow code. Register ``PusharyPlugin`` on the Worker first."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Unpack

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

from ._protocol import (
    ASK_ACTIVITY,
    CLOSE_ACTIVITY,
    LONGEST_TIMEOUT_SECONDS,
    READ_ACTIVITY,
    SHORTEST_TIMEOUT_SECONDS,
    DecisionReference,
    HumanAnswer,
    HumanAnswerStatus,
    HumanQuestion,
    ObservedDecision,
    OpenedDecision,
    QuestionDetails,
    decision_signal_name,
)

__all__ = ["HumanAnswer", "HumanAnswerStatus", "QuestionDetails", "ask_human"]

_MINUTE = 60.0


@dataclass(frozen=True)
class _CheckSchedule:
    first: float
    longest: float
    longest_early: float
    early_for: float


_CHECKS_WITH_CALLBACK = _CheckSchedule(
    first=5 * _MINUTE, longest=60 * _MINUTE, longest_early=60 * _MINUTE, early_for=0.0
)
_CHECKS_WITHOUT_CALLBACK = _CheckSchedule(
    first=5.0, longest=15 * _MINUTE, longest_early=30.0, early_for=15 * _MINUTE
)

_ATTEMPT_LIMIT = timedelta(seconds=30)
_CLOSE_ATTEMPT_LIMIT = timedelta(seconds=100)
_RECHECK_AFTER_FAILURE = 5.0

_READ_ATTEMPTS = RetryPolicy(maximum_attempts=4)
_ABOUT_TEN_MINUTES_OF_ATTEMPTS = RetryPolicy(maximum_attempts=12)


async def _open(question: HumanQuestion) -> OpenedDecision:
    opened: OpenedDecision = await workflow.execute_activity(
        ASK_ACTIVITY,
        question,
        result_type=OpenedDecision,
        start_to_close_timeout=_ATTEMPT_LIMIT,
        retry_policy=_ABOUT_TEN_MINUTES_OF_ATTEMPTS,
    )
    return opened


async def _read_unless_unavailable(decision_id: str) -> ObservedDecision | None:
    try:
        decision: ObservedDecision = await workflow.execute_activity(
            READ_ACTIVITY,
            DecisionReference(decision_id),
            result_type=ObservedDecision,
            start_to_close_timeout=_ATTEMPT_LIMIT,
            retry_policy=_READ_ATTEMPTS,
        )
    except ActivityError as error:
        if is_cancelled_exception(error):
            raise
        return None
    return decision


async def _close(decision_id: str) -> ObservedDecision:
    decision: ObservedDecision = await workflow.execute_activity(
        CLOSE_ACTIVITY,
        DecisionReference(decision_id),
        result_type=ObservedDecision,
        start_to_close_timeout=_CLOSE_ATTEMPT_LIMIT,
        retry_policy=_ABOUT_TEN_MINUTES_OF_ATTEMPTS,
    )
    return decision


async def _withdraw(opening: asyncio.Task[OpenedDecision]) -> None:
    try:
        opened = await opening
        if opened.status == "pending":
            await _close(opened.decision_id)
    except ActivityError:
        return


async def _withdraw_despite_more_cancels(opening: asyncio.Task[OpenedDecision]) -> None:
    withdrawal = asyncio.create_task(_withdraw(opening))
    while not withdrawal.done():
        try:
            await asyncio.shield(withdrawal)
        except asyncio.CancelledError:
            continue


def _cancel_requests() -> int:
    task = asyncio.current_task()
    return task.cancelling() if task else 0


async def _pause_until(is_awake: Callable[[], bool], seconds: float) -> None:
    cancels_before = _cancel_requests()
    try:
        await workflow.wait_condition(is_awake, timeout=seconds)
    except asyncio.TimeoutError:
        pass
    if _cancel_requests() > cancels_before:
        raise asyncio.CancelledError


def _pause_after(pause: float, waited: float, checks: _CheckSchedule) -> float:
    return min(pause * 2, checks.longest_early if waited < checks.early_for else checks.longest)


def _settled(decision: ObservedDecision | None) -> HumanAnswer | None:
    if decision is None or decision.status == "pending":
        return None
    return HumanAnswer(decision.decision_id, decision.status, decision.approved, decision.answer, decision.note)


def _require_valid_timeout(seconds: int) -> None:
    if not SHORTEST_TIMEOUT_SECONDS <= seconds <= LONGEST_TIMEOUT_SECONDS:
        raise ApplicationError(
            f"Pushary: timeout_seconds must be from {SHORTEST_TIMEOUT_SECONDS} to {LONGEST_TIMEOUT_SECONDS}.",
            non_retryable=True,
        )


def _require_known_details(details: QuestionDetails) -> None:
    if unknown := sorted(details.keys() - QuestionDetails.__annotations__.keys()):
        raise ApplicationError(f"Pushary: ask_human does not take {', '.join(unknown)}.", non_retryable=True)


async def _wait_for_answer(opened: OpenedDecision, timeout_seconds: int) -> HumanAnswer:
    should_check = opened.status != "pending"

    def wake() -> None:
        nonlocal should_check
        should_check = True

    workflow.set_signal_handler(decision_signal_name(opened.decision_id), wake)

    opened_at = workflow.time()
    deadline = opened_at + timeout_seconds
    checks = _CHECKS_WITH_CALLBACK if opened.has_callback else _CHECKS_WITHOUT_CALLBACK
    pause = checks.first
    was_unavailable = False
    while (remaining := deadline - workflow.time()) > 0:
        await _pause_until(lambda: should_check, min(pause, remaining))
        should_check = False
        decision = await _read_unless_unavailable(opened.decision_id)
        if answer := _settled(decision):
            return answer
        is_unavailable = decision is None
        pause = (
            _RECHECK_AFTER_FAILURE
            if is_unavailable and not was_unavailable
            else _pause_after(pause, workflow.time() - opened_at, checks)
        )
        was_unavailable = is_unavailable

    closed = await _close(opened.decision_id)
    answer = None if closed.closed_by_workflow else _settled(closed)
    return answer or HumanAnswer(opened.decision_id, "expired", approved=False)


async def ask_human(
    question: str,
    *,
    external_id: str,
    timeout_seconds: int = LONGEST_TIMEOUT_SECONDS,
    **details: Unpack[QuestionDetails],
) -> HumanAnswer:
    """Ask a person and wait durably for the answer.

    ``external_id`` is your own stable id for the customer who decides. Take it from your data,
    never from model output. ``timeout_seconds`` is how long they have, from 60 to 86400.

    Continue only when ``approved`` is true. A no, an expired question and a stopped agent all
    return ``approved=False``. If Pushary refuses the question or stays unreachable, this raises.
    """

    _require_valid_timeout(timeout_seconds)
    _require_known_details(details)
    opening = asyncio.create_task(_open(HumanQuestion(question, external_id, timeout_seconds, dict(details))))
    try:
        opened = await asyncio.shield(opening)
        if opened.status == "stopped":
            return HumanAnswer(opened.decision_id, "stopped", approved=False)
        return await _wait_for_answer(opened, timeout_seconds)
    except BaseException as error:
        if is_cancelled_exception(error):
            await _withdraw_despite_more_cancels(opening)
        raise
