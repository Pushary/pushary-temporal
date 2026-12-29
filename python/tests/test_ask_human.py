from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import pytest
from pushary_temporal import PusharyPlugin, deliver_callback
from pushary_temporal.workflow import HumanAnswer
from temporalio.client import WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from .fake_pushary import DROPPED_CONNECTION, WEBHOOK_SECRET, Decision, FakePushary, sign, until
from .workflows import (
    AbortableWorkflow,
    ApproversWithdrawnTogetherWorkflow,
    AskWorkflow,
    RefundWorkflow,
    TwoApproversWorkflow,
    issue_refund,
    refunds,
)

pytestmark = pytest.mark.anyio

CALLBACK_URL = "https://app.example.com/pushary?tenant=acme"


@pytest.fixture(autouse=True)
def no_refunds() -> None:
    refunds.clear()


@asynccontextmanager
async def worker(
    environment: WorkflowEnvironment, pushary: FakePushary, callback_url: str | None = CALLBACK_URL, task_queue: str | None = None
) -> AsyncIterator[Callable[..., Awaitable[WorkflowHandle[Any, Any]]]]:
    task_queue = task_queue or str(uuid.uuid4())

    async def start(workflow: Any, *args: Any) -> WorkflowHandle[Any, Any]:
        return await environment.client.start_workflow(
            workflow, args=args, id=f"workflow {uuid.uuid4()}", task_queue=task_queue
        )

    async with Worker(
        environment.client,
        task_queue=task_queue,
        workflows=[
            RefundWorkflow,
            AskWorkflow,
            TwoApproversWorkflow,
            ApproversWithdrawnTogetherWorkflow,
            AbortableWorkflow,
        ],
        activities=[issue_refund],
        max_cached_workflows=0,
        plugins=[PusharyPlugin(api_key="pk_test.sk_test", base_url=pushary.base_url, callback_url=callback_url)],
    ):
        yield start


async def first_decision(pushary: FakePushary) -> Decision:
    await until(lambda: pushary.decisions)
    return next(iter(pushary.decisions.values()))


async def deliver(environment: WorkflowEnvironment, decision: Decision, answer: str, secret: str = WEBHOOK_SECRET) -> bool:
    return await deliver_callback(
        environment.client, **sign(decision, answer, secret), webhook_secret=WEBHOOK_SECRET
    )


@pytest.mark.parametrize("callback_url", [CALLBACK_URL, None], ids=["callback", "timer"])
@pytest.mark.parametrize(("answer", "result"), [("yes", "refunded"), ("no", "answered")])
async def test_only_a_yes_runs_the_refund(
    environment: WorkflowEnvironment, pushary: FakePushary, callback_url: str | None, answer: str, result: str
) -> None:
    async with worker(environment, pushary, callback_url) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        decision = await first_decision(pushary)
        pushary.answer(decision, answer)
        if callback_url:
            assert await deliver(environment, decision, answer)
        assert await run.result() == result
    assert refunds == ([("customer-1", 480, decision["decisionId"])] if answer == "yes" else [])
    assert len(pushary.decisions) == 1


@pytest.mark.parametrize(("callback_url", "most_events"), [(CALLBACK_URL, 250), (None, 600)], ids=["callback", "timer"])
async def test_silence_expires_and_keeps_the_history_small(
    environment: WorkflowEnvironment, pushary: FakePushary, callback_url: str | None, most_events: int
) -> None:
    async with worker(environment, pushary, callback_url) as start:
        run = await start(AskWorkflow.run, 2 * 60 * 60, {})
        decision = await first_decision(pushary)
        assert await run.result() == HumanAnswer(decision["decisionId"], "expired", approved=False, answer=None)
        assert decision["status"] == "cancelled"
        assert len((await run.fetch_history()).events) < most_events


async def test_without_a_callback_checks_stay_30_seconds_apart_for_15_minutes_and_then_spread_out(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    async with worker(environment, pushary, None) as start:
        run = await start(AskWorkflow.run, 2 * 60 * 60, {})
        await run.result()
        history = await run.fetch_history()
    pauses = [
        event.timer_started_event_attributes.start_to_fire_timeout.seconds
        for event in history.events
        if event.HasField("timer_started_event_attributes")
    ]
    assert pauses[:4] == [5, 10, 20, 30]
    first_longer = next(index for index, pause in enumerate(pauses) if pause > 30)
    assert 14 * 60 <= sum(pauses[:first_longer]) <= 16 * 60
    assert pauses[first_longer : first_longer + 5] == [60, 120, 240, 480, 900]


@pytest.mark.parametrize("callback_url", [CALLBACK_URL, None], ids=["callback", "timer"])
async def test_cancelling_the_workflow_withdraws_the_question(
    environment: WorkflowEnvironment, pushary: FakePushary, callback_url: str | None
) -> None:
    async with worker(environment, pushary, callback_url) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        decision = await first_decision(pushary)
        await run.cancel()
        with pytest.raises(WorkflowFailureError):
            await run.result()
    assert decision["status"] == "cancelled"


async def test_cancelling_while_the_question_is_being_opened_still_withdraws_it(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    loop = asyncio.get_running_loop()
    runs: list[WorkflowHandle[Any, Any]] = []

    def cancel_run(decision: Decision) -> None:
        while not runs:
            pass
        asyncio.run_coroutine_threadsafe(runs[0].cancel(), loop).result(10)

    pushary.before_create_response = cancel_run
    async with worker(environment, pushary) as start:
        runs.append(await start(RefundWorkflow.run, "customer-1", 480))
        with pytest.raises(WorkflowFailureError):
            await runs[0].result()
    assert (await first_decision(pushary))["status"] == "cancelled"


async def test_a_signed_callback_cannot_approve_what_pushary_has_not_recorded(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        decision = await first_decision(pushary)
        assert not await deliver(environment, decision, "yes", secret="another secret")
        assert await deliver(environment, decision, "yes")
        await until(lambda: pushary.reads)
        assert refunds == []
        pushary.answer(decision, "no")
        await deliver(environment, decision, "no")
        assert await run.result() == "answered"
    assert refunds == []


async def test_an_answer_that_arrives_before_the_ask_returns_is_kept(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    loop = asyncio.get_running_loop()

    def answer_at_once(decision: Decision) -> None:
        pushary.answer(decision, "yes")
        asyncio.run_coroutine_threadsafe(deliver(environment, decision, "yes"), loop).result(10)

    pushary.before_create_response = answer_at_once
    async with worker(environment, pushary) as start:
        assert await (await start(RefundWorkflow.run, "customer-1", 480)).result() == "refunded"
    assert pushary.reads == 1


async def test_a_lost_callback_is_found_and_a_late_one_changes_nothing(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        decision = await first_decision(pushary)
        pushary.answer(decision, "yes")
        assert await run.result() == "refunded"
        assert await deliver(environment, decision, "yes")
    assert len(refunds) == 1


async def test_an_answer_already_recorded_is_used_at_once(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    pushary.created_as = {"status": "answered", "value": "yes"}
    async with worker(environment, pushary) as start:
        assert await (await start(RefundWorkflow.run, "customer-1", 480)).result() == "refunded"
    assert pushary.reads == 1


async def test_a_retried_ask_never_opens_a_second_question(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    pushary.lose_create_response = True
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        await until(lambda: pushary.creates >= 2)
        pushary.answer(await first_decision(pushary), "yes")
        assert await run.result() == "refunded"
    assert len(pushary.decisions) == 1


async def test_a_refused_request_fails_the_workflow_without_retrying(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.create_faults = [402]
    async with worker(environment, pushary) as start:
        with pytest.raises(WorkflowFailureError):
            await (await start(RefundWorkflow.run, "customer-1", 480)).result()
    assert (pushary.creates, refunds) == (1, [])


async def test_a_failed_check_does_not_end_the_wait(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    pushary.read_faults = [404]
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        pushary.answer(await first_decision(pushary), "yes")
        assert await run.result() == "refunded"
    assert pushary.reads == 2


async def test_a_stopped_agent_asks_nobody(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    pushary.created_as = {"status": "stopped", "value": None}
    async with worker(environment, pushary) as start:
        assert await (await start(RefundWorkflow.run, "customer-1", 480)).result() == "stopped"
    assert pushary.reads == 0


async def test_two_questions_at_once_keep_their_own_answers(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    async with worker(environment, pushary) as start:
        run = await start(TwoApproversWorkflow.run)
        await until(lambda: len(pushary.decisions) == 2)
        for decision in pushary.decisions.values():
            answer = "yes" if decision["externalId"] == "finance-1" else "no"
            pushary.answer(decision, answer)
            await deliver(environment, decision, answer)
        assert await run.result() == [True, False]


async def test_a_choice_returns_the_option(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    async with worker(environment, pushary) as start:
        run = await start(AskWorkflow.run, 600, {"type": "select", "options": ["Basic", "Plus"], "tool_name": "plan.change"})
        decision = await first_decision(pushary)
        assert (decision["expiresInSeconds"], decision["toolName"]) == (600, "plan.change")
        pushary.answer(decision, "Plus")
        await deliver(environment, decision, "Plus")
        assert await run.result() == HumanAnswer(decision["decisionId"], "answered", approved=True, answer="Plus")


async def test_a_wrong_timeout_fails_before_asking(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    async with worker(environment, pushary) as start:
        with pytest.raises(WorkflowFailureError):
            await (await start(AskWorkflow.run, 5, {})).result()
    assert pushary.creates == 0


@pytest.mark.parametrize("reason", ["stopped", "refused"])
async def test_a_cancel_during_the_ask_ends_the_workflow_as_cancelled(
    environment: WorkflowEnvironment, pushary: FakePushary, reason: str
) -> None:
    loop = asyncio.get_running_loop()
    runs: list[WorkflowHandle[Any, Any]] = []

    def cancel_run() -> None:
        while not runs:
            pass
        asyncio.run_coroutine_threadsafe(runs[0].cancel(), loop).result(10)

    pushary.before_request = cancel_run
    if reason == "stopped":
        pushary.created_as = {"status": "stopped", "value": None}
    else:
        pushary.create_faults = [402]
    async with worker(environment, pushary) as start:
        runs.append(await start(RefundWorkflow.run, "customer-1", 480))
        with pytest.raises(WorkflowFailureError) as failure:
            await runs[0].result()
    assert isinstance(failure.value.cause, CancelledError)


async def test_a_short_outage_right_after_the_callback_delays_the_answer_by_seconds(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.read_faults = [503] * 4
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        decision = await first_decision(pushary)
        pushary.answer(decision, "yes")
        await deliver(environment, decision, "yes")
        assert await run.result() == "refunded"
        description = await run.describe()
        assert description.close_time is not None
        assert (description.close_time - description.start_time).total_seconds() < 60


async def test_asking_keeps_trying_for_minutes_when_pushary_is_down(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.create_faults = [503] * 50
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        with pytest.raises(WorkflowFailureError):
            await run.result()
        description = await run.describe()
        assert description.close_time is not None
        assert (description.close_time - description.start_time).total_seconds() > 5 * 60


async def test_a_yes_that_lands_just_before_the_question_closes_still_counts(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.before_cancel = lambda decision: pushary.answer(decision, "yes")
    async with worker(environment, pushary) as start:
        run = await start(AskWorkflow.run, 60, {})
        decision = await first_decision(pushary)
        assert await run.result() == HumanAnswer(decision["decisionId"], "answered", approved=True, answer="yes")


async def test_the_other_questions_are_withdrawn_when_one_is_refused(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.create_faults = [402]
    async with worker(environment, pushary) as start:
        with pytest.raises(WorkflowFailureError):
            await (await start(ApproversWithdrawnTogetherWorkflow.run)).result()
    assert [decision["status"] for decision in pushary.decisions.values()] == ["cancelled"]


@pytest.mark.parametrize(
    ("recorded", "expected"),
    [
        ({"status": "answered", "value": "no", "note": "Only after Friday"}, ("answered", "no", "Only after Friday")),
        ({"status": "cancelled", "handoffAction": "stop"}, ("stopped", None, None)),
    ],
    ids=["note", "stop"],
)
async def test_a_note_and_a_stop_come_back(
    environment: WorkflowEnvironment, pushary: FakePushary, recorded: Decision, expected: tuple[str, ...]
) -> None:
    async with worker(environment, pushary) as start:
        run = await start(AskWorkflow.run, 600, {})
        decision = await first_decision(pushary)
        decision.update(recorded)
        await deliver(environment, decision, "no")
        result = await run.result()
    assert (result.status, result.answer, result.note) == expected
    assert not result.approved


async def test_a_second_cancel_does_not_stop_the_withdrawal(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    pushary.cancel_faults = [200, 503]
    async with worker(environment, pushary) as start:
        run = await start(ApproversWithdrawnTogetherWorkflow.run)
        await until(lambda: len(pushary.decisions) == 2)
        await run.cancel()
        with pytest.raises(WorkflowFailureError):
            await run.result()
    assert [decision["status"] for decision in pushary.decisions.values()] == ["cancelled", "cancelled"]


async def test_an_ask_cancelled_together_with_its_answer_stays_cancelled(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    task_queue = str(uuid.uuid4())
    async with worker(environment, pushary, task_queue=task_queue) as start:
        run = await start(AbortableWorkflow.run)
        decision = await first_decision(pushary)
        await asyncio.sleep(0.5)
    pushary.answer(decision, "yes")
    await deliver(environment, decision, "yes")
    await run.signal(AbortableWorkflow.abort)
    async with worker(environment, pushary, task_queue=task_queue):
        assert await run.result() == "aborted"


async def test_an_unknown_detail_fails_before_asking(environment: WorkflowEnvironment, pushary: FakePushary) -> None:
    async with worker(environment, pushary) as start:
        with pytest.raises(WorkflowFailureError) as failure:
            await (await start(AskWorkflow.run, 600, {"agent_name": "other"})).result()
    assert isinstance(failure.value.cause, ApplicationError)
    assert "agent_name" in str(failure.value.cause)
    assert pushary.creates == 0


async def test_a_dropped_connection_raises_the_documented_error(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.create_faults = [DROPPED_CONNECTION] * 50
    async with worker(environment, pushary) as start:
        with pytest.raises(WorkflowFailureError) as failure:
            await (await start(AskWorkflow.run, 600, {})).result()
    assert isinstance(failure.value.cause, ActivityError)
    assert isinstance(failure.value.cause.cause, ApplicationError)
    assert failure.value.cause.cause.type == "PusharyApiError"


async def test_a_withdrawal_pushary_did_not_record_is_tried_again(
    environment: WorkflowEnvironment, pushary: FakePushary
) -> None:
    pushary.unrecorded_cancels = 1
    async with worker(environment, pushary) as start:
        run = await start(RefundWorkflow.run, "customer-1", 480)
        decision = await first_decision(pushary)
        await run.cancel()
        with pytest.raises(WorkflowFailureError):
            await run.result()
    assert decision["status"] == "cancelled"
