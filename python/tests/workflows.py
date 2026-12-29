from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from pushary_temporal.workflow import HumanAnswer, ask_human
from temporalio import activity, workflow

refunds: list[tuple[str, int, str]] = []


@activity.defn
async def issue_refund(customer_id: str, amount: int, payment_key: str) -> None:
    refunds.append((customer_id, amount, payment_key))


@workflow.defn
class RefundWorkflow:
    @workflow.run
    async def run(self, customer_id: str, amount: int) -> str:
        answer = await ask_human(f"Approve a ${amount} refund?", external_id=customer_id)
        if not answer.approved:
            return answer.status

        await workflow.execute_activity(
            issue_refund,
            args=[customer_id, amount, answer.decision_id],
            start_to_close_timeout=timedelta(seconds=30),
        )
        return "refunded"


@workflow.defn
class AskWorkflow:
    @workflow.run
    async def run(self, timeout_seconds: int, details: dict[str, Any]) -> HumanAnswer:
        return await ask_human("Which plan?", external_id="customer-1", timeout_seconds=timeout_seconds, **details)


@workflow.defn
class TwoApproversWorkflow:
    @workflow.run
    async def run(self) -> list[bool]:
        answers = await asyncio.gather(
            *(ask_human("Sign the contract?", external_id=external_id) for external_id in ("finance-1", "legal-1"))
        )
        return [answer.approved for answer in answers]


@workflow.defn
class ApproversWithdrawnTogetherWorkflow:
    @workflow.run
    async def run(self) -> None:
        asks = [
            asyncio.create_task(ask_human("Sign the contract?", external_id=external_id))
            for external_id in ("finance-1", "legal-1")
        ]
        try:
            await asyncio.gather(*asks)
        except BaseException:
            for ask in asks:
                ask.cancel()
            await asyncio.gather(*asks, return_exceptions=True)
            raise


@workflow.defn
class AbortableWorkflow:
    def __init__(self) -> None:
        self._is_aborted = False

    @workflow.run
    async def run(self) -> str:
        ask = asyncio.create_task(ask_human("Send the invoice?", external_id="customer-1"))
        await workflow.wait_condition(lambda: self._is_aborted)
        ask.cancel()
        try:
            return (await ask).status
        except asyncio.CancelledError:
            return "aborted"

    @workflow.signal
    def abort(self) -> None:
        self._is_aborted = True
