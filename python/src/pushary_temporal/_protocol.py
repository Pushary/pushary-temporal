from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, TypedDict

SHORTEST_TIMEOUT_SECONDS = 60
LONGEST_TIMEOUT_SECONDS = 24 * 60 * 60

WORKFLOW_ID_PARAMETER = "pusharyWorkflowId"
RUN_ID_PARAMETER = "pusharyRunId"

ASK_ACTIVITY = "pusharyAsk"
READ_ACTIVITY = "pusharyRead"
CLOSE_ACTIVITY = "pusharyClose"

HumanAnswerStatus = Literal["answered", "expired", "cancelled", "stopped"]
"""``stopped`` means the agent was stopped in Pushary, before or while the person was asked."""

DecisionStatus = Literal["pending", "answered", "expired", "cancelled", "stopped"]


def decision_signal_name(decision_id: str) -> str:
    return f"pushary-decision:{decision_id}"


class QuestionDetails(TypedDict, total=False):
    type: Literal["confirm", "select", "input"]
    """``confirm`` (default) for yes or no, ``select`` for one of ``options``, ``input`` for typed text."""
    options: Sequence[str]
    context: str
    """Shown under the question."""
    placeholder: str
    tool_name: str
    tool_target: str
    actor: str
    environment: str
    parameters: Mapping[str, str | int | float | bool]
    presentation: Mapping[str, Any]
    fallback: Mapping[str, Any]
    """Also ask this backup person if the customer has not answered."""
    escalate: Mapping[str, Any]
    require_device_unlock: bool
    require_reachable: bool


@dataclass(frozen=True)
class HumanQuestion:
    question: str
    external_id: str
    timeout_seconds: int
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OpenedDecision:
    decision_id: str
    status: DecisionStatus
    has_callback: bool


@dataclass(frozen=True)
class DecisionReference:
    decision_id: str


@dataclass(frozen=True)
class ObservedDecision:
    decision_id: str
    status: DecisionStatus
    approved: bool
    answer: str | None
    note: str | None = None
    closed_by_workflow: bool = False


@dataclass(frozen=True)
class HumanAnswer:
    decision_id: str
    status: HumanAnswerStatus
    approved: bool
    """True only for a yes to a ``confirm``, or an answered ``select`` or ``input``."""
    answer: str | None = None
    note: str | None = None
    """The person's own words with the answer. They never turn a no into a yes."""
