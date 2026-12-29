"""Phone approvals for Temporal Workflows. Workflow code imports from ``pushary_temporal.workflow``."""

from __future__ import annotations

from dataclasses import replace

from pushary.adapters import AdapterKernel
from temporalio.plugin import SimplePlugin
from temporalio.worker import WorkflowRunner
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from ._activities import PusharyActivities
from ._callback import deliver_callback

__version__ = "0.1.1"
__all__ = ["PusharyPlugin", "connect", "deliver_callback"]

_kernel = AdapterKernel("PusharyPlugin")

connect = _kernel.connect


def _allow_in_sandbox(runner: WorkflowRunner | None) -> WorkflowRunner:
    if runner is None:
        raise ValueError("Pushary: PusharyPlugin needs a workflow runner.")
    if not isinstance(runner, SandboxedWorkflowRunner):
        return runner
    return replace(runner, restrictions=runner.restrictions.with_passthrough_modules("pushary_temporal"))


class PusharyPlugin(SimplePlugin):
    """Registers the Activities that ``ask_human`` calls. Pass it to the Worker.

    ``api_key`` defaults to ``PUSHARY_API_KEY``. ``callback_url`` is the public HTTPS address of the
    route that calls ``deliver_callback``. With it, a Workflow resumes as soon as the person answers.
    Without it, the Workflow checks for an answer on a timer.
    """

    def __init__(
        self,
        *,
        api_key: str | None = None,
        agent_name: str | None = None,
        callback_url: str | None = None,
        base_url: str | None = None,
    ) -> None:
        activities = PusharyActivities(
            _kernel.client(api_key, base_url),
            agent_name=agent_name,
            callback_url=callback_url,
        )
        super().__init__(
            "pushary.PusharyPlugin",
            activities=[activities.ask, activities.read, activities.close],
            workflow_runner=_allow_in_sandbox,
        )
