# pushary-temporal

Phone approvals for Temporal Workflows. Your Workflow asks, your user taps Approve or Deny, and the Workflow continues only after a yes.

`ask_human` waits durably: Worker restarts, deploys and long waits don't lose the question or the answer.

<p align="center">
  <img src="https://pushary.com/press/readme/builder-approval-light.png" alt="An AI finance agent asks its user on their phone to approve sending $300 to a vendor, with Approve, Deny and Deny with note" width="720" />
</p>

## What you need

- A Pushary Partner plan, from $99 a month. [Start the trial](https://pushary.com/sign-up?from=agent&plan=partner&utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=partner-start).
- An API key from [Partner onboarding](https://pushary.com/onboarding/partner?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=partner-start). Keep it on the Worker.
- Your users install the free Pushary app ([iPhone](https://apps.apple.com/us/app/pushary/id6785677563), [Android](https://play.google.com/store/apps/details?id=com.pushary.app)) and open your connect link once. They never sign up or pay.
- No phone at hand? Test with a [sandbox key](https://pushary.com/docs/agents/embed-testing?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=guide#api-sandbox). A simulator answers right away and nobody gets a notification.

## Install

```bash
pip install pushary-temporal
export PUSHARY_API_KEY=pk_xxx.xxx
```

It needs Python 3.11 or later and version 1.38 or later of the Temporal Python SDK.

## Ask from a Workflow

Add the plugin to your Worker:

```python
from temporalio.client import Client
from temporalio.worker import Worker

from pushary_temporal import PusharyPlugin

client = await Client.connect("localhost:7233")
worker = Worker(
    client,
    task_queue="refunds",
    workflows=[RefundWorkflow],
    activities=[issue_refund],
    plugins=[PusharyPlugin(agent_name="Refund agent")],
)
await worker.run()
```

Then ask from any Workflow on that Worker. Workflow code imports from `pushary_temporal.workflow`:

```python
from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from pushary_temporal.workflow import ask_human

    from activities import issue_refund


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
```

Pass `decision_id` to your payment provider as the idempotency key. An Activity can run more than once, and the same key stops a second payment.

`external_id` is your own id for the user. Take it from your data, never from model output: a prompt injection could send the approval to someone else.

## Connect a user's phone once

```python
from pushary_temporal import connect

link = connect(user.id)
```

Show `link` to the signed-in user as a button or QR code.

## Resume at once with a callback

Without a callback, the Workflow looks for the answer on a timer: after 5 seconds, then at least every 30 seconds for the first 15 minutes, then at growing gaps of up to 15 minutes. That needs no public address, so it works on your machine. Each waiting question makes two requests a minute for its first 15 minutes, and they count toward your plan's request limit. Use a callback when many people are asked at once.

To resume as soon as the person answers, give the plugin the public address of a route:

```python
PusharyPlugin(callback_url="https://app.example.com/api/pushary")
```

```python
from fastapi import FastAPI, Request, Response

from pushary_temporal import deliver_callback

app = FastAPI()


@app.post("/api/pushary")
async def pushary(request: Request) -> Response:
    signed = await deliver_callback(
        temporal_client,
        url=str(request.url),
        body=await request.body(),
        signature=request.headers.get("pushary-signature"),
    )
    return Response(status_code=200 if signed else 401)
```

`deliver_callback` works with any web framework. It checks Pushary's signature with `PUSHARY_WEBHOOK_SECRET` and wakes the Workflow, which then reads the answer from Pushary itself. A lost callback only means a later answer: the Workflow still checks after 5 minutes, then at growing gaps of up to an hour.

## What comes back

| `status` | `approved` | Meaning |
|---|---|---|
| `answered` | `True` for a yes, `False` for a no | The person answered. For `select` and `input`, `approved` is `True` and `answer` holds what they chose or typed. |
| `expired` | `False` | Nobody answered in time, and the question is closed. |
| `cancelled` | `False` | The question was cancelled in Pushary. |
| `stopped` | `False` | The agent was stopped in Pushary, before or while the person was asked. |

`note` holds the person's own words when they added some, for example with Deny with note.

- **Cancel the Workflow** and it withdraws the question before it ends.
- **A refused question**, such as a wrong key or a missing plan, raises at once.
- **Pushary unreachable** for about ten minutes while asking, or at the deadline, raises. It can take up to half an hour when requests hang. A cancelled Workflow keeps trying to withdraw its question for just as long. It never counts as a yes.
- **To catch these errors**, look for an `ActivityError`. Its `cause` is normally an `ApplicationError` of type `PusharyApiError`, or a Temporal `TimeoutError` when the Activity itself ran out of time.

A question can outlive its Workflow. Terminate, a Workflow timeout and a Workflow that returns early run no cleanup, and Pushary may be unreachable when the question should be withdrawn. The question then stays on the phone until it expires, and its answer does nothing. When you ask several people at once, cancel the rest yourself, so that an error in one withdraws the others:

```python
asks = [asyncio.create_task(ask_human("Sign the contract?", external_id=approver)) for approver in approvers]
try:
    answers = await asyncio.gather(*asks)
except BaseException:
    for ask in asks:
        ask.cancel()
    await asyncio.gather(*asks, return_exceptions=True)
    raise
```

A new run asks again: a Workflow retry, continue-as-new, or a reset to a point before the question.

## Options

`ask_human` takes these arguments, plus the action details of a [Pushary decision](https://pushary.com/docs/agents/embed?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme) such as `tool_name`, `parameters` and `presentation`:

| Argument | What it does |
|---|---|
| `external_id` | The person who answers. Required. |
| `question` | What they are asked. Required. |
| `type`, `options` | `confirm` (default), `select` with `options`, or `input`. |
| `context` | Extra text under the question. |
| `timeout_seconds` | How long they have, from 60 to 86400. Default 86400, one day. |
| `fallback` | Also ask a backup person after `afterSeconds`. |

The question and the answer are stored in the Workflow's history, so keep secrets out of them or use a Temporal payload codec. The API key never enters the history.

## Run the tests

```bash
pip install -e ".[test]"
pytest
```

They run on a real Temporal test server. No account or phone is needed.

## Links

- [Pushary docs](https://pushary.com/docs/agents/adapters?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme) and [Partner plan](https://pushary.com/partners?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme).
- [Browser demo](https://pushary.com/try?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme) of one approval.
- [`@pushary/temporal`](https://github.com/Pushary/pushary-temporal), the same for TypeScript.

## License

MIT
