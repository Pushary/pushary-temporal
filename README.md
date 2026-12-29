# @pushary/temporal

Phone approvals for Temporal Workflows. Your Workflow asks, your user taps Approve or Deny, and the Workflow continues only after a yes.

`askHuman` waits durably: Worker restarts, deploys and long waits don't lose the question or the answer.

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
npm i @pushary/temporal
export PUSHARY_API_KEY=pk_xxx.xxx
```

It needs version 1.28 or later of the Temporal TypeScript SDK.

## Ask from a Workflow

Add the plugin to your Worker:

```ts
import { Worker } from '@temporalio/worker'
import { PusharyPlugin } from '@pushary/temporal'
import * as activities from './activities'

const worker = await Worker.create({
  taskQueue: 'refunds',
  workflowsPath: require.resolve('./workflows'),
  activities,
  plugins: [new PusharyPlugin({ agentName: 'Refund agent' })],
})
await worker.run()
```

Then ask from any Workflow on that Worker. Workflow code imports from `@pushary/temporal/workflow`:

```ts
import { proxyActivities } from '@temporalio/workflow'
import { askHuman } from '@pushary/temporal/workflow'
import type * as activities from './activities'

const { issueRefund } = proxyActivities<typeof activities>({ startToCloseTimeout: '30 seconds' })

export async function refundWorkflow(customerId: string, amount: number) {
  const answer = await askHuman({
    externalId: customerId,
    question: `Approve a $${amount} refund?`,
  })
  if (!answer.approved) return answer.status

  await issueRefund(customerId, amount, answer.decisionId)
  return 'refunded'
}
```

Pass `decisionId` to your payment provider as the idempotency key. An Activity can run more than once, and the same key stops a second payment.

`externalId` is your own id for the user. Take it from your data, never from model output: a prompt injection could send the approval to someone else.

## Connect a user's phone once

```ts
import { connect } from '@pushary/temporal'

const { universalLink } = await connect({ apiKey: process.env.PUSHARY_API_KEY! }, user.id)
```

Show `universalLink` to the signed-in user as a button or QR code.

## Resume at once with a callback

Without a callback, the Workflow looks for the answer on a timer: after 5 seconds, then at least every 30 seconds for the first 15 minutes, then at growing gaps of up to 15 minutes. That needs no public address, so it works on your machine. Each waiting question makes two requests a minute for its first 15 minutes, and they count toward your plan's request limit. Use a callback when many people are asked at once.

To resume as soon as the person answers, give the plugin the public address of a route:

```ts
new PusharyPlugin({ callbackUrl: 'https://app.example.com/api/pushary' })
```

```ts
import { Client, Connection } from '@temporalio/client'
import { createPusharyCallback } from '@pushary/temporal'

const client = new Client({ connection: Connection.lazy({ address: process.env.TEMPORAL_ADDRESS }) })

export const POST = createPusharyCallback({ client })
```

The route takes a standard `Request`, as in Next.js, Hono or Bun. It checks Pushary's signature with `PUSHARY_WEBHOOK_SECRET` and wakes the Workflow, which then reads the answer from Pushary itself. A lost callback only means a later answer: the Workflow still checks after 5 minutes, then at growing gaps of up to an hour.

## What comes back

| `status` | `approved` | Meaning |
|---|---|---|
| `answered` | `true` for a yes, `false` for a no | The person answered. For `select` and `input`, `approved` is `true` and `answer` holds what they chose or typed. |
| `expired` | `false` | Nobody answered in time, and the question is closed. |
| `cancelled` | `false` | The question was cancelled in Pushary. |
| `stopped` | `false` | The agent was stopped in Pushary, before or while the person was asked. |

`note` holds the person's own words when they added some, for example with Deny with note.

- **Cancel the Workflow** and it withdraws the question before it ends.
- **A refused question**, such as a wrong key or a missing plan, throws at once.
- **Pushary unreachable** for about ten minutes while asking, or at the deadline, throws. It can take up to half an hour when requests hang. A cancelled Workflow keeps trying to withdraw its question for just as long. It never counts as a yes.
- **To catch these errors**, look for an `ActivityFailure`. Its `cause` is normally an `ApplicationFailure` of type `PusharyApiError`, or a Temporal `TimeoutFailure` when the Activity itself ran out of time.

A question can outlive its Workflow. Terminate, a Workflow timeout and a Workflow that returns early run no cleanup, and Pushary may be unreachable when the question should be withdrawn. The question then stays on the phone until it expires, and its answer does nothing. When you ask several people at once, put the asks in one scope, so that an error in one withdraws the others:

```ts
import { CancellationScope } from '@temporalio/workflow'

const answers = await CancellationScope.cancellable(async () => {
  const scope = CancellationScope.current()
  const asks = approvers.map((externalId) => askHuman({ externalId, question: 'Sign the contract?' }))
  try {
    return await Promise.all(asks)
  } catch (error) {
    scope.cancel()
    await Promise.allSettled(asks)
    throw error
  }
})
```

A new run asks again: a Workflow retry, continue-as-new, or a reset to a point before the question.

## Options

`askHuman` takes these fields, plus the action details of a [Pushary decision](https://pushary.com/docs/agents/embed?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme) such as `toolName`, `parameters` and `presentation`:

| Field | What it does |
|---|---|
| `externalId` | The person who answers. Required. |
| `question` | What they are asked. Required. |
| `type`, `options` | `confirm` (default), `select` with `options`, or `input`. |
| `context` | Extra text under the question. |
| `timeoutSeconds` | How long they have, from 60 to 86400. Default 86400, one day. |
| `fallback` | Also ask a backup person after `afterSeconds`. |

The question and the answer are stored in the Workflow's history, so keep secrets out of them or use a Temporal payload codec. The API key never enters the history.

## Run the tests

```bash
npm install
npm run test:e2e
```

They pack this package, install it in a clean project and run it on a real Temporal test server. No account or phone is needed.

## Links

- [Pushary docs](https://pushary.com/docs/agents/adapters?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme) and [Partner plan](https://pushary.com/partners?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme).
- [Browser demo](https://pushary.com/try?utm_source=github&utm_medium=oss-adapter&utm_campaign=pushary-temporal&utm_content=readme) of one approval.
- Other durable runtimes: [Inngest and Vercel Workflow](https://github.com/Pushary/pushary-durable).

## License

MIT
