import { randomUUID } from 'node:crypto'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'
import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'vitest'
import { WorkflowFailedError } from '@temporalio/client'
import { CancelledFailure } from '@temporalio/common'
import { TestWorkflowEnvironment } from '@temporalio/testing'
import { bundleWorkflowCode, Worker, type WorkflowBundleWithSourceMap } from '@temporalio/worker'
import { createPusharyCallback, PusharyPlugin } from '@pushary/temporal'
import * as activities from './activities'
import { DROPPED_CONNECTION, signedCallback, startFakePushary, until, WEBHOOK_SECRET } from './fake-pushary'
import {
  approversWithdrawnTogetherWorkflow,
  askAfterCancellationWorkflow,
  askWorkflow,
  refundWorkflow,
  twoApproversWorkflow,
} from './workflows'

const commonJs = createRequire(import.meta.url)('@pushary/temporal') as typeof import('@pushary/temporal')

let environment: TestWorkflowEnvironment
let workflowBundle: WorkflowBundleWithSourceMap
let pushary: Awaited<ReturnType<typeof startFakePushary>>
let callback: ReturnType<typeof createPusharyCallback>

beforeAll(async () => {
  ;[environment, workflowBundle, pushary] = await Promise.all([
    TestWorkflowEnvironment.createTimeSkipping(),
    bundleWorkflowCode({ workflowsPath: fileURLToPath(new URL('./workflows.ts', import.meta.url)) }),
    startFakePushary(),
  ])
  callback = createPusharyCallback({ client: environment.client, webhookSecret: WEBHOOK_SECRET })
}, 90_000)

afterAll(async () => {
  pushary?.close()
  await environment?.teardown()
})

beforeEach(() => {
  pushary.reset()
  activities.refunds.length = 0
})

const REPLAY_EVERY_STEP = 0
const KEEP_IN_MEMORY = 10

const withWorker = async <T>(
  callbackUrl: string | undefined,
  use: (taskQueue: string) => Promise<T>,
  Plugin = PusharyPlugin,
  maxCachedWorkflows = REPLAY_EVERY_STEP,
) => {
  const taskQueue = randomUUID()
  const worker = await Worker.create({
    connection: environment.nativeConnection,
    taskQueue,
    workflowBundle,
    activities,
    maxCachedWorkflows,
    plugins: [new Plugin({ apiKey: 'pk_test.sk_test', baseUrl: pushary.baseUrl, callbackUrl })],
  })
  return worker.runUntil(use(taskQueue))
}

const startRefund = (taskQueue: string) =>
  environment.client.workflow.start(refundWorkflow, { taskQueue, workflowId: `refund ${randomUUID()}`, args: ['customer-1', 480] })

const firstDecision = () => until(() => [...pushary.decisions.values()][0])

describe.each([
  ['with a callback route', 'https://app.example.com/pushary?tenant=acme', 250],
  ['without a callback route', undefined, 600],
])('%s', (_name, callbackUrl, mostEvents) => {
  const deliver = async (decision: Awaited<ReturnType<typeof firstDecision>>, answer: string) => {
    pushary.answer(decision, answer)
    if (callbackUrl) expect((await callback(signedCallback(decision, answer))).status).toBe(200)
  }

  test('a yes runs the refund once', () =>
    withWorker(callbackUrl, async (taskQueue) => {
      const run = await startRefund(taskQueue)
      const decision = await firstDecision()
      await deliver(decision, 'yes')
      expect(await run.result()).toBe('refunded')
      expect(activities.refunds).toEqual([{ customerId: 'customer-1', amount: 480, paymentKey: decision.decisionId }])
      expect(pushary.decisions.size).toBe(1)
    }))

  test('a no does not run the refund', () =>
    withWorker(callbackUrl, async (taskQueue) => {
      const run = await startRefund(taskQueue)
      await deliver(await firstDecision(), 'no')
      expect(await run.result()).toBe('answered')
      expect(activities.refunds).toEqual([])
    }))

  test('silence expires, withdraws the question and keeps the history small', () =>
    withWorker(callbackUrl, async (taskQueue) => {
      const run = await environment.client.workflow.start(askWorkflow, {
        taskQueue,
        workflowId: randomUUID(),
        args: [{ externalId: 'customer-1', question: 'Approve a $480 refund?', timeoutSeconds: 2 * 60 * 60 }],
      })
      expect(await run.result()).toMatchObject({ status: 'expired', approved: false, answer: null })
      expect((await firstDecision()).status).toBe('cancelled')
      expect((await run.fetchHistory()).events!.length).toBeLessThan(mostEvents)
    }, PusharyPlugin, KEEP_IN_MEMORY))

  test('cancelling the Workflow withdraws the question', () =>
    withWorker(callbackUrl, async (taskQueue) => {
      const run = await startRefund(taskQueue)
      const decision = await firstDecision()
      await run.cancel()
      await expect(run.result()).rejects.toThrow(WorkflowFailedError)
      expect(decision.status).toBe('cancelled')
    }))
})

const timerSeconds = async (run: { fetchHistory: () => Promise<{ events?: { timerStartedEventAttributes?: { startToFireTimeout?: { seconds?: unknown } | null } | null }[] | null }> }) =>
  (await run.fetchHistory()).events!.flatMap(({ timerStartedEventAttributes: timer }) =>
    timer ? [Number(timer.startToFireTimeout!.seconds)] : [],
  )

test('without a callback, checks stay 30 seconds apart for 15 minutes and then spread out', () =>
  withWorker(undefined, async (taskQueue) => {
    const run = await environment.client.workflow.start(askWorkflow, {
      taskQueue,
      workflowId: randomUUID(),
      args: [{ externalId: 'customer-1', question: 'Approve?', timeoutSeconds: 2 * 60 * 60 }],
    })
    await run.result()
    const pauses = await timerSeconds(run)
    expect(pauses.slice(0, 4)).toEqual([5, 10, 20, 30])
    const firstLonger = pauses.findIndex((pause) => pause > 30)
    const early = pauses.slice(0, firstLonger).reduce((total, pause) => total + pause, 0)
    expect(early).toBeGreaterThanOrEqual(14 * 60)
    expect(early).toBeLessThanOrEqual(16 * 60)
    expect(pauses.slice(firstLonger, firstLonger + 5)).toEqual([60, 120, 240, 480, 900])
  }, PusharyPlugin, KEEP_IN_MEMORY))

const CALLBACK_URL = 'https://app.example.com/pushary'

test('a signed callback cannot approve what Pushary has not recorded', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    const decision = await firstDecision()
    expect((await callback(signedCallback(decision, 'yes', 'another secret'))).status).toBe(401)
    expect((await callback(signedCallback(decision, 'yes'))).status).toBe(200)
    await until(() => pushary.counts.reads > 0)
    expect(activities.refunds).toEqual([])
    pushary.answer(decision, 'no')
    await callback(signedCallback(decision, 'no'))
    expect(await run.result()).toBe('answered')
  }))

test('an answer that arrives before the ask returns is kept', () => {
  pushary.onCreate.beforeResponse = async (decision) => {
    pushary.answer(decision, 'yes')
    await callback(signedCallback(decision, 'yes'))
    decision.status = 'pending'
    setTimeout(() => (decision.status = 'answered'), 0)
  }
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    expect(await (await startRefund(taskQueue)).result()).toBe('refunded')
    expect(pushary.counts.reads).toBe(1)
  })
})

test('cancelling while the question is being opened still withdraws it', () => {
  let cancel = async () => {}
  pushary.onCreate.beforeResponse = () => cancel()
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const workflowId = randomUUID()
    cancel = async () => void (await environment.client.workflow.getHandle(workflowId).cancel())
    const run = await environment.client.workflow.start(refundWorkflow, { taskQueue, workflowId, args: ['customer-1', 480] })
    await expect(run.result()).rejects.toThrow(WorkflowFailedError)
    expect((await firstDecision()).status).toBe('cancelled')
  })
})

test('a lost callback is found by the next check', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    pushary.answer(await firstDecision(), 'yes')
    expect(await run.result()).toBe('refunded')
  }))

test('a repeated callback for a finished run is accepted and changes nothing', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    const decision = await firstDecision()
    pushary.answer(decision, 'yes')
    await callback(signedCallback(decision, 'yes'))
    await run.result()
    expect((await callback(signedCallback(decision, 'yes'))).status).toBe(200)
    expect(activities.refunds).toHaveLength(1)
  }))

test('an answer already recorded when the question opens is used at once', () => {
  Object.assign(pushary.onCreate, { status: 'answered', value: 'yes' })
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    expect(await (await startRefund(taskQueue)).result()).toBe('refunded')
    expect(pushary.counts.reads).toBe(1)
  })
})

test('a retried ask never opens a second question', () => {
  pushary.faults.loseCreateResponse = true
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    await until(() => pushary.counts.creates >= 2)
    pushary.answer(await firstDecision(), 'yes')
    expect(await run.result()).toBe('refunded')
    expect(pushary.decisions.size).toBe(1)
  })
})

test.each([
  ['an ES module', PusharyPlugin, 402],
  ['CommonJS', commonJs.PusharyPlugin, 401],
])('a refused request fails the Workflow without retrying, as %s', (_name, Plugin, status) => {
  pushary.faults.create = [status]
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    await expect((await startRefund(taskQueue)).result()).rejects.toThrow(WorkflowFailedError)
    expect(pushary.counts.creates).toBe(1)
    expect(activities.refunds).toEqual([])
  }, Plugin)
})

test('a failed check does not end the wait', () => {
  pushary.faults.read = [404]
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    pushary.answer(await firstDecision(), 'yes')
    expect(await run.result()).toBe('refunded')
    expect(pushary.counts.reads).toBe(2)
  })
})

test('a stopped agent asks nobody', () => {
  pushary.onCreate.status = 'stopped'
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    expect(await (await startRefund(taskQueue)).result()).toBe('stopped')
    expect(pushary.counts.reads).toBe(0)
  })
})

test('two questions at once keep their own answers', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await environment.client.workflow.start(twoApproversWorkflow, { taskQueue, workflowId: randomUUID() })
    await until(() => pushary.decisions.size === 2)
    for (const decision of pushary.decisions.values()) {
      const answer = decision.externalId === 'finance-1' ? 'yes' : 'no'
      pushary.answer(decision, answer)
      await callback(signedCallback(decision, answer))
    }
    expect((await run.result()).map(({ approved }) => approved)).toEqual([true, false])
  }))

test('a choice returns the option, and a wrong timeout fails before asking', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const start = (timeoutSeconds: number) =>
      environment.client.workflow.start(askWorkflow, {
        taskQueue,
        workflowId: randomUUID(),
        args: [{ externalId: 'customer-1', question: 'Which plan?', type: 'select', options: ['Basic', 'Plus'], timeoutSeconds }],
      })
    await expect((await start(5)).result()).rejects.toThrow(WorkflowFailedError)
    expect(pushary.counts.creates).toBe(0)

    const run = await start(600)
    const decision = await firstDecision()
    expect(decision.expiresInSeconds).toBe(600)
    pushary.answer(decision, 'Plus')
    await callback(signedCallback(decision, 'Plus'))
    expect(await run.result()).toMatchObject({ status: 'answered', approved: true, answer: 'Plus' })
  }))

test('a Workflow that is already cancelled asks nobody', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await environment.client.workflow.start(askAfterCancellationWorkflow, { taskQueue, workflowId: randomUUID() })
    await run.cancel()
    await expect(run.result()).rejects.toMatchObject({ cause: expect.any(CancelledFailure) })
    expect(pushary.counts.creates).toBe(0)
  }))

test.each([
  ['the agent was stopped', () => void (pushary.onCreate.status = 'stopped')],
  ['Pushary refuses the question', () => void (pushary.faults.create = [402])],
])('a cancel during the ask ends the Workflow as cancelled when %s', (_name, arrange) => {
  arrange()
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const workflowId = randomUUID()
    pushary.beforeRequest = async () => void (await environment.client.workflow.getHandle(workflowId).cancel())
    const run = await environment.client.workflow.start(refundWorkflow, { taskQueue, workflowId, args: ['customer-1', 480] })
    await expect(run.result()).rejects.toMatchObject({ cause: expect.any(CancelledFailure) })
  })
})

test('a short outage right after the callback delays the answer by seconds, not an hour', () => {
  pushary.faults.read = [503, 503, 503, 503]
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    const decision = await firstDecision()
    pushary.answer(decision, 'yes')
    await callback(signedCallback(decision, 'yes'))
    expect(await run.result()).toBe('refunded')
    const { startTime, closeTime } = await run.describe()
    expect(closeTime!.getTime() - startTime.getTime()).toBeLessThan(60_000)
  })
})

test('asking keeps trying for minutes when Pushary is down and asks to retry in seconds', () => {
  pushary.faults.create = Array<number>(50).fill(503)
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    await expect(run.result()).rejects.toThrow(WorkflowFailedError)
    const { startTime, closeTime } = await run.describe()
    expect(closeTime!.getTime() - startTime.getTime()).toBeGreaterThan(5 * 60_000)
  })
})

test('a yes that lands just before the question closes still counts', () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    pushary.beforeCancel = (decision) => pushary.answer(decision, 'yes')
    const run = await environment.client.workflow.start(askWorkflow, {
      taskQueue,
      workflowId: randomUUID(),
      args: [{ externalId: 'customer-1', question: 'Approve?', timeoutSeconds: 60 }],
    })
    const { decisionId } = await firstDecision()
    expect(await run.result()).toEqual({ decisionId, status: 'answered', approved: true, answer: 'yes', note: null })
  }))

test('one scope withdraws the other questions when one is refused', () => {
  pushary.faults.create = [402]
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await environment.client.workflow.start(approversWithdrawnTogetherWorkflow, { taskQueue, workflowId: randomUUID() })
    await expect(run.result()).rejects.toThrow(WorkflowFailedError)
    expect([...pushary.decisions.values()].map(({ status }) => status)).toEqual(['cancelled'])
  })
})

test("the person's note comes back, and a stop during the wait is reported as stopped", () =>
  withWorker(CALLBACK_URL, async (taskQueue) => {
    const ask = async () => {
      pushary.decisions.clear()
      const run = await environment.client.workflow.start(askWorkflow, {
        taskQueue,
        workflowId: randomUUID(),
        args: [{ externalId: 'customer-1', question: 'Approve?' }],
      })
      return { run, decision: await firstDecision() }
    }
    const noted = await ask()
    Object.assign(noted.decision, { status: 'answered', value: 'no', note: 'Only after Friday' })
    await callback(signedCallback(noted.decision, 'no'))
    expect(await noted.run.result()).toMatchObject({ status: 'answered', approved: false, note: 'Only after Friday' })

    const stopped = await ask()
    Object.assign(stopped.decision, { status: 'cancelled', handoffAction: 'stop' })
    await callback(signedCallback(stopped.decision, 'no'))
    expect(await stopped.run.result()).toMatchObject({ status: 'stopped', approved: false })
  }))

test('a dropped connection fails with the documented error', () => {
  pushary.faults.create = Array<number>(50).fill(DROPPED_CONNECTION)
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    await expect(run.result()).rejects.toMatchObject({ cause: { cause: { type: 'PusharyApiError' } } })
  })
})

test('a withdrawal Pushary did not record is tried again', () => {
  pushary.faults.unrecordedCancels = 1
  return withWorker(CALLBACK_URL, async (taskQueue) => {
    const run = await startRefund(taskQueue)
    const decision = await firstDecision()
    await run.cancel()
    await expect(run.result()).rejects.toThrow(WorkflowFailedError)
    expect(decision.status).toBe('cancelled')
  })
})
