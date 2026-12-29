import {
  ApplicationFailure,
  CancellationScope,
  condition,
  defineSignal,
  isCancellation,
  proxyActivities,
  setHandler,
} from '@temporalio/workflow'
import {
  decisionSignalName,
  LONGEST_TIMEOUT_SECONDS,
  SHORTEST_TIMEOUT_SECONDS,
  type HumanAnswer,
  type HumanQuestion,
  type ObservedDecision,
  type OpenedDecision,
  type PusharyActivities,
} from './protocol'

export type { HumanAnswer, HumanAnswerStatus, HumanQuestion } from './protocol'

const SECOND = 1_000
const MINUTE = 60 * SECOND

interface CheckSchedule {
  readonly first: number
  readonly longest: number
  readonly longestEarly: number
  readonly earlyFor: number
}

const CHECKS_WITH_CALLBACK: CheckSchedule = {
  first: 5 * MINUTE,
  longest: 60 * MINUTE,
  longestEarly: 60 * MINUTE,
  earlyFor: 0,
}
const CHECKS_WITHOUT_CALLBACK: CheckSchedule = {
  first: 5 * SECOND,
  longest: 15 * MINUTE,
  longestEarly: 30 * SECOND,
  earlyFor: 15 * MINUTE,
}
const RECHECK_AFTER_FAILURE = 5 * SECOND

const ABOUT_TEN_MINUTES_OF_ATTEMPTS = { maximumAttempts: 12 }

const { pusharyAsk } = proxyActivities<PusharyActivities>({
  startToCloseTimeout: '30 seconds',
  retry: ABOUT_TEN_MINUTES_OF_ATTEMPTS,
})
const { pusharyClose } = proxyActivities<PusharyActivities>({
  startToCloseTimeout: '100 seconds',
  retry: ABOUT_TEN_MINUTES_OF_ATTEMPTS,
})
const { pusharyRead } = proxyActivities<PusharyActivities>({
  startToCloseTimeout: '30 seconds',
  retry: { maximumAttempts: 4 },
})

const pauseAfter = (pause: number, waited: number, checks: CheckSchedule): number =>
  Math.min(pause * 2, waited < checks.earlyFor ? checks.longestEarly : checks.longest)

const isSettled = (decision: ObservedDecision | null): decision is HumanAnswer =>
  decision !== null && decision.status !== 'pending'

const readUnlessUnavailable = async (decisionId: string): Promise<ObservedDecision | null> => {
  try {
    return await pusharyRead({ decisionId })
  } catch (error) {
    if (isCancellation(error)) throw error
    return null
  }
}

const closeAtDeadline = async (decisionId: string): Promise<HumanAnswer> => {
  const { closedByWorkflow, ...decision } = await pusharyClose({ decisionId })
  return isSettled(decision) && !closedByWorkflow
    ? decision
    : { decisionId, status: 'expired', approved: false, answer: null, note: null }
}

const withdraw = (decisionId: string): Promise<unknown> =>
  CancellationScope.nonCancellable(() => pusharyClose({ decisionId })).catch(() => undefined)

const requireValidTimeout = (seconds: number): number => {
  if (Number.isInteger(seconds) && seconds >= SHORTEST_TIMEOUT_SECONDS && seconds <= LONGEST_TIMEOUT_SECONDS) return seconds
  throw ApplicationFailure.nonRetryable(
    `Pushary: timeoutSeconds must be a whole number from ${SHORTEST_TIMEOUT_SECONDS} to ${LONGEST_TIMEOUT_SECONDS}.`,
  )
}

const throwIfCancelled = async (): Promise<void> => {
  const scope = CancellationScope.current()
  if (scope.consideredCancelled) await scope.cancelRequested
}

const openDecision = async (question: HumanQuestion & { readonly timeoutSeconds: number }): Promise<OpenedDecision> => {
  await throwIfCancelled()
  try {
    return await CancellationScope.nonCancellable(() => pusharyAsk(question))
  } catch (error) {
    await throwIfCancelled()
    throw error
  }
}

/**
 * Ask a person and wait durably for the answer. Register `PusharyPlugin` on the Worker first.
 *
 * Continue only when `approved` is true. A no, an expired question and a stopped agent all return
 * `approved: false`. If Pushary refuses the question or stays unreachable, this throws.
 */
export const askHuman = async (question: HumanQuestion): Promise<HumanAnswer> => {
  const timeoutSeconds = requireValidTimeout(question.timeoutSeconds ?? LONGEST_TIMEOUT_SECONDS)
  const { decisionId, status, hasCallback } = await openDecision({ ...question, timeoutSeconds })
  if (status === 'stopped') {
    await throwIfCancelled()
    return { decisionId, status, approved: false, answer: null, note: null }
  }

  let shouldCheck = status !== 'pending'
  setHandler(defineSignal(decisionSignalName(decisionId)), () => {
    shouldCheck = true
  })

  const openedAt = Date.now()
  const deadline = openedAt + timeoutSeconds * SECOND
  const checks = hasCallback ? CHECKS_WITH_CALLBACK : CHECKS_WITHOUT_CALLBACK
  try {
    let pause = checks.first
    let wasUnavailable = false
    while (Date.now() < deadline) {
      await condition(() => shouldCheck, Math.min(pause, deadline - Date.now()))
      shouldCheck = false
      const decision = await readUnlessUnavailable(decisionId)
      if (isSettled(decision)) return decision
      const isUnavailable = decision === null
      pause = isUnavailable && !wasUnavailable ? RECHECK_AFTER_FAILURE : pauseAfter(pause, Date.now() - openedAt, checks)
      wasUnavailable = isUnavailable
    }
    return await closeAtDeadline(decisionId)
  } catch (error) {
    if (isCancellation(error)) await withdraw(decisionId)
    throw error
  }
}
