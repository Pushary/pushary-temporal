import { activityInfo } from '@temporalio/activity'
import { ApplicationFailure } from '@temporalio/common'
import { deterministicKey, isApproved, PusharyApiError, type Decision, type PusharyServer, type SandboxOutcome } from '@pushary/server'
import { RUN_ID_PARAMETER, WORKFLOW_ID_PARAMETER, type ObservedDecision, type PusharyActivities } from './protocol'

const LONGEST_BACKOFF_MS = 100_000
const RETRYABLE_CLIENT_ERRORS: ReadonlySet<number> = new Set([408, 425, 429])

const isPermanent = ({ status }: PusharyApiError): boolean =>
  status >= 400 && status < 500 && !RETRYABLE_CLIENT_ERRORS.has(status)

const nextRetryDelay = (retryAfterMs = 0): number =>
  Math.max(retryAfterMs, Math.min(1_000 * 2 ** (activityInfo().attempt - 1), LONGEST_BACKOFF_MS))

const unavailable = (message: string, cause?: Error): ApplicationFailure =>
  ApplicationFailure.create({ message, type: 'PusharyApiError', details: [{ status: null }], nextRetryDelay: nextRetryDelay(), cause })

const toActivityFailure = (error: unknown): ApplicationFailure => {
  if (!(error instanceof PusharyApiError)) return unavailable(`The request to Pushary failed: ${String(error)}`, error instanceof Error ? error : undefined)
  return ApplicationFailure.create({
    message: error.message,
    type: 'PusharyApiError',
    details: [{ status: error.status }],
    nonRetryable: isPermanent(error),
    nextRetryDelay: nextRetryDelay(error.retryAfterMs),
  })
}

const orActivityFailure = async <T>(request: Promise<T>): Promise<T> => {
  try {
    return await request
  } catch (error) {
    throw toActivityFailure(error)
  }
}

const callbackUrlFor = (callbackUrl: string, workflowId: string, runId: string): string => {
  const url = new URL(callbackUrl)
  url.searchParams.set(WORKFLOW_ID_PARAMETER, workflowId)
  url.searchParams.set(RUN_ID_PARAMETER, runId)
  return url.toString()
}

const observed = (decision: Decision): ObservedDecision => ({
  decisionId: decision.decisionId,
  status: decision.handoffAction === 'stop' ? 'stopped' : decision.status,
  approved: decision.handoffAction !== 'stop' && isApproved(decision),
  answer: decision.status === 'answered' ? decision.value : null,
  note: decision.note ?? null,
})

export interface ActivityOptions {
  readonly client: PusharyServer
  readonly agentName?: string
  readonly callbackUrl?: string
  readonly sandboxOutcome?: SandboxOutcome
}

const requireHttpsCallback = (callbackUrl: string): void => {
  if (URL.canParse(callbackUrl) && new URL(callbackUrl).protocol === 'https:') return
  throw new Error('Pushary: callbackUrl must be a full https:// address.')
}

export const createActivities = ({ client, agentName, callbackUrl, sandboxOutcome }: ActivityOptions): PusharyActivities => {
  if (callbackUrl !== undefined) requireHttpsCallback(callbackUrl)
  const read = async (decisionId: string) => observed(await client.decisions.get(decisionId))

  return {
    pusharyAsk: async ({ timeoutSeconds, ...question }) => {
      const { activityId, workflowExecution, namespace } = activityInfo()
      if (!workflowExecution) throw ApplicationFailure.nonRetryable('Pushary: call askHuman from a Workflow.')
      const { workflowId, runId } = workflowExecution
      const created = await orActivityFailure(
        client.decisions.create({
          ...question,
          agentName,
          sandboxOutcome,
          expiresInSeconds: timeoutSeconds,
          callbackUrl: callbackUrl && callbackUrlFor(callbackUrl, workflowId, runId),
          idempotencyKey: deterministicKey([namespace, workflowId, runId, activityId]),
          wait: false,
        }),
      )
      return { decisionId: created.decisionId, status: created.status, hasCallback: callbackUrl !== undefined }
    },
    pusharyRead: ({ decisionId }) => orActivityFailure(read(decisionId)),
    pusharyClose: async ({ decisionId }) => {
      const { cancelled } = await orActivityFailure(client.decisions.cancel(decisionId))
      const decision = await orActivityFailure(read(decisionId))
      if (decision.status === 'pending') throw unavailable('Pushary did not close the question.')
      return { ...decision, closedByWorkflow: cancelled }
    },
  }
}
