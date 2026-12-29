import { WorkflowNotFoundError, type Client, type WorkflowHandle } from '@temporalio/client'
import { parseDecisionCallback, TIMESTAMPED_SIGNATURE_HEADER, verifyTimestampedWebhookSignature } from '@pushary/server'
import { decisionSignalName, RUN_ID_PARAMETER, WORKFLOW_ID_PARAMETER } from './protocol'

export interface PusharyCallbackOptions {
  readonly client: Pick<Client, 'workflow'>
  /** Your site's signing secret. Defaults to `process.env.PUSHARY_WEBHOOK_SECRET`. */
  readonly webhookSecret?: string
}

const requireWebhookSecret = (webhookSecret: string | undefined): string => {
  const secret = webhookSecret ?? process.env.PUSHARY_WEBHOOK_SECRET
  if (!secret) throw new Error('Pushary: set PUSHARY_WEBHOOK_SECRET or pass { webhookSecret } to createPusharyCallback.')
  return secret
}

const signalIfRunning = async (handle: WorkflowHandle, signalName: string): Promise<boolean> => {
  try {
    await handle.signal(signalName)
    return true
  } catch (error) {
    if (error instanceof WorkflowNotFoundError) return false
    throw error
  }
}

/**
 * The route behind `callbackUrl`. It checks Pushary's signature and wakes the Workflow that asked.
 * The Workflow then reads the answer from Pushary itself, so a callback never carries an approval.
 */
export const createPusharyCallback = ({ client, webhookSecret }: PusharyCallbackOptions) => {
  const secret = requireWebhookSecret(webhookSecret)

  return async (request: Request): Promise<Response> => {
    const body = await request.text()
    if (!verifyTimestampedWebhookSignature(body, request.headers.get(TIMESTAMPED_SIGNATURE_HEADER), secret)) {
      return new Response('bad signature', { status: 401 })
    }

    const { searchParams } = new URL(request.url)
    const workflowId = searchParams.get(WORKFLOW_ID_PARAMETER)
    const callback = parseDecisionCallback(body)
    if (!callback || !workflowId) return new Response('ignored')

    const signalName = decisionSignalName(callback.correlationId)
    const askingRunId = searchParams.get(RUN_ID_PARAMETER) ?? undefined
    if (!(await signalIfRunning(client.workflow.getHandle(workflowId, askingRunId), signalName))) {
      await signalIfRunning(client.workflow.getHandle(workflowId), signalName)
    }
    return new Response('ok')
  }
}
