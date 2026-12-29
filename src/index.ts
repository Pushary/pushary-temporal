import { SimplePlugin } from '@temporalio/plugin'
import type { SandboxOutcome } from '@pushary/server'
import { createAdapterKernel } from '@pushary/server/adapters'
import { createActivities } from './activities'

export { createPusharyCallback, type PusharyCallbackOptions } from './callback'
export type { HumanAnswer, HumanAnswerStatus, HumanQuestion } from './protocol'
export type { EnrollResult } from '@pushary/server'

const kernel = createAdapterKernel('PusharyPlugin')

export interface PusharyPluginOptions {
  /** Pushary API key (pk_xxx.xxx). Defaults to `process.env.PUSHARY_API_KEY`. */
  readonly apiKey?: string
  /** Shown on the question so the person knows which agent is asking. */
  readonly agentName?: string
  /**
   * The public HTTPS address of your `createPusharyCallback` route. With it, a Workflow resumes as soon
   * as the person answers. Without it, the Workflow checks for an answer on a timer.
   */
  readonly callbackUrl?: string
  /** What a sandbox key answers: `approve` (default), `deny` or `no_answer`. A live key ignores it. */
  readonly sandboxOutcome?: SandboxOutcome
  /** Override the API base URL, for tests. */
  readonly baseUrl?: string
}

/** Registers the Activities that `askHuman` from `@pushary/temporal/workflow` calls. Pass it to the Worker. */
export class PusharyPlugin extends SimplePlugin {
  constructor({ apiKey, baseUrl, ...options }: PusharyPluginOptions = {}) {
    const activities = createActivities({ client: kernel.client({ apiKey, baseUrl }), ...options })
    super({ name: 'pushary.PusharyPlugin', activities: { ...activities } })
  }
}

/** Connect one customer's phone. Show them the returned link once. */
export const connect = kernel.connect
