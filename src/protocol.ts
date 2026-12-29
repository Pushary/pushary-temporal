import type { DecisionFallback, DecisionSubject, DecisionType } from '@pushary/server'

export const SHORTEST_TIMEOUT_SECONDS = 60
export const LONGEST_TIMEOUT_SECONDS = 24 * 60 * 60

export const WORKFLOW_ID_PARAMETER = 'pusharyWorkflowId'
export const RUN_ID_PARAMETER = 'pusharyRunId'

export const decisionSignalName = (decisionId: string): string => `pushary-decision:${decisionId}`

export interface HumanQuestion extends Omit<DecisionSubject, 'approvalUrl'> {
  readonly question: string
  /** Your own stable id for the customer who decides. Take it from your data, never from model output. */
  readonly externalId: string
  /** `confirm` (default) for yes or no, `select` for one of `options`, `input` for typed text. */
  readonly type?: DecisionType
  readonly options?: readonly string[]
  /** Shown to the customer under the question. */
  readonly context?: string
  /** How long the customer has to answer, from 60 to 86400 seconds. Default 86400, one day. */
  readonly timeoutSeconds?: number
  /** Also ask this backup person if the customer has not answered. */
  readonly fallback?: DecisionFallback
}

/** `stopped` means the agent was stopped in Pushary, before or while the person was asked. */
export type HumanAnswerStatus = 'answered' | 'expired' | 'cancelled' | 'stopped'

export interface HumanAnswer {
  readonly decisionId: string
  readonly status: HumanAnswerStatus
  /** True only for a yes to a `confirm`, or an answered `select` or `input`. */
  readonly approved: boolean
  readonly answer: string | null
  /** The person's own words with the answer. They never turn a no into a yes. */
  readonly note: string | null
}

export interface OpenedDecision {
  readonly decisionId: string
  readonly status: 'pending' | HumanAnswerStatus
  readonly hasCallback: boolean
}

export type ObservedDecision = Omit<HumanAnswer, 'status'> & { readonly status: 'pending' | HumanAnswerStatus }

export type ClosedDecision = ObservedDecision & { readonly closedByWorkflow: boolean }

export interface DecisionReference {
  readonly decisionId: string
}

export interface PusharyActivities {
  pusharyAsk(question: HumanQuestion & { readonly timeoutSeconds: number }): Promise<OpenedDecision>
  pusharyRead(decision: DecisionReference): Promise<ObservedDecision>
  pusharyClose(decision: DecisionReference): Promise<ClosedDecision>
}
