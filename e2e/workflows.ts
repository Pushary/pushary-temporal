import { CancellationScope, isCancellation, proxyActivities, sleep } from '@temporalio/workflow'
import { askHuman, type HumanQuestion } from '@pushary/temporal/workflow'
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

export async function askWorkflow(question: HumanQuestion) {
  return askHuman(question)
}

export async function twoApproversWorkflow() {
  return Promise.all(['finance-1', 'legal-1'].map((externalId) => askHuman({ externalId, question: 'Sign the contract?' })))
}

export async function askAfterCancellationWorkflow() {
  try {
    await sleep('1 day')
  } catch (error) {
    if (isCancellation(error)) await askHuman({ externalId: 'customer-1', question: 'Too late?' })
  }
}

export async function approversWithdrawnTogetherWorkflow() {
  return CancellationScope.cancellable(async () => {
    const scope = CancellationScope.current()
    const asks = ['finance-1', 'legal-1'].map((externalId) => askHuman({ externalId, question: 'Sign the contract?' }))
    try {
      return await Promise.all(asks)
    } catch (error) {
      scope.cancel()
      await Promise.allSettled(asks)
      throw error
    }
  })
}
