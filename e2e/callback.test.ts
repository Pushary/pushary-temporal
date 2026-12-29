import { createHmac } from 'node:crypto'
import { WorkflowNotFoundError } from '@temporalio/client'
import { describe, expect, it, vi } from 'vitest'
import { createPusharyCallback } from '@pushary/temporal'

const SECRET = 'whsec_test'
const CALLBACK_URL = 'https://app.example.com/pushary?pusharyWorkflowId=order%2F1&pusharyRunId=run-1'

const signedRequest = (url = CALLBACK_URL, secret = SECRET, body = JSON.stringify({ correlationId: 'decision-1', answer: 'yes' })) => {
  const seconds = Math.floor(Date.now() / 1000)
  const signature = createHmac('sha256', secret).update(`${seconds}.${body}`).digest('hex')
  return new Request(url, { method: 'POST', body, headers: { 'pushary-signature': `t=${seconds},v1=${signature}` } })
}

const setup = (signal = vi.fn(async () => {})) => {
  const getHandle = vi.fn(() => ({ signal }))
  const client = { workflow: { getHandle } } as unknown as Parameters<typeof createPusharyCallback>[0]['client']
  return { signal, getHandle, callback: createPusharyCallback({ client, webhookSecret: SECRET }) }
}

describe('createPusharyCallback', () => {
  it('wakes the exact run that asked and passes no answer along', async () => {
    const { callback, getHandle, signal } = setup()
    expect((await callback(signedRequest())).status).toBe(200)
    expect(getHandle).toHaveBeenCalledWith('order/1', 'run-1')
    expect(signal.mock.calls).toEqual([['pushary-decision:decision-1']])
  })

  it('refuses a request Pushary did not sign', async () => {
    const { callback, signal } = setup()
    expect((await callback(signedRequest(CALLBACK_URL, 'another secret'))).status).toBe(401)
    expect((await callback(new Request(CALLBACK_URL, { method: 'POST', body: '{}' }))).status).toBe(401)
    expect(signal).not.toHaveBeenCalled()
  })

  it('accepts and ignores a callback that belongs to no Workflow', async () => {
    const { callback, signal } = setup()
    expect((await callback(signedRequest('https://app.example.com/pushary'))).status).toBe(200)
    expect((await callback(signedRequest(CALLBACK_URL, SECRET, '{}'))).status).toBe(200)
    expect(signal).not.toHaveBeenCalled()
  })

  it('accepts a callback for a finished run', async () => {
    const { callback } = setup(vi.fn(async () => Promise.reject(new WorkflowNotFoundError('done', 'order/1', 'run-1'))))
    expect((await callback(signedRequest())).status).toBe(200)
  })

  it('wakes the run that replaced the one that asked, after a reset', async () => {
    const signal = vi.fn(async () => {}).mockRejectedValueOnce(new WorkflowNotFoundError('reset', 'order/1', 'run-1'))
    const { callback, getHandle } = setup(signal)
    expect((await callback(signedRequest())).status).toBe(200)
    expect(getHandle.mock.calls).toEqual([['order/1', 'run-1'], ['order/1']])
    expect(signal).toHaveBeenCalledTimes(2)
  })

  it('fails when Temporal is down, so Pushary sends the callback again', async () => {
    const { callback } = setup(vi.fn(async () => Promise.reject(new Error('unavailable'))))
    await expect(callback(signedRequest())).rejects.toThrow('unavailable')
  })

  it('needs a signing secret', () => {
    vi.stubEnv('PUSHARY_WEBHOOK_SECRET', '')
    expect(() => createPusharyCallback({ client: { workflow: {} as never } })).toThrow(/PUSHARY_WEBHOOK_SECRET/)
    vi.unstubAllEnvs()
  })
})
