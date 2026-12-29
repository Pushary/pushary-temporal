import { createHmac } from 'node:crypto'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'

export const WEBHOOK_SECRET = 'whsec_e2e'
export const DROPPED_CONNECTION = 0

interface FakeDecision {
  readonly decisionId: string
  readonly externalId: string
  readonly callbackUrl?: string
  readonly expiresInSeconds: number
  readonly type?: string
  status: string
  value: string | null
  note?: string
  handoffAction?: 'stop'
}

export const startFakePushary = async () => {
  const decisions = new Map<string, FakeDecision>()
  const faults = { create: [] as number[], loseCreateResponse: false, read: [] as number[], unrecordedCancels: 0 }
  const counts = { creates: 0, reads: 0, cancels: 0 }
  const onCreate: { status: string; value: string | null; beforeResponse?: (decision: FakeDecision) => Promise<void> } = {
    status: 'pending',
    value: null,
  }

  const service: { beforeRequest?: () => Promise<void>; beforeCancel?: (decision: FakeDecision) => void } = {}

  const respond = async (method: string, path: string, body: any): Promise<[number, unknown]> => {
    const id = decodeURIComponent(path.split('/').pop()!)
    if (method === 'POST') {
      await service.beforeRequest?.()
      counts.creates++
      const fault = faults.create.shift()
      if (fault !== undefined) return [fault, { error: `create refused with ${fault}` }]
      const decisionId = `decision-${body.idempotencyKey}`
      if (!decisions.has(decisionId)) decisions.set(decisionId, { ...body, decisionId, status: onCreate.status, value: onCreate.value })
      if (faults.loseCreateResponse) {
        faults.loseCreateResponse = false
        return [503, { error: 'response lost' }]
      }
      await onCreate.beforeResponse?.(decisions.get(decisionId)!)
      const { status, value } = decisions.get(decisionId)!
      return [200, { decisionId, status, value, answered: status === 'answered' }]
    }
    const decision = decisions.get(id)
    if (method === 'DELETE') {
      counts.cancels++
      if (!decision) return [404, { error: 'not found' }]
      if (faults.unrecordedCancels > 0) {
        faults.unrecordedCancels--
        return [200, { decisionId: id, cancelled: false, status: decision.status }]
      }
      service.beforeCancel?.(decision)
      if (decision.status === 'pending') decision.status = 'cancelled'
      const cancelled = decision.status === 'cancelled'
      return [200, { decisionId: id, cancelled, status: decision.status }]
    }
    counts.reads++
    const fault = faults.read.shift()
    if (fault) return [fault, { error: `read refused with ${fault}` }]
    if (!decision) return [404, { error: 'not found' }]
    return [200, { type: 'confirm', ...decision, answered: decision.status === 'answered' }]
  }

  const server = createServer(async (request, response) => {
    let raw = ''
    for await (const chunk of request) raw += chunk
    const [status, body] = await respond(request.method!, new URL(request.url!, 'http://fake').pathname, raw ? JSON.parse(raw) : undefined)
    if (status === DROPPED_CONNECTION) return void request.socket.destroy()
    response.writeHead(status, { 'content-type': 'application/json', ...(status === 503 && { 'retry-after': '5' }) })
    response.end(JSON.stringify(body))
  })
  await new Promise<void>((ready) => server.listen(0, '127.0.0.1', ready))

  return Object.assign(service, {
    baseUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    decisions,
    faults,
    counts,
    onCreate,
    answer: (decision: FakeDecision, value: string) => Object.assign(decision, { status: 'answered', value }),
    reset: () => {
      decisions.clear()
      Object.assign(faults, { create: [], loseCreateResponse: false, read: [], unrecordedCancels: 0 })
      Object.assign(counts, { creates: 0, reads: 0, cancels: 0 })
      Object.assign(onCreate, { status: 'pending', value: null, beforeResponse: undefined })
      Object.assign(service, { beforeRequest: undefined, beforeCancel: undefined })
    },
    close: () => server.close(),
  })
}

export const signedCallback = (decision: FakeDecision, answer: string, secret = WEBHOOK_SECRET) => {
  const body = JSON.stringify({ correlationId: decision.decisionId, answer, value: answer, answeredAt: new Date().toISOString() })
  const seconds = Math.floor(Date.now() / 1000)
  const signature = createHmac('sha256', secret).update(`${seconds}.${body}`).digest('hex')
  return new Request(decision.callbackUrl!, { method: 'POST', body, headers: { 'pushary-signature': `t=${seconds},v1=${signature}` } })
}

export const until = async <T>(read: () => T | undefined | false): Promise<T> => {
  for (let attempt = 0; attempt < 200; attempt++) {
    const value = read()
    if (value) return value
    await new Promise((wake) => setTimeout(wake, 50))
  }
  throw new Error('Condition was not met in time')
}
