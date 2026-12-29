import { afterEach, expect, it, vi } from 'vitest'
import { PusharyPlugin } from '@pushary/temporal'

afterEach(() => vi.unstubAllEnvs())

it('stops the Worker from starting without an API key', () => {
  vi.stubEnv('PUSHARY_API_KEY', '')
  expect(() => new PusharyPlugin()).toThrow(/PUSHARY_API_KEY/)
})

it('stops the Worker from starting with a callback address Pushary cannot call', () => {
  expect(() => new PusharyPlugin({ apiKey: 'pk_test.sk_test', callbackUrl: '/api/pushary' })).toThrow(/callbackUrl/)
  expect(() => new PusharyPlugin({ apiKey: 'pk_test.sk_test', callbackUrl: 'http://app.example.com/pushary' })).toThrow(/callbackUrl/)
})
