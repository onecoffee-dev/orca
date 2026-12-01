import { expect, it, onTestFinished, vi } from 'vitest'
import type { AgentSessionSubscribeEvent } from '../../../../../../shared/agent-session/agent-session-wire'
import { validProviderReceived } from '../../../../../../shared/agent-session/view/live-read/agent-session-provider-received'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../../shared/agent-session/journal/agent-session-journal-types'
import type { ClaudeSession } from '../../../../../claude/structured/claude-structured-session-state'
import * as claudeDispatch from '../../../../../claude/structured/dispatch/claude-structured-dispatch'
import { resolveClaudeReplayTurn } from '../../../../../claude/structured/turns/claude-replay-turn-resolution'
import * as userQueue from '../../../../../claude/sdk-transport/claude-agent-sdk-user-message-queue'
import { sendRelayedInput } from '../../../../../provider-relay/relayed-provider-input'
import * as receiptDelivery from '../agent-session-provider-received'
import { SubscriberDeliveryLane } from '../agent-session-subscriber-delivery-lane'
import { createQueuedMessageTestRig } from '../../../host/testing/structured-agent-session-queued-message-rig.test-fixture'
import {
  HOST_TEST_SESSION as SESSION,
  HOST_TEST_NOW,
  hostTestMessage
} from '../../../host/testing/structured-agent-session-host-test-data.test-fixture'

const body = hostTestMessage('go')
const cursor = { epoch: 'epoch', sequence: 17 }
const attempt = (at: typeof cursor, current = () => true) => ({ cursor: at, fence: 1, current })
const send = { body, clientMessageId: 'send', fence: 1 }
const fault = () => {
  throw new Error('injected receipt failure')
}
const hint = (event: AgentSessionSubscribeEvent) =>
  'providerReceived' in event ? event.providerReceived : undefined
const tick = () => new Promise<void>((resolve) => setImmediate(resolve))
// The added field has a leading comma instead of its own outer braces.
const hintBytes = (providerReceived: unknown) => JSON.stringify({ providerReceived }).length - 1

it.each([64, 256])('bounds receipt wire bytes at cap %i', (cap) => {
  const full = Array.from({ length: cap }, (_, i) => Number.MAX_SAFE_INTEGER - i)
  const delta = { add: full.slice(1), remove: full.slice(0, 1) }
  expect(validProviderReceived(delta, cap)).toBe(true)
  expect(validProviderReceived({ ...delta, remove: [1, 2] }, cap)).toBe(false)
  for (const bad of [0, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    expect(validProviderReceived({ add: [1, bad] }, cap)).toBe(false)
  }
  expect(hintBytes(delta)).toBeLessThanOrEqual(cap === 64 ? 1129 : 4393)
  expect(hintBytes({ full })).toBeLessThanOrEqual(cap === 64 ? 1118 : 4382)
})

it('restates current facts in stream order through faults, replacement and last close', async () => {
  using _clock = vi.spyOn(Date, 'now').mockReturnValue(HOST_TEST_NOW)
  const { host, dispose } = await createQueuedMessageTestRig({ agent: 'claude' })
  onTestFinished(dispose)
  const { sessions, subscribers } = host.collaboratorsForTests()
  const journal = sessions.get(SESSION)!.journal
  const { providerReceipts: receipts } = subscribers
  const postFailed = Promise.withResolvers<void>()
  const captured = Promise.withResolvers<typeof cursor>()
  const release = Promise.withResolvers<void>()
  onTestFinished(() => release.resolve())
  let failPost = false
  let holdOrdinary = false
  const open = async (id: string, resume = false) => {
    const events: AgentSessionSubscribeEvent[] = []
    let restate = () => {}
    const close = await host.subscribe({
      id,
      sessionId: SESSION,
      providerReceivedCap: 64,
      ...(resume ? { cursor: journal.cursor() } : {}),
      emit: (event, read) =>
        events.push(read ? receiptDelivery.decorateProviderReceived(event, read) : event),
      projectJournalEvent: async (_, event) => {
        if (holdOrdinary && id === 'second' && event.type === 'batch') {
          captured.resolve(event.batch.cursor)
          await release.promise
        }
        return event
      },
      postProviderReceived: (event) => {
        if (failPost) {
          postFailed.resolve()
          fault()
        }
        events.push(event)
      },
      onLiveTextShown: (set) => {
        restate = () => set(false, true)
      }
    })
    await vi.waitFor(() => expect(events.length).toBeGreaterThan(0))
    return { events, hints: () => events.map(hint).filter(Boolean), close, restate }
  }
  vi.spyOn(receipts, 'decorate').mockImplementationOnce(fault)
  const first = await open('first')
  const prepare = () => journal.prepareHandover({ ...send, turnScope: AGENT_JOURNAL_THREAD_SCOPE })
  const arm = (current?: () => boolean) =>
    receipts.arm(SESSION, send.clientMessageId, attempt(journal.cursor(), current))
  await journal.appendSubmission({ ...send, payloadFingerprint: 'payload', handoverRecorded: true })
  await prepare()
  const h1 = journal.cursor().sequence
  const stamp = (await journal.reads.submission(send.clientMessageId))?.handedOverAt
  const old = arm()
  await prepare()
  expect((await journal.reads.submission(send.clientMessageId))?.handedOverAt).toBe(stamp)
  old?.()
  await tick()
  expect(first.hints()).toEqual([])
  failPost = true
  arm()?.()
  await postFailed.promise
  failPost = false
  const second = await open('second', true)
  await vi.waitFor(() => expect(second.hints()).toEqual([{ full: [h1 + 1] }]))
  const replacement = await open('second')
  second.close()
  expect(replacement.hints()).toEqual([{ full: [h1 + 1] }])
  using add = vi.spyOn(
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: inject the private enqueue failure after receipt-slot assignment.
    SubscriberDeliveryLane.prototype as unknown as { add: () => void },
    'add'
  )
  add.mockImplementationOnce(fault)
  replacement.restate()
  holdOrdinary = true
  await journal.appendSubmission({ ...send, clientMessageId: 'next', payloadFingerprint: 'next' })
  const before = await captured.promise
  await journal.resolveDispatch({ clientMessageId: 'send', state: 'unknown', fence: 1 })
  const after = journal.cursor()
  release.resolve()
  const at = (sequence: number) =>
    replacement.events.findIndex(
      (event) => event.type === 'batch' && event.batch.cursor.sequence === sequence
    )
  await vi.waitFor(() => expect(at(after.sequence)).toBeGreaterThanOrEqual(0))
  expect(at(before.sequence)).toBeGreaterThanOrEqual(0)
  expect(at(before.sequence)).toBeLessThan(at(after.sequence))
  expect(hint(replacement.events[at(before.sequence)]!)).toBeUndefined()
  expect(hint(replacement.events[at(after.sequence)]!)).toEqual({ remove: [h1 + 1] })
  replacement.restate()
  await vi.waitFor(() => expect(replacement.hints().at(-1)).toEqual({ full: [] }))
  subscribers.snapshot(SESSION, journal, 1)
  await vi.waitFor(() => expect(first.hints().at(-1)).toEqual({ full: [] }))
  first.close()
  replacement.close()
  expect(receipts.hasReaders(SESSION)).toBe(false)
  const sole = await open('sole')
  let current = true
  arm(() => current)?.()
  current = false
  await tick()
  expect(sole.hints()).toEqual([{ full: [] }])
  sole.close()
})

it('keeps a Claude UUID veto after a yielded write loses its reply and the reattach retry is refused', async () => {
  const queue = userQueue.createClaudeUserMessageQueue()
  const accepted = Promise.withResolvers<void>()
  const reply = Promise.withResolvers<never>()
  const attach = Promise.withResolvers<void>()
  const takeover = new Error('Relay not attached to this client')
  let reattached = false
  const write = vi.fn(() => Promise.reject(takeover))
  write.mockImplementationOnce(() => {
    accepted.resolve()
    return reply.promise
  })
  const relay = {
    state: () => (reattached ? ('attached' as const) : ('reattaching' as const)),
    ready: async () => {},
    reattached: () => attach.promise,
    write
  }
  const drained = queue
    .writeEach(
      () => sendRelayedInput(relay, 'frame'),
      (error) => error === takeover
    )
    .catch((error: unknown) => error)
  const session = (send: unknown, kept: boolean): ClaudeSession =>
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: this fixture supplies dispatch state and the queue-backed transport.
    ({
      dispatchWaiters: [],
      retiredDispatchWaiters: [],
      dispatchSequence: 0,
      providerSessionId: 'provider',
      connection: { send, close: async () => true, ...(kept ? { kept: {} } : {}) }
    }) as unknown as ClaudeSession
  const prior = session(queue.push, true)
  const received = vi.fn()
  const receiptState = () => ({ claudeUuidUsed: false, arm: () => received })
  const input = { body, sentUuid: 'same', providerReceipt: receiptState() }
  const dispatch = claudeDispatch.dispatchClaudeTurn(prior, input, async () => ({ steers: false }))
  const replaced = expect(dispatch).rejects.toMatchObject({ reason: 'replaced' })
  await accepted.promise
  reply.reject(new Error('lost reply'))
  reattached = true
  attach.resolve()
  await replaced
  expect(await drained).toBe(takeover)
  expect(relay.write).toHaveBeenCalledTimes(2)
  const successor = session(async () => {}, false)
  await claudeDispatch.dispatchClaudeTurn(successor, input)
  const frame = { type: 'command_lifecycle', command_uuid: 'same', state: 'queued' }
  resolveClaudeReplayTurn(successor, frame, undefined, successor)
  expect(received).not.toHaveBeenCalled()
  const next = { ...input, sentUuid: 'fresh', providerReceipt: receiptState() }
  const unwritten = session(
    () => Promise.reject(userQueue.claudeUnwrittenUserMessageError(takeover)),
    true
  )
  await expect(claudeDispatch.dispatchClaudeTurn(unwritten, next)).rejects.toMatchObject({
    reason: 'replaced'
  })
  await claudeDispatch.dispatchClaudeTurn(successor, next)
  const fresh = { ...frame, command_uuid: 'fresh' }
  resolveClaudeReplayTurn(successor, fresh, undefined, prior)
  expect(received).not.toHaveBeenCalled()
  resolveClaudeReplayTurn(successor, fresh, undefined, successor)
  resolveClaudeReplayTurn(successor, fresh, undefined, successor)
  await claudeDispatch.dispatchClaudeTurn(successor, {
    ...next,
    sentUuid: 'retired',
    providerReceipt: receiptState()
  })
  claudeDispatch.retireClaudeDispatchWaiters(successor)
  resolveClaudeReplayTurn(successor, { ...fresh, command_uuid: 'retired' }, undefined, successor)
  expect(received).toHaveBeenCalledTimes(1)
})
