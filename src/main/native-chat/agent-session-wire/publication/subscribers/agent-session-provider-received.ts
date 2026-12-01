import type { AgentSessionSubscribeEvent } from '../../../../../shared/agent-session/agent-session-wire'
import type { AgentSessionProviderReceived } from '../../../../../shared/agent-session/view/live-read/agent-session-provider-received'
import type { AgentJournalCursor } from '../../../../../shared/agent-session/journal/agent-session-journal-identity'
import type { JournalWriterPublication } from '../../../agent-session-journal/journal-writer-changes'
import type { Subscriber } from './agent-session-subscribe-input'

type Attempt = {
  cursor: AgentJournalCursor
  fence: number
  current: () => boolean
  received?: true
}
export type ProviderReceiptReader = { adds: Set<Attempt>; removes: Map<number, AgentJournalCursor> }
type Chat = { cap: number; readers: Set<Subscriber>; attempts: Map<string, Attempt> }

export function decorateProviderReceived(
  event: AgentSessionSubscribeEvent,
  read: () => AgentSessionProviderReceived | undefined
): AgentSessionSubscribeEvent {
  try {
    const providerReceived = read()
    if (providerReceived && (event.type === 'batch' || event.type === 'snapshot')) {
      return { ...event, providerReceived }
    }
  } catch {
    // Decoration failure happens before the encoded ordinary frame is handed off.
  }
  return event
}

export class AgentSessionProviderReceipts {
  private readonly chats = new Map<string, Chat>()

  constructor(private readonly changed: (subscriber: Subscriber) => void) {}

  hasReaders = (id: string): boolean => this.chats.has(id)

  join(subscriber: Subscriber): void {
    const { providerReceivedCap: cap, sessionId } = subscriber
    if (!cap) {
      return
    }
    const chat = this.chats.get(sessionId) ?? { cap, readers: new Set(), attempts: new Map() }
    subscriber.receiptReader = { adds: new Set(), removes: new Map() }
    chat.readers.add(subscriber)
    this.chats.set(sessionId, chat)
  }

  leave(subscriber: Subscriber): void {
    subscriber.receiptReader = undefined
    const chat = this.chats.get(subscriber.sessionId)
    if (chat?.readers.delete(subscriber) && chat.readers.size === 0) {
      this.chats.delete(subscriber.sessionId)
    }
  }

  arm(id: string, key: string, attempt: Attempt): (() => void) | undefined {
    const chat = this.chats.get(id)
    if (!chat || (!chat.attempts.has(key) && chat.attempts.size >= chat.cap)) {
      return
    }
    chat.attempts.set(key, attempt)
    return () => {
      const owner = this.chats.get(id)
      if (attempt.received || owner?.attempts.get(key) !== attempt || !attempt.current()) {
        return
      }
      attempt.received = true
      for (const subscriber of owner.readers) {
        subscriber.receiptReader?.adds.add(attempt)
        this.changed(subscriber)
      }
    }
  }

  committed(id: string, change: JournalWriterPublication, position: AgentJournalCursor): void {
    const chat = this.chats.get(id)
    if (!chat) {
      return
    }
    const remove = (key: string): void => {
      const attempt = chat.attempts.get(key)
      chat.attempts.delete(key)
      if (!attempt?.received) {
        return
      }
      for (const { receiptReader: reader } of chat.readers) {
        if (reader && !reader.adds.delete(attempt) && reader.removes.size < chat.cap) {
          reader.removes.set(attempt.cursor.sequence, position)
        }
      }
    }
    if (change.resetPrompts) {
      chat.attempts.clear()
      for (const { receiptReader } of chat.readers) {
        receiptReader?.adds.clear()
        receiptReader?.removes.clear()
      }
    }
    change.promptDispatches?.forEach((row) => remove(row.clientMessageId))
    change.receipts.forEach((receipt) => remove(receipt.clientMessageId))
  }

  read(subscriber: Subscriber, epoch: string, fence: number, full = false) {
    const chat = this.chats.get(subscriber.sessionId)
    const reader = subscriber.receiptReader
    if (!reader || !chat) {
      return
    }
    const received: number[] = []
    for (const attempt of full ? chat.attempts.values() : reader.adds) {
      const { cursor, fence: ownerFence } = attempt
      if (attempt.received && cursor.epoch === epoch && ownerFence === fence && attempt.current()) {
        received.push(cursor.sequence)
      }
    }
    reader.adds.clear()
    if (full) {
      reader.removes.clear()
    }
    return full ? { full: received } : received.length ? { add: received } : undefined
  }

  decorate(subscriber: Subscriber, event: AgentSessionSubscribeEvent) {
    if (event.type === 'snapshot') {
      return this.read(subscriber, event.page.epoch, event.fence, true)
    }
    const pending = subscriber.receiptReader?.removes
    if (event.type === 'batch' && event.hostNow !== undefined && pending?.size) {
      const { cursor } = event.batch
      const remove: number[] = []
      for (const [key, position] of pending) {
        if (cursor.epoch === position.epoch && cursor.sequence >= position.sequence) {
          pending.delete(key)
          remove.push(key)
        }
      }
      return remove.length ? { remove } : undefined
    }
    return undefined
  }
}
