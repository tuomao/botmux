import { randomUUID } from 'node:crypto';
import type { GroupJoinSourceMessage } from '../core/auto-start.js';
import type { PendingGroupJoin } from '../core/group-join-pending.js';
import type {
  DurableAuxiliaryStateStore,
  DurableJson,
  DurableSessionLeaseStore,
  DurableSessionStateStore,
  SessionLease,
} from './durable-coordination.js';
import { canonicalPrimarySession } from './durable-session-primary.js';

type Store = DurableAuxiliaryStateStore & DurableSessionLeaseStore & Pick<DurableSessionStateStore, 'readSession'>;
type Phase = 'idle' | 'waiting' | 'prepared' | 'dispatching' | 'unconfirmed' | 'completed' | 'cancelled';
export interface DurableGroupJoinMembership {
  id: string;
  at?: number;
  kind: 'added' | 'gone';
}

export interface DurableGroupJoinState {
  version: 1;
  phase: Phase;
  membership?: DurableGroupJoinMembership;
  lastJoinEventId?: string;
  request?: PendingGroupJoin;
  source?: GroupJoinSourceMessage;
  sourceMessageId?: string;
  sessionKey?: string;
  sessionId?: string;
  origin?: 'history' | 'inbound';
  seed?: { uuid: string; content: string; messageId?: string; firstWriteAt: number };
}

export interface DurableGroupJoinTransaction {
  readonly state: DurableGroupJoinState | undefined;
  save(state: DurableGroupJoinState): Promise<void>;
  /** Check shared ownership immediately before a provider call. */
  prove(): Promise<void>;
  assertCurrent(): void;
}

const LEASE_MS = 30_000;
const PHASES: readonly Phase[] = ['idle', 'waiting', 'prepared', 'dispatching', 'unconfirmed', 'completed', 'cancelled'];

export function durableGroupJoinKey(appId: string, chatId: string): string {
  return `auxiliary::group-join::${encodeURIComponent(appId)}::chat::${encodeURIComponent(chatId)}`;
}

function parseState(value: DurableJson, chatId: string): DurableGroupJoinState {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('invalid durable group join');
  const state = value as unknown as DurableGroupJoinState;
  if (state.version !== 1 || !PHASES.includes(state.phase)
    || (state.request && (state.request.chatId !== chatId || typeof state.request.id !== 'string'))) {
    throw new Error('invalid durable group join');
  }
  return state;
}

export function isDurableGroupJoinWaiting(state: DurableGroupJoinState | undefined): state is DurableGroupJoinState & {
  request: PendingGroupJoin;
} {
  return !!state?.request && (state.phase === 'waiting' || state.phase === 'prepared');
}

/** A chat owns its complete opening transaction. The app index is only a
 * discovery hint, since v5 auxiliary state has no listing API. Publish the
 * index before the row and revalidate both after taking the chat lease. */
export function createDurableGroupJoinCoordinator(store: Store, appId: string, leaseMs = LEASE_MS) {
  const indexKey = `auxiliary::group-join::${encodeURIComponent(appId)}::index`;

  async function readIndex() {
    const record = await store.readAuxiliaryState(indexKey);
    const value = record?.value ?? [];
    if (!Array.isArray(value) || value.some(key => typeof key !== 'string')) {
      throw new Error('invalid durable group join index');
    }
    return { record, chats: value as string[] };
  }

  async function setIndexed(chatId: string, include: boolean): Promise<void> {
    for (let attempt = 0; attempt < 8; attempt++) {
      const result = await store.acquireSessionLease({
        sessionKey: indexKey, ownerId: randomUUID(), leaseDurationMs: leaseMs,
      });
      if (result.kind === 'occupied') {
        await new Promise(resolve => setTimeout(resolve, 15 * (attempt + 1)));
        continue;
      }
      try {
        const { record, chats } = await readIndex();
        if (chats.includes(chatId) === include) return;
        const saved = await store.writeAuxiliaryState({
          lease: result.lease,
          expectedRevision: record?.revision ?? null,
          value: include ? [...chats, chatId] : chats.filter(key => key !== chatId),
        });
        if (saved.kind === 'written') return;
      } finally {
        await store.releaseSessionLease(result.lease);
      }
    }
    throw new Error('durable group join index busy');
  }

  async function read(chatId: string): Promise<DurableGroupJoinState | undefined> {
    const record = await store.readAuxiliaryState(durableGroupJoinKey(appId, chatId));
    return record && parseState(record.value, chatId);
  }

  async function withChat(chatId: string, run: (tx: DurableGroupJoinTransaction) => Promise<void>): Promise<boolean> {
    const key = durableGroupJoinKey(appId, chatId);
    const result = await store.acquireSessionLease({ sessionKey: key, ownerId: randomUUID(), leaseDurationMs: leaseMs });
    if (result.kind === 'occupied') return false;
    let lease: SessionLease = result.lease;
    let lost = false;
    let renewal: Promise<void> | undefined;
    const assertCurrent = () => {
      if (lost) throw new Error('durable group join lease lost');
    };
    const prove = async () => {
      assertCurrent();
      renewal ??= (async () => {
        try {
          const next = await store.renewSessionLease({ lease, leaseDurationMs: leaseMs });
          if (next.kind !== 'applied') throw new Error('durable group join lease lost');
          lease = next.lease;
        } catch (error) {
          lost = true;
          throw error;
        }
      })().finally(() => { renewal = undefined; });
      await renewal;
      assertCurrent();
    };
    const timer = setInterval(() => { void prove().catch(() => {}); }, Math.max(1, Math.floor(leaseMs / 3)));
    timer.unref();
    try {
      let record = await store.readAuxiliaryState(key);
      let state = record && parseState(record.value, chatId);
      const tx: DurableGroupJoinTransaction = {
        get state() { return state; },
        async save(value) {
          assertCurrent();
          const saved = await store.writeAuxiliaryState({
            lease, expectedRevision: record?.revision ?? null,
            value: JSON.parse(JSON.stringify(value)) as DurableJson,
          });
          if (saved.kind !== 'written') {
            lost = true;
            throw new Error(`durable group join commit failed: ${saved.kind}`);
          }
          record = saved.record;
          state = value;
        },
        assertCurrent,
        prove,
      };
      await run(tx);
      return true;
    } finally {
      clearInterval(timer);
      await renewal?.catch(() => {});
      lost = true;
      await store.releaseSessionLease(lease);
    }
  }

  async function membership(chatId: string, event: DurableGroupJoinMembership, operatorOpenId?: string): Promise<void> {
    const acquired = await withChat(chatId, async tx => {
      const prior = tx.state;
      const previous = prior?.membership;
      if (previous?.id === event.id || prior?.lastJoinEventId === event.id
        || (previous?.at !== undefined && event.at !== undefined
          && (event.at < previous.at || (event.at === previous.at && previous.kind === 'gone' && event.kind === 'added')))) return;
      if (event.kind === 'gone') {
        await tx.save({ version: 1, phase: 'cancelled', membership: event, lastJoinEventId: prior?.lastJoinEventId });
        await setIndexed(chatId, false);
        return;
      }
      if (prior && prior.phase !== 'cancelled' && prior.phase !== 'idle') {
        // A different delivery of the same membership tenure cannot rearm
        // an already waiting or admitted opening. Removal starts a new tenure.
        await tx.save({ ...prior, membership: event, lastJoinEventId: event.id });
        return;
      }
      await setIndexed(chatId, true);
      await tx.save({
        version: 1, phase: 'waiting', membership: event, lastJoinEventId: event.id,
        request: { chatId, id: randomUUID(), ...(operatorOpenId ? { operatorOpenId } : {}) },
      });
    });
    if (!acquired) throw new Error('durable group join membership is waiting for the chat lease');
  }

  return {
    read,
    withChat,
    membership,
    async hasCanonicalOpening(chatId: string, state: DurableGroupJoinState): Promise<boolean> {
      if (state.origin !== 'history' || !state.sessionKey || !state.sessionId || !state.request) return false;
      const session = canonicalPrimarySession(await store.readSession(state.sessionKey));
      return session?.sessionId === state.sessionId && session.larkAppId === appId && session.chatId === chatId
        && session.groupJoinStart?.requestId === state.request.id
        && session.groupJoinStart.sourceMessageId === state.sourceMessageId
        && session.groupJoinStart.admitted === true;
    },
    async indexedChats() { return (await readIndex()).chats; },
    /** These changes require the chat lease to preserve the current tenure. */
    indexWaiting(chatId: string) { return setIndexed(chatId, true); },
    clearIndex(chatId: string) { return setIndexed(chatId, false); },
  };
}

export type DurableGroupJoinCoordinator = ReturnType<typeof createDurableGroupJoinCoordinator>;
