import { CredentialStore, CredentialStoreError } from './credential-store.ts'
import type { MuseDevice } from './muse-device.ts'

export type SlotName = 'slot_a' | 'slot_b'
export type SlotState = 'empty' | 'healthy' | 'suspect' | 'rejected'
export type RedundancyLevel = 'full' | 'degraded' | 'none'

export type SlotMeta = {
  state: SlotState
  storageKey: `device:${string}` | null
  pendingKey: `pending:${string}` | null
  nodeId: string | null
  lastRefreshedAt: number | null
  lastFailureReason: string | null
  lastFailureAt: number | null
  suspectSince: number | null
}

export type SlotSummary = {
  state: SlotState
  lastRefreshedAt: number | null
  lastFailureReason: string | null
  lastFailureAt: number | null
}

export type SystemNotificationType = 'slot_failover' | 'slot_degraded' | 'all_slots_rejected'

export type CredentialEventOp =
  | 'refresh'
  | 'readback'
  | 'reconcile'
  | 'failover'
  | 'role_rotate'
  | 'manual_retry'
  | 'pair'

export type CredentialEventOutcome =
  | 'ok'
  | 'timeout'
  | 'network_error'
  | 'http_401'
  | 'http_403'
  | 'http_5xx'
  | 'invalid_payload'
  | 'storage_write_error'
  | 'readback_mismatch'
  | 'failover_activated'
  | 'slot_degraded'
  | 'all_slots_rejected'

export type CredentialEvent = {
  id: number
  ts: number
  slot: SlotName | 'both'
  op: CredentialEventOp
  outcome: CredentialEventOutcome
  http_status: number | null
  detail: string | null
}

export const INTERNAL_SYSTEM_SOURCE_KIND = 'museknock-system'
export const INTERNAL_SYSTEM_SOURCE_REF = 'worker:slot-manager'

const PINNED_OUTCOMES = [
  'http_401',
  'http_403',
  'failover_activated',
  'slot_degraded',
  'all_slots_rejected',
] as const

const NORMAL_MAX_ROWS = 50
const PINNED_MAX_ROWS = 100
const NORMAL_RETENTION_MS = 7 * 24 * 60 * 60 * 1000
const DEFAULT_RETRY_DELAYS_MS = [100, 300, 1000, 2000]

export const ACCOUNT_SCOPE_MIGRATED_KEY = 'account-scope-migrated'
export const ACCOUNT_SCOPE_VERSION = 'v1'
export const DEFAULT_ROLE_ROTATION_HOURS = 12
export const DEFAULT_SLOT_PHASE_OFFSET_HOURS = 12

const ACTIVE_SLOT_KEY = 'active-slot'
const LAST_ROLE_ROTATION_KEY = 'last-role-rotation-at'

export function accountScope(vmId?: string): string {
  return JSON.stringify(['account', vmId || null])
}

export function otherSlot(slot: SlotName): SlotName {
  return slot === 'slot_a' ? 'slot_b' : 'slot_a'
}

export function emptySlotMeta(): SlotMeta {
  return {
    state: 'empty',
    storageKey: null,
    pendingKey: null,
    nodeId: null,
    lastRefreshedAt: null,
    lastFailureReason: null,
    lastFailureAt: null,
    suspectSince: null,
  }
}

export async function sha256Hex(value: string): Promise<string> {
  const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value))
  return Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, '0')).join('')
}

export async function slotNodeId(ctxId: string, slot: SlotName): Promise<string> {
  if (slot === 'slot_a') return 'homelink-' + ctxId.slice(0, 6)
  return 'homelink-' + (await sha256Hex(ctxId + ':slot_b')).slice(0, 6)
}

function sleep(ms: number): Promise<void> {
  return ms > 0 ? new Promise((resolve) => setTimeout(resolve, ms)) : Promise.resolve()
}

export function parseHours(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback
  const n = Number(raw)
  return Number.isFinite(n) && n > 0 ? n : fallback
}

type SqlVal = ArrayBuffer | string | number | null
type SqlCursor<T> = { toArray(): T[]; one(): T }
type SlotSqlStorage = {
  exec<T extends Record<string, SqlVal> = Record<string, SqlVal>>(
    query: string,
    ...bindings: unknown[]
  ): SqlCursor<T>
}
type SlotSyncKvStorage = {
  get<T = unknown>(key: string): T | undefined
  put(key: string, value: unknown): void
  delete(key: string): boolean
}
type SlotStorage = {
  sql: SlotSqlStorage
  kv: SlotSyncKvStorage
  transactionSync<T>(closure: () => T): T
}

export class SlotManager {
  private readonly sql: SlotSqlStorage
  private readonly kv: SlotSyncKvStorage

  constructor(
    private readonly storage: SlotStorage,
    private readonly credentials: CredentialStore,
    private readonly retryDelaysMs: readonly number[] = DEFAULT_RETRY_DELAYS_MS,
  ) {
    this.sql = storage.sql
    this.kv = storage.kv
  }

  initialize(): void {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS credential_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER NOT NULL,
        slot TEXT NOT NULL,
        op TEXT NOT NULL,
        outcome TEXT NOT NULL,
        http_status INTEGER,
        detail TEXT
      );
      CREATE INDEX IF NOT EXISTS credential_events_ts ON credential_events(ts);
    `)
  }

  getActiveSlot(): SlotName {
    const val = this.kv.get<string>(ACTIVE_SLOT_KEY)
    return val === 'slot_b' ? 'slot_b' : 'slot_a'
  }

  setActiveSlot(slot: SlotName): void {
    this.kv.put(ACTIVE_SLOT_KEY, slot)
  }

  getLastRoleRotationAt(): number {
    return this.kv.get<number>(LAST_ROLE_ROTATION_KEY) ?? 0
  }

  setLastRoleRotationAt(ts: number): void {
    this.kv.put(LAST_ROLE_ROTATION_KEY, ts)
  }

  getSlotMeta(slot: SlotName): SlotMeta {
    const saved = this.kv.get<SlotMeta>(`slot-meta:${slot}`)
    return saved ? { ...emptySlotMeta(), ...saved } : emptySlotMeta()
  }

  setSlotMeta(slot: SlotName, meta: SlotMeta): void {
    this.kv.put(`slot-meta:${slot}`, meta)
  }

  clearAllSlotMeta(): void {
    this.kv.delete('slot-meta:slot_a')
    this.kv.delete('slot-meta:slot_b')
    this.kv.delete(ACTIVE_SLOT_KEY)
    this.kv.delete(LAST_ROLE_ROTATION_KEY)
  }

  /**
   * Audit 2-3: redundancy counts strictly `healthy` slots (suspect is NOT counted as healthy).
   */
  redundancy(): RedundancyLevel {
    const a = this.getSlotMeta('slot_a').state === 'healthy' ? 1 : 0
    const b = this.getSlotMeta('slot_b').state === 'healthy' ? 1 : 0
    const total = a + b
    return total === 2 ? 'full' : total === 1 ? 'degraded' : 'none'
  }

  hasViableSlot(): boolean {
    const a = this.getSlotMeta('slot_a').state
    const b = this.getSlotMeta('slot_b').state
    return a === 'healthy' || a === 'suspect' || b === 'healthy' || b === 'suspect'
  }

  allSlotsRejected(): boolean {
    const states = [this.getSlotMeta('slot_a').state, this.getSlotMeta('slot_b').state].filter(
      (s) => s !== 'empty',
    )
    return states.length > 0 && states.every((s) => s === 'rejected')
  }

  slotSummary(slot: SlotName): SlotSummary {
    const m = this.getSlotMeta(slot)
    return {
      state: m.state,
      lastRefreshedAt: m.lastRefreshedAt,
      lastFailureReason: m.lastFailureReason,
      lastFailureAt: m.lastFailureAt,
    }
  }

  statusOverview(roleRotationHours: number) {
    const active = this.getActiveSlot()
    const activeMeta = this.getSlotMeta(active)
    const lastRot = this.getLastRoleRotationAt()
    const nextRoleRotationAt =
      lastRot > 0 && this.redundancy() === 'full'
        ? lastRot + roleRotationHours * 3600_000
        : null
    return {
      activeSlot: activeMeta.state === 'empty' ? null : active,
      redundancy: this.redundancy(),
      allSlotsRejected: this.allSlotsRejected(),
      nextRoleRotationAt,
      slots: {
        slot_a: this.slotSummary('slot_a'),
        slot_b: this.slotSummary('slot_b'),
      },
    }
  }

  buildSystemNotification(
    type: SystemNotificationType,
    failedSlot: SlotName | 'both',
    activeSlot: SlotName | null,
    eventId: number,
    title: string,
    summary: string,
  ) {
    const key = `${INTERNAL_SYSTEM_SOURCE_KIND}:${INTERNAL_SYSTEM_SOURCE_REF}:${type}:${failedSlot}-evt-${eventId}`
    const payload = {
      v: 1,
      source_kind: INTERNAL_SYSTEM_SOURCE_KIND,
      source_ref: INTERNAL_SYSTEM_SOURCE_REF,
      type,
      title: title.slice(0, 80),
      summary: summary.slice(0, 400),
      ref: {
        failed_slot: failedSlot,
        active_slot: activeSlot,
        event_id: eventId,
      },
      ts: new Date().toISOString(),
    }
    return {
      source: INTERNAL_SYSTEM_SOURCE_KIND,
      key,
      type,
      text: JSON.stringify(payload),
    }
  }

  recordEvent(
    slot: SlotName | 'both',
    op: CredentialEventOp,
    outcome: CredentialEventOutcome,
    httpStatus: number | null = null,
    detail: string | null = null,
    now: number = Date.now(),
  ): number {
    const safeDetail = detail ? detail.slice(0, 160) : null
    const row = this.sql
      .exec<{ id: number }>(
        `INSERT INTO credential_events (ts, slot, op, outcome, http_status, detail)
         VALUES (?, ?, ?, ?, ?, ?) RETURNING id`,
        now,
        slot,
        op,
        outcome,
        httpStatus,
        safeDetail,
      )
      .one()
    this.pruneEvents(now)
    return row.id
  }

  pruneEvents(now: number = Date.now()): void {
    const pinnedList = PINNED_OUTCOMES.map((o) => `'${o}'`).join(', ')
    const cutoff = now - NORMAL_RETENTION_MS
    this.sql.exec(
      `DELETE FROM credential_events WHERE outcome NOT IN (${pinnedList}) AND ts <= ?`,
      cutoff,
    )
    this.sql.exec(
      `DELETE FROM credential_events
       WHERE outcome NOT IN (${pinnedList})
         AND id NOT IN (
           SELECT id FROM credential_events
           WHERE outcome NOT IN (${pinnedList})
           ORDER BY id DESC LIMIT ?
         )`,
      NORMAL_MAX_ROWS,
    )
    this.sql.exec(
      `DELETE FROM credential_events
       WHERE outcome IN (${pinnedList})
         AND id NOT IN (
           SELECT id FROM credential_events
           WHERE outcome IN (${pinnedList})
           ORDER BY id DESC LIMIT ?
         )`,
      PINNED_MAX_ROWS,
    )
  }

  listEvents(limit = 20): CredentialEvent[] {
    const safeLimit = Math.max(1, Math.min(200, Math.floor(limit)))
    return this.sql
      .exec<CredentialEvent>(
        `SELECT id, ts, slot, op, outcome, http_status, detail
         FROM credential_events ORDER BY id DESC LIMIT ?`,
        safeLimit,
      )
      .toArray()
  }

  migrateAccountScope(
    oldPairing: string | null,
    vmId: string | undefined,
  ): { migrated: boolean; scope: string } {
    const scope = accountScope(vmId)
    if (this.kv.get<string>(ACCOUNT_SCOPE_MIGRATED_KEY) === ACCOUNT_SCOPE_VERSION) {
      return { migrated: false, scope }
    }
    if (!oldPairing) {
      this.kv.put(ACCOUNT_SCOPE_MIGRATED_KEY, ACCOUNT_SCOPE_VERSION)
      return { migrated: false, scope }
    }
    const oldDestination = JSON.stringify([oldPairing, vmId || null])
    if (oldDestination === scope) {
      this.kv.put(ACCOUNT_SCOPE_MIGRATED_KEY, ACCOUNT_SCOPE_VERSION)
      return { migrated: false, scope }
    }

    this.storage.transactionSync(() => {
      const tablesExist =
        this.sql
          .exec<{ name: string }>(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'side_chats'",
          )
          .toArray().length > 0
      if (tablesExist) {
        const hasScopeSideChats =
          this.sql
            .exec<{ c: number }>('SELECT COUNT(*) AS c FROM side_chats WHERE destination = ?', scope)
            .one().c > 0
        if (!hasScopeSideChats) {
          this.sql.exec('UPDATE side_chats SET destination = ? WHERE destination = ?', scope, oldDestination)
        }
        this.sql.exec('UPDATE events SET destination = ? WHERE destination = ?', scope, oldDestination)
        this.sql.exec(
          `INSERT OR REPLACE INTO delivery_retries (destination, vmId, sessionId, retryAt)
           SELECT ?, vmId, sessionId, retryAt FROM delivery_retries WHERE destination = ?`,
          scope,
          oldDestination,
        )
        this.sql.exec('DELETE FROM delivery_retries WHERE destination = ?', oldDestination)
        this.sql.exec(
          `INSERT OR REPLACE INTO lease_snapshots (destination, vmIds, retryAt)
           SELECT ?, vmIds, retryAt FROM lease_snapshots WHERE destination = ?`,
          scope,
          oldDestination,
        )
        this.sql.exec('DELETE FROM lease_snapshots WHERE destination = ?', oldDestination)
      }
      this.kv.delete(`rejected:${oldPairing}`)
      this.kv.delete(`lease-retry:${oldPairing}`)
      this.kv.put(ACCOUNT_SCOPE_MIGRATED_KEY, ACCOUNT_SCOPE_VERSION)
    })
    return { migrated: true, scope }
  }

  wipeAccountScope(scope: string): void {
    this.storage.transactionSync(() => {
      const tablesExist =
        this.sql
          .exec<{ name: string }>(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'side_chats'",
          )
          .toArray().length > 0
      if (!tablesExist) return
      this.sql.exec('DELETE FROM side_chats WHERE destination = ?', scope)
      this.sql.exec('DELETE FROM delivery_retries WHERE destination = ?', scope)
      this.sql.exec('DELETE FROM lease_snapshots WHERE destination = ?', scope)
      this.sql.exec(
        "UPDATE events SET state = 'suppressed', text = '', reason = 'destination_changed' WHERE state = 'queued' AND destination = ?",
        scope,
      )
    })
  }

  async persistRotationVerified(
    deviceKey: `device:${string}`,
    pendingKey: `pending:${string}`,
    device: MuseDevice,
    slot: SlotName = 'slot_a',
    op: CredentialEventOp = 'refresh',
  ): Promise<void> {
    const expectedHash = await sha256Hex(device.refreshToken)
    const maxAttempts = Math.max(1, this.retryDelaysMs.length)

    await this.writeAndVerify(pendingKey, device, expectedHash, slot, maxAttempts)
    await this.writeAndVerify(deviceKey, device, expectedHash, slot, maxAttempts)
    try {
      await this.credentials.delete(pendingKey)
    } catch {
      // Non-fatal: Stage 2 is already committed and verified.
    }
    this.recordEvent(slot, op, 'ok', null, 'verified_2stage_commit')
  }

  private async writeAndVerify(
    key: `device:${string}` | `pending:${string}`,
    device: MuseDevice,
    expectedHash: string,
    slot: SlotName,
    maxAttempts: number,
  ): Promise<void> {
    let lastError: 'storage_write_error' | 'readback_mismatch' = 'storage_write_error'
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      try {
        await this.credentials.put(key, device)
        const readback = await this.credentials.get(key)
        if (!readback || (await sha256Hex(readback.refreshToken)) !== expectedHash) {
          lastError = 'readback_mismatch'
          this.recordEvent(slot, 'readback', 'readback_mismatch', null, `attempt_${attempt + 1}`)
        } else {
          return
        }
      } catch {
        lastError = 'storage_write_error'
        this.recordEvent(slot, 'readback', 'storage_write_error', null, `attempt_${attempt + 1}`)
      }
      if (attempt + 1 < maxAttempts) {
        await sleep(this.retryDelaysMs[attempt] ?? 0)
      }
    }
    throw new CredentialStoreError(
      lastError === 'readback_mismatch'
        ? 'Rotated credential readback verification failed'
        : 'Could not persist the updated device credentials',
    )
  }

  async reconcilePending(
    deviceKey: `device:${string}`,
    pendingKey: `pending:${string}`,
    slot: SlotName = 'slot_a',
  ): Promise<MuseDevice | undefined> {
    const pending = await this.credentials.get(pendingKey)
    const current = await this.credentials.get(deviceKey)
    if (!pending) return current

    const pendingHash = await sha256Hex(pending.refreshToken)
    if (current && (await sha256Hex(current.refreshToken)) === pendingHash) {
      try {
        await this.credentials.delete(pendingKey)
      } catch {
        // Ignore.
      }
      return current
    }

    const pendingSavedAt = pending.access?.savedAt ?? 0
    const currentSavedAt = current?.access?.savedAt ?? 0
    if (!current || pendingSavedAt >= currentSavedAt) {
      await this.writeAndVerify(
        deviceKey,
        pending,
        pendingHash,
        slot,
        Math.max(1, this.retryDelaysMs.length),
      )
      try {
        await this.credentials.delete(pendingKey)
      } catch {
        // Non-fatal.
      }
      this.recordEvent(slot, 'reconcile', 'ok', null, 'promoted_pending_rotation')
      return pending
    }

    try {
      await this.credentials.delete(pendingKey)
    } catch {
      // Ignore.
    }
    return current
  }
}
