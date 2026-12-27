import { CredentialStore, CredentialStoreError } from './credential-store.ts'
import type { MuseDevice } from './muse-device.ts'

export type SlotName = 'slot_a' | 'slot_b'
export type SlotState = 'empty' | 'healthy' | 'suspect' | 'rejected'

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

export function accountScope(vmId?: string): string {
  return JSON.stringify(['account', vmId || null])
}

async function sha256Hex(value: string): Promise<string> {
  const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value))
  return Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, '0')).join('')
}

function sleep(ms: number): Promise<void> {
  return ms > 0 ? new Promise((resolve) => setTimeout(resolve, ms)) : Promise.resolve()
}

type SqlVal = ArrayBuffer | string | number | null
type SqlCursor<T> = { toArray(): T[]; one(): T }
type SlotSqlStorage = { exec<T extends Record<string, SqlVal> = Record<string, SqlVal>>(query: string, ...bindings: unknown[]): SqlCursor<T> }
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
    // Prune non-pinned records older than 7 days.
    this.sql.exec(
      `DELETE FROM credential_events WHERE outcome NOT IN (${pinnedList}) AND ts <= ?`,
      cutoff,
    )
    // Cap non-pinned records at newest NORMAL_MAX_ROWS.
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
    // Cap pinned records at newest PINNED_MAX_ROWS (long-term retention).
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

  /**
   * Forward-only one-time migration of the 4 destination-keyed SQLite tables
   * (events, delivery_retries, lease_snapshots, side_chats) from legacy
   * pairing-fingerprint destination to stable accountScope, plus cleanup of
   * legacy per-pairing KV keys.
   */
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
      // Update destination across the 4 destination-scoped SQLite tables.
      // Use INSERT OR REPLACE / DELETE for tables with PK containing destination
      // to avoid any unique constraint collision if scope already has rows.
      const tablesExist = this.sql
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
      // Clean up legacy per-pairing KV keys (Audit 6-6).
      this.kv.delete(`rejected:${oldPairing}`)
      this.kv.delete(`lease-retry:${oldPairing}`)
      this.kv.put(ACCOUNT_SCOPE_MIGRATED_KEY, ACCOUNT_SCOPE_VERSION)
    })
    return { migrated: true, scope }
  }

  /**
   * Wipe all accountScope-bound state on /v1/setup/reset so re-pairing to a
   * different Muse account cannot cross-deliver to stale side chats or queues.
   */
  wipeAccountScope(scope: string): void {
    this.storage.transactionSync(() => {
      const tablesExist = this.sql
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

  /**
   * Two-stage verified persistence (SPEC v2 §4.1):
   *   Stage 1: write pendingKey -> readback & verify SHA-256 of refreshToken
   *   Stage 2: write deviceKey  -> readback & verify SHA-256 of refreshToken
   *   Stage 3: delete pendingKey
   * Retries up to retryDelaysMs.length attempts with exponential backoff.
   */
  async persistRotationVerified(
    deviceKey: `device:${string}`,
    pendingKey: `pending:${string}`,
    device: MuseDevice,
    slot: SlotName = 'slot_a',
    op: CredentialEventOp = 'refresh',
  ): Promise<void> {
    const expectedHash = await sha256Hex(device.refreshToken)
    const maxAttempts = Math.max(1, this.retryDelaysMs.length)

    // Stage 1: write & verify pending staging key.
    await this.writeAndVerify(pendingKey, device, expectedHash, slot, maxAttempts)
    // Stage 2: write & verify primary device key.
    await this.writeAndVerify(deviceKey, device, expectedHash, slot, maxAttempts)
    // Stage 3: clean up staging key (best-effort; reconcile cleans orphans on boot).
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

  /**
   * Startup reconcile (SPEC v2 §4.2): if pendingKey exists from an interrupted
   * rotation, promote it to deviceKey with readback verification and clear pendingKey.
   */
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
      // Already committed before crash; remove orphan staging key.
      try {
        await this.credentials.delete(pendingKey)
      } catch {
        // Ignore best-effort cleanup error.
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

    // Current is strictly newer than stale pending; delete stale pending.
    try {
      await this.credentials.delete(pendingKey)
    } catch {
      // Ignore.
    }
    return current
  }
}
