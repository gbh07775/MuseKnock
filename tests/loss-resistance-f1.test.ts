import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { build } from 'esbuild'
import { Miniflare, Response, convertV4MiniflareOptions } from 'miniflare'
import { connect } from './mcp-client.ts'
import { openSettings } from './settings-client.ts'
import { startWorker } from './worker.ts'
import { pairingFingerprint } from '../src/muse-device.ts'
import { ACCOUNT_SCOPE_MIGRATED_KEY, ACCOUNT_SCOPE_VERSION, accountScope } from '../src/slot-manager.ts'

async function startF1TestWorker(
  outbound: Parameters<typeof startWorker>[0],
  overrides: Record<string, string | undefined> = {},
  resourcePersistencePath?: string,
) {
  const bundle = await build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
        export { default } from './src/index.ts'
        import { Inbox as ProductionInbox } from './src/inbox.ts'
        export class Inbox extends ProductionInbox {
          async fetch(request) {
            const url = new URL(request.url)
            if (url.pathname === '/seed-pending') {
              const { pairing, device } = await request.json()
              await this.credentials.put('pending:' + pairing, device)
              return new Response(null, { status: 204 })
            }
            if (url.pathname === '/has-pending') {
              const pairing = url.searchParams.get('pairing')
              const pending = await this.credentials.get('pending:' + pairing)
              return Response.json({ exists: Boolean(pending) })
            }
            if (url.pathname === '/seed-legacy') {
              const { oldPairing, vmId } = await request.json()
              const oldDest = JSON.stringify([oldPairing, vmId || null])
              this.ctx.storage.kv.delete('account-scope-migrated')
              this.ctx.storage.kv.put('active-pairing', oldPairing)
              this.ctx.storage.kv.put('rejected:' + oldPairing, true)
              this.ctx.storage.kv.put('lease-retry:' + oldPairing, Date.now() + 60_000)
              this.ctx.storage.sql.exec('DELETE FROM side_chats')
              this.ctx.storage.sql.exec(
                'INSERT INTO side_chats (destination, name, sessionId, vmId, active) VALUES (?, ?, ?, ?, 1)',
                oldDest, 'LegacyChat', 'legacy-sess-1', vmId || 'vm-1',
              )
              this.ctx.storage.sql.exec(
                "INSERT INTO events (id, source, key, type, text, state, createdAt, sessionId, destination, vmId) VALUES ('evt-legacy-1', 'custom', 'k-legacy-1', 'health_check', 'hello', 'queued', ?, 'legacy-sess-1', ?, ?)",
                Date.now(), oldDest, vmId || 'vm-1',
              )
              this.ctx.storage.sql.exec(
                'INSERT OR REPLACE INTO delivery_retries (destination, vmId, sessionId, retryAt) VALUES (?, ?, ?, ?)',
                oldDest, vmId || 'vm-1', 'legacy-sess-1', Date.now() + 30_000,
              )
              this.ctx.storage.sql.exec(
                'INSERT OR REPLACE INTO lease_snapshots (destination, vmIds, retryAt) VALUES (?, ?, ?)',
                oldDest, JSON.stringify([vmId || 'vm-1']), Date.now() + 30_000,
              )
              return new Response(null, { status: 204 })
            }
            if (url.pathname === '/inspect-state') {
              const oldPairing = url.searchParams.get('oldPairing')
              return Response.json({
                migrated: this.ctx.storage.kv.get('account-scope-migrated') ?? null,
                legacyRejected: oldPairing ? (this.ctx.storage.kv.get('rejected:' + oldPairing) ?? null) : null,
                legacyLeaseRetry: oldPairing ? (this.ctx.storage.kv.get('lease-retry:' + oldPairing) ?? null) : null,
                sideChats: this.ctx.storage.sql.exec('SELECT destination, name, sessionId, active FROM side_chats').toArray(),
                events: this.ctx.storage.sql.exec('SELECT id, destination, state, reason FROM events').toArray(),
                retries: this.ctx.storage.sql.exec('SELECT destination FROM delivery_retries').toArray(),
                leases: this.ctx.storage.sql.exec('SELECT destination FROM lease_snapshots').toArray(),
              })
            }
            if (url.pathname === '/diagnostics') {
              return Response.json(this.credentialDiagnostics(200))
            }
            if (url.pathname === '/seed-events-prune') {
              const now = Date.now()
              const eightDaysAgo = now - 8 * 24 * 60 * 60 * 1000
              // Pinned critical records (including >7 days old)
              this.slotManager.recordEvent('slot_a', 'refresh', 'http_401', 401, 'pinned_401_old', eightDaysAgo)
              this.slotManager.recordEvent('slot_a', 'failover', 'failover_activated', null, 'pinned_failover_old', eightDaysAgo)
              this.slotManager.recordEvent('both', 'failover', 'all_slots_rejected', 401, 'pinned_all_rejected', eightDaysAgo)
              // 60 normal ok records (10 old + 50 recent)
              for (let i = 0; i < 10; i++) {
                this.slotManager.recordEvent('slot_a', 'refresh', 'ok', null, 'old_ok_' + i, eightDaysAgo)
              }
              for (let i = 0; i < 60; i++) {
                this.slotManager.recordEvent('slot_a', 'refresh', 'ok', null, 'recent_ok_' + i, now + i)
              }
              this.slotManager.pruneEvents(now + 1000)
              return Response.json(this.credentialDiagnostics(200))
            }
            return new Response('Not found', { status: 404 })
          }
        }
      `,
    },
    bundle: true,
    format: 'esm',
    platform: 'browser',
    conditions: ['workerd', 'worker'],
    external: ['cloudflare:*', 'node:*'],
    write: false,
  })
  const runtime = new Miniflare(
    convertV4MiniflareOptions({
      script: bundle.outputFiles[0].text,
      modules: true,
      compatibilityDate: '2026-11-19',
      host: '127.0.0.1',
      port: 0,
      resourcePersistencePath,
      unsafeTriggerHandlers: true,
      cf: false,
      durableObjects: { INBOX: { className: 'Inbox', useSQLite: true } },
      outboundService: outbound,
      bindings: Object.fromEntries(
        Object.entries({
          CREDENTIAL_ENCRYPTION_KEY: '12'.repeat(32),
          HOOK_TOKEN: 'HOOK_TOKEN-test',
          MUSE_NODE_ID: 'test-123abc',
          MUSE_SDK_TOKEN: 'mgst_' + 'A'.repeat(43),
          MUSE_REFRESH_TOKEN: 'test-initial-refresh',
          MCP_ADMIN_TOKEN: 'MCP_ADMIN_TOKEN-test',
          MCP_TOKEN: 'MCP_TOKEN-test',
          ...overrides,
        }).filter((b): b is [string, string] => b[1] !== undefined),
      ),
    }),
  )
  const ns = await runtime.getDurableObjectNamespace('INBOX')
  const stub = ns.get(ns.idFromName('personal'))
  return {
    url: await runtime.ready,
    close: () => runtime.dispose(),
    stub,
  }
}

test('F1-1: startup reconcile automatically recovers a pending rotated token after simulated crash', async (t) => {
  const persistPath = await mkdtemp(join(tmpdir(), 'museknock-f1-reconcile-'))
  t.after(() => rm(persistPath, { recursive: true, force: true }))
  const baseDevice = {
    nodeId: 'test-123abc',
    sdkToken: 'mgst_' + 'A'.repeat(43),
    refreshToken: 'test-initial-refresh',
  }
  const pairing = pairingFingerprint(baseDevice)

  // Boot 1: initialize pairing and simulate crash right after Stage 1 (pending written, device still old).
  const w1 = await startF1TestWorker(() => new Response(null, { status: 503 }), {}, persistPath)
  try {
    const res = await w1.stub.fetch('http://fixture.test/seed-pending', {
      method: 'POST',
      body: JSON.stringify({
        pairing,
        device: {
          ...baseDevice,
          refreshToken: 'rotated-after-crash',
          access: { token: 'expired-access', savedAt: Date.now() - 4 * 60 * 60 * 1000 },
        },
      }),
    })
    assert.equal(res.status, 204)
  } finally {
    await w1.close()
  }

  // Boot 2: cold restart triggers blockConcurrencyWhile -> reconcilePending promotes rotated-after-crash.
  const seenRefreshHeaders: string[] = []
  const w2 = await startF1TestWorker(
    (req) => {
      const path = new URL(req.url).pathname
      if (path === '/device_token/refresh') {
        seenRefreshHeaders.push(req.headers.get('Authorization') ?? '')
        return Response.json({ access_token: 'access-2', refresh_token: 'rotated-2' })
      }
      if (path === '/fetch_vms') {
        return Response.json({
          vm_list: [{ vm_id: 'vm-1', vm_auth_token: 'vm-tok', vm_url: 'https://vm.example' }],
        })
      }
      return new Response(null, { status: 503 })
    },
    {},
    persistPath,
  )
  try {
    const hasPending = (await (
      await w2.stub.fetch(`http://fixture.test/has-pending?pairing=${pairing}`)
    ).json()) as { exists: boolean }
    assert.equal(hasPending.exists, false)

    const diag = (await (await w2.stub.fetch('http://fixture.test/diagnostics')).json()) as {
      op: string
      outcome: string
    }[]
    assert.ok(diag.some((e) => e.op === 'reconcile' && e.outcome === 'ok'))

    // Trigger VM lookup -> must use the reconciled token, NOT the old initial token.
    const admin = await connect(new URL('/mcp', w2.url), 'MCP_ADMIN_TOKEN-test')
    try {
      const settings = await openSettings(w2.url, admin)
      await settings.register('check', 'existing')
    } finally {
      await admin.close()
    }
    assert.deepEqual(seenRefreshHeaders, ['Bearer hatch_refresh:rotated-after-crash'])
  } finally {
    await w2.close()
  }
})

test('F1-2: 2-stage persistence retries through 3 transient put failures with zero token loss', async (t) => {
  const requests: string[] = []
  const worker = await startWorker((req) => {
    const path = new URL(req.url).pathname
    if (path === '/device_token/refresh') {
      requests.push(req.headers.get('Authorization') ?? '')
      return Response.json({ access_token: 'access-ok', refresh_token: 'rotated-survives-3-fails' })
    }
    return Response.json({ vm_list: [] })
  })
  t.after(() => worker.close())

  // Inject 3 consecutive put failures -> 4th attempt succeeds within single rotation!
  await worker.failCredentialWrites(3)
  const admin = await connect(new URL('/mcp', worker.url), 'MCP_ADMIN_TOKEN-test')
  t.after(() => admin.close())
  const settings = await openSettings(worker.url, admin)
  await settings.register('chat', 'session')

  assert.deepEqual(requests, ['Bearer hatch_refresh:test-initial-refresh'])
  const pairing = (await admin.callTool({ name: 'begin_muse_pairing' })).structuredContent
  assert.deepEqual(pairing, { state: 'configured', verification: 'verified' })
})

test('F1-3: accountScope non-disruptive migration cleans legacy KV keys and /v1/setup/reset wipes all scope state', async (t) => {
  const persistPath = await mkdtemp(join(tmpdir(), 'museknock-f1-migrate-'))
  t.after(() => rm(persistPath, { recursive: true, force: true }))
  const noBootstrap = {
    MUSE_NODE_ID: undefined,
    MUSE_SDK_TOKEN: undefined,
    MUSE_REFRESH_TOKEN: undefined,
  }
  const oldPairing = 'a'.repeat(64)

  // Boot 1: seed legacy destination-keyed tables + legacy KV keys + device record.
  const w1 = await startF1TestWorker(() => new Response(null, { status: 503 }), noBootstrap, persistPath)
  try {
    await w1.stub.fetch('http://fixture.test/seed-pending', {
      method: 'POST',
      body: JSON.stringify({
        pairing: oldPairing,
        device: {
          nodeId: 'test-123abc',
          sdkToken: 'mgst_' + 'A'.repeat(43),
          refreshToken: 'legacy-refresh',
          access: { token: 'legacy-access', savedAt: Date.now() },
        },
      }),
    })
    const seeded = await w1.stub.fetch('http://fixture.test/seed-legacy', {
      method: 'POST',
      body: JSON.stringify({ oldPairing, vmId: null }),
    })
    assert.equal(seeded.status, 204)
  } finally {
    await w1.close()
  }

  // Boot 2: F1 boot migrates 4 tables to accountScope, cleans legacy KV keys, preserves LegacyChat.
  const w2 = await startF1TestWorker(() => new Response(null, { status: 503 }), noBootstrap, persistPath)
  try {
    const scope = accountScope(undefined)
    const state = (await (
      await w2.stub.fetch(`http://fixture.test/inspect-state?oldPairing=${oldPairing}`)
    ).json()) as {
      migrated: string | null
      legacyRejected: unknown
      legacyLeaseRetry: unknown
      sideChats: { destination: string; name: string }[]
      events: { id: string; destination: string; state: string; reason: string | null }[]
      retries: { destination: string }[]
      leases: { destination: string }[]
    }
    assert.equal(state.migrated, ACCOUNT_SCOPE_VERSION)
    assert.equal(state.legacyRejected, null)
    assert.equal(state.legacyLeaseRetry, null)
    assert.equal(state.sideChats.length, 1)
    assert.equal(state.sideChats[0].destination, scope)
    assert.equal(state.sideChats[0].name, 'LegacyChat')
    assert.equal(state.events[0].destination, scope)
    assert.equal(state.retries[0].destination, scope)
    assert.equal(state.leases[0].destination, scope)

    // Verify /v1/setup/reset wipes all accountScope rows (Audit 1-2: 1 Worker = 1 Account).
    const resetRes = await fetch(new URL('/v1/setup/reset', w2.url), {
      method: 'POST',
      headers: { Authorization: 'Bearer MCP_ADMIN_TOKEN-test' },
    })
    assert.equal(resetRes.status, 204)

    const afterReset = (await (
      await w2.stub.fetch(`http://fixture.test/inspect-state?oldPairing=${oldPairing}`)
    ).json()) as typeof state
    assert.equal(afterReset.sideChats.length, 0)
    assert.equal(afterReset.retries.length, 0)
    assert.equal(afterReset.leases.length, 0)
    assert.equal(afterReset.events[0].state, 'suppressed')
    assert.equal(afterReset.events[0].reason, 'destination_changed')
    assert.ok(ACCOUNT_SCOPE_MIGRATED_KEY)
  } finally {
    await w2.close()
  }
})

test('F1-4: credential_events pins rejected/failover records against prune and never stores tokens', async (t) => {
  const worker = await startF1TestWorker(() => new Response(null, { status: 503 }))
  t.after(() => worker.close())

  const events = (await (
    await worker.stub.fetch('http://fixture.test/seed-events-prune')
  ).json()) as { outcome: string; detail: string | null }[]

  const pinned = events.filter((e) =>
    ['http_401', 'http_403', 'failover_activated', 'slot_degraded', 'all_slots_rejected'].includes(e.outcome),
  )
  const normal = events.filter((e) => e.outcome === 'ok')

  // All 3 old pinned records survive pruning; normal records are capped at 50 and old ok records are gone.
  assert.equal(pinned.length, 3)
  assert.equal(normal.length, 50)
  assert.ok(normal.every((e) => !e.detail?.startsWith('old_ok_')))

  // Ensure no credential/token value appears anywhere in serialized diagnostics.
  const serialized = JSON.stringify(events)
  assert.equal(serialized.includes('test-initial-refresh'), false)
  assert.equal(serialized.includes('mgst_'), false)
})
