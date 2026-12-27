import assert from 'node:assert/strict'
import { test } from 'node:test'
import { build } from 'esbuild'
import { Miniflare, Response, convertV4MiniflareOptions, type V4ServiceDesignator } from 'miniflare'
import { connect } from './mcp-client.ts'

async function startF2Worker(
  outbound: V4ServiceDesignator,
  overrides: Record<string, string | undefined> = {},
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
            if (url.pathname === '/seed-slot') {
              const { slot, device } = await request.json()
              const res = await this.importSlotPairing(slot, device)
              return Response.json({ result: res })
            }
            if (url.pathname === '/set-chat') {
              const vmId = await request.text()
              this.queue.registerSideChat('Notifications', 'same-chat', vmId)
              return new Response(null, { status: 204 })
            }
            if (url.pathname === '/expire-access') {
              const slot = url.searchParams.get('slot') || 'slot_a'
              const meta = this.slotManager.getSlotMeta(slot)
              if (meta.storageKey) {
                const dev = await this.credentials.get(meta.storageKey)
                if (dev) {
                  dev.access = { token: 'stale-access', savedAt: Date.now() - 4 * 60 * 60 * 1000 }
                  await this.credentials.put(meta.storageKey, dev)
                  if (slot === this.slotManager.getActiveSlot()) this.device = dev
                }
              }
              return new Response(null, { status: 204 })
            }
            if (url.pathname === '/clear-lease-retry') {
              this.ctx.storage.kv.delete(this.leaseRetryKey)
              return new Response(null, { status: 204 })
            }
            if (url.pathname === '/trigger-leases') {
              try {
                const leases = await this.resolveLeases(this.device)
                return Response.json({ ok: true, leases })
              } catch (e) {
                return Response.json({ ok: false, error: String(e) })
              }
            }
            if (url.pathname === '/maintain') {
              const now = Number(url.searchParams.get('now') || Date.now())
              await this.maintainSlots(now)
              return new Response(null, { status: 204 })
            }
            if (url.pathname === '/events') {
              return Response.json(
                this.ctx.storage.sql
                  .exec('SELECT source, key, type, state, text FROM events ORDER BY rowid')
                  .toArray(),
              )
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
      unsafeTriggerHandlers: true,
      cf: false,
      durableObjects: { INBOX: { className: 'Inbox', useSQLite: true } },
      outboundService: outbound,
      bindings: Object.fromEntries(
        Object.entries({
          CREDENTIAL_ENCRYPTION_KEY: '12'.repeat(32),
          HOOK_TOKEN: 'HOOK_TOKEN-test',
          MUSE_SDK_TOKEN: 'mgst_' + 'A'.repeat(43),
          MCP_ADMIN_TOKEN: 'MCP_ADMIN_TOKEN-test',
          MCP_TOKEN: 'MCP_TOKEN-test',
          CIRCUIT_BREAKER: JSON.stringify({ enabled: true, maxAttempts: 60, maxAttemptsPerSource: 20, suppressReturns: true }),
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

const SDK_TOKEN = 'mgst_' + 'A'.repeat(43)
const SLOT_A_DEV = { nodeId: 'homelink-aaaaaa', sdkToken: SDK_TOKEN, refreshToken: 'refresh-a-0' }
const SLOT_B_DEV = { nodeId: 'homelink-bbbbbb', sdkToken: SDK_TOKEN, refreshToken: 'refresh-b-0' }

test('F2-1: R6 2-stage state machine keeps ready=true on 1st 401 (suspect) and recovers via retry_device_slot', async (t) => {
  let failSlotA = false
  let countA = 0
  const worker = await startF2Worker(async (req) => {
    const path = new URL(req.url).pathname
    if (path === '/device_token/refresh') {
      const body = (await req.json()) as { device_id: string }
      if (body.device_id === SLOT_A_DEV.nodeId) {
        if (failSlotA) return new Response(null, { status: 401 })
        countA++
        return Response.json({ access_token: 'acc-a-' + countA, refresh_token: 'ref-a-' + countA })
      }
    }
    if (path === '/fetch_vms') {
      return Response.json({ vm_list: [{ vm_id: 'vm-1', vm_auth_token: 'vt', vm_url: 'https://vm.example' }] })
    }
    return new Response(null, { status: 503 })
  })
  t.after(() => worker.close())

  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_a', device: SLOT_A_DEV }) })
  await worker.stub.fetch('http://f.test/set-chat', { method: 'POST', body: 'vm-1' })

  const admin = await connect(new URL('/mcp', worker.url), 'MCP_ADMIN_TOKEN-test')
  t.after(() => admin.close())

  // Expire access token & inject 1st 401 -> slot_a becomes suspect, ready STILL true, NO 503!
  failSlotA = true
  await worker.stub.fetch('http://f.test/expire-access?slot=slot_a')
  const firstTry = (await (await worker.stub.fetch('http://f.test/trigger-leases')).json()) as { ok: boolean }
  assert.equal(firstTry.ok, false)

  const st1 = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(st1.ready, true)
  assert.equal(st1.redundancy, 'none') // Audit 2-3: suspect is NOT counted as healthy
  assert.equal((st1.slots as Record<string, { state: string }>).slot_a.state, 'suspect')

  const hookWhileSuspect = await fetch(new URL('/v1/hooks/custom', worker.url), {
    method: 'POST',
    headers: { Authorization: 'Bearer HOOK_TOKEN-test', 'Content-Type': 'application/json' },
    body: JSON.stringify({ v: 1, source_kind: 'antigravity', source_ref: 'seat-1', type: 'health_check', title: 't', summary: 's', ts: new Date().toISOString() }),
  })
  assert.equal(hookWhileSuspect.status, 202)
  await hookWhileSuspect.text()

  // Recover Muse API -> manual retry_device_slot restores healthy!
  failSlotA = false
  const retried = (await admin.callTool({ name: 'retry_device_slot', arguments: { slot: 'slot_a' } })).structuredContent as Record<string, unknown>
  assert.equal(retried.ok, true)
  assert.equal(retried.state, 'healthy')

  const st2 = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(st2.ready, true)
  assert.equal(st2.redundancy, 'degraded')
})

test('F2-2 (Audit 2-1): automatic failover to slot_b consumes 0 Circuit Breaker attempts and yields 0 HTTP 503', async (t) => {
  let slotADead = false
  let countA = 0
  let countB = 0
  const worker = await startF2Worker(async (req) => {
    const path = new URL(req.url).pathname
    if (path === '/device_token/refresh') {
      const body = (await req.json()) as { device_id: string }
      if (body.device_id === SLOT_A_DEV.nodeId) {
        if (slotADead) return new Response(null, { status: 401 })
        countA++
        return Response.json({ access_token: 'acc-a-' + countA, refresh_token: 'ref-a-' + countA })
      }
      if (body.device_id === SLOT_B_DEV.nodeId) {
        countB++
        return Response.json({ access_token: 'acc-b-' + countB, refresh_token: 'ref-b-' + countB })
      }
    }
    if (path === '/fetch_vms') {
      return Response.json({ vm_list: [{ vm_id: 'vm-1', vm_auth_token: 'vt', vm_url: 'https://vm.example' }] })
    }
    return new Response(null, { status: 503 })
  })
  t.after(() => worker.close())

  // Provision both slots (redundancy = full) + register chat.
  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_a', device: SLOT_A_DEV }) })
  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_b', device: SLOT_B_DEV }) })
  await worker.stub.fetch('http://f.test/set-chat', { method: 'POST', body: 'vm-1' })

  const admin = await connect(new URL('/mcp', worker.url), 'MCP_ADMIN_TOKEN-test')
  t.after(() => admin.close())
  const breakerBefore = (await admin.callTool({ name: 'get_delivery_breaker' })).structuredContent as { remaining: number; state: string }
  assert.equal(breakerBefore.state, 'closed')
  assert.equal(breakerBefore.remaining, 60)

  // Kill slot_a -> 1st 401 (suspect) -> clear retry window -> 2nd 401 (rejected -> auto-failover to slot_b!).
  slotADead = true
  await worker.stub.fetch('http://f.test/expire-access?slot=slot_a')
  await worker.stub.fetch('http://f.test/trigger-leases') // 1st 401 -> suspect
  await worker.stub.fetch('http://f.test/clear-lease-retry')
  const second = (await (await worker.stub.fetch('http://f.test/trigger-leases')).json()) as { ok: boolean }
  assert.equal(second.ok, true) // Failover to slot_b succeeded!

  // Verify status: activeSlot=slot_b, ready=true, redundancy=degraded, slot_a=rejected, slot_b=healthy.
  const st = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(st.ready, true)
  assert.equal(st.activeSlot, 'slot_b')
  assert.equal(st.redundancy, 'degraded')
  assert.equal(st.allSlotsRejected, false)

  // Audit 2-1: Circuit Breaker consumed ZERO attempts for credential 401/failover retries
  // (at most 1 attempt if the single slot_failover system alert was claimed by the alarm).
  const breakerAfter = (await admin.callTool({ name: 'get_delivery_breaker' })).structuredContent as {
    remaining: number
    state: string
    sourceAttempts: Record<string, number>
  }
  assert.equal(breakerAfter.state, 'closed')
  assert.equal(breakerAfter.sourceAttempts.custom ?? 0, 0)
  assert.ok((breakerAfter.sourceAttempts['museknock-system'] ?? 0) <= 1)
  assert.ok(breakerAfter.remaining >= 59)

  // Verify webhook still returns 202 (0 HTTP 503).
  const hook = await fetch(new URL('/v1/hooks/custom', worker.url), {
    method: 'POST',
    headers: { Authorization: 'Bearer HOOK_TOKEN-test', 'Content-Type': 'application/json' },
    body: JSON.stringify({ v: 1, source_kind: 'antigravity', source_ref: 'seat-1', type: 'health_check', title: 'post-failover', summary: 'ok', ts: new Date().toISOString() }),
  })
  assert.equal(hook.status, 202)
  await hook.text()

  // Verify internal slot_failover notification has Payload v1 and deterministic event-bound key (Audit 4-2, 4-3).
  const events = (await (await worker.stub.fetch('http://f.test/events')).json()) as {
    source: string
    key: string
    type: string
    text: string
  }[]
  const fo = events.find((e) => e.type === 'slot_failover')
  assert.ok(fo)
  assert.equal(fo.source, 'museknock-system')
  assert.match(fo.key, /^museknock-system:worker:slot-manager:slot_failover:slot_a-evt-\d+$/)
  const parsed = JSON.parse(fo.text) as Record<string, unknown>
  assert.equal(parsed.v, 1)
  assert.equal(parsed.source_kind, 'museknock-system')
  assert.equal(parsed.source_ref, 'worker:slot-manager')
})

test('F2-3 (Audit 2-2): both slots 401 -> ready=false, redundancy=none, allSlotsRejected=true, reset-free recovery via create_standby_setup_link', async (t) => {
  let allDead = false
  let countA = 0
  let countB = 0
  const worker = await startF2Worker(async (req) => {
    const path = new URL(req.url).pathname
    if (path === '/device_token/refresh') {
      const body = (await req.json()) as { device_id: string }
      if (allDead) return new Response(null, { status: 401 })
      if (body.device_id === SLOT_A_DEV.nodeId) {
        countA++
        return Response.json({ access_token: 'acc-a-' + countA, refresh_token: 'ref-a-' + countA })
      }
      if (body.device_id === SLOT_B_DEV.nodeId) {
        countB++
        return Response.json({ access_token: 'acc-b-' + countB, refresh_token: 'ref-b-' + countB })
      }
      return Response.json({ access_token: 'acc-recovered', refresh_token: 'ref-recovered' })
    }
    if (path === '/fetch_vms') {
      return Response.json({ vm_list: [{ vm_id: 'vm-1', vm_auth_token: 'vt', vm_url: 'https://vm.example' }] })
    }
    return new Response(null, { status: 503 })
  })
  t.after(() => worker.close())

  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_a', device: SLOT_A_DEV }) })
  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_b', device: SLOT_B_DEV }) })
  await worker.stub.fetch('http://f.test/set-chat', { method: 'POST', body: 'vm-1' })

  // Kill BOTH slots & expire both access tokens.
  allDead = true
  await worker.stub.fetch('http://f.test/expire-access?slot=slot_a')
  await worker.stub.fetch('http://f.test/expire-access?slot=slot_b')
  await worker.stub.fetch('http://f.test/trigger-leases') // slot_a 1st 401 -> suspect
  await worker.stub.fetch('http://f.test/clear-lease-retry')
  const dualFail = (await (await worker.stub.fetch('http://f.test/trigger-leases')).json()) as { ok: boolean }
  assert.equal(dualFail.ok, false)

  const admin = await connect(new URL('/mcp', worker.url), 'MCP_ADMIN_TOKEN-test')
  t.after(() => admin.close())

  const stDead = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(stDead.ready, false)
  assert.equal(stDead.redundancy, 'none')
  assert.equal(stDead.allSlotsRejected, true)

  // New webhook returns 503 while both slots are rejected.
  const hook503 = await fetch(new URL('/v1/hooks/custom', worker.url), {
    method: 'POST',
    headers: { Authorization: 'Bearer HOOK_TOKEN-test' },
    body: 'blocked',
  })
  assert.equal(hook503.status, 503)
  await hook503.text()

  // Diagnostics contain pinned all_slots_rejected event.
  const diag = (await admin.callTool({ name: 'get_credential_diagnostics' })).structuredContent as {
    events: { outcome: string }[]
  }
  assert.ok(diag.events.some((e) => e.outcome === 'all_slots_rejected'))

  // Reset-free recovery: create_standby_setup_link works WITHOUT /v1/setup/reset!
  const linkRes = (await admin.callTool({
    name: 'create_standby_setup_link',
    arguments: { slot: 'slot_a' },
  })).structuredContent as { url: string; slot: string; nodeId: string }
  assert.equal(linkRes.slot, 'slot_a')
  assert.match(linkRes.url, /\/v1\/setup\/browser\//)

  // Complete slot_a replenishment -> ready=true, redundancy=degraded, existing Notifications chat preserved!
  allDead = false
  await worker.stub.fetch('http://f.test/seed-slot', {
    method: 'POST',
    body: JSON.stringify({ slot: 'slot_a', device: { nodeId: linkRes.nodeId, sdkToken: SDK_TOKEN, refreshToken: 'fresh-after-dual' } }),
  })
  const stRecovered = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(stRecovered.ready, true)
  assert.equal(stRecovered.redundancy, 'degraded')
  assert.equal(stRecovered.allSlotsRejected, false)
  assert.equal(stRecovered.active, 'Notifications')
})

test('F2-4: Cron maintainSlots rotates active role after 12h (Q2), alerts slot_degraded on standby failure, and supports switch_active_slot', async (t) => {
  let failSlotA = false
  let countA = 0
  let countB = 0
  const worker = await startF2Worker(async (req) => {
    const path = new URL(req.url).pathname
    if (path === '/device_token/refresh') {
      const body = (await req.json()) as { device_id: string }
      if (body.device_id === SLOT_A_DEV.nodeId) {
        if (failSlotA) return new Response(null, { status: 401 })
        countA++
        return Response.json({ access_token: 'acc-a-' + countA, refresh_token: 'ref-a-' + countA })
      }
      if (body.device_id === SLOT_B_DEV.nodeId) {
        countB++
        return Response.json({ access_token: 'acc-b-' + countB, refresh_token: 'ref-b-' + countB })
      }
    }
    return new Response(null, { status: 503 })
  })
  t.after(() => worker.close())

  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_a', device: SLOT_A_DEV }) })
  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_b', device: SLOT_B_DEV }) })
  await worker.stub.fetch('http://f.test/set-chat', { method: 'POST', body: 'vm-1' })

  const admin = await connect(new URL('/mcp', worker.url), 'MCP_ADMIN_TOKEN-test')
  t.after(() => admin.close())

  // Advance 12h + 1min -> maintainSlots rotates activeSlot from slot_a to slot_b!
  const t1 = Date.now() + 12 * 3600_000 + 60_000
  await worker.stub.fetch(`http://f.test/maintain?now=${t1}`)
  const stRotated = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(stRotated.activeSlot, 'slot_b')
  assert.equal(stRotated.redundancy, 'full')

  // Manual switch back & forth works while both healthy.
  const sw = (await admin.callTool({ name: 'switch_active_slot', arguments: { slot: 'slot_a' } })).structuredContent as { ok: boolean; activeSlot: string }
  assert.deepEqual(sw, { ok: true, activeSlot: 'slot_a' })
  await admin.callTool({ name: 'switch_active_slot', arguments: { slot: 'slot_b' } })

  // Now kill standby (slot_a) and trigger next 12h rotation window -> 1st 401 (suspect), +61s -> 2nd 401 (rejected + slot_degraded alert, active stays slot_b!).
  failSlotA = true
  const t2 = t1 + 12 * 3600_000 + 60_000
  await worker.stub.fetch(`http://f.test/maintain?now=${t2}`) // 1st 401 -> suspect, switch aborted
  await worker.stub.fetch(`http://f.test/maintain?now=${t2 + 120_000}`) // 2nd 401 -> rejected + slot_degraded!

  const stDegraded = (await admin.callTool({ name: 'get_setup_status' })).structuredContent as Record<string, unknown>
  assert.equal(stDegraded.activeSlot, 'slot_b')
  assert.equal(stDegraded.redundancy, 'degraded')
  assert.equal(stDegraded.ready, true)

  const events = (await (await worker.stub.fetch('http://f.test/events')).json()) as { source: string; type: string }[]
  assert.ok(events.some((e) => e.source === 'museknock-system' && e.type === 'slot_degraded'))

  // switch_active_slot rejects switching to rejected slot_a.
  const badSwitch = await admin.callTool({ name: 'switch_active_slot', arguments: { slot: 'slot_a' } })
  assert.equal(badSwitch.isError, true)
})

test('F2-5 (Audit 4-1): external POST /v1/hooks/custom with source_kind=museknock-system is rejected with HTTP 400', async (t) => {
  const worker = await startF2Worker(async (req) => {
    if (new URL(req.url).pathname === '/device_token/refresh') {
      return Response.json({ access_token: 'acc', refresh_token: 'ref' })
    }
    return new Response(null, { status: 503 })
  })
  t.after(() => worker.close())

  await worker.stub.fetch('http://f.test/seed-slot', { method: 'POST', body: JSON.stringify({ slot: 'slot_a', device: SLOT_A_DEV }) })
  await worker.stub.fetch('http://f.test/set-chat', { method: 'POST', body: 'vm-1' })

  const spoof = await fetch(new URL('/v1/hooks/custom', worker.url), {
    method: 'POST',
    headers: { Authorization: 'Bearer HOOK_TOKEN-test', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      v: 1,
      source_kind: 'museknock-system',
      source_ref: 'spoof',
      type: 'slot_failover',
      title: 'fake',
      summary: 'spoofed alert',
      ts: new Date().toISOString(),
    }),
  })
  assert.equal(spoof.status, 400)
  assert.match(await spoof.text(), /Reserved source_kind/)

  // Normal external source_kind still succeeds with 202.
  const valid = await fetch(new URL('/v1/hooks/custom', worker.url), {
    method: 'POST',
    headers: { Authorization: 'Bearer HOOK_TOKEN-test', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      v: 1,
      source_kind: 'antigravity',
      source_ref: 'aac6a1a9',
      type: 'health_check',
      title: 'ok',
      summary: 'normal hook',
      ts: new Date().toISOString(),
    }),
  })
  assert.equal(valid.status, 202)
  await valid.text()
})
