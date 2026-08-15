'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');
const db = require('./db');

const PORT = parseInt(db.unwrapEnv(process.env.PORT || '3000'), 10);
const TICK_TIMEOUT_MS = 120000;
const STATUS_TIMEOUT_MS = 20000;
const RING_MAX = 200;
const TENANT_ORDER = db.unwrapEnv(process.env.R2_TENANT_ORDER || 'andcikma,gur_lada,andpeugeot,andrenault,cihazcim,sobasiteleri')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

function pickActiveTenant(tenants) {
  const bySlug = new Map(tenants.map((t) => [t.slug, t]));
  for (const slug of TENANT_ORDER) {
    const t = bySlug.get(slug);
    if (t && t.enabled && t.r2_enabled && t.base_url && t.cron_key) {
      return t;
    }
  }
  return tenants.find((t) => t.enabled && t.r2_enabled && t.base_url && t.cron_key) || null;
}

function createWorkerState(tenant) {
  return {
    kind: 'r2',
    tenantId: tenant ? tenant.id : 0,
    slug: tenant ? tenant.slug : '',
    startedAt: Date.now(),
    worker: 'starting',
    lastTickAt: 0,
    lastStatusAt: 0,
    lastMessage: 'bekleniyor',
    lastError: '',
    current: null,
    shopStatus: null,
    ticks: 0,
    processed: 0,
    empty: 0,
    errors: 0,
    busy: 0,
    shop: tenant ? tenant.base_url : null,
    idleMs: tenant ? tenant.idle_ms : 1500,
  };
}

const ring = [];
const sseClients = new Set();
const loops = new Map();

function nowIso() {
  return new Date().toISOString();
}

function workerKey(tenantId) {
  return `${tenantId}:r2`;
}

function pushEvent(source, level, message, extra, tenantId) {
  const ev = {
    ts: nowIso(),
    source: source || 'sys',
    level: level || 'info',
    message: String(message || ''),
    extra: extra || null,
    tenant_id: tenantId || null,
  };
  ring.push(ev);
  if (ring.length > RING_MAX) ring.shift();
  if (db.getPool()) {
    db.insertEvent(ev).catch((e) => console.error('event yazılamadı', e.message || e));
  }
  const payload = `data: ${JSON.stringify(ev)}\n\n`;
  for (const res of sseClients) {
    try { res.write(payload); } catch (_) { sseClients.delete(res); }
  }
}

function sleep(ms, signal) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(resolve, ms);
    if (signal) {
      if (signal.aborted) {
        clearTimeout(t);
        reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
        return;
      }
      signal.addEventListener('abort', () => {
        clearTimeout(t);
        reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
      }, { once: true });
    }
  });
}

async function fetchJson(url, timeoutMs) {
  const ac = new AbortController();
  const t = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: ac.signal,
      headers: {
        Accept: 'application/json',
        'User-Agent': 'r2-sync-bot/1.0 (+coolify)',
      },
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch (_) {
      json = { raw: text.slice(0, 400) };
    }
    return { ok: res.ok, status: res.status, json };
  } finally {
    clearTimeout(t);
  }
}

function tickUrls(tenant) {
  const base = String(tenant.base_url || '').replace(/\/+$/, '');
  const key = encodeURIComponent(tenant.cron_key || '');
  return {
    tick: `${base}/cron-r2-migrate-tick?key=${key}`,
    status: `${base}/cron-r2-migrate-status?key=${key}`,
  };
}

function pendingFromStats(json) {
  const stats = (json && json.stats) || {};
  return (Number(stats.beklemede) || 0) + (Number(stats.isleniyor) || 0);
}

function summarizeTick(json) {
  const results = Array.isArray(json && json.results) ? json.results : [];
  if (!results.length) {
    return [json && json.message ? String(json.message) : 'tick'];
  }
  return results.map((r) => {
    const durum = r.durum || '';
    const p = r.path || '';
    const msg = r.mesaj || '';
    const bytes = r.bytes != null ? `${r.bytes}B` : '';
    return `${durum} ${p} ${bytes} ${msg}`.trim();
  });
}

async function stopBecauseEmpty(tenant, state, source) {
  state.lastMessage = 'kuyruk boş, r2 durdu';
  state.lastError = '';
  state.worker = 'stopped';
  pushEvent(source, 'info', `${tenant.slug}: kuyruk boş — worker kapatıldı`, null, tenant.id);
  try {
    if (tenant.r2_enabled) {
      await db.updateTenant(tenant.id, { r2_enabled: false });
    }
  } catch (e) {
    console.error('r2 disable', e.message || e);
  }
  await persistSummary(state);
}

function publicSlice(state) {
  const stats = (state.shopStatus && state.shopStatus.stats) || {};
  return {
    worker: state.worker,
    slug: state.slug,
    tenantId: state.tenantId,
    shop: state.shop,
    idleMs: state.idleMs,
    lastTickAt: state.lastTickAt,
    lastStatusAt: state.lastStatusAt,
    lastMessage: state.lastMessage,
    lastError: state.lastError,
    current: state.current,
    aktif: !!(state.shopStatus && state.shopStatus.aktif),
    stats,
    counters: {
      ticks: state.ticks,
      processed: state.processed,
      empty: state.empty,
      errors: state.errors,
      busy: state.busy,
    },
  };
}

async function persistSummary(state) {
  if (!db.getPool() || !state.tenantId) return;
  try {
    await db.upsertSummary(state.tenantId, 'r2', publicSlice(state));
  } catch (e) {
    console.error('summary yazılamadı', e.message || e);
  }
}

async function workerLoop(tenantId, signal, state) {
  const source = 'r2';
  let backoff = 5000;

  while (!signal.aborted) {
    let tenant;
    try {
      tenant = await db.getTenant(tenantId);
    } catch (e) {
      state.worker = 'error';
      state.lastError = e.message || String(e);
      await sleep(8000, signal).catch(() => {});
      continue;
    }
    if (!tenant || !tenant.enabled || !tenant.r2_enabled) {
      break;
    }
    state.slug = tenant.slug;
    state.shop = tenant.base_url;
    state.idleMs = tenant.idle_ms;

    if (!tenant.base_url || !tenant.cron_key) {
      state.worker = 'misconfigured';
      state.lastMessage = 'base_url veya cron_key eksik';
      pushEvent(source, 'warn', `${tenant.slug}: key/url eksik`, null, tenant.id);
      await sleep(15000, signal).catch(() => {});
      continue;
    }

    state.worker = 'running';
    const urls = tickUrls(tenant);
    try {
      const st = await fetchJson(urls.status, STATUS_TIMEOUT_MS);
      if (st.ok && st.json) {
        state.shopStatus = st.json;
        state.lastStatusAt = Date.now();
        const pending = pendingFromStats(st.json);
        if (st.json.aktif === false || pending <= 0) {
          await stopBecauseEmpty(tenant, state, source);
          break;
        }
      }
    } catch (_) {}

    state.current = { startedAt: Date.now(), url: 'tick' };
    try {
      const { ok, status, json } = await fetchJson(urls.tick, TICK_TIMEOUT_MS);
      state.lastTickAt = Date.now();
      state.ticks += 1;
      state.current = null;

      if (status === 403) {
        state.errors += 1;
        state.lastError = '403 geçersiz cron key';
        state.lastMessage = state.lastError;
        pushEvent(source, 'err', `${tenant.slug}: ${state.lastError}`, null, tenant.id);
        await persistSummary(state);
        await sleep(60000, signal);
        continue;
      }
      if (!ok) {
        state.errors += 1;
        state.lastError = `tick HTTP ${status}`;
        state.lastMessage = state.lastError;
        pushEvent(source, 'err', `${tenant.slug}: ${state.lastError}`, json, tenant.id);
        backoff = Math.min(backoff * 2, 60000);
        await persistSummary(state);
        await sleep(backoff, signal);
        continue;
      }

      backoff = 5000;
      const processed = Number(json && json.processed) || 0;
      const busy = !!(json && json.busy);
      state.lastMessage = (json && json.message) || '';
      state.lastError = '';
      if (json && json.stats) {
        state.shopStatus = Object.assign({}, state.shopStatus || {}, {
          success: true,
          aktif: json.aktif,
          stats: json.stats,
        });
      }
      if (busy) {
        state.busy += 1;
        pushEvent(source, 'warn', `${tenant.slug}: ${state.lastMessage || 'kilit meşgul'}`, null, tenant.id);
        await persistSummary(state);
        await sleep(5000, signal);
        continue;
      }
      if (processed <= 0) {
        state.empty += 1;
        await stopBecauseEmpty(tenant, state, source);
        break;
      }
      state.processed += processed;
      for (const line of summarizeTick(json)) {
        pushEvent(source, 'ok', `${tenant.slug}: ${line}`, null, tenant.id);
      }
      await persistSummary(state);
    } catch (e) {
      if (e && e.name === 'AbortError') break;
      state.current = null;
      state.errors += 1;
      const aborted = e && (e.name === 'AbortError' || /aborted/i.test(String(e.message || '')));
      state.lastError = aborted ? 'tick timeout (120s)' : String(e.message || e);
      state.lastMessage = state.lastError;
      pushEvent(source, 'err', `${state.slug}: ${state.lastError}`, null, tenantId);
      backoff = Math.min(backoff * 2, 60000);
      await persistSummary(state);
      try { await sleep(backoff, signal); } catch (_) { break; }
    }
  }
  state.worker = 'stopped';
}

function startLoop(tenant) {
  const key = workerKey(tenant.id);
  if (loops.has(key)) return;
  const ac = new AbortController();
  const state = createWorkerState(tenant);
  const run = workerLoop(tenant.id, ac.signal, state)
    .catch((e) => {
      if (e && e.name !== 'AbortError') {
        pushEvent('r2', 'err', `${tenant.slug} loop: ${e.message || e}`, null, tenant.id);
      }
    })
    .finally(() => {
      const cur = loops.get(key);
      if (cur && cur.state === state) loops.delete(key);
    });
  loops.set(key, { stop: ac, state, run });
  pushEvent('r2', 'info', `${tenant.slug} r2 worker başladı → ${tenant.base_url}`, null, tenant.id);
}

function stopLoop(key) {
  const cur = loops.get(key);
  if (!cur) return;
  cur.stop.abort();
  loops.delete(key);
}

async function syncWorkers() {
  if (!db.getPool()) return;
  const tenants = await db.listTenants();
  const active = pickActiveTenant(tenants);
  const wanted = new Set();
  if (active) wanted.add(workerKey(active.id));
  for (const key of [...loops.keys()]) {
    if (!wanted.has(key)) stopLoop(key);
  }
  if (active) startLoop(active);
}

function sendJson(res, code, obj) {
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(obj));
}

async function readBody(req) {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const raw = Buffer.concat(chunks).toString('utf8');
  if (!raw) return {};
  return JSON.parse(raw);
}

function publicState() {
  const workers = [];
  for (const [key, loop] of loops) {
    workers.push(Object.assign({ key }, publicSlice(loop.state)));
  }
  return {
    db: db.getPool() ? 'postgres' : null,
    startedAt: Date.now(),
    workers,
  };
}

const publicDir = path.join(__dirname, 'public');
const indexHtml = fs.readFileSync(path.join(publicDir, 'index.html'), 'utf8');

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  const method = req.method || 'GET';

  const run = async () => {
    if (p === '/health') {
      sendJson(res, 200, {
        ok: true,
        db: db.getPool() ? 'postgres' : null,
        workers: [...loops.keys()],
      });
      return;
    }

    if (p === '/' || p === '/index.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(indexHtml);
      return;
    }

    if (p === '/api/state') {
      const tenants = db.getPool() ? (await db.listTenants()).map(db.publicTenant) : [];
      sendJson(res, 200, Object.assign(publicState(), { tenants }));
      return;
    }

    if (p === '/api/logs') {
      sendJson(res, 200, { items: ring.slice(-100) });
      return;
    }

    if (p === '/api/tenants' && method === 'GET') {
      const tenants = await db.listTenants();
      sendJson(res, 200, { items: tenants.map(db.publicTenant) });
      return;
    }

    if (p === '/api/tenants' && method === 'POST') {
      const body = await readBody(req);
      const t = await db.createTenant(body);
      await syncWorkers();
      pushEvent('sys', 'ok', `tenant eklendi: ${t.slug}`, null, t.id);
      sendJson(res, 201, db.publicTenant(t));
      return;
    }

    const m = p.match(/^\/api\/tenants\/(\d+)$/);
    if (m && method === 'PATCH') {
      const body = await readBody(req);
      const t = await db.updateTenant(parseInt(m[1], 10), body);
      await syncWorkers();
      pushEvent('sys', 'ok', `tenant güncellendi: ${t.slug}`, null, t.id);
      sendJson(res, 200, db.publicTenant(t));
      return;
    }
    if (m && method === 'DELETE') {
      const id = parseInt(m[1], 10);
      const ok = await db.deleteTenant(id);
      await syncWorkers();
      sendJson(res, ok ? 200 : 404, { success: ok });
      return;
    }

    if (p === '/events') {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });
      res.write(`data: ${JSON.stringify({ ts: nowIso(), source: 'sys', level: 'info', message: 'SSE bağlandı', extra: null })}\n\n`);
      for (const ev of ring.slice(-40)) {
        res.write(`data: ${JSON.stringify(ev)}\n\n`);
      }
      sseClients.add(res);
      req.on('close', () => sseClients.delete(res));
      return;
    }

    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
  };

  run().catch((e) => {
    if (!res.headersSent) {
      sendJson(res, 400, { success: false, error: e.message || String(e) });
    }
  });
});

async function main() {
  if (!db.getPool()) {
    pushEvent('sys', 'err', 'DATABASE_URL yok — Coolify Postgres bağlanmalı');
  } else {
    await db.migrate();
    await db.seedFromEnv();
    const events = await db.loadRecentEvents(80);
    for (const row of events) {
      ring.push({
        ts: row.ts ? new Date(row.ts).toISOString() : nowIso(),
        source: row.source,
        level: row.level,
        message: row.message,
        extra: row.extra || null,
        tenant_id: row.tenant_id,
      });
    }
    await syncWorkers();
  }

  server.listen({ port: PORT, host: '::', ipv6Only: false }, () => {
    pushEvent('sys', 'info', `R2 dashboard :${PORT} · Postgres multi-tenant`);
  });

  setInterval(() => {
    syncWorkers().catch((e) => console.error('syncWorkers', e.message || e));
  }, 10000);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
