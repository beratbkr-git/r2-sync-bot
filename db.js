'use strict';

const { Pool } = require('pg');

function unwrapEnv(value) {
  let v = String(value || '').trim();
  if ((v.startsWith("'") && v.endsWith("'") && v.length >= 2)
    || (v.startsWith('"') && v.endsWith('"') && v.length >= 2)) {
    v = v.slice(1, -1).trim();
  }
  return v;
}

const DATABASE_URL = unwrapEnv(process.env.DATABASE_URL);

let pool = null;

function getPool() {
  if (!DATABASE_URL) return null;
  if (!pool) {
    pool = new Pool({
      connectionString: DATABASE_URL,
      max: 8,
      ssl: /sslmode=require/i.test(DATABASE_URL)
        ? { rejectUnauthorized: false }
        : false,
    });
  }
  return pool;
}

async function query(sql, params = []) {
  const p = getPool();
  if (!p) throw new Error('DATABASE_URL yok');
  return p.query(sql, params);
}

async function migrate() {
  await query(`
    CREATE TABLE IF NOT EXISTS tenants (
      id SERIAL PRIMARY KEY,
      slug TEXT UNIQUE NOT NULL,
      name TEXT NOT NULL,
      base_url TEXT NOT NULL DEFAULT '',
      cron_key TEXT NOT NULL DEFAULT '',
      r2_enabled BOOLEAN NOT NULL DEFAULT FALSE,
      enabled BOOLEAN NOT NULL DEFAULT TRUE,
      idle_ms INTEGER NOT NULL DEFAULT 1500,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS events (
      id BIGSERIAL PRIMARY KEY,
      tenant_id INTEGER REFERENCES tenants(id) ON DELETE SET NULL,
      ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      source TEXT NOT NULL,
      level TEXT NOT NULL,
      message TEXT NOT NULL,
      extra JSONB
    );
    CREATE INDEX IF NOT EXISTS idx_events_id_desc ON events (id DESC);
    CREATE TABLE IF NOT EXISTS run_summary (
      tenant_id INTEGER NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
      kind TEXT NOT NULL,
      json JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      PRIMARY KEY (tenant_id, kind)
    );
  `);
}

function normalizeUrl(url) {
  return String(url || '').trim().replace(/\/+$/, '');
}

function slugify(s) {
  return String(s || '')
    .trim()
    .toLowerCase()
    .replace(/^https?:\/\//, '')
    .replace(/[^a-z0-9_-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 60);
}

async function upsertTenant(item) {
  const url = normalizeUrl(item.base_url || item.url);
  if (!url) return null;
  const slug = slugify(item.slug || url);
  if (!slug) return null;
  const idle = Math.max(800, parseInt(item.idle_ms, 10) || 1500);
  const r2Enabled = item.r2_enabled !== false;
  const enabled = item.enabled !== false;
  const { rows } = await query(
    `INSERT INTO tenants (slug, name, base_url, cron_key, r2_enabled, enabled, idle_ms)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (slug) DO UPDATE SET
       name=EXCLUDED.name,
       base_url=EXCLUDED.base_url,
       cron_key=CASE WHEN EXCLUDED.cron_key <> '' THEN EXCLUDED.cron_key ELSE tenants.cron_key END,
       r2_enabled=EXCLUDED.r2_enabled,
       enabled=EXCLUDED.enabled,
       idle_ms=EXCLUDED.idle_ms,
       updated_at=NOW()
     RETURNING *`,
    [
      slug,
      String(item.name || item.slug || slug),
      url,
      String(item.cron_key || item.key || ''),
      r2Enabled,
      enabled,
      idle,
    ]
  );
  return rowToTenant(rows[0]);
}

async function seedFromEnv() {
  const jsonRaw = unwrapEnv(process.env.R2_TENANTS_JSON);
  if (jsonRaw) {
    let list = [];
    try { list = JSON.parse(jsonRaw); } catch (_) { list = []; }
    if (Array.isArray(list)) {
      for (const item of list) {
        await upsertTenant(item);
      }
    }
  }

  const shopUrl = normalizeUrl(unwrapEnv(process.env.R2_SHOP_BASE_URL));
  const shopKey = unwrapEnv(process.env.R2_CRON_KEY);
  const shopSlug = slugify(unwrapEnv(process.env.R2_SHOP_SLUG) || shopUrl);
  const shopName = unwrapEnv(process.env.R2_SHOP_NAME) || shopSlug;
  if (shopUrl) {
    await upsertTenant({
      slug: shopSlug || 'shop',
      name: shopName || shopSlug,
      base_url: shopUrl,
      cron_key: shopKey,
      r2_enabled: true,
      enabled: true,
    });
  }
}

function rowToTenant(r) {
  if (!r) return null;
  return {
    id: r.id,
    slug: r.slug,
    name: r.name,
    base_url: r.base_url,
    cron_key: r.cron_key,
    r2_enabled: !!r.r2_enabled,
    enabled: !!r.enabled,
    idle_ms: Number(r.idle_ms) || 1500,
    created_at: r.created_at,
    updated_at: r.updated_at,
  };
}

function publicTenant(t) {
  if (!t) return null;
  return {
    id: t.id,
    slug: t.slug,
    name: t.name,
    base_url: t.base_url,
    has_key: !!(t.cron_key && String(t.cron_key).trim()),
    r2_enabled: t.r2_enabled,
    enabled: t.enabled,
    idle_ms: t.idle_ms,
    updated_at: t.updated_at,
  };
}

async function listTenants() {
  const { rows } = await query('SELECT * FROM tenants ORDER BY id ASC');
  return rows.map(rowToTenant);
}

async function getTenant(id) {
  const { rows } = await query('SELECT * FROM tenants WHERE id=$1', [id]);
  return rowToTenant(rows[0]);
}

async function createTenant(data) {
  const slug = slugify(data.slug || data.name || data.base_url);
  const name = String(data.name || slug || '').trim();
  const baseUrl = normalizeUrl(data.base_url);
  if (!slug) throw new Error('slug gerekli');
  if (!baseUrl) throw new Error('base_url gerekli');
  const idle = Math.max(800, parseInt(data.idle_ms, 10) || 1500);
  const { rows } = await query(
    `INSERT INTO tenants (slug, name, base_url, cron_key, r2_enabled, enabled, idle_ms)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     RETURNING *`,
    [
      slug,
      name || slug,
      baseUrl,
      String(data.cron_key || ''),
      data.r2_enabled !== false,
      data.enabled !== false,
      idle,
    ]
  );
  return rowToTenant(rows[0]);
}

async function updateTenant(id, data) {
  const cur = await getTenant(id);
  if (!cur) throw new Error('tenant yok');
  const next = {
    slug: data.slug != null ? slugify(data.slug) : cur.slug,
    name: data.name != null ? String(data.name).trim() : cur.name,
    base_url: data.base_url != null ? normalizeUrl(data.base_url) : cur.base_url,
    cron_key: data.cron_key != null && String(data.cron_key).trim() !== ''
      ? String(data.cron_key).trim()
      : cur.cron_key,
    r2_enabled: data.r2_enabled != null ? !!data.r2_enabled : cur.r2_enabled,
    enabled: data.enabled != null ? !!data.enabled : cur.enabled,
    idle_ms: data.idle_ms != null ? Math.max(800, parseInt(data.idle_ms, 10) || 1500) : cur.idle_ms,
  };
  const { rows } = await query(
    `UPDATE tenants SET
      slug=$2, name=$3, base_url=$4, cron_key=$5,
      r2_enabled=$6, enabled=$7, idle_ms=$8, updated_at=NOW()
     WHERE id=$1 RETURNING *`,
    [id, next.slug, next.name, next.base_url, next.cron_key, next.r2_enabled, next.enabled, next.idle_ms]
  );
  return rowToTenant(rows[0]);
}

async function deleteTenant(id) {
  const { rowCount } = await query('DELETE FROM tenants WHERE id=$1', [id]);
  return rowCount > 0;
}

async function insertEvent(ev) {
  await query(
    `INSERT INTO events (tenant_id, ts, source, level, message, extra)
     VALUES ($1, $2::timestamptz, $3, $4, $5, $6::jsonb)`,
    [
      ev.tenant_id || null,
      ev.ts,
      ev.source || 'sys',
      ev.level || 'info',
      ev.message || '',
      ev.extra ? JSON.stringify(ev.extra) : null,
    ]
  );
  await query(
    `DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT 800)`
  );
}

async function loadRecentEvents(limit = 80) {
  const { rows } = await query(
    `SELECT id, tenant_id, ts, source, level, message, extra
     FROM events ORDER BY id DESC LIMIT $1`,
    [limit]
  );
  return rows.reverse();
}

async function upsertSummary(tenantId, kind, obj) {
  await query(
    `INSERT INTO run_summary (tenant_id, kind, json, updated_at)
     VALUES ($1,$2,$3::jsonb,NOW())
     ON CONFLICT (tenant_id, kind) DO UPDATE SET json=EXCLUDED.json, updated_at=NOW()`,
    [tenantId, kind, JSON.stringify(obj)]
  );
}

module.exports = {
  DATABASE_URL,
  getPool,
  migrate,
  seedFromEnv,
  listTenants,
  getTenant,
  createTenant,
  updateTenant,
  deleteTenant,
  publicTenant,
  insertEvent,
  loadRecentEvents,
  upsertSummary,
  upsertTenant,
  unwrapEnv,
};
