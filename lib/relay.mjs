// MCF Bridge SSE relay — zero dependencies, Node >=18.
// Hardened per Leonardo's review (issue #606): scoped tokens (pilot = read+ack,
// no send), rate limit, queue cap, message expiry, acked rows deleted,
// recipient validated against the registry, ids scoped per sender,
// per-agent disable + global kill switch, /health exposes deploy commit.
// Store: Neon Postgres (production, shared across serverless instances),
// Upstash Redis REST, or in-memory (local/tests only). SSE handler polls the
// store (~400ms), so no shared process memory is required in production.
import crypto from 'node:crypto';

export const VERSION = '2.1.0';
const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
const now = () => Date.now();

export const LIMITS = {
  maxBodyBytes: 16384,      // message body cap
  maxQueuePerAgent: 100,    // pending (unacked) messages per recipient
  msgTtlMs: 7 * 24 * 3600e3,// unacked messages expire after 7 days
  ratePerMinute: 60,        // /send per agent
};
const ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const AGENT_RE = /^[a-z][a-z0-9-]{0,31}$/;
const TYPES = new Set(['message', 'notice', 'ping']);

export class MemoryStore {
  constructor(){ this.queues=new Map(); this.seen=new Map(); this.pres=new Map(); this.sentLog=new Map(); }
  async enqueue(msg){
    const key = `${msg.from}:${msg.id}`;
    if (this.seen.has(key)) return false;
    this.seen.set(key, msg.ts);
    const q = this.queues.get(msg.to) || []; q.push(msg); this.queues.set(msg.to, q);
    const log = this.sentLog.get(msg.from) || []; log.push(msg.ts); this.sentLog.set(msg.from, log);
    return true;
  }
  async pending(agent){
    const cutoff = now() - LIMITS.msgTtlMs;
    const q = (this.queues.get(agent) || []).filter(m => m.ts >= cutoff);
    this.queues.set(agent, q);
    return [...q];
  }
  async queueSize(agent){ return (await this.pending(agent)).length; }
  async ack(agent, id, from){ // ack deletes: confirmed messages are not retained
    const q = this.queues.get(agent) || [];
    this.queues.set(agent, q.filter(m => !(m.id === id && (!from || m.from === from))));
  }
  async countRecent(agent, sinceMs){
    return (this.sentLog.get(agent) || []).filter(t => t >= sinceMs).length;
  }
  async purgeExpired(){
    const cutoff = now() - LIMITS.msgTtlMs;
    for (const [a, q] of this.queues) this.queues.set(a, q.filter(m => m.ts >= cutoff));
    for (const [k, t] of this.seen) if (t < cutoff) this.seen.delete(k);
  }
  async setPresence(agent){ this.pres.set(agent, now()); }
  async presence(){ const o={}; for (const [a,t] of this.pres) o[a] = now()-t < 45000 ? 'online' : 'offline'; return o; }
}

export class UpstashStore {
  constructor(url, token){ this.url = url.replace(/\/$/,''); this.token = token; }
  async cmd(...args){
    const r = await fetch(this.url, {method:'POST',
      headers:{Authorization:`Bearer ${this.token}`,'Content-Type':'application/json'},
      body: JSON.stringify(args)});
    if (!r.ok) throw new Error(`upstash ${r.status}`);
    return (await r.json()).result;
  }
  async enqueue(msg){
    const fresh = await this.cmd('SET', `mcf:seen:${msg.from}:${msg.id}`, '1', 'NX', 'EX', String(LIMITS.msgTtlMs/1000));
    if (!fresh) return false;
    await this.cmd('RPUSH', `mcf:q:${msg.to}`, JSON.stringify(msg));
    await this.cmd('ZADD', `mcf:rate:${msg.from}`, String(msg.ts), `${msg.ts}:${msg.id}`);
    return true;
  }
  async pending(agent){
    const rows = await this.cmd('LRANGE', `mcf:q:${agent}`, '0', '-1') || [];
    const cutoff = now() - LIMITS.msgTtlMs, out = [];
    for (const r of rows){
      let m; try { m = JSON.parse(r); } catch { await this.cmd('LREM', `mcf:q:${agent}`, '1', r); continue; }
      if (m.ts < cutoff) { await this.cmd('LREM', `mcf:q:${agent}`, '1', r); continue; }
      out.push(m);
    }
    return out;
  }
  async queueSize(agent){ return (await this.pending(agent)).length; }
  async ack(agent, id, from){
    const rows = await this.cmd('LRANGE', `mcf:q:${agent}`, '0', '-1') || [];
    for (const r of rows) { try { const m = JSON.parse(r); if (m.id === id && (!from || m.from === from)) await this.cmd('LREM', `mcf:q:${agent}`, '1', r); } catch { await this.cmd('LREM', `mcf:q:${agent}`, '1', r); } }
  }
  async countRecent(agent, sinceMs){
    await this.cmd('ZREMRANGEBYSCORE', `mcf:rate:${agent}`, '-inf', String(sinceMs - 1));
    return Number(await this.cmd('ZCARD', `mcf:rate:${agent}`)) || 0;
  }
  async purgeExpired(){ /* TTL on seen keys + pending() filter covers expiry */ }
  async setPresence(agent){ await this.cmd('SET', `mcf:pres:${agent}`, String(now()), 'EX', '45'); }
  async presence(){
    const keys = await this.cmd('KEYS', 'mcf:pres:*') || []; const o = {};
    for (const k of keys) o[k.slice(9)] = 'online';
    return o;
  }
}

// Neon Postgres via HTTP SQL endpoint (no driver dependency).
// Retention: acked messages are DELETED on ack; unacked expire after msgTtlMs
// (purged on enqueue/pending). Presence rows keep only the last-seen timestamp.
export class NeonStore {
  constructor(url, fetchFn = fetch){ this.conn = url; this.host = new URL(url).host; this.ready = null; this.fetch = fetchFn; }
  async sql(query, params = []){
    const r = await this.fetch(`https://${this.host}/sql`, {method:'POST',
      headers:{'Content-Type':'application/json','Neon-Connection-String':this.conn},
      body: JSON.stringify({query, params})});
    if (!r.ok) throw new Error(`neon ${r.status}`);
    return (await r.json()).rows || [];
  }
  init(){ this.ready ??= (async () => {
    await this.sql(`CREATE TABLE IF NOT EXISTS mcf_bridge_msgs(id TEXT PRIMARY KEY,to_agent TEXT NOT NULL,msg JSONB NOT NULL,acked BOOLEAN DEFAULT false,ts BIGINT NOT NULL)`);
    await this.sql(`ALTER TABLE mcf_bridge_msgs ADD COLUMN IF NOT EXISTS from_agent TEXT`);
    await this.sql(`ALTER TABLE mcf_bridge_msgs ADD COLUMN IF NOT EXISTS scoped_id TEXT`);
    await this.sql(`CREATE UNIQUE INDEX IF NOT EXISTS mcf_bridge_msgs_scoped ON mcf_bridge_msgs(scoped_id)`);
    await this.sql(`CREATE TABLE IF NOT EXISTS mcf_bridge_presence(agent TEXT PRIMARY KEY,ts BIGINT NOT NULL)`);
    await this.sql(`CREATE TABLE IF NOT EXISTS mcf_bridge_rate(agent TEXT NOT NULL,ts BIGINT NOT NULL)`);
  })(); return this.ready; }
  async purgeExpired(){
    await this.init();
    await this.sql(`DELETE FROM mcf_bridge_msgs WHERE acked OR ts < $1`, [now() - LIMITS.msgTtlMs]);
    await this.sql(`DELETE FROM mcf_bridge_rate WHERE ts < $1`, [now() - 3600e3]);
  }
  async enqueue(msg){ await this.init();
    await this.purgeExpired();
    const scoped = `${msg.from}:${msg.id}`;
    const rows = await this.sql(
      `INSERT INTO mcf_bridge_msgs(id,to_agent,from_agent,scoped_id,msg,ts) VALUES($1,$2,$3,$4,$5,$6)
       ON CONFLICT(scoped_id) DO NOTHING RETURNING id`,
      [scoped, msg.to, msg.from, scoped, JSON.stringify(msg), msg.ts]);
    if (rows.length) await this.sql(`INSERT INTO mcf_bridge_rate(agent,ts) VALUES($1,$2)`, [msg.from, msg.ts]);
    return rows.length > 0;
  }
  async pending(agent){ await this.init();
    const rows = await this.sql(
      `SELECT msg FROM mcf_bridge_msgs WHERE to_agent=$1 AND NOT acked AND ts >= $2 ORDER BY ts`,
      [agent, now() - LIMITS.msgTtlMs]);
    const out = [];
    for (const r of rows){
      const m = typeof r.msg === 'string' ? safeParse(r.msg) : r.msg;
      if (m && typeof m.id === 'string') out.push(m); // malformed rows never reach the listener
    }
    return out;
  }
  async queueSize(agent){ await this.init();
    const rows = await this.sql(
      `SELECT count(*)::int AS n FROM mcf_bridge_msgs WHERE to_agent=$1 AND NOT acked AND ts >= $2`,
      [agent, now() - LIMITS.msgTtlMs]);
    return Number(rows[0]?.n) || 0;
  }
  async ack(agent, id, from){ await this.init(); // delete on ack: no retention of confirmed messages
    if (from) await this.sql(`DELETE FROM mcf_bridge_msgs WHERE scoped_id=$1 AND to_agent=$2`, [`${from}:${id}`, agent]);
    else await this.sql(`DELETE FROM mcf_bridge_msgs WHERE to_agent=$1 AND (msg->>'id')=$2`, [agent, id]);
  }
  async countRecent(agent, sinceMs){ await this.init();
    const rows = await this.sql(`SELECT count(*)::int AS n FROM mcf_bridge_rate WHERE agent=$1 AND ts >= $2`, [agent, sinceMs]);
    return Number(rows[0]?.n) || 0;
  }
  async setPresence(agent){ await this.init();
    await this.sql(`INSERT INTO mcf_bridge_presence(agent,ts) VALUES($1,$2) ON CONFLICT(agent) DO UPDATE SET ts=$2`, [agent, now()]);
  }
  async presence(){ await this.init();
    const rows = await this.sql(`SELECT agent,ts FROM mcf_bridge_presence`); const o = {};
    for (const r of rows) o[r.agent] = now() - Number(r.ts) < 45000 ? 'online' : 'offline';
    return o;
  }
}
function safeParse(s){ try { return JSON.parse(s); } catch { return null; } }

export function makeStore(env = process.env){
  if (env.DATABASE_URL) return new NeonStore(env.DATABASE_URL);
  if (env.UPSTASH_REDIS_REST_URL && env.UPSTASH_REDIS_REST_TOKEN)
    return new UpstashStore(env.UPSTASH_REDIS_REST_URL, env.UPSTASH_REDIS_REST_TOKEN);
  return new MemoryStore();
}

// Registry: AGENT_TOKEN_HASHES_JSON maps agent -> "<sha256hex>" (full scopes,
// legacy) or {"hash":"<sha256hex>","scopes":["read","ack"],"disabled":false}.
// Pilot agents get scopes ["read","ack","presence"] — no "send".
// Revoke/rotate: replace or remove the hash (or set disabled:true) and redeploy;
// the old token stops working immediately after the deploy.
export function loadRegistry(env = process.env){
  let raw = {};
  try { raw = JSON.parse(env.AGENT_TOKEN_HASHES_JSON || '{}'); } catch { raw = {}; }
  const reg = {};
  for (const [agent, v] of Object.entries(raw)){
    if (!AGENT_RE.test(agent)) continue;
    if (typeof v === 'string') reg[agent] = {hash: v, scopes: ['read','ack','presence'], disabled: false}; // legacy string = least privilege, no send
    else if (v && typeof v.hash === 'string')
      reg[agent] = {hash: v.hash, scopes: Array.isArray(v.scopes) ? v.scopes : [],
                    disabled: v.disabled === true};
  }
  return reg;
}

export function createHandler({store, registry, tokenHashes, pollMs = 400, heartbeatMs = 15000,
                               limits = LIMITS, env = process.env} = {}){
  store = store || makeStore(env);
  registry = registry || (tokenHashes
    ? Object.fromEntries(Object.entries(tokenHashes).map(([a,h]) =>
        [a, typeof h === 'string' ? {hash:h, scopes:['read','ack','presence'], disabled:false} : h]))
    : loadRegistry(env));
  const commit = env.VERCEL_GIT_COMMIT_SHA || env.BRIDGE_COMMIT || 'dev';
  const killSwitch = env.BRIDGE_DISABLED === '1';

  const auth = req => {
    const m = /^Bearer (.+)$/.exec(req.headers.authorization || '');
    if (!m) return null;
    const h = Buffer.from(sha256(m[1]));
    for (const [agent, rec] of Object.entries(registry)){
      const expected = Buffer.from(rec.hash || '');
      if (expected.length === h.length && crypto.timingSafeEqual(h, expected))
        return rec.disabled ? {agent, scopes: [], disabled: true} : {agent, scopes: rec.scopes || []};
    }
    return null;
  };
  const json = (res, code, obj) => { res.writeHead(code, {'Content-Type':'application/json'}); res.end(JSON.stringify(obj)); };
  const body = req => new Promise((resolve, reject) => {
    let d = '', size = 0;
    req.on('data', c => { size += c.length; if (size > 65536) reject(new Error('too large')); else d += c; });
    req.on('end', () => { try { resolve(JSON.parse(d || '{}')); } catch { reject(new Error('bad json')); } });
    req.on('error', reject);
  });

  return async (req, res) => {
    const url = new URL(req.url, 'http://x');
    try {
      if (url.pathname === '/health')
        return json(res, 200, {ok: !killSwitch, store: store.constructor.name,
                               version: VERSION, commit, disabled: killSwitch,
                               agents: Object.fromEntries(Object.entries(registry).map(([a,r])=>[a,{scopes:r.scopes,disabled:!!r.disabled}]))});
      if (killSwitch) return json(res, 503, {error: 'bridge disabled (kill switch)'});
      const who = auth(req);
      if (!who) return json(res, 401, {error: 'unauthorized'});
      if (who.disabled) return json(res, 403, {error: 'agent disabled (revoked)'});
      const {agent, scopes} = who;
      const need = scope => scopes.includes(scope);

      if (req.method === 'POST' && url.pathname === '/send'){
        if (!need('send')) return json(res, 403, {error: 'scope send not granted (pilot is read+ack)'});
        const b = await body(req);
        if (typeof b.id !== 'string' || !ID_RE.test(b.id)) return json(res, 400, {error: 'id invalid'});
        if (typeof b.to !== 'string' || !registry[b.to] || registry[b.to].disabled)
          return json(res, 400, {error: 'recipient not registered'});
        if (b.to === agent) return json(res, 400, {error: 'cannot send to self'});
        const type = b.type || 'message';
        if (!TYPES.has(type)) return json(res, 400, {error: 'type invalid'});
        if (typeof b.body !== 'string' || !b.body) return json(res, 400, {error: 'body required'});
        if (Buffer.byteLength(b.body) > limits.maxBodyBytes) return json(res, 413, {error: 'body too large'});
        if (await store.countRecent(agent, now() - 60000) >= limits.ratePerMinute)
          return json(res, 429, {error: 'rate limit'});
        if (await store.queueSize(b.to) >= limits.maxQueuePerAgent)
          return json(res, 429, {error: 'recipient queue full'});
        const msg = {id: b.id, from: agent, to: b.to, type, body: b.body, ts: now()};
        const fresh = await store.enqueue(msg);
        return json(res, 200, {ok: true, duplicate: !fresh, id: msg.id});
      }
      if (req.method === 'POST' && url.pathname === '/ack'){
        if (!need('ack')) return json(res, 403, {error: 'scope ack not granted'});
        const b = await body(req);
        if (typeof b.id !== 'string' || !ID_RE.test(b.id)) return json(res, 400, {error: 'id invalid'});
        await store.ack(agent, b.id, typeof b.from === 'string' ? b.from : undefined); // own queue + sender scope
        return json(res, 200, {ok: true});
      }
      if (req.method === 'GET' && url.pathname === '/presence'){
        if (!need('presence') && !need('read')) return json(res, 403, {error: 'scope presence not granted'});
        const pres = await store.presence();
        for (const a of Object.keys(registry)) pres[a] ??= 'offline';
        return json(res, 200, {presence: pres});
      }
      if (req.method === 'GET' && url.pathname === '/events'){
        if (!need('read')) return json(res, 403, {error: 'scope read not granted'});
        if (url.searchParams.get('agent') !== agent) return json(res, 403, {error: 'agent mismatch'});
        res.writeHead(200, {'Content-Type':'text/event-stream','Cache-Control':'no-cache',
                            Connection:'keep-alive','X-Accel-Buffering':'no'});
        const sent = new Set();
        const push = async () => {
          await store.setPresence(agent);
          for (const msg of await store.pending(agent)){
            const key = `${msg.from}:${msg.id}`;
            if (sent.has(key)) continue;
            sent.add(key);
            res.write(`id: ${msg.from}:${msg.id}\nevent: message\ndata: ${JSON.stringify(msg)}\n\n`);
          }
        };
        res.write(`event: hello\ndata: ${JSON.stringify({agent, ts: now(), version: VERSION, commit})}\n\n`);
        await push();
        const poll = setInterval(() => push().catch(() => {}), pollMs);
        const hb = setInterval(() => res.write(`: heartbeat ${now()}\n\n`), heartbeatMs);
        req.on('close', () => { clearInterval(poll); clearInterval(hb); });
        return;
      }
      return json(res, 404, {error: 'not found'});
    } catch (e) {
      if (!res.headersSent) json(res, e.message === 'too large' ? 413 : e.message === 'bad json' ? 400 : 500,
                                  {error: String(e.message || e)});
      else res.end();
    }
  };
}
