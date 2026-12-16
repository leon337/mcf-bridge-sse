// Negative/hardening tests per Leonardo's review: scopes, rate limit, queue
// cap, expiry, malformed input, agent isolation, scoped ids, revocation,
// kill switch, Neon SQL behavior (fake fetch), listener core + real listener.
import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {spawn} from 'node:child_process';
import {createHandler, MemoryStore, NeonStore, LIMITS} from '../lib/relay.mjs';
import {validateBridgeUrl, validateMessage, makeWaker} from '../lib/listener-core.mjs';

const sha = s => crypto.createHash('sha256').update(s).digest('hex');
let pass = 0, fail = 0;
const check = (name, cond) => { cond ? pass++ : fail++; console.log(`${cond ? 'ok' : 'FAIL'} - ${name}`); };

const tokens = {atlas: 't-atlas-' + crypto.randomUUID(),
                leonardo: 't-leo-' + crypto.randomUUID(),
                carlos: 't-carlos-' + crypto.randomUUID()};
const registry = {
  atlas: {hash: sha(tokens.atlas), scopes: ['send','read','ack','presence']},
  leonardo: {hash: sha(tokens.leonardo), scopes: ['read','ack','presence']}, // pilot: no send
  carlos: {hash: sha(tokens.carlos), scopes: ['send','read','ack','presence']},
};
const store = new MemoryStore();
const srv = http.createServer(createHandler({store, registry, pollMs: 30, heartbeatMs: 1000,
  limits: {...LIMITS, ratePerMinute: 5, maxQueuePerAgent: 3},
  env: {BRIDGE_COMMIT: 'testcommit123'}}));
await new Promise(r => srv.listen(0, r));
const base = `http://127.0.0.1:${srv.address().port}`;
const H = a => ({Authorization: `Bearer ${tokens[a]}`, 'Content-Type': 'application/json'});
const post = async (a, p, body) => { const r = await fetch(base + p, {method:'POST', headers:H(a), body:JSON.stringify(body)}); return {status:r.status, json: await r.json().catch(()=>({}))}; };

// health exposes commit + store
const health = await (await fetch(base + '/health')).json();
check('health commit+store+version', health.commit === 'testcommit123' && health.store === 'MemoryStore' && !!health.version);
check('health exposes scopes, no send for pilot', JSON.stringify(health.agents.leonardo.scopes)===JSON.stringify(['read','ack','presence']));

// 1. pilot token cannot send, can read/ack
check('pilot send forbidden 403', (await post('leonardo','/send',{id:'x1',to:'atlas',body:'oi'})).status === 403);
check('atlas send ok', (await post('atlas','/send',{id:'m1',to:'leonardo',body:'ola'})).status === 200);

// recipient validation + self + type + body cap + malformed
check('unknown recipient 400', (await post('atlas','/send',{id:'x2',to:'ninguem',body:'oi'})).status === 400);
check('self send 400', (await post('atlas','/send',{id:'x3',to:'atlas',body:'oi'})).status === 400);
check('bad type 400', (await post('atlas','/send',{id:'x4',to:'leonardo',type:'exec',body:'oi'})).status === 400);
check('bad id 400', (await post('atlas','/send',{id:'../etc',to:'leonardo',body:'oi'})).status === 400);
check('oversize body 413', (await post('atlas','/send',{id:'x5',to:'leonardo',body:'a'.repeat(20000)})).status === 413);
const badJson = await fetch(base + '/send', {method:'POST', headers:H('atlas'), body:'{oops'});
check('malformed json 400', badJson.status === 400);

// scoped ids: same id from another sender is a different message
check('scoped id reuse by other sender', (await post('carlos','/send',{id:'m1',to:'leonardo',body:'outro'})).json.duplicate === false);
check('same sender duplicate', (await post('atlas','/send',{id:'m1',to:'leonardo',body:'ola'})).json.duplicate === true);

// queue cap (leonardo has m1 atlas + m1 carlos = 2; cap 3)
await post('atlas','/send',{id:'m2',to:'leonardo',body:'dois'});
check('queue full 429', (await post('atlas','/send',{id:'m3',to:'leonardo',body:'tres'})).status === 429);

// isolation: carlos acking leonardo's message does nothing; events mismatch 403
await post('carlos','/ack',{id:'m2'});
check('cannot ack others queue', (await store.pending('leonardo')).some(m => m.id === 'm2'));
const mismatch = await fetch(base + '/events?agent=leonardo', {headers: H('carlos')});
check('events agent mismatch 403', mismatch.status === 403);

// scoped-id collision at recipient: same id from two senders, ack one only
await post('leonardo','/ack',{id:'m1',from:'atlas'});
const remaining=(await store.pending('leonardo')).filter(m=>m.id==='m1');
check('ack scoped by sender (collision safe)', remaining.length===1 && remaining[0].from==='carlos');
await post('leonardo','/ack',{id:'m1',from:'carlos'});

// ack deletes (no retention)
await post('leonardo','/ack',{id:'m2'});
check('ack deletes message', !(await store.pending('leonardo')).some(m => m.id === 'm2'));

// rate limit: atlas already sent m1,m2 (+attempts counted only on enqueue: m1,m2 =2; cap 5)
for (let i = 0; i < 3; i++) await post('atlas','/send',{id:`r${i}`,to:'carlos',body:'r'});
check('rate limit 429', (await post('atlas','/send',{id:'r9',to:'carlos',body:'r'})).status === 429);

// expiry: old message purged from pending
store.queues.get('carlos').push({id:'old',from:'atlas',to:'carlos',type:'message',body:'velha',ts:Date.now()-LIMITS.msgTtlMs-1000});
check('expired not pending', !(await store.pending('carlos')).some(m => m.id === 'old'));
srv.close();

// revocation: disabled agent + rotated hash + kill switch
const srv2 = http.createServer(createHandler({store: new MemoryStore(),
  registry: {...registry, leonardo: {...registry.leonardo, disabled: true}}, env:{}}));
await new Promise(r => srv2.listen(0, r));
const b2 = `http://127.0.0.1:${srv2.address().port}`;
check('disabled agent 403', (await fetch(b2 + '/presence', {headers: H('leonardo')})).status === 403);
check('rotated/unknown token 401', (await fetch(b2 + '/presence', {headers:{Authorization:'Bearer revoked-old-token'}})).status === 401);
srv2.close();
const srv3 = http.createServer(createHandler({store: new MemoryStore(), registry, env:{BRIDGE_DISABLED:'1'}}));
await new Promise(r => srv3.listen(0, r));
const b3 = `http://127.0.0.1:${srv3.address().port}`;
check('kill switch 503', (await fetch(b3 + '/presence', {headers: H('atlas')})).status === 503);
check('kill switch health reports disabled', (await (await fetch(b3 + '/health')).json()).disabled === true);
srv3.close();

// Neon SQL behavior with fake fetch: ack deletes, expiry purge, scoped conflict
const sqls = [];
const fakeFetch = async (url, opts) => {
  const {query} = JSON.parse(opts.body); sqls.push(query);
  const rows = query.includes('INSERT INTO mcf_bridge_msgs') ? [{id:'x'}]
             : query.includes('count(*)') ? [{n:0}] : [];
  return {ok: true, json: async () => ({rows})};
};
const neon = new NeonStore('postgres://u:p@host.example/db', fakeFetch);
await neon.enqueue({id:'n1',from:'atlas',to:'leonardo',type:'message',body:'oi',ts:Date.now()});
await neon.ack('leonardo','n1');
check('neon ack DELETEs', sqls.some(q => q.startsWith('DELETE FROM mcf_bridge_msgs WHERE to_agent')));
check('neon purge expired+acked', sqls.some(q => q.includes('WHERE acked OR ts <')));
check('neon scoped_id conflict', sqls.some(q => q.includes('ON CONFLICT(scoped_id)')));

// listener core: URL + message validation
check('url https ok', validateBridgeUrl('https://mcf-bridge-sse-predix-ai-br.vercel.app') .startsWith('https://'));
for (const [name, url, opts] of [
  ['url http rejected', 'http://mcf-bridge-sse-predix-ai-br.vercel.app', {}],
  ['url foreign host rejected', 'https://evil.example.com', {}],
  ['url credentials rejected', 'https://u:p@mcf-bridge-sse-predix-ai-br.vercel.app', {}],
]) { let threw = false; try { validateBridgeUrl(url, opts); } catch { threw = true; } check(name, threw); }
const good = {id:'a1',from:'atlas',to:'leonardo',type:'message',body:'oi',ts:Date.now()};
check('msg valid', validateMessage(good, {agentName:'leonardo'}) === null);
check('msg to mismatch', !!validateMessage({...good,to:'carlos'}, {agentName:'leonardo'}));
check('msg bad from', !!validateMessage({...good,from:'../x'}, {agentName:'leonardo'}));
check('msg oversize', !!validateMessage({...good,body:'a'.repeat(20000)}, {agentName:'leonardo'}));

// wake: no shell, no token in env, cooldown coalesces
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mcf-bridge-'));
const wakeLog = path.join(tmp, 'wake.log');
const wakeScript = path.join(tmp, 'wake.mjs');
fs.writeFileSync(wakeScript, `import fs from 'node:fs';fs.appendFileSync(${JSON.stringify(wakeLog)}, JSON.stringify({id:process.env.MSG_ID,hasToken:'AGENT_TOKEN' in process.env,keys:Object.keys(process.env).sort()})+'\\n');`);
process.env.AGENT_TOKEN = 'should-not-leak';
const wake = makeWaker({cmd: process.execPath, args: [wakeScript], cooldownMs: 300, timeoutMs: 5000});
wake({id:'w1',from:'atlas'}); wake({id:'w2',from:'atlas'}); wake({id:'w3',from:'atlas'});
await new Promise(r => setTimeout(r, 1200));
const wakeLines = fs.existsSync(wakeLog) ? fs.readFileSync(wakeLog,'utf8').trim().split('\n').map(l=>JSON.parse(l)) : [];
check('wake ran, token not in env', wakeLines.length >= 1 && wakeLines.every(l => !l.hasToken));
check('wake coalesced burst', wakeLines.length <= 2);

// real listener process against local relay: inbox 600, no content in log, ack
const store4 = new MemoryStore();
const srv4 = http.createServer(createHandler({store: store4, registry, pollMs: 30, heartbeatMs: 1000, env:{}}));
await new Promise(r => srv4.listen(0, r));
const b4 = `http://127.0.0.1:${srv4.address().port}`;
const inbox = path.join(tmp, 'inbox.jsonl');
const child = spawn(process.execPath, ['listener.mjs'], {cwd: new URL('..', import.meta.url).pathname,
  env: {PATH: process.env.PATH, BRIDGE_URL: b4, AGENT_NAME: 'leonardo', AGENT_TOKEN: tokens.leonardo,
        INBOX_PATH: inbox, ALLOW_INSECURE_LOCAL: '1'}, stdio: ['ignore','pipe','pipe']});
let childLog = ''; child.stdout.on('data', d => childLog += d); child.stderr.on('data', d => childLog += d);
await new Promise(r => setTimeout(r, 600));
await fetch(b4 + '/send', {method:'POST', headers:H('atlas'),
  body: JSON.stringify({id:'live-1',to:'leonardo',body:'SEGREDO-DO-CORPO'})});
await new Promise(r => setTimeout(r, 900));
child.kill();
const inboxMode = fs.existsSync(inbox) ? (fs.statSync(inbox).mode & 0o777) : 0;
check('listener inbox written mode 600', inboxMode === 0o600 && fs.readFileSync(inbox,'utf8').includes('live-1'));
check('listener log has no body content', !childLog.includes('SEGREDO-DO-CORPO'));
check('listener acked (queue empty)', (await store4.pending('leonardo')).length === 0);
srv4.close();

console.log(`HARDENING: ${pass} pass, ${fail} fail`);
process.exit(fail ? 1 : 0);
