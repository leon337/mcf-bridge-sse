// Listener core (testable): URL/host validation, message validation,
// 600-permission inbox/dead-letter, shell-free wake with minimal env.
import fs from 'node:fs';
import path from 'node:path';
import {execFile} from 'node:child_process';

export const DEFAULT_ALLOWED_HOSTS = ['mcf-bridge-sse-predix-ai-br.vercel.app'];
const ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const AGENT_RE = /^[a-z][a-z0-9-]{0,31}$/;
const TYPES = new Set(['message', 'notice', 'ping']);

export function validateBridgeUrl(raw, {allowedHosts, allowInsecureLocal = false} = {}){
  let u;
  try { u = new URL(raw); } catch { throw new Error('BRIDGE_URL invalid'); }
  const local = ['127.0.0.1', 'localhost', '::1'].includes(u.hostname);
  if (u.protocol !== 'https:' && !(allowInsecureLocal && local && u.protocol === 'http:'))
    throw new Error('BRIDGE_URL must be HTTPS');
  const hosts = allowedHosts?.length ? allowedHosts : DEFAULT_ALLOWED_HOSTS;
  if (!local && !hosts.includes(u.hostname))
    throw new Error(`BRIDGE_URL host not allowed: ${u.hostname}`);
  if (u.username || u.password) throw new Error('BRIDGE_URL must not embed credentials');
  return u.origin;
}

export function validateMessage(msg, {agentName, maxBodyBytes = 16384} = {}){
  if (!msg || typeof msg !== 'object') return 'not an object';
  if (typeof msg.id !== 'string' || !ID_RE.test(msg.id)) return 'id invalid';
  if (typeof msg.from !== 'string' || !AGENT_RE.test(msg.from)) return 'from invalid';
  if (msg.to !== agentName) return 'to mismatch';
  if (!TYPES.has(msg.type || 'message')) return 'type invalid';
  if (typeof msg.body !== 'string' || !msg.body) return 'body invalid';
  if (Buffer.byteLength(msg.body) > maxBodyBytes) return 'body too large';
  if (typeof msg.ts !== 'number' || !Number.isFinite(msg.ts)) return 'ts invalid';
  return null;
}

export function openAppend600(file){
  fs.mkdirSync(path.dirname(path.resolve(file)), {recursive: true});
  const fd = fs.openSync(file, 'a', 0o600);
  try { fs.fchmodSync(fd, 0o600); } catch {}
  return fd;
}
export function appendLine600(file, line){
  const fd = openAppend600(file);
  try { fs.writeSync(fd, line + '\n'); } finally { fs.closeSync(fd); }
}
export function fileSize(file){ try { return fs.statSync(file).size; } catch { return 0; } }

// Wake the agent WITHOUT a shell and WITHOUT leaking the token:
// fixed executable + fixed args (WAKE_ARGS_JSON), minimal env, timeout,
// cooldown coalescing (at most one wake per cooldownMs, one at a time).
export function makeWaker({cmd, args = [], cooldownMs = 5000, timeoutMs = 10000, log = console.log} = {}){
  if (!cmd) return () => {};
  if (!path.isAbsolute(cmd)) throw new Error('WAKE_CMD must be an absolute path');
  let last = 0, running = false, pendingMsg = null, timer = null;
  const run = msg => {
    running = true; last = Date.now();
    const env = {PATH: process.env.PATH || '/usr/bin:/bin',
                 MSG_ID: msg.id, MSG_FROM: msg.from}; // no AGENT_TOKEN, no inherited env
    execFile(cmd, args, {env, timeout: timeoutMs, shell: false}, err => {
      running = false;
      if (err) log(`wake failed (${err.code || err.message})`);
      if (pendingMsg){ const m = pendingMsg; pendingMsg = null; schedule(m); }
    });
  };
  const schedule = msg => {
    const wait = Math.max(0, cooldownMs - (Date.now() - last));
    if (running || wait > 0){
      pendingMsg = msg; // coalesce bursts into one wake
      if (!timer) timer = setTimeout(() => { timer = null;
        if (!running && pendingMsg){ const m = pendingMsg; pendingMsg = null; run(m); } }, wait || cooldownMs);
      return;
    }
    run(msg);
  };
  return schedule;
}
