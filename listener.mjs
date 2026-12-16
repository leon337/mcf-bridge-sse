// Agent-side listener (hardened): keeps SSE open, validates every message,
// appends to inbox (mode 600, deduped), ACKs after writing, quarantines
// invalid/overflow messages to dead-letter (mode 600) with discard-ACK so a
// bad message can never jam the queue. Logs never include message content.
// Wake: WAKE_CMD (absolute path) + WAKE_ARGS_JSON (fixed args), execFile
// without shell, minimal env WITHOUT the token, timeout + cooldown.
// ON_MESSAGE_CMD (shell) is no longer supported.
// Env: BRIDGE_URL, AGENT_NAME, AGENT_TOKEN, INBOX_PATH, DEADLETTER_PATH,
//      BRIDGE_ALLOWED_HOSTS (comma list), WAKE_CMD, WAKE_ARGS_JSON,
//      WAKE_COOLDOWN_MS, MAX_INBOX_BYTES, ALLOW_INSECURE_LOCAL=1 (tests only)
import fs from 'node:fs';
import {validateBridgeUrl, validateMessage, appendLine600, fileSize, makeWaker}
  from './lib/listener-core.mjs';

const {AGENT_NAME, AGENT_TOKEN} = process.env;
if (!process.env.BRIDGE_URL || !AGENT_NAME || !AGENT_TOKEN){
  console.error('BRIDGE_URL, AGENT_NAME, AGENT_TOKEN required'); process.exit(1);
}
if (process.env.ON_MESSAGE_CMD){
  console.error('ON_MESSAGE_CMD (shell) unsupported; use WAKE_CMD + WAKE_ARGS_JSON'); process.exit(1);
}
const BRIDGE_URL = validateBridgeUrl(process.env.BRIDGE_URL, {
  allowedHosts: (process.env.BRIDGE_ALLOWED_HOSTS || '').split(',').map(s => s.trim()).filter(Boolean),
  allowInsecureLocal: process.env.ALLOW_INSECURE_LOCAL === '1',
});
const INBOX = process.env.INBOX_PATH || `./inbox-${AGENT_NAME}.jsonl`;
const DEAD = process.env.DEADLETTER_PATH || `./deadletter-${AGENT_NAME}.jsonl`;
const MAX_INBOX = Number(process.env.MAX_INBOX_BYTES || 5 * 1024 * 1024);
const seen = new Set(fs.existsSync(INBOX)
  ? fs.readFileSync(INBOX, 'utf8').split('\n').filter(Boolean)
      .map(l => { try { const m = JSON.parse(l); return `${m.from}:${m.id}`; } catch { return null; } })
  : []);
const headers = {Authorization: `Bearer ${AGENT_TOKEN}`};
const sleep = ms => new Promise(r => setTimeout(r, ms));
const wake = makeWaker({
  cmd: process.env.WAKE_CMD,
  args: JSON.parse(process.env.WAKE_ARGS_JSON || '[]'),
  cooldownMs: Number(process.env.WAKE_COOLDOWN_MS || 5000),
});

async function ack(id, from){
  await fetch(`${BRIDGE_URL}/ack`, {method: 'POST',
    headers: {...headers, 'Content-Type': 'application/json'},
    body: JSON.stringify({id, from})}).catch(() => {});
}
function quarantine(raw, reason){
  appendLine600(DEAD, JSON.stringify({reason, at: Date.now(), raw: String(raw).slice(0, 2048)}));
  console.log(`[${AGENT_NAME}] quarantined message (${reason})`);
}

let backoff = 1000;
for (;;){
  try {
    const res = await fetch(`${BRIDGE_URL}/events?agent=${encodeURIComponent(AGENT_NAME)}`, {headers});
    if (!res.ok) throw new Error(`events ${res.status}`);
    backoff = 1000;
    console.log(`[${AGENT_NAME}] SSE connected`);
    let buf = '';
    for await (const chunk of res.body){
      buf += Buffer.from(chunk).toString();
      if (buf.length > 262144){ quarantine(buf.slice(0, 2048), 'frame too large'); buf = ''; }
      let i;
      while ((i = buf.indexOf('\n\n')) >= 0){
        const frame = buf.slice(0, i); buf = buf.slice(i + 2);
        const data = /^data: (.*)$/m.exec(frame)?.[1];
        if (!data || !frame.includes('event: message')) continue;
        let msg;
        try { msg = JSON.parse(data); }
        catch { quarantine(data, 'invalid json'); continue; }
        const problem = validateMessage(msg, {agentName: AGENT_NAME});
        if (problem){
          quarantine(data, problem);
          if (typeof msg?.id === 'string') await ack(msg.id, msg.from); // discard-ACK: never re-delivered
          continue;
        }
        const key = `${msg.from}:${msg.id}`;
        if (!seen.has(key)){
          if (fileSize(INBOX) > MAX_INBOX){
            quarantine(data, 'inbox full');
            await ack(msg.id, msg.from);
            continue;
          }
          seen.add(key);
          appendLine600(INBOX, JSON.stringify({...msg, received_at: Date.now()}));
          console.log(`[${AGENT_NAME}] <- ${msg.from} id=${msg.id} type=${msg.type || 'message'}`);
          wake(msg);
        }
        await ack(msg.id, msg.from);
      }
    }
    throw new Error('stream closed');
  } catch (e){
    console.log(`[${AGENT_NAME}] disconnected (${e.message}); retry in ${backoff}ms`);
    await sleep(backoff + Math.random() * 500);
    backoff = Math.min(backoff * 2, 30000);
  }
}
