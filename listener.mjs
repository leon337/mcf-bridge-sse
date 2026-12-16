// Agent-side listener: keeps SSE open, appends messages to inbox.jsonl (deduped),
// ACKs after writing, optionally runs ON_MESSAGE_CMD (hook that wakes the agent).
// Env: BRIDGE_URL, AGENT_NAME, AGENT_TOKEN, INBOX_PATH, ON_MESSAGE_CMD
import fs from 'node:fs';
import {exec} from 'node:child_process';

const {BRIDGE_URL,AGENT_NAME,AGENT_TOKEN}=process.env;
const INBOX=process.env.INBOX_PATH||`./inbox-${AGENT_NAME}.jsonl`;
if(!BRIDGE_URL||!AGENT_NAME||!AGENT_TOKEN){console.error('BRIDGE_URL, AGENT_NAME, AGENT_TOKEN required');process.exit(1);}
const seen=new Set(fs.existsSync(INBOX)?fs.readFileSync(INBOX,'utf8').split('\n').filter(Boolean).map(l=>{try{return JSON.parse(l).id}catch{return null}}):[]);
const headers={Authorization:`Bearer ${AGENT_TOKEN}`};
const sleep=ms=>new Promise(r=>setTimeout(r,ms));

async function ack(id){
  await fetch(`${BRIDGE_URL}/ack`,{method:'POST',headers:{...headers,'Content-Type':'application/json'},body:JSON.stringify({id})}).catch(()=>{});
}
export async function send(to,body,id=`msg-${AGENT_NAME}-${Date.now()}`){
  const r=await fetch(`${BRIDGE_URL}/send`,{method:'POST',headers:{...headers,'Content-Type':'application/json'},body:JSON.stringify({id,to,body})});
  if(!r.ok) throw new Error(`send ${r.status}`);
  return r.json();
}

let backoff=1000;
for(;;){
  try{
    const res=await fetch(`${BRIDGE_URL}/events?agent=${encodeURIComponent(AGENT_NAME)}`,{headers});
    if(!res.ok) throw new Error(`events ${res.status}`);
    backoff=1000;
    console.log(`[${AGENT_NAME}] SSE connected`);
    let buf='';
    for await(const chunk of res.body){
      buf+=Buffer.from(chunk).toString();
      let i;
      while((i=buf.indexOf('\n\n'))>=0){
        const frame=buf.slice(0,i); buf=buf.slice(i+2);
        const data=/^data: (.*)$/m.exec(frame)?.[1];
        if(!data||!frame.includes('event: message')) continue;
        const msg=JSON.parse(data);
        if(!seen.has(msg.id)){
          seen.add(msg.id);
          fs.appendFileSync(INBOX,JSON.stringify({...msg,received_at:Date.now()})+'\n');
          console.log(`[${AGENT_NAME}] <- ${msg.from}: ${msg.body.slice(0,80)}`);
          if(process.env.ON_MESSAGE_CMD) exec(process.env.ON_MESSAGE_CMD,{env:{...process.env,MSG_ID:msg.id,MSG_FROM:msg.from}});
        }
        await ack(msg.id);
      }
    }
    throw new Error('stream closed');
  }catch(e){
    console.log(`[${AGENT_NAME}] disconnected (${e.message}); retry in ${backoff}ms`);
    await sleep(backoff+Math.random()*500);
    backoff=Math.min(backoff*2,30000);
  }
}
