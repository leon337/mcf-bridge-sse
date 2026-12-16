// MCF Bridge SSE relay — zero dependencies, Node >=18.
// Store: in-memory (local/single instance) or Upstash Redis REST (Vercel serverless,
// shared across instances). SSE handler polls the store, so no shared process memory
// is required in production; poll interval bounds added latency (~400ms default).
import crypto from 'node:crypto';

const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
const now = () => Date.now();

export class MemoryStore {
  constructor(){ this.queues=new Map(); this.seen=new Set(); this.pres=new Map(); }
  async enqueue(msg){
    if(this.seen.has(msg.id)) return false;
    this.seen.add(msg.id);
    const q=this.queues.get(msg.to)||[]; q.push(msg); this.queues.set(msg.to,q);
    return true;
  }
  async pending(agent){ return [...(this.queues.get(agent)||[])]; }
  async ack(agent,id){
    const q=this.queues.get(agent)||[];
    this.queues.set(agent,q.filter(m=>m.id!==id));
  }
  async setPresence(agent){ this.pres.set(agent,now()); }
  async presence(){ const o={}; for(const [a,t] of this.pres) o[a]=now()-t<45000?'online':'offline'; return o; }
}

export class UpstashStore {
  constructor(url,token){ this.url=url.replace(/\/$/,''); this.token=token; }
  async cmd(...args){
    const r=await fetch(this.url,{method:'POST',headers:{Authorization:`Bearer ${this.token}`,'Content-Type':'application/json'},body:JSON.stringify(args)});
    if(!r.ok) throw new Error(`upstash ${r.status}`);
    return (await r.json()).result;
  }
  async enqueue(msg){
    const fresh=await this.cmd('SET',`mcf:seen:${msg.id}`,'1','NX','EX','604800');
    if(!fresh) return false;
    await this.cmd('RPUSH',`mcf:q:${msg.to}`,JSON.stringify(msg));
    return true;
  }
  async pending(agent){
    const rows=await this.cmd('LRANGE',`mcf:q:${agent}`,'0','-1')||[];
    return rows.map(r=>JSON.parse(r));
  }
  async ack(agent,id){
    const rows=await this.cmd('LRANGE',`mcf:q:${agent}`,'0','-1')||[];
    for(const r of rows) if(JSON.parse(r).id===id) await this.cmd('LREM',`mcf:q:${agent}`,'1',r);
  }
  async setPresence(agent){ await this.cmd('SET',`mcf:pres:${agent}`,String(now()),'EX','45'); }
  async presence(){
    const keys=await this.cmd('KEYS','mcf:pres:*')||[]; const o={};
    for(const k of keys) o[k.slice(9)]='online';
    return o;
  }
}

// Neon Postgres via HTTP SQL endpoint (no driver dependency). Shared across
// serverless instances; tables created lazily. DATABASE_URL from the existing
// Neon Vercel integration (free tier already on the account).
export class NeonStore {
  constructor(url){ this.conn=url; this.host=new URL(url).host; this.ready=null; }
  async sql(query,params=[]){
    const r=await fetch(`https://${this.host}/sql`,{method:'POST',
      headers:{'Content-Type':'application/json','Neon-Connection-String':this.conn},
      body:JSON.stringify({query,params})});
    if(!r.ok) throw new Error(`neon ${r.status}`);
    return (await r.json()).rows||[];
  }
  init(){ this.ready??=(async()=>{
    await this.sql(`CREATE TABLE IF NOT EXISTS mcf_bridge_msgs(id TEXT PRIMARY KEY,to_agent TEXT NOT NULL,msg JSONB NOT NULL,acked BOOLEAN DEFAULT false,ts BIGINT NOT NULL)`);
    await this.sql(`CREATE TABLE IF NOT EXISTS mcf_bridge_presence(agent TEXT PRIMARY KEY,ts BIGINT NOT NULL)`);
  })(); return this.ready; }
  async enqueue(msg){ await this.init();
    const rows=await this.sql(`INSERT INTO mcf_bridge_msgs(id,to_agent,msg,ts) VALUES($1,$2,$3,$4) ON CONFLICT(id) DO NOTHING RETURNING id`,
      [msg.id,msg.to,JSON.stringify(msg),msg.ts]);
    return rows.length>0;
  }
  async pending(agent){ await this.init();
    const rows=await this.sql(`SELECT msg FROM mcf_bridge_msgs WHERE to_agent=$1 AND NOT acked ORDER BY ts`,[agent]);
    return rows.map(r=>typeof r.msg==='string'?JSON.parse(r.msg):r.msg);
  }
  async ack(agent,id){ await this.init();
    await this.sql(`UPDATE mcf_bridge_msgs SET acked=true WHERE id=$1 AND to_agent=$2`,[id,agent]);
  }
  async setPresence(agent){ await this.init();
    await this.sql(`INSERT INTO mcf_bridge_presence(agent,ts) VALUES($1,$2) ON CONFLICT(agent) DO UPDATE SET ts=$2`,[agent,now()]);
  }
  async presence(){ await this.init();
    const rows=await this.sql(`SELECT agent,ts FROM mcf_bridge_presence`); const o={};
    for(const r of rows) o[r.agent]=now()-Number(r.ts)<45000?'online':'offline';
    return o;
  }
}

export function makeStore(env=process.env){
  if(env.DATABASE_URL) return new NeonStore(env.DATABASE_URL);
  if(env.UPSTASH_REDIS_REST_URL && env.UPSTASH_REDIS_REST_TOKEN)
    return new UpstashStore(env.UPSTASH_REDIS_REST_URL,env.UPSTASH_REDIS_REST_TOKEN);
  return new MemoryStore();
}

// AGENT_TOKEN_HASHES_JSON: {"atlas":"<sha256hex>", ...} — only hashes on server.
export function loadTokenHashes(env=process.env){
  try{ return JSON.parse(env.AGENT_TOKEN_HASHES_JSON||'{}'); }catch{ return {}; }
}

export function createHandler({store,tokenHashes,pollMs=400,heartbeatMs=15000}={}){
  store=store||makeStore(); tokenHashes=tokenHashes||loadTokenHashes();
  const auth=req=>{
    const m=/^Bearer (.+)$/.exec(req.headers.authorization||'');
    if(!m) return null;
    const h=sha256(m[1]);
    for(const [agent,hash] of Object.entries(tokenHashes))
      if(crypto.timingSafeEqual(Buffer.from(h),Buffer.from(hash))) return agent;
    return null;
  };
  const json=(res,code,obj)=>{res.writeHead(code,{'Content-Type':'application/json'});res.end(JSON.stringify(obj));};
  const body=req=>new Promise((resolve,reject)=>{let d='';req.on('data',c=>{d+=c;if(d.length>65536)reject(new Error('too large'));});req.on('end',()=>{try{resolve(JSON.parse(d||'{}'));}catch{reject(new Error('bad json'));}});});

  return async (req,res)=>{
    const url=new URL(req.url,'http://x');
    try{
      if(url.pathname==='/health') return json(res,200,{ok:true,store:store.constructor.name});
      const agent=auth(req);
      if(!agent) return json(res,401,{error:'unauthorized'});

      if(req.method==='POST'&&url.pathname==='/send'){
        const b=await body(req);
        if(!b.id||!b.to||typeof b.body!=='string') return json(res,400,{error:'id,to,body required'});
        const msg={id:String(b.id),from:agent,to:String(b.to),type:b.type||'message',body:b.body,ts:now()};
        const fresh=await store.enqueue(msg);
        return json(res,200,{ok:true,duplicate:!fresh,id:msg.id});
      }
      if(req.method==='POST'&&url.pathname==='/ack'){
        const b=await body(req);
        if(!b.id) return json(res,400,{error:'id required'});
        await store.ack(agent,String(b.id));
        return json(res,200,{ok:true});
      }
      if(req.method==='GET'&&url.pathname==='/presence'){
        return json(res,200,{presence:await store.presence()});
      }
      if(req.method==='GET'&&url.pathname==='/events'){
        if(url.searchParams.get('agent')!==agent) return json(res,403,{error:'agent mismatch'});
        res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache',Connection:'keep-alive','X-Accel-Buffering':'no'});
        const sent=new Set();
        const push=async()=>{
          await store.setPresence(agent);
          for(const msg of await store.pending(agent)){
            if(sent.has(msg.id)) continue;
            sent.add(msg.id);
            res.write(`id: ${msg.id}\nevent: message\ndata: ${JSON.stringify(msg)}\n\n`);
          }
        };
        res.write(`event: hello\ndata: ${JSON.stringify({agent,ts:now()})}\n\n`);
        await push();
        const poll=setInterval(()=>push().catch(()=>{}),pollMs);
        const hb=setInterval(()=>res.write(`: heartbeat ${now()}\n\n`),heartbeatMs);
        req.on('close',()=>{clearInterval(poll);clearInterval(hb);});
        return;
      }
      return json(res,404,{error:'not found'});
    }catch(e){ if(!res.headersSent) json(res,500,{error:String(e.message||e)}); else res.end(); }
  };
}
