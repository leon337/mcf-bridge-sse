import http from 'node:http';
import crypto from 'node:crypto';
import {createHandler,MemoryStore} from '../lib/relay.mjs';
const sha=s=>crypto.createHash('sha256').update(s).digest('hex');
const tokens={atlas:'test-atlas-'+crypto.randomUUID(),leonardo:'test-leo-'+crypto.randomUUID()};
const hashes=Object.fromEntries(Object.entries(tokens).map(([a,t])=>[a,{hash:sha(t),scopes:['send','read','ack','presence']}]));
const srv=http.createServer(createHandler({store:new MemoryStore(),tokenHashes:hashes,pollMs:50,heartbeatMs:1000}));
await new Promise(r=>srv.listen(0,r));
const base=`http://127.0.0.1:${srv.address().port}`;
const H=a=>({Authorization:`Bearer ${tokens[a]}`,'Content-Type':'application/json'});
const post=async(a,path,body)=>{const r=await fetch(base+path,{method:'POST',headers:H(a),body:JSON.stringify(body)});return{r,json:await r.json()};};
function listen(agent,onMsg){
  const ctrl=new AbortController();
  (async()=>{
    const res=await fetch(`${base}/events?agent=${agent}`,{headers:H(agent),signal:ctrl.signal});
    let buf='';
    try{for await(const c of res.body){buf+=Buffer.from(c).toString();let i;
      while((i=buf.indexOf('\n\n'))>=0){const f=buf.slice(0,i);buf=buf.slice(i+2);
        const d=/^data: (.*)$/m.exec(f)?.[1];
        if(d&&f.includes('event: message')){const m=JSON.parse(d);onMsg(m);await post(agent,'/ack',{id:m.id});}}}}
    catch{}
  })();
  return ()=>ctrl.abort();
}
const waitFor=(fn,ms=5000)=>new Promise((res,rej)=>{const t=setInterval(()=>{if(fn()){clearInterval(t);res();}},10);setTimeout(()=>rej(new Error('timeout')),ms);});

// 1. auth denied
const noAuth=await fetch(base+'/presence');
const badAuth=await fetch(base+'/presence',{headers:{Authorization:'Bearer wrong'}});
console.log(`auth: sem token=${noAuth.status} token errado=${badAuth.status}`);

// 2. round-trip latency, 20 msgs each way
const leoInbox=[],atlasInbox=[];
const stopLeo=listen('leonardo',m=>leoInbox.push({...m,at:Date.now()}));
const stopAtlas=listen('atlas',m=>atlasInbox.push({...m,at:Date.now()}));
await new Promise(r=>setTimeout(r,300));
const rtts=[];
for(let i=0;i<20;i++){
  const t0=Date.now(),id=`ping-${i}`;
  await post('atlas','/send',{id,to:'leonardo',body:'ping'});
  await waitFor(()=>leoInbox.some(m=>m.id===id));
  await post('leonardo','/send',{id:`pong-${i}`,to:'atlas',body:'pong'});
  await waitFor(()=>atlasInbox.some(m=>m.id===`pong-${i}`));
  rtts.push(Date.now()-t0);
}
rtts.sort((a,b)=>a-b);
console.log(`round-trip atlas->leonardo->atlas (20x): min=${rtts[0]}ms mediana=${rtts[10]}ms max=${rtts.at(-1)}ms`);

// duplicate id idempotent
const dup=await post('atlas','/send',{id:'ping-0',to:'leonardo',body:'ping'});
console.log(`idempotencia: duplicate=${dup.json.duplicate}`);

// presence
const pres=await (await fetch(base+'/presence',{headers:H('atlas')})).json();
console.log(`presenca: ${JSON.stringify(pres.presence)}`);

// 3. offline queue
stopLeo(); await new Promise(r=>setTimeout(r,200));
await post('atlas','/send',{id:'offline-1',to:'leonardo',body:'enquanto voce estava fora'});
const before=leoInbox.length;
const stopLeo2=listen('leonardo',m=>leoInbox.push(m));
await waitFor(()=>leoInbox.some(m=>m.id==='offline-1'));
console.log(`fila offline: entregue apos reconectar=${leoInbox.length>before} (id=offline-1)`);
stopLeo2(); stopAtlas(); srv.close();
console.log('E2E OK');
process.exit(0);
