import http from 'node:http';
import {createHandler} from './lib/relay.mjs';
const port=process.env.PORT||8787;
http.createServer(createHandler()).listen(port,()=>console.log(`mcf-bridge-sse on :${port}`));
