// Vercel serverless entry. Requires UPSTASH_REDIS_REST_URL/TOKEN (shared store)
// and AGENT_TOKEN_HASHES_JSON. maxDuration bounds one SSE connection; the
// listener reconnects with backoff and the offline queue covers the gap.
import {createHandler} from '../lib/relay.mjs';
export const config={maxDuration:300};
export default createHandler();
