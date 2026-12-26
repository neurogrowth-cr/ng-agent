// Cache lifetime of the agent loop's static prefix (tool definitions + block 1
// of the system prompt, about 17K tokens).
//
// 5 minutes, not 1 hour (Ron, 2026-12-26). A 1-hour write bills at 2x the input
// price and a 5-minute write at 1.25x; a read is 0.1x either way, and every
// read renews the 5 minutes at no cost. The hour only pays when a later loop
// starts inside it with the same prefix. The 30 days to 2026-12-26 say it does
// not: of 95 agent_loop conversations, 90 opened with a full write and no read
// (median gap to the previous one: 8.5 hours), and the first looks did the same
// (32 of 35). The reads that do happen are the next tool rounds of the same
// loop, seconds later, which 5 minutes covers.
//
// ICM_STATIC_CACHE_TTL=1h in Railway brings the hour back with no deploy, if
// usage ever becomes dense enough to earn it. A mixed request must put the
// longer lifetime first; tools and system come before the 5-minute rolling
// tail on the messages, so either value is valid.
function staticCacheControl(env = process.env) {
  return String(env.ICM_STATIC_CACHE_TTL || '').trim().toLowerCase() === '1h'
    ? { type: 'ephemeral', ttl: '1h' }
    : { type: 'ephemeral' };
}

module.exports = { staticCacheControl };
