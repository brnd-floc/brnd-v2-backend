// Season 2 ends 2026-12-05 17:00 UTC. The archive stays available.
export const SEASON_CLOSE_AT = Date.parse('2026-12-05T17:00:00Z');
export const seasonClosed = (now = Date.now()): boolean => now >= SEASON_CLOSE_AT;

// Explicit game-write paths; auth, history, indexer ingestion, airdrop,
// brand withdrawals and accrued fee claims are deliberately not blocked.
const CLOSED_POSTS = new Set([
  '/blockchain-service/authorize-wallet',
  '/blockchain-service/authorize-vote',
  '/blockchain-service/level-up',
  '/blockchain-service/claim-reward',
  '/blockchain-service/webhooks/farcaster/cast-created',
  '/blockchain-service/podium/claim-signature',
  '/blockchain-service/podium/buy-signature',
  '/blockchain-service/brands/prepare-metadata',
  '/brand-service/verify-share',
  '/brand-service/request',
  '/daily-service/trigger-reset',
  '/admin-service/brands',
  '/admin-service/brands/prepare-metadata',
  '/admin-service/brands/upload-to-contract-testing',
  '/admin-service/brands/reset-upload-flags',
]);
export const blockedSeasonWrite = (method: string, path: string, now = Date.now()): boolean =>
  seasonClosed(now) && method === 'POST' && CLOSED_POSTS.has(path.replace(/\/+$/, '').toLowerCase());
