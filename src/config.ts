export const PORT = 3000;

export const COST = { image: 10, video: 40 } as const;
export const SEED_USERS: Record<string, number> = { u1: 100 };

export const MAX_IN_FLIGHT_PER_USER = 3;

export const SUBMIT_MAX_ATTEMPTS = 4;
export const SUBMIT_BACKOFF_BASE_MS = 200;
export const SUBMIT_BACKOFF_MAX_MS = 3_000;
export const RETRYABLE_SUBMIT_ERRORS = new Set(["provider_unavailable", "rate_limited", "timeout"]);

export const FIRST_CHECK_MS = { image: 4_000, video: 7_000 } as const;
export const CHECK_BACKOFF_BASE_MS = 2_000;
export const CHECK_BACKOFF_MAX_MS = 30_000;
export const RUN_TIMEOUT_MS = 5 * 60_000;
export const RECONCILE_TICK_MS = 250;
export const POLL_CONCURRENCY = 2;
export const POLL_MIN_INTERVAL_MS = 250;
export const POLL_RATE_LIMIT_PAUSE_MS = 1_000;

export const ORPHAN_WEBHOOK_TTL_MS = 10 * 60_000;
