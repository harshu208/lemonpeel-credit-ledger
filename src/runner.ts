import {
  COST,
  MAX_IN_FLIGHT_PER_USER,
  SUBMIT_MAX_ATTEMPTS,
  SUBMIT_BACKOFF_BASE_MS,
  SUBMIT_BACKOFF_MAX_MS,
  RETRYABLE_SUBMIT_ERRORS,
  FIRST_CHECK_MS,
  CHECK_BACKOFF_BASE_MS,
  CHECK_BACKOFF_MAX_MS,
  RUN_TIMEOUT_MS,
  RECONCILE_TICK_MS,
  POLL_CONCURRENCY,
  POLL_MIN_INTERVAL_MS,
  POLL_RATE_LIMIT_PAUSE_MS,
  ORPHAN_WEBHOOK_TTL_MS,
} from "./config.ts";
import * as ledger from "./ledger.ts";
import * as mockProvider from "./provider.ts";
import { db, isTerminal, logEvent, nextRunId, nowIso, type CanvasNode, type NodeType, type Run, type RunStatus } from "./store.ts";

export interface Provider {
  submit(type: NodeType): Promise<string>;
  getStatus(providerJobId: string): Promise<unknown>;
}

let provider: Provider = { submit: mockProvider.providerSubmit, getStatus: mockProvider.providerGetStatus };
export const setProvider = (p: Provider) => void (provider = p);

export type ProviderUpdate =
  | { providerJobId: string; status: "running" }
  | { providerJobId: string; status: "succeeded"; output?: string }
  | { providerJobId: string; status: "failed"; error?: string };

export function parseProviderUpdate(body: unknown): ProviderUpdate | null {
  if (!body || typeof body !== "object") return null;
  const b = body as Record<string, unknown>;
  if (typeof b.providerJobId !== "string" || !b.providerJobId) return null;
  const providerJobId = b.providerJobId;
  switch (b.status) {
    case "running":
      return { providerJobId, status: "running" };
    case "succeeded":
      return { providerJobId, status: "succeeded", ...(typeof b.output === "string" ? { output: b.output } : {}) };
    case "failed":
      return { providerJobId, status: "failed", ...(typeof b.error === "string" ? { error: b.error } : {}) };
    default:
      return null;
  }
}

export type RunRequestResult =
  | { kind: "created"; run: Run }
  | { kind: "replayed"; run: Run }
  | { kind: "key_conflict"; run: Run }
  | { kind: "insufficient_credits"; available: number; cost: number };

export function requestRun(node: CanvasNode, idempotencyKey: string): RunRequestResult {
  const idemKey = `${node.userId}:${idempotencyKey}`;
  const existingId = db.idempotency.get(idemKey);
  if (existingId) {
    const run = db.runs.get(existingId)!;
    return run.nodeId === node.id ? { kind: "replayed", run } : { kind: "key_conflict", run };
  }

  const user = db.users.get(node.userId)!;
  const cost = COST[node.type];
  if (user.available < cost) return { kind: "insufficient_credits", available: user.available, cost };

  const now = nowIso();
  const run: Run = {
    id: nextRunId(),
    nodeId: node.id,
    userId: node.userId,
    type: node.type,
    cost,
    status: "queued",
    attempts: 0,
    hold: "held",
    idempotencyKey,
    createdAt: now,
    updatedAt: now,
    events: [],
    checks: 0,
    holdsSlot: false,
  };
  if (!ledger.reserve(user, run)) {
    return { kind: "insufficient_credits", available: user.available, cost };
  }
  db.runs.set(run.id, run);
  db.idempotency.set(idemKey, run.id);
  logEvent(run, "accepted", { cost, idempotencyKey, reserved: cost });
  enqueue(run);
  return { kind: "created", run };
}

const queues = new Map<string, string[]>();
const inFlight = new Map<string, number>();

function enqueue(run: Run): void {
  let q = queues.get(run.userId);
  if (!q) queues.set(run.userId, (q = []));
  q.push(run.id);
  pump(run.userId);
}

function pump(userId: string): void {
  const q = queues.get(userId);
  if (!q) return;
  while (q.length > 0 && (inFlight.get(userId) ?? 0) < MAX_IN_FLIGHT_PER_USER) {
    const run = db.runs.get(q.shift()!)!;
    if (isTerminal(run.status)) continue;
    run.holdsSlot = true;
    inFlight.set(userId, (inFlight.get(userId) ?? 0) + 1);
    logEvent(run, "dispatched", { inFlight: inFlight.get(userId), stillQueued: q.length });
    void submitWithRetry(run);
  }
}

function freeSlot(run: Run): void {
  if (!run.holdsSlot) return;
  run.holdsSlot = false;
  inFlight.set(run.userId, (inFlight.get(run.userId) ?? 1) - 1);
  pump(run.userId);
}

export const queuePosition = (run: Run): number | null => {
  const i = queues.get(run.userId)?.indexOf(run.id) ?? -1;
  return i === -1 ? null : i + 1;
};

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const errorMessage = (err: unknown) => (err instanceof Error ? err.message : String(err));

function submitBackoff(attempt: number): number {
  const ceiling = Math.min(SUBMIT_BACKOFF_MAX_MS, SUBMIT_BACKOFF_BASE_MS * 2 ** (attempt - 1));
  return Math.round(ceiling / 2 + Math.random() * (ceiling / 2));
}

async function submitWithRetry(run: Run): Promise<void> {
  for (;;) {
    run.attempts++;
    try {
      const providerJobId = await provider.submit(run.type);
      markSubmitted(run, providerJobId);
      return;
    } catch (err) {
      const msg = errorMessage(err);
      const retryable = RETRYABLE_SUBMIT_ERRORS.has(msg);
      if (!retryable || run.attempts >= SUBMIT_MAX_ATTEMPTS) {
        run.error = retryable ? `submit_failed_after_${run.attempts}_attempts: ${msg}` : `submit_rejected: ${msg}`;
        settle(run, "failed", "submit");
        return;
      }
      const delay = submitBackoff(run.attempts);
      logEvent(run, "submit_retry", { attempt: run.attempts, error: msg, retryInMs: delay });
      await sleep(delay);
    }
  }
}

function markSubmitted(run: Run, providerJobId: string): void {
  run.providerJobId = providerJobId;
  run.status = "submitted";
  run.submittedAtMs = Date.now();
  db.runByJob.set(providerJobId, run.id);
  active.add(run.id);
  scheduleCheck(run, FIRST_CHECK_MS[run.type]);
  logEvent(run, "submitted", { providerJobId, attempt: run.attempts });
  drainOrphans(run, providerJobId);
}

const RANK: Record<RunStatus, number> = { queued: 0, submitted: 1, running: 2, succeeded: 3, failed: 3 };

export type ApplyResult = { applied: boolean; outcome: string };

export function applyProviderUpdate(run: Run, update: ProviderUpdate, source: "webhook" | "poll"): ApplyResult {
  if (isTerminal(run.status)) {
    const outcome =
      update.status === run.status ? "duplicate_ignored" : update.status === "running" ? "stale_ignored" : "conflict_ignored";
    logEvent(run, outcome, { source, received: update.status, current: run.status });
    return { applied: false, outcome };
  }

  switch (update.status) {
    case "running":
      if (RANK[run.status] >= RANK.running) {
        logEvent(run, "duplicate_ignored", { source, received: "running" });
        return { applied: false, outcome: "duplicate_ignored" };
      }
      run.status = "running";
      logEvent(run, "running", { source });
      return { applied: true, outcome: "running" };

    case "succeeded":
      if (update.output !== undefined) run.output = update.output;
      settle(run, "succeeded", source);
      return { applied: true, outcome: "succeeded" };

    case "failed":
      run.error = update.error ?? "provider_failed";
      settle(run, "failed", source);
      return { applied: true, outcome: "failed" };
  }
}

function settle(run: Run, status: "succeeded" | "failed", source: string): void {
  if (isTerminal(run.status)) return;
  const user = db.users.get(run.userId)!;
  run.status = status;
  run.finishedAt = nowIso();
  delete run.nextCheckAtMs;
  active.delete(run.id);

  const moved =
    status === "succeeded"
      ? ledger.capture(user, run, `run succeeded (via ${source})`)
      : ledger.release(user, run, `run failed (via ${source}): ${run.error}`);
  logEvent(run, status, {
    source,
    ...(status === "succeeded" ? { output: run.output, captured: moved ? run.cost : 0 } : { error: run.error, released: moved ? run.cost : 0 }),
  });
  freeSlot(run);
}

const orphans = new Map<string, { firstSeenMs: number; updates: ProviderUpdate[] }>();

export function handleWebhook(update: ProviderUpdate): { status: number; body: Record<string, unknown> } {
  const runId = db.runByJob.get(update.providerJobId);
  if (!runId) {
    const o = orphans.get(update.providerJobId) ?? { firstSeenMs: Date.now(), updates: [] };
    o.updates.push(update);
    orphans.set(update.providerJobId, o);
    return { status: 202, body: { ok: true, outcome: "buffered_unknown_job" } };
  }
  const run = db.runs.get(runId)!;
  const result = applyProviderUpdate(run, update, "webhook");
  return { status: 200, body: { ok: true, runId: run.id, ...result, runStatus: run.status } };
}

function drainOrphans(run: Run, providerJobId: string): void {
  const o = orphans.get(providerJobId);
  if (!o) return;
  orphans.delete(providerJobId);
  for (const u of o.updates) applyProviderUpdate(run, u, "webhook");
}

const active = new Set<string>();
const pollQueue: string[] = [];
const pollQueued = new Set<string>();
let pollsInFlight = 0;
let lastPollAtMs = 0;
let pollPausedUntilMs = 0;
let timer: NodeJS.Timeout | undefined;

function scheduleCheck(run: Run, delayMs: number): void {
  run.nextCheckAtMs = Date.now() + delayMs;
}

export function reconcileTick(): void {
  const now = Date.now();
  for (const runId of active) {
    const run = db.runs.get(runId)!;
    if (now - (run.submittedAtMs ?? now) > RUN_TIMEOUT_MS) {
      run.error = "provider_timeout";
      settle(run, "failed", "reconciler_timeout");
      continue;
    }
    if (run.nextCheckAtMs !== undefined && run.nextCheckAtMs <= now && !pollQueued.has(runId)) {
      pollQueued.add(runId);
      pollQueue.push(runId);
    }
  }
  drainPolls(now);

  for (const [jobId, o] of orphans) if (now - o.firstSeenMs > ORPHAN_WEBHOOK_TTL_MS) orphans.delete(jobId);
}

function drainPolls(now: number): void {
  if (now < pollPausedUntilMs) return;
  while (pollsInFlight < POLL_CONCURRENCY && pollQueue.length > 0 && now - lastPollAtMs >= POLL_MIN_INTERVAL_MS) {
    lastPollAtMs = now;
    const runId = pollQueue.shift()!;
    pollsInFlight++;
    void pollOne(runId).finally(() => {
      pollsInFlight--;
      pollQueued.delete(runId);
    });
  }
}

async function pollOne(runId: string): Promise<void> {
  const run = db.runs.get(runId)!;
  if (isTerminal(run.status) || !run.providerJobId) return;
  run.checks++;
  logEvent(run, "status_check", { check: run.checks, reason: "final webhook overdue" });
  try {
    const raw = await provider.getStatus(run.providerJobId);
    const update = parseProviderUpdate(raw);
    if (!update) throw new Error(`unparseable status: ${JSON.stringify(raw)}`);
    applyProviderUpdate(run, update, "poll");
  } catch (err) {
    const msg = errorMessage(err);
    if (msg === "not_found") {
      run.error = "provider_job_not_found";
      settle(run, "failed", "poll");
      return;
    }
    if (msg === "rate_limited") pollPausedUntilMs = Date.now() + POLL_RATE_LIMIT_PAUSE_MS;
    logEvent(run, "status_check_error", { error: msg });
  }
  if (!isTerminal(run.status)) {
    scheduleCheck(run, Math.min(CHECK_BACKOFF_MAX_MS, CHECK_BACKOFF_BASE_MS * 2 ** (run.checks - 1)));
  }
}

export function startReconciler(): void {
  timer ??= setInterval(reconcileTick, RECONCILE_TICK_MS);
}

export function stopReconciler(): void {
  if (timer) clearInterval(timer);
  timer = undefined;
}

export function resetRunner(): void {
  queues.clear();
  inFlight.clear();
  orphans.clear();
  active.clear();
  pollQueue.length = 0;
  pollQueued.clear();
  pollsInFlight = 0;
  lastPollAtMs = 0;
  pollPausedUntilMs = 0;
}
