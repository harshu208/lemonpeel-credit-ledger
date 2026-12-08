import { test, beforeEach } from "node:test";
import assert from "node:assert/strict";
import * as ledger from "../src/ledger.ts";
import {
  applyProviderUpdate,
  handleWebhook,
  reconcileTick,
  requestRun,
  resetRunner,
  setProvider,
  type Provider,
} from "../src/runner.ts";
import { db, resetStore, setQuiet, type CanvasNode, type Run, type User } from "../src/store.ts";

setQuiet(true);

let user: User;
let img: CanvasNode;
let vid: CanvasNode;
let jobSeq = 0;
const okProvider: Provider = {
  submit: async () => `pj_${++jobSeq}`,
  getStatus: async () => ({ status: "running" }),
};

const flush = async () => {
  for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
};
const credits = () => ({ available: user.available, reserved: user.reserved, spent: user.spent });

function created(node: CanvasNode, key: string): Run {
  const r = requestRun(node, key);
  assert.equal(r.kind, "created");
  return (r as { run: Run }).run;
}

beforeEach(() => {
  resetStore();
  ledger.resetLedger();
  resetRunner();
  setProvider(okProvider);
  user = { id: "u1", available: 0, reserved: 0, spent: 0 };
  db.users.set("u1", user);
  ledger.grant(user, 100, "seed");
  img = { id: "n1", userId: "u1", type: "image", prompt: "p", createdAt: "" };
  vid = { id: "n2", userId: "u1", type: "video", prompt: "p", createdAt: "" };
  db.nodes.set(img.id, img);
  db.nodes.set(vid.id, vid);
});

test("same Idempotency-Key returns the same run and reserves once", () => {
  const a = requestRun(img, "k");
  const b = requestRun(img, "k");
  assert.equal(a.kind, "created");
  assert.equal(b.kind, "replayed");
  assert.equal((a as { run: Run }).run.id, (b as { run: Run }).run.id);
  assert.deepEqual(credits(), { available: 90, reserved: 10, spent: 0 });
});

test("reusing a key for a different node is rejected and reserves nothing", () => {
  created(img, "k");
  assert.equal(requestRun(vid, "k").kind, "key_conflict");
  assert.deepEqual(credits(), { available: 90, reserved: 10, spent: 0 });
});

test("25 concurrent requests: exactly 10 accepted, available never negative", () => {
  const kinds = Array.from({ length: 25 }, (_, i) => requestRun(img, `k${i}`).kind);
  assert.equal(kinds.filter((k) => k === "created").length, 10);
  assert.equal(kinds.filter((k) => k === "insufficient_credits").length, 15);
  assert.deepEqual(credits(), { available: 0, reserved: 100, spent: 0 });
});

test("out-of-order + duplicate webhooks: late running is ignored, success captured once", async () => {
  const run = created(img, "k");
  await flush();
  const job = run.providerJobId!;
  assert.equal(handleWebhook({ providerJobId: job, status: "succeeded", output: "x.png" }).body.applied, true);
  assert.equal(handleWebhook({ providerJobId: job, status: "running" }).body.applied, false);
  assert.equal(handleWebhook({ providerJobId: job, status: "succeeded", output: "x.png" }).body.applied, false);
  assert.equal(run.status, "succeeded");
  assert.equal(run.output, "x.png");
  assert.deepEqual(credits(), { available: 90, reserved: 0, spent: 10 });
  assert.equal(ledger.entriesForRun(run.id).filter((e) => e.type === "capture").length, 1);
});

test("a conflicting final status never flips a settled run", async () => {
  const run = created(img, "k");
  await flush();
  applyProviderUpdate(run, { providerJobId: run.providerJobId!, status: "succeeded", output: "x" }, "webhook");
  const r = applyProviderUpdate(run, { providerJobId: run.providerJobId!, status: "failed" }, "webhook");
  assert.equal(r.outcome, "conflict_ignored");
  assert.equal(run.status, "succeeded");
  assert.deepEqual(credits(), { available: 90, reserved: 0, spent: 10 });
});

test("failure releases the hold", async () => {
  const run = created(vid, "k");
  await flush();
  handleWebhook({ providerJobId: run.providerJobId!, status: "failed", error: "generation_failed" });
  handleWebhook({ providerJobId: run.providerJobId!, status: "failed", error: "generation_failed" });
  assert.equal(run.status, "failed");
  assert.equal(run.hold, "released");
  assert.deepEqual(credits(), { available: 100, reserved: 0, spent: 0 });
});

test("non-retryable submit error fails immediately and releases", async () => {
  setProvider({ ...okProvider, submit: async () => { throw new Error("content_policy_violation"); } });
  const run = created(img, "k");
  await flush();
  assert.equal(run.status, "failed");
  assert.equal(run.attempts, 1);
  assert.deepEqual(credits(), { available: 100, reserved: 0, spent: 0 });
});

test("retryable submit error is retried with backoff, then gives up and releases", async () => {
  setProvider({ ...okProvider, submit: async () => { throw new Error("provider_unavailable"); } });
  const run = created(img, "k");
  while (run.status !== "failed") await new Promise((r) => setTimeout(r, 50));
  assert.equal(run.attempts, 4);
  assert.match(run.error!, /submit_failed_after_4_attempts/);
  assert.deepEqual(credits(), { available: 100, reserved: 0, spent: 0 });
});

test("retryable submit error recovers on a later attempt", async () => {
  let calls = 0;
  setProvider({ ...okProvider, submit: async () => { if (++calls < 3) throw new Error("provider_unavailable"); return "pj_ok"; } });
  const run = created(img, "k");
  while (run.status === "queued") await new Promise((r) => setTimeout(r, 50));
  assert.equal(run.status, "submitted");
  assert.equal(run.attempts, 3);
  assert.equal(user.reserved, 10);
});

test("at most 3 in flight per user; the rest dispatch in FIFO order", async () => {
  const runs = Array.from({ length: 5 }, (_, i) => created(img, `k${i}`));
  await flush();
  assert.deepEqual(runs.map((r) => r.status), ["submitted", "submitted", "submitted", "queued", "queued"]);
  handleWebhook({ providerJobId: runs[1]!.providerJobId!, status: "succeeded", output: "x" });
  await flush();
  assert.deepEqual(runs.map((r) => r.status), ["submitted", "succeeded", "submitted", "submitted", "queued"]);
});

test("missing webhook is reconciled via status lookup", async () => {
  setProvider({ ...okProvider, getStatus: async (id) => ({ providerJobId: id, status: "succeeded", output: "late.png" }) });
  const run = created(img, "k");
  await flush();
  run.nextCheckAtMs = Date.now() - 1;
  reconcileTick();
  await flush();
  assert.equal(run.status, "succeeded");
  assert.equal(run.output, "late.png");
  assert.deepEqual(credits(), { available: 90, reserved: 0, spent: 10 });
});

test("runs that are not overdue are not polled", async () => {
  let polls = 0;
  setProvider({ ...okProvider, getStatus: async () => (polls++, { status: "running" }) });
  created(img, "k");
  await flush();
  reconcileTick();
  await flush();
  assert.equal(polls, 0);
});

test("webhook that arrives before submit returns is buffered, then applied", async () => {
  setProvider({
    ...okProvider,
    submit: async () => {
      handleWebhook({ providerJobId: "pj_early", status: "failed", error: "generation_failed" });
      return "pj_early";
    },
  });
  const run = created(img, "k");
  await flush();
  assert.equal(run.status, "failed");
  assert.deepEqual(credits(), { available: 100, reserved: 0, spent: 0 });
});

test("ledger history alone rebuilds the balances", async () => {
  const a = created(img, "a");
  const b = created(vid, "b");
  await flush();
  handleWebhook({ providerJobId: a.providerJobId!, status: "succeeded", output: "x" });
  handleWebhook({ providerJobId: b.providerJobId!, status: "failed" });
  assert.deepEqual(ledger.rebuild("u1"), credits());
  assert.deepEqual(credits(), { available: 90, reserved: 0, spent: 10 });
});
