import express, { type NextFunction, type Request, type Response } from "express";
import { PORT, SEED_USERS } from "./config.ts";
import * as ledger from "./ledger.ts";
import { handleWebhook, parseProviderUpdate, queuePosition, requestRun, startReconciler, stopReconciler } from "./runner.ts";
import { db, isNodeType, isTerminal, NODE_TYPES, nextNodeId, nowIso, runView, type CanvasNode } from "./store.ts";

const app = express();
app.use(express.json({ limit: "1mb" }));

const fail = (res: Response, status: number, error: string, extra: Record<string, unknown> = {}) =>
  res.status(status).json({ error, ...extra });

app.get("/health", (_req, res) => {
  res.json({ ok: true });
});

app.post("/nodes", (req, res) => {
  const b = (req.body ?? {}) as Record<string, unknown>;
  if (typeof b.userId !== "string" || !db.users.has(b.userId)) return fail(res, 400, "unknown_user");
  if (!isNodeType(b.type)) return fail(res, 400, "invalid_type", { allowed: NODE_TYPES });
  if (typeof b.prompt !== "string" || !b.prompt.trim()) return fail(res, 400, "prompt_required");

  const node: CanvasNode = {
    id: nextNodeId(),
    userId: b.userId,
    type: b.type,
    prompt: b.prompt,
    createdAt: nowIso(),
  };
  db.nodes.set(node.id, node);
  res.status(201).json(node);
});

app.get("/nodes/:id", (req, res) => {
  const node = db.nodes.get(req.params.id);
  if (!node) return fail(res, 404, "node_not_found");
  res.json(node);
});

app.post("/nodes/:id/run", (req, res) => {
  const node = db.nodes.get(req.params.id);
  if (!node) return fail(res, 404, "node_not_found");
  const key = req.get("idempotency-key")?.trim();
  if (!key) return fail(res, 400, "idempotency_key_required");

  const result = requestRun(node, key);
  switch (result.kind) {
    case "created":
      return res.status(202).json(runView(result.run, false));
    case "replayed":
      return res.status(200).set("idempotent-replayed", "true").json(runView(result.run, false));
    case "key_conflict":
      return fail(res, 409, "idempotency_key_reused", {
        message: "This Idempotency-Key was already used for a different node",
        runId: result.run.id,
      });
    case "insufficient_credits":
      return fail(res, 402, "insufficient_credits", { available: result.available, cost: result.cost });
  }
});

app.post("/webhooks/provider", (req, res) => {
  const update = parseProviderUpdate(req.body);
  if (!update) return fail(res, 400, "invalid_payload");
  const r = handleWebhook(update);
  res.status(r.status).json(r.body);
});

app.get("/runs/:id", (req, res) => {
  const run = db.runs.get(req.params.id);
  if (!run) return fail(res, 404, "run_not_found");
  res.json({ ...runView(run), queuePosition: queuePosition(run), ledger: ledger.entriesForRun(run.id) });
});

app.get("/users/:id/credits", (req, res) => {
  const user = db.users.get(req.params.id);
  if (!user) return fail(res, 404, "user_not_found");
  res.json({ available: user.available, reserved: user.reserved, spent: user.spent });
});

app.get("/users/:id/runs", (req, res) => {
  if (!db.users.has(req.params.id)) return fail(res, 404, "user_not_found");
  const runs = [...db.runs.values()].filter((r) => r.userId === req.params.id);
  const byStatus: Record<string, number> = {};
  for (const r of runs) byStatus[r.status] = (byStatus[r.status] ?? 0) + 1;
  res.json({
    total: runs.length,
    pending: runs.filter((r) => !isTerminal(r.status)).length,
    byStatus,
    runs: runs.map((r) => runView(r, false)),
  });
});

app.get("/users/:id/ledger", (req, res) => {
  const user = db.users.get(req.params.id);
  if (!user) return fail(res, 404, "user_not_found");
  const current = { available: user.available, reserved: user.reserved, spent: user.spent };
  const rebuilt = ledger.rebuild(user.id);
  const consistent =
    rebuilt.available === current.available && rebuilt.reserved === current.reserved && rebuilt.spent === current.spent;
  res.json({ userId: user.id, current, rebuiltFromHistory: rebuilt, consistent, entries: ledger.entriesForUser(user.id) });
});

app.use((_req, res) => {
  fail(res, 404, "not_found");
});

app.use((err: { type?: string; status?: number }, _req: Request, res: Response, _next: NextFunction) => {
  if (err.type === "entity.parse.failed") return fail(res, 400, "invalid_json");
  if (err.type === "entity.too.large") return fail(res, 400, "body_too_large");
  console.error(err);
  fail(res, 500, "internal_error");
});

for (const [id, credits] of Object.entries(SEED_USERS)) {
  const user = { id, available: 0, reserved: 0, spent: 0 };
  db.users.set(id, user);
  ledger.grant(user, credits, "seed");
}

startReconciler();
const server = app.listen(PORT, () => {
  console.log(`lemonpeel runner listening on http://localhost:${PORT} (FAIL_RATE=${process.env.FAIL_RATE ?? 0.2})`);
});

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, () => {
    stopReconciler();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 500).unref();
  });
}
