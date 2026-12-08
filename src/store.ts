export const NODE_TYPES = ["image", "video"] as const;
export type NodeType = (typeof NODE_TYPES)[number];
export const isNodeType = (v: unknown): v is NodeType => NODE_TYPES.includes(v as NodeType);
export type RunStatus = "queued" | "submitted" | "running" | "succeeded" | "failed";
export type HoldState = "held" | "captured" | "released";

export interface User {
  id: string;
  available: number;
  reserved: number;
  spent: number;
}

export interface CanvasNode {
  id: string;
  userId: string;
  type: NodeType;
  prompt: string;
  createdAt: string;
}

export interface RunEvent {
  at: string;
  kind: string;
  detail?: Record<string, unknown>;
}

export interface Run {
  id: string;
  nodeId: string;
  userId: string;
  type: NodeType;
  cost: number;
  status: RunStatus;
  providerJobId?: string;
  output?: string;
  error?: string;
  attempts: number;
  hold: HoldState;
  idempotencyKey: string;
  createdAt: string;
  updatedAt: string;
  finishedAt?: string;
  events: RunEvent[];

  submittedAtMs?: number;
  nextCheckAtMs?: number;
  checks: number;
  holdsSlot: boolean;
}

export const TERMINAL: ReadonlySet<RunStatus> = new Set(["succeeded", "failed"]);
export const isTerminal = (s: RunStatus) => TERMINAL.has(s);

export const db = {
  users: new Map<string, User>(),
  nodes: new Map<string, CanvasNode>(),
  runs: new Map<string, Run>(),
  idempotency: new Map<string, string>(),
  runByJob: new Map<string, string>(),
};

let nodeSeq = 0;
let runSeq = 0;

export const nextNodeId = () => `n${++nodeSeq}`;
export const nextRunId = () => `r${++runSeq}`;
export const nowIso = () => new Date().toISOString();

let quiet = false;
export const setQuiet = (q: boolean) => void (quiet = q);

export function logEvent(run: Run, kind: string, detail?: Record<string, unknown>): void {
  const at = nowIso();
  run.events.push(detail ? { at, kind, detail } : { at, kind });
  run.updatedAt = at;
  if (!quiet) console.log(`[${run.id}] ${kind}${detail ? " " + JSON.stringify(detail) : ""}`);
}

export function resetStore(): void {
  for (const m of Object.values(db)) m.clear();
  nodeSeq = 0;
  runSeq = 0;
}

export function runView(run: Run, withEvents = true) {
  const { submittedAtMs, nextCheckAtMs, checks, holdsSlot, events, id, ...rest } = run;
  return { runId: id, ...rest, ...(withEvents ? { events } : {}) };
}
