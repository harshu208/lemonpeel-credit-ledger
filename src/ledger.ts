import type { Run, User } from "./store.ts";
import { nowIso } from "./store.ts";

export type EntryType = "grant" | "reserve" | "capture" | "release";

export interface Balances {
  available: number;
  reserved: number;
  spent: number;
}

export interface LedgerEntry {
  seq: number;
  at: string;
  userId: string;
  runId?: string;
  type: EntryType;
  amount: number;
  reason?: string;
  balancesAfter: Balances;
}

const EFFECT: Record<EntryType, Balances> = {
  grant: { available: +1, reserved: 0, spent: 0 },
  reserve: { available: -1, reserved: +1, spent: 0 },
  capture: { available: 0, reserved: -1, spent: +1 },
  release: { available: +1, reserved: -1, spent: 0 },
};

let entries: LedgerEntry[] = [];
let seq = 0;

export function resetLedger(): void {
  entries = [];
  seq = 0;
}

function applyEffect(b: Balances, type: EntryType, amount: number): Balances {
  const e = EFFECT[type];
  return {
    available: b.available + e.available * amount,
    reserved: b.reserved + e.reserved * amount,
    spent: b.spent + e.spent * amount,
  };
}

function post(user: User, type: EntryType, amount: number, runId?: string, reason?: string): LedgerEntry {
  if (!Number.isInteger(amount) || amount <= 0) throw new Error(`ledger: invalid amount ${amount}`);
  const next = applyEffect(user, type, amount);
  if (next.available < 0 || next.reserved < 0 || next.spent < 0) {
    throw new Error(`ledger: ${type} of ${amount} for ${user.id} would go negative`);
  }
  user.available = next.available;
  user.reserved = next.reserved;
  user.spent = next.spent;
  const entry: LedgerEntry = {
    seq: ++seq,
    at: nowIso(),
    userId: user.id,
    ...(runId ? { runId } : {}),
    type,
    amount,
    ...(reason ? { reason } : {}),
    balancesAfter: { ...next },
  };
  entries.push(entry);
  return entry;
}

export function grant(user: User, amount: number, reason: string): void {
  post(user, "grant", amount, undefined, reason);
}

export function reserve(user: User, run: Run): boolean {
  if (user.available < run.cost) return false;
  post(user, "reserve", run.cost, run.id, `run accepted (idempotency key ${run.idempotencyKey})`);
  run.hold = "held";
  return true;
}

export function capture(user: User, run: Run, reason: string): boolean {
  if (run.hold !== "held") return false;
  post(user, "capture", run.cost, run.id, reason);
  run.hold = "captured";
  return true;
}

export function release(user: User, run: Run, reason: string): boolean {
  if (run.hold !== "held") return false;
  post(user, "release", run.cost, run.id, reason);
  run.hold = "released";
  return true;
}

export const entriesForUser = (userId: string) => entries.filter((e) => e.userId === userId);
export const entriesForRun = (runId: string) => entries.filter((e) => e.runId === runId);

export function rebuild(userId: string): Balances {
  let b: Balances = { available: 0, reserved: 0, spent: 0 };
  for (const e of entries) if (e.userId === userId) b = applyEffect(b, e.type, e.amount);
  return b;
}
