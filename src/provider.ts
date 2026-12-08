const WEBHOOK = "http://localhost:3000/webhooks/provider";
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
const post = (body: object) =>
  fetch(WEBHOOK, { method: "POST", headers: { "content-type": "application/json" },
                   body: JSON.stringify(body) }).catch(() => {});

export interface ProviderJobStatus {
  providerJobId: string;
  status: string;
  output?: string;
  error?: string;
}

const jobs = new Map<string, { final: ProviderJobStatus; readyAt: number }>();

export async function providerSubmit(type: "image" | "video"): Promise<string> {
  if (Math.random() < 0.1) throw new Error("provider_unavailable");   // submit can fail
  const providerJobId = "pj_" + Math.random().toString(36).slice(2, 10);

  (async () => {
    const failRate = Number(process.env.FAIL_RATE ?? 0.2);
    const ok = Math.random() >= failRate;
    const final = ok
      ? { providerJobId, status: "succeeded", output: `https://cdn.fake/${providerJobId}.${type === "video" ? "mp4" : "png"}` }
      : { providerJobId, status: "failed", error: "generation_failed" };
    jobs.set(providerJobId, { final, readyAt: Date.now() + (type === "video" ? 3000 : 1000) });

    if (Math.random() < 0.1) return;                                   // webhook never arrives
    await sleep(type === "video" ? 3000 : 1000);
    if (Math.random() < 0.3) { await post(final); await sleep(200); await post({ providerJobId, status: "running" }); } // out of order
    else { await post({ providerJobId, status: "running" }); await sleep(300); await post(final); }
    if (Math.random() < 0.4) { await sleep(500); await post(final); }  // duplicate
  })();

  return providerJobId;
}

const STATUS_RATE_LIMIT = 5;
const statusCalls: number[] = [];

export async function providerGetStatus(providerJobId: string): Promise<ProviderJobStatus> {
  // fallback lookup; assume it's correct but rate-limited and slow (~500ms)
  const now = Date.now();
  while (statusCalls.length && now - statusCalls[0]! > 1000) statusCalls.shift();
  if (statusCalls.length >= STATUS_RATE_LIMIT) throw new Error("rate_limited");
  statusCalls.push(now);

  await sleep(500);
  const job = jobs.get(providerJobId);
  if (!job) throw new Error("not_found");
  if (Date.now() < job.readyAt) return { providerJobId, status: "running" };
  return { ...job.final };
}
