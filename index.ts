import { mkdir, writeFile } from "node:fs/promises";
import { resolve } from "node:path";

import WebSocketImpl from "ws";
import { StructWebSocket } from "@structbuild/sdk";

if (typeof (globalThis as { WebSocket?: unknown }).WebSocket === "undefined") {
  (globalThis as { WebSocket?: unknown }).WebSocket = WebSocketImpl;
}

const DEFAULT_STRUCT_WS_BASE = "https://api.struct.to";
const DEFAULT_RTDS_URL = "wss://ws-live-data.polymarket.com";
const RTDS_PING_INTERVAL_MS = 5_000;
const CONFIRMATION_GRACE_MS = 8_000;
const CLOB_TRADE_TYPES = new Set(["OrderFilled", "OrdersMatched"]);

type StructTrade = {
  hash?: string;
  received_at?: number;
  block?: number;
  trade_type?: string;
};

type StructStatus = "confirmed" | "pending" | "all";

type Args = {
  durationSec: number;
  trimSec: number;
  status: StructStatus;
  structApiKey: string;
  structWsBase: string;
  rtdsUrl: string;
  tradeTypes?: string[];
  eventSlug?: string;
  marketSlug?: string;
  out?: string;
};

type StructSeen = {
  firstPendingMs?: number;
  firstConfirmedMs?: number;
  tradeType: string;
};

type RtdsSeen = {
  firstArrivalMs: number;
  count: number;
};

function printHelp(): void {
  console.log(`polymarket-rtds-vs-struct-benchmark

Races Polymarket's public RTDS activity feed against the Struct Trades
WebSocket (confirmed and mempool/pending paths) and reports, per transaction
hash, which feed surfaced each trade first, how completely the feeds overlap,
and how reliably mempool sightings confirm on-chain.

Usage:
  STRUCT_API_KEY=sk_... bun run index.ts [options]
  STRUCT_API_KEY=sk_... npx tsx index.ts [options]

Options:
  --status <s>         Struct trade status: pending | confirmed | all (default all)
  --duration-sec <n>   Seconds to collect before summarising (default 120)
  --trim-sec <n>       Warm-up/cool-down seconds excluded from latency stats (default 12)
  --trade-types <csv>  Struct trade_types filter, e.g. OrderFilled,OrdersMatched (default all)
  --event-slug <slug>  Scope both feeds to a single event
  --market-slug <slug> Scope both feeds to a single market
  --rtds-url <url>     RTDS endpoint (default ${DEFAULT_RTDS_URL})
  --out <dir>          Write the full JSON summary to this directory
  --help               Show this message

Env:
  STRUCT_API_KEY       Required. Free key at https://www.struct.to/dashboard
  STRUCT_WS_BASE       Struct base url (default ${DEFAULT_STRUCT_WS_BASE})
`);
}

function parseArgs(): Args {
  const argv = process.argv.slice(2);
  const parsed: Args = {
    durationSec: Number(process.env.DURATION_SEC ?? "120"),
    trimSec: Number(process.env.TRIM_SEC ?? "12"),
    status: (process.env.STATUS as StructStatus) ?? "all",
    structApiKey: process.env.STRUCT_API_KEY ?? "",
    structWsBase: process.env.STRUCT_WS_BASE ?? DEFAULT_STRUCT_WS_BASE,
    rtdsUrl: process.env.RTDS_URL ?? DEFAULT_RTDS_URL,
    out: process.env.OUT_DIR,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = argv[i + 1];
    if (arg === "--help") {
      printHelp();
      process.exit(0);
    } else if (arg === "--status" && next) {
      parsed.status = next as StructStatus;
      i++;
    } else if (arg === "--duration-sec" && next) {
      parsed.durationSec = Number(next);
      i++;
    } else if (arg === "--trim-sec" && next) {
      parsed.trimSec = Number(next);
      i++;
    } else if (arg === "--trade-types" && next) {
      parsed.tradeTypes = next.split(",").map((v) => v.trim()).filter(Boolean);
      i++;
    } else if (arg === "--event-slug" && next) {
      parsed.eventSlug = next;
      i++;
    } else if (arg === "--market-slug" && next) {
      parsed.marketSlug = next;
      i++;
    } else if (arg === "--rtds-url" && next) {
      parsed.rtdsUrl = next;
      i++;
    } else if (arg === "--out" && next) {
      parsed.out = next;
      i++;
    }
  }

  if (!parsed.structApiKey) {
    console.error("Missing STRUCT_API_KEY. Get a free key at https://www.struct.to/dashboard");
    process.exit(1);
  }

  return parsed;
}

function normalizeHash(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim().toLowerCase();
  if (!trimmed) return undefined;
  return trimmed.startsWith("0x") ? trimmed : `0x${trimmed}`;
}

function quantile(sorted: number[], q: number): number {
  if (sorted.length === 0) return NaN;
  const pos = (sorted.length - 1) * q;
  const base = Math.floor(pos);
  const rest = pos - base;
  const lower = sorted[base];
  const upper = sorted[base + 1] ?? lower;
  return lower + rest * (upper - lower);
}

function increment(counter: Map<string, number>, key: string): void {
  counter.set(key, (counter.get(key) ?? 0) + 1);
}

class StructTracker {
  readonly byHash = new Map<string, StructSeen>();
  readonly typeCounts = new Map<string, number>();
  pendingEvents = 0;
  confirmedEvents = 0;
  skipped = 0;

  record(event: StructTrade): void {
    const hash = normalizeHash(event.hash);
    const tradeType = event.trade_type ?? "unknown";
    const isPending = event.received_at != null && event.block == null;
    increment(this.typeCounts, `${tradeType}:${isPending ? "pending" : "confirmed"}`);
    if (isPending) this.pendingEvents++;
    else this.confirmedEvents++;
    if (!hash) {
      this.skipped++;
      return;
    }
    const now = Date.now();
    const existing = this.byHash.get(hash);
    if (existing) {
      if (isPending) existing.firstPendingMs ??= now;
      else existing.firstConfirmedMs ??= now;
      return;
    }
    this.byHash.set(hash, {
      tradeType,
      firstPendingMs: isPending ? now : undefined,
      firstConfirmedMs: isPending ? undefined : now,
    });
  }
}

class RtdsTracker {
  readonly byHash = new Map<string, RtdsSeen>();
  events = 0;
  skipped = 0;

  record(hash: string | undefined, arrivalMs: number): void {
    if (!hash) {
      this.skipped++;
      return;
    }
    this.events++;
    const existing = this.byHash.get(hash);
    if (existing) {
      existing.count++;
      return;
    }
    this.byHash.set(hash, { firstArrivalMs: arrivalMs, count: 1 });
  }
}

function connectRtds(args: Args, tracker: RtdsTracker): { close: () => void; ready: Promise<void> } {
  const socket = new WebSocket(args.rtdsUrl);
  let pingTimer: ReturnType<typeof setInterval> | undefined;

  const filters = args.eventSlug
    ? JSON.stringify({ event_slug: args.eventSlug })
    : args.marketSlug
      ? JSON.stringify({ market_slug: args.marketSlug })
      : undefined;

  const ready = new Promise<void>((resolvePromise, rejectPromise) => {
    socket.addEventListener("open", () => {
      const subscriptions = ["trades", "orders_matched"].map((type) => ({
        topic: "activity",
        type,
        ...(filters ? { filters } : {}),
      }));
      socket.send(JSON.stringify({ action: "subscribe", subscriptions }));
      pingTimer = setInterval(() => {
        if (socket.readyState === WebSocket.OPEN) socket.send("PING");
      }, RTDS_PING_INTERVAL_MS);
      resolvePromise();
    });
    socket.addEventListener("error", () => {
      rejectPromise(new Error(`Could not connect to RTDS at ${args.rtdsUrl}`));
    });
  });

  socket.addEventListener("message", (event: MessageEvent) => {
    const arrivalMs = Date.now();
    let parsed: unknown;
    try {
      parsed = JSON.parse(String(event.data));
    } catch {
      return;
    }
    if (!parsed || typeof parsed !== "object") return;
    const message = parsed as { topic?: string; type?: string; payload?: unknown };
    if (message.topic !== "activity") return;
    if (message.type !== "trades" && message.type !== "orders_matched") return;
    const payloads = Array.isArray(message.payload) ? message.payload : [message.payload];
    for (const raw of payloads) {
      if (!raw || typeof raw !== "object") continue;
      const payload = raw as Record<string, unknown>;
      tracker.record(normalizeHash(payload.transactionHash ?? payload.hash), arrivalMs);
    }
  });

  const close = () => {
    if (pingTimer) clearInterval(pingTimer);
    try {
      socket.close();
    } catch {
      /* noop */
    }
  };

  return { close, ready };
}

async function connectStruct(args: Args, tracker: StructTracker): Promise<{ close: () => void }> {
  const ws = new StructWebSocket({ apiKey: args.structApiKey, baseUrl: args.structWsBase });

  ws.on("trade_stream_update", (event: unknown) => {
    tracker.record(event as StructTrade);
  });
  ws.on("error", (error: Error) => {
    console.error(`struct ws error: ${error.message}`);
  });

  await ws.connect();

  const filters: Record<string, unknown> = { status: args.status, subscribe_all: true };
  if (args.tradeTypes && args.tradeTypes.length > 0) filters.trade_types = args.tradeTypes;
  if (args.eventSlug) filters.event_slugs = [args.eventSlug];
  if (args.marketSlug) filters.market_slugs = [args.marketSlug];
  await ws.subscribe("polymarket_trades", filters as never);

  return { close: () => ws.disconnect() };
}

function latencyStats(deltas: number[]) {
  if (deltas.length === 0) return null;
  const sorted = [...deltas].sort((a, b) => a - b);
  const structFirst = sorted.filter((v) => v >= 0).length;
  return {
    samples: sorted.length,
    struct_first_pct: (structFirst / sorted.length) * 100,
    min_ms: sorted[0],
    p25_ms: quantile(sorted, 0.25),
    median_ms: quantile(sorted, 0.5),
    mean_ms: sorted.reduce((s, v) => s + v, 0) / sorted.length,
    p75_ms: quantile(sorted, 0.75),
    p95_ms: quantile(sorted, 0.95),
    max_ms: sorted[sorted.length - 1],
  };
}

function summarize(args: Args, struct: StructTracker, rtds: RtdsTracker, startMs: number, endMs: number) {
  const innerStart = startMs + args.trimSec * 1000;
  const innerEnd = endMs - args.trimSec * 1000;
  const inWindow = (ms: number) => ms >= innerStart && ms <= innerEnd;

  let matched = 0;
  const pendingDeltas: number[] = [];
  const confirmedDeltas: number[] = [];
  const mempoolVsRegularDeltas: number[] = [];

  for (const [hash, s] of struct.byHash) {
    if (s.firstPendingMs != null && s.firstConfirmedMs != null) {
      const earliest = Math.min(s.firstPendingMs, s.firstConfirmedMs);
      if (inWindow(earliest)) mempoolVsRegularDeltas.push(s.firstConfirmedMs - s.firstPendingMs);
    }
    const r = rtds.byHash.get(hash);
    if (!r) continue;
    matched++;
    if (s.firstPendingMs != null && inWindow(Math.min(s.firstPendingMs, r.firstArrivalMs))) {
      pendingDeltas.push(r.firstArrivalMs - s.firstPendingMs);
    }
    if (s.firstConfirmedMs != null && inWindow(Math.min(s.firstConfirmedMs, r.firstArrivalMs))) {
      confirmedDeltas.push(r.firstArrivalMs - s.firstConfirmedMs);
    }
  }

  let structOnly = 0;
  for (const hash of struct.byHash.keys()) if (!rtds.byHash.has(hash)) structOnly++;
  let rtdsOnly = 0;
  for (const hash of rtds.byHash.keys()) if (!struct.byHash.has(hash)) rtdsOnly++;

  let rtdsGroundTruth = 0;
  let rtdsCaughtByStruct = 0;
  let rtdsCaughtByMempool = 0;
  for (const [hash, r] of rtds.byHash) {
    if (!inWindow(r.firstArrivalMs)) continue;
    rtdsGroundTruth++;
    const s = struct.byHash.get(hash);
    if (s) rtdsCaughtByStruct++;
    if (s?.firstPendingMs != null) rtdsCaughtByMempool++;
  }

  const confirmCutoff = endMs - CONFIRMATION_GRACE_MS;
  let mempoolEligible = 0;
  let mempoolConfirmed = 0;
  let mempoolClobEligible = 0;
  let mempoolClobConfirmed = 0;
  for (const s of struct.byHash.values()) {
    if (s.firstPendingMs == null) continue;
    if (s.firstPendingMs < innerStart || s.firstPendingMs > confirmCutoff) continue;
    const isClob = CLOB_TRADE_TYPES.has(s.tradeType);
    mempoolEligible++;
    if (isClob) mempoolClobEligible++;
    if (s.firstConfirmedMs != null) {
      mempoolConfirmed++;
      if (isClob) mempoolClobConfirmed++;
    }
  }

  const pct = (num: number, den: number) => (den > 0 ? (num / den) * 100 : NaN);
  const mempoolVsRegular = latencyStats(mempoolVsRegularDeltas);
  const mempoolVsRtds = latencyStats(pendingDeltas);
  const confirmedVsRtds = latencyStats(confirmedDeltas);

  return {
    window: {
      started_at: new Date(startMs).toISOString(),
      ended_at: new Date(endMs).toISOString(),
      duration_sec: args.durationSec,
      trim_sec: args.trimSec,
      struct_status: args.status,
      trade_types: args.tradeTypes ?? "all",
    },
    struct: {
      pending_events: struct.pendingEvents,
      confirmed_events: struct.confirmedEvents,
      unique_tx: struct.byHash.size,
      by_type: Object.fromEntries([...struct.typeCounts.entries()].sort((a, b) => b[1] - a[1])),
    },
    rtds: { events: rtds.events, unique_tx: rtds.byHash.size },
    coverage: {
      matched_tx: matched,
      struct_only_tx: structOnly,
      rtds_only_tx: rtdsOnly,
      rtds_ground_truth_tx: rtdsGroundTruth,
      rtds_seen_by_struct_pct: pct(rtdsCaughtByStruct, rtdsGroundTruth),
      rtds_caught_in_mempool_pct: pct(rtdsCaughtByMempool, rtdsGroundTruth),
    },
    mempool_confirmation: {
      grace_ms: CONFIRMATION_GRACE_MS,
      all_types_pct: pct(mempoolConfirmed, mempoolEligible),
      clob_pct: pct(mempoolClobConfirmed, mempoolClobEligible),
      eligible_tx: mempoolEligible,
      clob_eligible_tx: mempoolClobEligible,
    },
    best_lead_ms: {
      mempool_vs_rtds: mempoolVsRtds?.max_ms ?? NaN,
      mempool_vs_confirmed: mempoolVsRegular?.max_ms ?? NaN,
    },
    latency_mempool_vs_confirmed: mempoolVsRegular,
    latency_mempool_vs_rtds: mempoolVsRtds,
    latency_confirmed_vs_rtds: confirmedVsRtds,
  };
}

function s(ms: number): string {
  return Number.isFinite(ms) ? `${ms >= 0 ? "+" : ""}${(ms / 1000).toFixed(2)}s` : "n/a";
}

function printLatency(label: string, winner: string, stats: ReturnType<typeof latencyStats>): void {
  if (!stats) {
    console.log(`\n${label}\n  no overlapping trades in the trimmed window`);
    return;
  }
  console.log(`\n${label}`);
  console.log(`  ${winner} first : ${stats.struct_first_pct.toFixed(1)}%  (${stats.samples} trades)`);
  console.log(`  median      : ${s(stats.median_ms)}   mean ${s(stats.mean_ms)}`);
  console.log(`  p25 / p75   : ${s(stats.p25_ms)} / ${s(stats.p75_ms)}`);
  console.log(`  best case   : ${s(stats.max_ms)}`);
}

function printSummary(summary: ReturnType<typeof summarize>): void {
  const line = "-".repeat(56);
  console.log(`\n${line}`);
  console.log("  Polymarket RTDS  vs  Struct Trades WS");
  console.log(line);
  console.log(
    `Struct  : ${summary.struct.pending_events} pending + ${summary.struct.confirmed_events} confirmed events, ${summary.struct.unique_tx} unique tx`,
  );
  console.log(`RTDS    : ${summary.rtds.events} events, ${summary.rtds.unique_tx} unique tx`);
  console.log(
    `Coverage: ${summary.coverage.matched_tx} matched | ${summary.coverage.struct_only_tx} struct-only | ${summary.coverage.rtds_only_tx} rtds-only`,
  );

  printLatency("Struct confirmed  vs  RTDS", "struct", summary.latency_confirmed_vs_rtds);
  printLatency("Struct mempool    vs  RTDS", "mempool", summary.latency_mempool_vs_rtds);
  printLatency("Struct mempool    vs  Struct confirmed", "mempool", summary.latency_mempool_vs_confirmed);

  const cov = summary.coverage;
  console.log("\nCoverage (RTDS trades as ground truth, trimmed)");
  console.log(`  seen by Struct     : ${cov.rtds_seen_by_struct_pct.toFixed(1)}%  (${cov.rtds_ground_truth_tx} trades)`);
  console.log(`  caught in mempool  : ${cov.rtds_caught_in_mempool_pct.toFixed(1)}%`);

  const conf = summary.mempool_confirmation;
  if (conf.eligible_tx > 0) {
    console.log("\nMempool reliability (did the pending tx confirm on-chain?)");
    console.log(`  CLOB order fills   : ${conf.clob_pct.toFixed(1)}%  (${conf.clob_eligible_tx} trades)`);
    console.log(`  all pending types  : ${conf.all_types_pct.toFixed(1)}%  (${conf.eligible_tx} txs)`);
  }
  console.log(`${line}\n`);
}

async function main(): Promise<void> {
  const args = parseArgs();
  const structTracker = new StructTracker();
  const rtdsTracker = new RtdsTracker();

  console.log(
    `Racing RTDS vs Struct for ${args.durationSec}s (status=${args.status}, trim ${args.trimSec}s)...`,
  );

  const rtds = connectRtds(args, rtdsTracker);
  const [struct] = await Promise.all([connectStruct(args, structTracker), rtds.ready]);

  const startMs = Date.now();
  console.log("Both feeds connected. Collecting trades...");

  await new Promise((r) => setTimeout(r, args.durationSec * 1000));
  const endMs = Date.now();

  struct.close();
  rtds.close();

  const summary = summarize(args, structTracker, rtdsTracker, startMs, endMs);
  printSummary(summary);

  if (args.out) {
    await mkdir(args.out, { recursive: true });
    const stamp = new Date(startMs).toISOString().replace(/[:.]/g, "-");
    const outPath = resolve(args.out, `benchmark-${args.status}-${stamp}.json`);
    await writeFile(outPath, JSON.stringify(summary, null, 2));
    console.log(`Full JSON written to ${outPath}\n`);
  }
}

main().then(
  () => process.exit(0),
  (error) => {
    console.error(error instanceof Error ? error.message : error);
    process.exit(1);
  },
);
