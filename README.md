# polymarket-rtds-vs-struct-benchmark

Race Polymarket's public [RTDS](https://docs.polymarket.com/market-data/websocket/rtds#real-time-data-socket) activity feed against the [Struct Trades WebSocket](https://docs.struct.to/websockets/rooms/trades) and measure, per trade, which feed is faster, whether either drops trades, and how reliably mempool sightings confirm on-chain.

Both feeds report the same Polymarket CLOB trades. This tool connects to both from one process, matches every fill by transaction hash on a single clock, and prints the difference.

> **Read the write-up:** [Polymarket RTDS vs Struct Trades WS: A Latency Benchmark](https://www.struct.to/blog/polymarket-rtds-vs-struct-trades-ws) walks through the results across ~15,000 live trades. This repo is the tool that produced them.

## What it measures

- **Latency** on three fronts: Struct confirmed vs RTDS, Struct mempool vs RTDS, and Struct mempool vs Struct confirmed. Reported as median, mean, p25/p75, best case, and win rate.
- **Coverage**: what share of RTDS trades also appear on Struct (and how many are caught early in the mempool), plus how many either side misses.
- **Mempool reliability**: what share of trades seen pending actually confirm on-chain.

## Quick start

You need a Struct API key. The free plan covers the trades room.

1. **Get a free key** at [struct.to/dashboard](https://www.struct.to/dashboard).
2. **Clone and install:**

   ```bash
   git clone https://github.com/structbuild/polymarket-rtds-vs-struct-benchmark
   cd polymarket-rtds-vs-struct-benchmark
   npm install
   ```

3. **Run it** (any of these):

   ```bash
   # Node 20+ (uses tsx, installed above)
   STRUCT_API_KEY=sk_your_key npm run bench

   # or with Bun
   STRUCT_API_KEY=sk_your_key bun run index.ts
   ```

   Or copy `.env.example` to `.env`, add your key, and run `npm run bench`.

That runs a 120-second race and prints a summary. No RTDS credentials are needed; its activity feed is public.

## Example output

```
------------------------------------------------------
  Polymarket RTDS  vs  Struct Trades WS
------------------------------------------------------
Struct  : 6282 pending + 7034 confirmed events, 2634 unique tx
RTDS    : 8910 events, 2319 unique tx
Coverage: 2317 matched | 317 struct-only | 0 rtds-only

Struct confirmed  vs  RTDS
  struct first : 90.5%  (2514 trades)
  median      : +0.32s   mean +0.44s
  p25 / p75   : +0.12s / +0.82s
  best case   : +1.50s

Struct mempool    vs  RTDS
  mempool first : 100.0%  (2426 trades)
  median      : +2.66s   mean +2.67s
  p25 / p75   : +2.26s / +3.09s
  best case   : +4.99s

Coverage (RTDS trades as ground truth, trimmed)
  seen by Struct     : 100.0%  (2507 trades)
  caught in mempool  : 97.6%

Mempool reliability (did the pending tx confirm on-chain?)
  CLOB order fills   : 100.0%  (2497 trades)
  all pending types  : 99.3%  (2601 txs)
------------------------------------------------------
```

Positive latency means Struct surfaced the trade first. Numbers vary by market activity; the shape holds.

## Options

| Flag             | Default | Description                                                        |
| ---------------- | ------- | ------------------------------------------------------------------ |
| `--status`       | `all`   | Struct trade status: `pending`, `confirmed`, or `all`.             |
| `--duration-sec` | `120`   | Seconds to collect before summarising.                             |
| `--trim-sec`     | `12`    | Warm-up/cool-down seconds excluded from latency stats.             |
| `--trade-types`  | all     | Comma-separated, e.g. `OrderFilled,OrdersMatched`.                 |
| `--event-slug`   | —       | Scope both feeds to a single event.                                |
| `--market-slug`  | —       | Scope both feeds to a single market.                               |
| `--out <dir>`    | —       | Also write the full JSON summary to this directory.                |

```bash
STRUCT_API_KEY=sk_your_key npm run bench -- --duration-sec 180 --out ./out
```

## How it works

Struct's [`polymarket_trades`](https://docs.struct.to/websockets/rooms/trades) room takes a `status` filter. With `status: "all"`, a single subscription delivers a **pending** sighting (observed in the Polygon mempool, carrying `received_at`) and later a **confirmed** sighting (on-chain, carrying `block` and `confirmed_at`) for the same transaction hash. That gives both Struct paths from one socket.

Polymarket's RTDS `activity` topic (`trades` + `orders_matched`) is the public feed behind the trade tape on polymarket.com. Both feeds report the same on-chain `transactionHash`, which is the join key. For each hash the tool keeps the first sighting from each feed and diffs the arrival timestamps, all stamped on the same local clock so there is no cross-machine skew. The first and last `--trim-sec` seconds are dropped so socket warm-up and cool-down do not bias the medians.

## Learn more

- [Blog: Polymarket RTDS vs Struct Trades WS](https://www.struct.to/blog/polymarket-rtds-vs-struct-trades-ws) — the full benchmark write-up
- [Struct Trades WebSocket docs](https://docs.struct.to/websockets/rooms/trades)
- [Struct TypeScript SDK](https://www.npmjs.com/package/@structbuild/sdk)
- [Polymarket RTDS docs](https://docs.polymarket.com/market-data/websocket/rtds#real-time-data-socket)

## License

MIT
