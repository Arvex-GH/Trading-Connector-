# Candle

Candle is a small local app for requesting public Binance Spot candle updates and seeing what was requested in a clean browser dashboard. The service and stream handling are written in Rust. The dashboard is served directly by the app—there is no separate frontend build step.

## Requirements

- Rust toolchain with Cargo (install via [rustup](https://rustup.rs/)).
- Outbound network access from the host to Binance at `wss://stream.binance.com:9443` for candle captures.

## Build and run

From the repository directory:

```bash
cargo run --release
```

The server listens on `127.0.0.1:11200` by default. Open **http://127.0.0.1:11200** in a browser to view the activity dashboard. Use the theme control to switch between light and dark modes. Stop the service with Ctrl+C.

Build a standalone executable with:

```bash
cargo build --release
```

The binary is `target/release/candle-stream` (Windows: `target\release\candle-stream.exe`). Copy it to a compatible computer with Internet access; no Python runtime is needed. To change the bind address or port, use flags or environment variables:

```bash
cargo run --release -- --host 127.0.0.1 --port 11200
# or set CANDLE_HOST and CANDLE_PORT
```

Binding to `0.0.0.0` exposes the service to other devices on the network. Do that only on a trusted network; this app does not have authentication.

## Request candle data

The dashboard at `/` shows recent requests in a human-readable format. It refreshes automatically, shows whether each request is in progress or complete, and displays the requested symbol, interval, capture length, returned update count, and request time. The dashboard has no chart. Recent activity is held in memory (up to 100 requests) and clears when the app stops.

A local program or AI tool requests candle data with the HTTP endpoint:

```text
GET /get-stream-candles/unplug=5
```

That example captures for five seconds. Defaults are `BTCUSDT` and the `1m` Binance candle interval. Both can be changed:

```text
GET /get-stream-candles/unplug=10?symbol=ETHUSDT&interval=1m
```

For example, a local tool can call it using `fetch`:

```js
const response = await fetch(
  "http://127.0.0.1:11200/get-stream-candles/unplug=5?symbol=BTCUSDT&interval=1m",
  { signal: AbortSignal.timeout(15_000) }
);
if (!response.ok) throw new Error(`Candle request failed: ${response.status}`);
const capture = await response.json();
console.log(capture.events);
```

The data endpoint returns JSON with capture times, an `event_count`, and an `events` array. Each event contains a candle snapshot with open/high/low/close, volumes, trade count, close status, and exchange event time. Price and volume values are strings to preserve decimal precision. `unplug` accepts positive whole or decimal seconds up to one hour. The HTTP request stays open for that capture duration after Binance connects; set the caller's timeout accordingly.

## Other endpoints

- `GET /` — browser dashboard.
- `GET /api/activity` — recent request activity used by the dashboard.
- `GET /health` — service health check; does not contact Binance.

At most eight candle captures run concurrently. Additional capture requests receive HTTP 429; invalid parameters return HTTP 400 and upstream failures return HTTP 502. CORS is enabled for local browser-based tools.

## Candle feed notes

Binance's Spot WebSocket sends live updates to the current candle, usually about every two seconds while trades are occurring. These are not one-second candles or individual trades. A quiet market may produce few or no updates in a short capture, and the app does not backfill updates from before the WebSocket connects. Candle is read-only: it does not keep market history or place orders.
