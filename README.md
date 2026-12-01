# Local Binance Candle Stream (Rust prototype)

A small local HTTP service for an AI agent or another local program. It connects to Binance's **public Spot WebSocket API** (no Binance account or API key) and returns each candle update received during a requested time window. The service and stream handling are implemented in Rust; Tokio keeps the HTTP server and WebSocket captures asynchronous, with no per-capture OS thread.

## Requirements

- Rust toolchain with Cargo (install via [rustup](https://rustup.rs/)).
- Outbound network access from the host to Binance at `wss://stream.binance.com:9443`.

## Build and run

From the repository directory:

```bash
cargo run --release
```

The first build downloads Rust dependencies; subsequent launches reuse the build. The server binds to `127.0.0.1:11200` by default. Stop with Ctrl+C.

To build a standalone executable:

```bash
cargo build --release
```

The binary is `target/release/candle-stream` (Windows: `target\release\candle-stream.exe`). Copy that executable to another computer with a compatible operating system/CPU and Internet access; no Python runtime is needed. For a different target platform, compile with that platform's Rust target/toolchain.

You can set the bind address and port using flags or environment variables:

```bash
cargo run --release -- --host 127.0.0.1 --port 11200
# or set CANDLE_HOST and CANDLE_PORT
```

Binding to `0.0.0.0` exposes the service to other devices on the network. Do so only on a trusted network: this prototype has no authentication.

## Call the endpoint

```bash
curl 'http://127.0.0.1:11200/get-stream-candles/unplug=5'
```

Default market is `BTCUSDT`, with Binance kline interval `1m`. Select another symbol and interval with query parameters:

```text
GET /get-stream-candles/unplug=10?symbol=ETHUSDT&interval=1m
```

A local AI tool can use `fetch`:

```js
const response = await fetch(
  "http://127.0.0.1:11200/get-stream-candles/unplug=5?symbol=BTCUSDT&interval=1m",
  { signal: AbortSignal.timeout(15_000) } // allow a little extra time for setup
);
if (!response.ok) throw new Error(`Candle stream failed: ${response.status}`);
const capture = await response.json();
console.log(capture.events); // all updates received in the capture window
```

`unplug` accepts positive whole or decimal seconds, up to one hour. Supported Binance Spot kline intervals include `1m`, `5m`, `1h`, and `1d`. The HTTP request remains open for the requested capture duration after the WebSocket connects. Set the calling client's timeout longer than the capture window plus connection setup.

Other endpoints:

- `GET /` or `GET /help` — usage and limits.
- `GET /health` — lightweight health check; does not contact Binance.

## Response and stream behavior

Successful calls return JSON with `symbol`, `interval`, capture timestamps, `event_count`, and an `events` array. Each event contains the exchange timestamp and a candle snapshot with open/high/low/close, volumes, trade count, and whether the candle is closed. Prices and volumes remain strings to preserve exchange precision; exchange timestamps are milliseconds since Unix epoch, with UTC ISO timestamps also included.

These are live kline updates, **not one-second candles**. Binance normally pushes updates about every two seconds while trades arrive. Quiet markets may yield fewer updates or none during a short capture. The endpoint does not backfill data from before the WebSocket connects. Maximum capture duration is 3,600 seconds; at most eight captures run concurrently (additional calls receive HTTP 429). Invalid input returns HTTP 400 and upstream failures return HTTP 502. CORS is enabled for local browser-based AI tools.

## Prototype boundary

This is a read-only market-data stream, not an order execution connector. It stores no history and cannot place orders. The host needs Internet access to Binance. Treat returned market data as untrusted external input, and apply caller-side timeouts and risk controls.
