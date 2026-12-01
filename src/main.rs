use std::{env, net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::{SecondsFormat, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{net::TcpListener, sync::Semaphore, time};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tower_http::cors::CorsLayer;

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 11200;
const DEFAULT_SYMBOL: &str = "BTCUSDT";
const DEFAULT_INTERVAL: &str = "1m";
const MAX_CAPTURE_SECONDS: f64 = 3600.0;
const MAX_CONCURRENT_CAPTURES: usize = 8;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct AppState {
    capture_slots: Arc<Semaphore>,
}

#[derive(Debug, Deserialize)]
struct CaptureQuery {
    symbol: Option<String>,
    interval: Option<String>,
}

#[derive(Serialize)]
struct CaptureResponse {
    ok: bool,
    source: &'static str,
    symbol: String,
    interval: String,
    requested_duration_seconds: f64,
    connected_at: String,
    started_at: String,
    finished_at: String,
    event_count: usize,
    events: Vec<Value>,
    note: &'static str,
}

#[derive(Serialize)]
struct ErrorResponse {
    ok: bool,
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
}

impl ErrorResponse {
    fn new(error: impl Into<String>) -> Self {
        Self { ok: false, error: error.into(), detail: None }
    }

    fn with_detail(error: impl Into<String>, detail: impl Into<String>) -> Self {
        Self { ok: false, error: error.into(), detail: Some(detail.into()) }
    }
}

async fn root() -> Json<Value> {
    Json(json!({
        "name": "Local Binance Candle Stream",
        "usage": "GET /get-stream-candles/unplug=5?symbol=BTCUSDT&interval=1m",
        "description": "Hold the request open for the requested number of seconds, then return every Binance kline update received during that window.",
        "limits": {
            "max_duration_seconds": MAX_CAPTURE_SECONDS,
            "max_concurrent_captures": MAX_CONCURRENT_CAPTURES
        },
        "defaults": { "symbol": DEFAULT_SYMBOL, "interval": DEFAULT_INTERVAL },
        "other_endpoints": { "health": "/health", "help": "/" }
    }))
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true, "service": "local-binance-candle-stream" }))
}

async fn capture(
    State(state): State<AppState>,
    Path(capture_spec): Path<String>,
    Query(query): Query<CaptureQuery>,
) -> Response {
    let Some(seconds) = capture_spec.strip_prefix("unplug=") else {
        return error_response(
            StatusCode::BAD_REQUEST,
            ErrorResponse::new("Path must be /get-stream-candles/unplug=<seconds>, for example /get-stream-candles/unplug=5"),
        );
    };
    let duration = match seconds.parse::<f64>() {
        Ok(value) if value.is_finite() && value > 0.0 && value <= MAX_CAPTURE_SECONDS => value,
        _ => {
            return error_response(
                StatusCode::BAD_REQUEST,
                ErrorResponse::new(format!(
                    "unplug must be greater than 0 and at most {MAX_CAPTURE_SECONDS} seconds"
                )),
            )
        }
    };

    let symbol = query.symbol.unwrap_or_else(|| DEFAULT_SYMBOL.to_string()).to_ascii_uppercase();
    if !(5..=20).contains(&symbol.len())
        || !symbol.bytes().all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            ErrorResponse::new("symbol must be 5-20 letters or digits, for example BTCUSDT"),
        );
    }

    let interval = query.interval.unwrap_or_else(|| DEFAULT_INTERVAL.to_string());
    if !is_supported_interval(&interval) {
        return error_response(
            StatusCode::BAD_REQUEST,
            ErrorResponse::new("Unsupported interval. Use a Binance Spot kline interval such as 1m, 5m, 1h, or 1d"),
        );
    }

    let _slot = match state.capture_slots.clone().try_acquire_owned() {
        Ok(slot) => slot,
        Err(_) => {
            return error_response(
                StatusCode::TOO_MANY_REQUESTS,
                ErrorResponse::new("All capture slots are busy; try again shortly"),
            )
        }
    };

    match capture_from_binance(duration, &symbol, &interval).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(CaptureError::Connect(error)) => error_response(
            StatusCode::BAD_GATEWAY,
            ErrorResponse::with_detail("Could not connect to Binance's public WebSocket stream", error),
        ),
        Err(CaptureError::Read(error)) => error_response(
            StatusCode::BAD_GATEWAY,
            ErrorResponse::with_detail("Error while reading Binance's public WebSocket stream", error),
        ),
    }
}

fn is_supported_interval(interval: &str) -> bool {
    matches!(interval, "1m" | "3m" | "5m" | "15m" | "30m" | "1h" | "2h" | "4h" | "6h" | "8h" | "12h" | "1d" | "3d" | "1w" | "1M")
}

fn error_response(status: StatusCode, error: ErrorResponse) -> Response {
    (status, Json(error)).into_response()
}

#[derive(Debug)]
enum CaptureError {
    Connect(String),
    Read(String),
}

fn iso_from_millis(value: &Value) -> Option<String> {
    let millis = value.as_i64()?;
    chrono::DateTime::<Utc>::from_timestamp_millis(millis)
        .map(|date| date.to_rfc3339_opts(SecondsFormat::Millis, true))
}

fn normalize_kline(message: &Value) -> Option<Value> {
    let data = message.get("data").unwrap_or(message);
    if data.get("e")?.as_str()? != "kline" {
        return None;
    }
    let kline = data.get("k")?;
    Some(json!({
        "event_time": data.get("E").and_then(iso_from_millis),
        "symbol": data.get("s").or_else(|| kline.get("s")),
        "interval": kline.get("i"),
        "candle": {
            "open_time": kline.get("t"),
            "open_time_utc": kline.get("t").and_then(iso_from_millis),
            "close_time": kline.get("T"),
            "close_time_utc": kline.get("T").and_then(iso_from_millis),
            "open": kline.get("o"),
            "high": kline.get("h"),
            "low": kline.get("l"),
            "close": kline.get("c"),
            "base_volume": kline.get("v"),
            "quote_volume": kline.get("q"),
            "trade_count": kline.get("n"),
            "taker_buy_base_volume": kline.get("V"),
            "taker_buy_quote_volume": kline.get("Q"),
            "is_closed": kline.get("x").and_then(Value::as_bool).unwrap_or(false)
        }
    }))
}

async fn capture_from_binance(
    duration_seconds: f64,
    symbol: &str,
    interval: &str,
) -> Result<CaptureResponse, CaptureError> {
    let stream_name = format!("{}@kline_{}", symbol.to_ascii_lowercase(), interval);
    let url = format!("wss://stream.binance.com:9443/ws/{stream_name}");
    let (mut socket, _) = time::timeout(CONNECT_TIMEOUT, connect_async(url.as_str()))
        .await
        .map_err(|_| CaptureError::Connect("connection timed out after 10 seconds".into()))?
        .map_err(|error| CaptureError::Connect(error.to_string()))?;

    let connected_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let deadline = time::Instant::now() + Duration::from_secs_f64(duration_seconds);
    let mut events = Vec::new();

    loop {
        let now = time::Instant::now();
        if now >= deadline {
            break;
        }
        let remaining = deadline - now;
        match time::timeout(remaining, socket.next()).await {
            Err(_) | Ok(None) => break,
            Ok(Some(Err(error))) => return Err(CaptureError::Read(error.to_string())),
            Ok(Some(Ok(Message::Text(text)))) => {
                if let Ok(message) = serde_json::from_str::<Value>(text.as_str()) {
                    if let Some(event) = normalize_kline(&message) {
                        events.push(event);
                    }
                }
            }
            Ok(Some(Ok(Message::Close(_)))) => break,
            Ok(Some(Ok(_))) => {}
        }
    }

    let finished_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let event_count = events.len();
    Ok(CaptureResponse {
        ok: true,
        source: "Binance Spot WebSocket (public; no API key)",
        symbol: symbol.to_string(),
        interval: interval.to_string(),
        requested_duration_seconds: duration_seconds,
        connected_at: connected_at.clone(),
        started_at: connected_at,
        finished_at,
        event_count,
        events,
        note: "Events are live kline updates, not one-second candles. Binance updates a candle as trades arrive; an interval with no trades may produce no updates.",
    })
}

fn parse_args() -> Result<SocketAddr, String> {
    let mut host = env::var("CANDLE_HOST").unwrap_or_else(|_| DEFAULT_HOST.to_string());
    let mut port = env::var("CANDLE_PORT")
        .ok()
        .map(|value| value.parse::<u16>().map_err(|_| "CANDLE_PORT must be a valid port number".to_string()))
        .transpose()?
        .unwrap_or(DEFAULT_PORT);

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--host" => host = args.next().ok_or("--host requires an address")?,
            "--port" => {
                port = args.next().ok_or("--port requires a number")?
                    .parse().map_err(|_| "--port must be a valid port number")?;
            }
            "--help" | "-h" => {
                println!("Local Binance candle-stream endpoint\n\nUsage: candle-stream [--host 127.0.0.1] [--port 11200]\n\nDefaults: CANDLE_HOST=127.0.0.1, CANDLE_PORT=11200");
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}; use --help")),
        }
    }
    format!("{host}:{port}").parse().map_err(|error| format!("invalid bind address: {error}"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = parse_args().map_err(std::io::Error::other)?;
    let state = AppState { capture_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_CAPTURES)) };
    let app = Router::new()
        .route("/", get(root))
        .route("/help", get(root))
        .route("/health", get(health))
        .route("/get-stream-candles/{capture_spec}", get(capture))
        .with_state(state)
        .layer(CorsLayer::permissive());

    let listener = TcpListener::bind(address).await?;
    println!("Local Binance candle stream listening at http://{address}");
    println!("Example: http://127.0.0.1:{}/get-stream-candles/unplug=5", address.port());
    axum::serve(listener, app).with_graceful_shutdown(shutdown_signal()).await?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    println!("\nStopping candle stream server...");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_supported_intervals() {
        for interval in ["1m", "5m", "1h", "1d", "1M"] {
            assert!(is_supported_interval(interval));
        }
        assert!(!is_supported_interval("1s"));
        assert!(!is_supported_interval("not-an-interval"));
    }

    #[test]
    fn normalizes_binance_kline_payload_and_preserves_decimal_strings() {
        let payload = json!({
            "stream": "btcusdt@kline_1m",
            "data": {
                "e": "kline", "E": 1700000000000_i64, "s": "BTCUSDT",
                "k": {
                    "t": 1699999980000_i64, "T": 1700000039999_i64, "s": "BTCUSDT", "i": "1m",
                    "o": "1.00000001", "c": "2.0", "h": "2.0", "l": "1.0", "v": "3.0",
                    "q": "4.0", "n": 8, "V": "1.5", "Q": "2.5", "x": false
                }
            }
        });
        let event = normalize_kline(&payload).expect("kline event should normalize");
        assert_eq!(event["symbol"], "BTCUSDT");
        assert_eq!(event["interval"], "1m");
        assert_eq!(event["candle"]["open"], "1.00000001");
        assert_eq!(event["candle"]["is_closed"], false);
        assert_eq!(event["candle"]["open_time_utc"], "2023-11-14T22:13:00.000Z");
    }

    #[test]
    fn ignores_non_kline_messages() {
        assert!(normalize_kline(&json!({"data": {"e": "trade"}})).is_none());
    }
}
