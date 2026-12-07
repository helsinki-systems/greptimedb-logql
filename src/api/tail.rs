//! `/loki/api/v1/tail`: live tailing over a websocket, as Grafana's Explore "Live" mode uses it.
//!
//! GreptimeDB can't push new rows, so each tail polls it every `--tail-poll-interval`. Shippers
//! like Promtail send in batches, so lines show up after later ones were already sent: every
//! poll re-reads the last [`LATE_NS`] and skips the lines it sent before.

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash as _, Hasher as _},
    sync::Arc,
    time::Duration,
};

use axum::{
    body::Bytes,
    extract::{
        State, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket, close_code, rejection::WebSocketUpgradeRejection},
    },
    http::HeaderMap,
    response::{IntoResponse as _, Response},
};
use tokio::{
    sync::Semaphore,
    time::{self, MissedTickBehavior},
};

use super::{
    ApiError,
    handlers::{categorize, limit},
    params::{Params, now_ns},
    response,
};
use crate::{
    engine::{Direction, Engine, Entry, Prepared, TimeRange, line::LogLine},
    logql::ast::LogExpr,
};

const SEC_NS: i64 = 1_000_000_000;
/// How long after its timestamp a line may arrive and still be sent.
const LATE_NS: i64 = 10 * SEC_NS;
/// Loki's limit for `delay_for`, in seconds.
const MAX_DELAY_FOR: i64 = 5;
/// Websocket close reasons are capped at 123 bytes.
const MAX_REASON: usize = 123;

/// State of the `/tail` route: the engine and a permit per allowed concurrent tail.
#[derive(Debug, Clone)]
pub(super) struct Tails {
    engine: Engine,
    slots: Arc<Semaphore>,
}

impl Tails {
    pub(super) fn new(engine: Engine) -> Self {
        let permits = engine.limits.max_tails.min(Semaphore::MAX_PERMITS);
        let slots = Arc::new(Semaphore::new(permits));
        Self { engine, slots }
    }
}

/// Loki's tail parameters: `query` (a log query), `limit` (lines of history, and most lines per
/// message), `start` (history start, default an hour ago) and `delay_for` (seconds, at most 5).
/// Invalid ones fail the request before the upgrade, like Loki.
pub(super) async fn tail(
    State(tails): State<Tails>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
    headers: HeaderMap,
    params: Params,
) -> Result<Response, ApiError> {
    let log = params.log_query()?;
    let limit = limit(&tails.engine, &params)?;
    let now = now_ns();
    let start_ns = params.time("start", now.saturating_sub(3600 * SEC_NS))?;
    let delay_ns = match params.get("delay_for") {
        None => 0,
        Some(v) => match v.parse::<i64>() {
            Ok(secs) if secs > MAX_DELAY_FOR => {
                return Err(ApiError::BadRequest(format!(
                    "delay_for can't be greater than {MAX_DELAY_FOR}"
                )));
            }
            Ok(secs) if secs >= 0 => secs * SEC_NS,
            _ => {
                return Err(ApiError::BadRequest(format!(
                    "invalid parameter \"delay_for\": cannot parse {v:?} as a number of seconds"
                )));
            }
        },
    };
    let ws = match ws {
        Ok(ws) => ws,
        Err(rejection) => return Ok(rejection.into_response()),
    };
    let categorize = categorize(&headers);
    let query = params.get("query").unwrap_or_default().to_owned();
    // Taken before the upgrade so the count is exact; refused tails get a close frame like Loki.
    let permit = Arc::clone(&tails.slots).try_acquire_owned().ok();
    Ok(ws.on_upgrade(move |mut socket| async move {
        let tail = Tail {
            engine: &tails.engine,
            log: &log,
            limit,
            start_ns,
            delay_ns,
            categorize,
        };
        let result = match permit {
            Some(_permit) => {
                tracing::info!(query, "tail started");
                let result = tail.run(&mut socket).await;
                tracing::info!(query, "tail ended");
                result
            }
            None => Err(format!(
                "max concurrent tail requests limit exceeded ({})",
                tails.engine.limits.max_tails
            )),
        };
        if let Err(reason) = result {
            tracing::warn!(query, "tail failed: {reason}");
            let frame = CloseFrame {
                code: close_code::ERROR,
                reason: truncate(&reason, MAX_REASON).into(),
            };
            // The client may be gone already.
            let _ = socket.send(Message::Close(Some(frame))).await;
        }
    }))
}

struct Tail<'a> {
    engine: &'a Engine,
    log: &'a LogExpr,
    limit: usize,
    start_ns: i64,
    delay_ns: i64,
    categorize: bool,
}

impl Tail<'_> {
    /// Sends the newest `limit` lines since `start`, then polls for new ones until the client
    /// leaves. `Err` is the reason to close the socket with.
    async fn run(&self, socket: &mut WebSocket) -> Result<(), String> {
        let query = Prepared::new(self.log).map_err(|e| e.to_string())?;
        let mut window = Window::new(self.start_ns);
        let to_ns = now_ns().saturating_sub(self.delay_ns);
        let range = TimeRange {
            start_ns: self.start_ns.min(to_ns),
            end_ns: to_ns,
        };
        let mut history = self
            .engine
            .lines(&query, range, Direction::Backward, self.limit, |l| {
                window.is_new(l)
            })
            .await
            .map_err(|e| e.to_string())?;
        history.reverse();
        let cut = history.first().filter(|_| history.len() == self.limit);
        window.sent_history(to_ns, cut.map(|l| l.ts_ns));
        if !self.send(socket, history).await {
            return Ok(());
        }

        let max_entries = self.engine.limits.max_entries;
        // `interval` panics on zero.
        let poll = self.engine.limits.tail_poll_interval;
        let mut ticker = time::interval(poll.max(Duration::from_millis(1)));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                msg = socket.recv() => match msg {
                    // Pings are answered by the websocket library; other messages are ignored.
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return Ok(()),
                    Some(Ok(_)) => {}
                },
                _ = ticker.tick() => {
                    let range = window.range(now_ns().saturating_sub(self.delay_ns));
                    let lines = self
                        .engine
                        .lines(&query, range, Direction::Forward, max_entries, |l| {
                            window.is_new(l)
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    let cut = lines.last().filter(|_| lines.len() == max_entries);
                    window.polled(range, cut.map(|l| l.ts_ns));
                    // An empty poll pings instead, which keeps proxies from timing out the
                    // connection and notices clients that went away.
                    let sent = if lines.is_empty() {
                        socket.send(Message::Ping(Bytes::new())).await.is_ok()
                    } else {
                        self.send(socket, lines).await
                    };
                    if !sent {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Sends `lines` in messages of at most `limit` lines; `false` if the client is gone.
    async fn send(&self, socket: &mut WebSocket, lines: Vec<LogLine>) -> bool {
        let entries: Vec<_> = lines
            .into_iter()
            .map(|l| {
                let entry = Entry {
                    ts_ns: l.ts_ns,
                    line: l.line,
                    metadata: l.metadata,
                    parsed: l.parsed,
                };
                (l.stream, entry)
            })
            .collect();
        for chunk in entries.chunks(self.limit.max(1)) {
            let msg = match response::tail(chunk, self.categorize) {
                Ok(msg) => msg,
                Err(e) => {
                    tracing::error!("failed to encode tail message: {e}");
                    return false;
                }
            };
            if socket.send(Message::Text(msg.into())).await.is_err() {
                return false;
            }
        }
        true
    }
}

/// Which time range the next poll reads, and which lines in it were sent already.
#[derive(Debug, Default)]
struct Window {
    /// Start of the next range; never moves back
    from_ns: i64,
    /// Where the last poll stopped: its end, or its last line if it hit the limit
    resume_ns: i64,
    /// Lines sent at or after `from_ns` by (timestamp, hash), and how many of each: identical
    /// lines are rare but real
    sent: HashMap<(i64, u64), u32>,
    /// The same, counted during the current poll
    polled: HashMap<(i64, u64), u32>,
}

impl Window {
    fn new(start_ns: i64) -> Self {
        Self {
            from_ns: start_ns,
            resume_ns: start_ns,
            ..Self::default()
        }
    }

    /// After the history up to `to_ns`; `cut` is its oldest line if `limit` cut it off, so
    /// older lines aren't sent later.
    fn sent_history(&mut self, to_ns: i64, cut: Option<i64>) {
        self.resume_ns = to_ns;
        if let Some(ts) = cut {
            self.from_ns = self.from_ns.max(ts.saturating_add(1));
        }
    }

    /// The range to poll up to `to_ns`: the last `LATE_NS`, or from where the last poll stopped
    /// if that is earlier.
    fn range(&mut self, to_ns: i64) -> TimeRange {
        let from_ns = self
            .resume_ns
            .min(to_ns.saturating_sub(LATE_NS))
            .max(self.from_ns);
        self.from_ns = from_ns;
        self.sent.retain(|&(ts, _), _| ts >= from_ns);
        self.polled.clear();
        TimeRange {
            start_ns: from_ns,
            end_ns: to_ns.max(from_ns),
        }
    }

    /// After polling `range`; `cut` is the last line if the poll hit its limit.
    fn polled(&mut self, range: TimeRange, cut: Option<i64>) {
        self.resume_ns = cut.unwrap_or(range.end_ns);
    }

    /// Whether `line` wasn't sent yet; if so it counts as sent from now on.
    fn is_new(&mut self, line: &LogLine) -> bool {
        let mut h = DefaultHasher::new();
        line.hash(&mut h);
        let key = (line.ts_ns, h.finish());
        let seen = self.polled.entry(key).or_default();
        *seen += 1;
        let sent = self.sent.entry(key).or_default();
        if *seen > *sent {
            *sent = *seen;
            true
        } else {
            false
        }
    }
}

/// `s` cut to at most `max` bytes, on a char boundary.
fn truncate(s: &str, max: usize) -> &str {
    let mut end = s.len().min(max);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(ts_s: i64, text: &str) -> LogLine {
        LogLine {
            ts_ns: ts_s * SEC_NS,
            line: text.into(),
            stream: [("job".to_owned(), "a".to_owned())].into(),
            ..LogLine::default()
        }
    }

    /// Polls `lines` (what the database holds in the range) at `to_s`; returns what's new.
    fn poll<'a>(w: &mut Window, to_s: i64, lines: &[&'a LogLine]) -> (TimeRange, Vec<&'a str>) {
        let range = w.range(to_s * SEC_NS);
        let new = lines
            .iter()
            .filter(|l| (range.start_ns..range.end_ns).contains(&l.ts_ns))
            .filter(|l| w.is_new(l))
            .map(|l| l.line.as_str())
            .collect();
        w.polled(range, None);
        (range, new)
    }

    #[test]
    fn late_lines_are_sent_once() {
        let mut w = Window::new(0);
        w.sent_history(100 * SEC_NS, None);
        let (a, b, late, c) = (
            line(100, "a"),
            line(101, "b"),
            line(99, "late"),
            line(105, "c"),
        );

        let (range, new) = poll(&mut w, 102, &[&a, &b]);
        assert_eq!((range.start_ns, range.end_ns), (92 * SEC_NS, 102 * SEC_NS));
        assert_eq!(new, ["a", "b"]);
        // `late` shows up after `b` was sent, but still within the window.
        assert_eq!(poll(&mut w, 103, &[&late, &a, &b]).1, ["late"]);
        assert_eq!(poll(&mut w, 106, &[&late, &a, &b, &c]).1, ["c"]);
        // Past the window, old lines are forgotten.
        assert_eq!(poll(&mut w, 200, &[&c]).1, Vec::<&str>::new());
        assert!(w.sent.is_empty());
    }

    #[test]
    fn identical_lines_count() {
        let mut w = Window::new(0);
        let a = line(10, "a");
        assert_eq!(poll(&mut w, 11, &[&a]).1, ["a"]);
        assert_eq!(poll(&mut w, 12, &[&a, &a]).1, ["a"]);
        assert_eq!(poll(&mut w, 13, &[&a, &a]).1, Vec::<&str>::new());
    }

    #[test]
    fn ranges() {
        // A cut-off history moves the start past its oldest line.
        let mut w = Window::new(0);
        w.sent_history(100 * SEC_NS, Some(95 * SEC_NS));
        assert_eq!(w.range(101 * SEC_NS).start_ns, 95 * SEC_NS + 1);

        // After a long gap the range still starts where the last poll ended...
        let mut w = Window::new(0);
        w.sent_history(100 * SEC_NS, None);
        assert_eq!(w.range(130 * SEC_NS).start_ns, 100 * SEC_NS);
        // ...or at the last line of a poll that hit the limit.
        let range = w.range(131 * SEC_NS);
        w.polled(range, Some(105 * SEC_NS));
        assert_eq!(w.range(140 * SEC_NS).start_ns, 105 * SEC_NS);
        // A clock going back doesn't move the start back.
        let range = w.range(50 * SEC_NS);
        assert_eq!((range.start_ns, range.end_ns), (105 * SEC_NS, 105 * SEC_NS));
    }

    #[test]
    fn truncates_on_char_boundary() {
        assert_eq!(truncate("abc", 5), "abc");
        assert_eq!(truncate("aé", 2), "a");
    }
}
