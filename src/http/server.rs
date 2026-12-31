//! Minimal blocking HTTP helpers used by cutex's local service endpoints.

use std::collections::HashMap;
use std::fmt;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpStream;
use std::time::{Duration, Instant};

use anyhow::Context;
use crate::management::v2::control_timing::http::{self as timing, Phase as HttpPhase};
use serde_json::Value;

/// No-progress budget for an ordinary response; also the default socket write
/// timeout for management's streaming responses.
pub const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Probe between complete SSE frames without consuming request bytes. Only the
/// response thread may use the socket while this briefly changes its mode.
/// FIN alone can be a legal HTTP send-half-close: try one SSE blank-line byte,
/// not a disconnect verdict. A fully closed peer eventually resets/refuses that
/// write. One byte avoids partial comment/frame corruption on WouldBlock.
pub fn stream_disconnected(stream: &TcpStream) -> std::io::Result<bool> {
    stream.set_nonblocking(true)?;
    let result = match stream.peek(&mut [0_u8; 1]) {
        Ok(0) => (&*stream).write(b"\n"),
        other => other,
    };
    // Both peek and the half-close probe are nonblocking. Restore normal I/O
    // even on error and preserve the caller's existing read/write timeouts.
    stream.set_nonblocking(false)?;
    match result {
        Ok(0) => Ok(true),
        Ok(_) => Ok(false),
        Err(error) if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted) => Ok(false),
        Err(error) if matches!(error.kind(), std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::NotConnected | std::io::ErrorKind::BrokenPipe) => Ok(true),
        Err(error) => Err(error),
    }
}

#[derive(Debug)]
pub struct SimpleHttpRequest {
    pub method: String,
    pub path: String,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub struct HttpRequestBodyTooLarge {
    pub method: String,
    pub path: String,
    pub content_length: usize,
    pub limit: usize,
}

impl fmt::Display for HttpRequestBodyTooLarge {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "HTTP request body is {} bytes, exceeding the {} byte limit",
            self.content_length, self.limit
        )
    }
}

impl std::error::Error for HttpRequestBodyTooLarge {}

pub fn read_simple_http_request(stream: &mut TcpStream) -> anyhow::Result<SimpleHttpRequest> {
    read_simple_http_request_with_body_limit(stream, 1024 * 1024)
}

pub fn read_simple_http_request_with_body_limit(
    stream: &mut TcpStream,
    body_limit: usize,
) -> anyhow::Result<SimpleHttpRequest> {
    let mut buffer = Vec::new();
    read_next_http_request(stream, &mut buffer, body_limit, None)?
        .ok_or_else(|| anyhow::anyhow!("Connection closed before HTTP headers"))
}

/// Read one request from a connection that may carry several (keep-alive).
/// `buffer` holds bytes already read past the previous request and keeps any
/// bytes read past this one. With `idle_timeout`, waiting for the first byte
/// of a request may take that long, and a close or timeout before any byte
/// arrives returns `Ok(None)`.
pub fn read_next_http_request(
    stream: &mut TcpStream,
    buffer: &mut Vec<u8>,
    body_limit: usize,
    idle_timeout: Option<Duration>,
) -> anyhow::Result<Option<SimpleHttpRequest>> {
    read_next_http_head(stream, buffer, idle_timeout)?
        .map(|head| head.read_body(stream, buffer, body_limit))
        .transpose()
}

pub(crate) struct HttpRequestHead {
    // First available bytes, never the preceding idle keep-alive interval.
    pub started: Instant,
    pub request: SimpleHttpRequest,
    pub content_length: usize,
    pub strict_framing: bool,
    pub header_bytes: usize,
    valid_content_length: bool,
}

pub(crate) fn read_next_http_head(
    stream: &mut TcpStream,
    buffer: &mut Vec<u8>,
    idle_timeout: Option<Duration>,
) -> anyhow::Result<Option<HttpRequestHead>> {
    let request_timeout = Some(Duration::from_secs(5));
    let mut started = Instant::now();
    let header_end = loop {
        if let Some(pos) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        if buffer.len() > 1024 * 1024 {
            anyhow::bail!("HTTP request headers are too large");
        }
        let waiting_for_first_byte = buffer.is_empty() && idle_timeout.is_some();
        stream
            .set_read_timeout(if waiting_for_first_byte {
                idle_timeout
            } else {
                request_timeout
            })
            .ok();
        let mut chunk = [0_u8; 4096];
        let n = match stream.read(&mut chunk) {
            Ok(n) => n,
            Err(error)
                if waiting_for_first_byte
                    && matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock
                            | std::io::ErrorKind::TimedOut
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                    ) =>
            {
                return Ok(None)
            }
            Err(error) => return Err(error).context("Failed to read HTTP request"),
        };
        if n == 0 {
            if waiting_for_first_byte {
                return Ok(None);
            }
            anyhow::bail!("Connection closed before HTTP headers");
        }
        if buffer.is_empty() { started = Instant::now(); }
        buffer.extend_from_slice(&chunk[..n]);
    };
    stream.set_read_timeout(request_timeout).ok();

    let headers_text = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = headers_text.lines();
    let request_line = lines
        .next()
        .ok_or_else(|| anyhow::anyhow!("Missing HTTP request line"))?;
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("Missing HTTP method"))?
        .to_string();
    let path = request_parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("Missing HTTP path"))?
        .to_string();
    let mut headers = HashMap::new();
    let mut strict_framing = request_parts.next() == Some("HTTP/1.1")
        && request_parts.next().is_none();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((key, value)) = line.split_once(':') {
            let name = key.trim().to_ascii_lowercase();
            let single = matches!(name.as_str(),
                "content-length" | "authorization" | "content-type" | "x-cutex-chunk-sha256" | "expect");
            strict_framing &= key == key.trim() && name != "transfer-encoding";
            let previous = headers.insert(name, value.trim().to_string());
            if single && previous.is_some() {
                strict_framing = false;
            }
        } else {
            strict_framing = false;
        }
    }
    let length = headers
        .get("content-length")
        .map(|value| value.parse::<usize>())
        .transpose();
    let valid_content_length = length.is_ok();
    let content_length = length.unwrap_or_default().unwrap_or_default();
    buffer.drain(..header_end);
    Ok(Some(HttpRequestHead {
        started,
        request: SimpleHttpRequest { method, path, headers, body: Vec::new() },
        content_length,
        strict_framing: strict_framing && valid_content_length,
        header_bytes: header_end,
        valid_content_length,
    }))
}

impl HttpRequestHead {
    pub(crate) fn read_body(
        mut self,
        stream: &mut TcpStream,
        buffer: &mut Vec<u8>,
        body_limit: usize,
    ) -> anyhow::Result<SimpleHttpRequest> {
        anyhow::ensure!(self.valid_content_length, "Invalid HTTP Content-Length");
        if self.content_length > body_limit {
            return Err(HttpRequestBodyTooLarge {
                method: self.request.method,
                path: self.request.path,
                content_length: self.content_length,
                limit: body_limit,
            }.into());
        }
        while buffer.len() < self.content_length {
            let mut chunk = [0_u8; 4096];
            let n = stream.read(&mut chunk).context("Failed to read HTTP body")?;
            if n == 0 {
                anyhow::bail!("Connection closed before HTTP body");
            }
            buffer.extend_from_slice(&chunk[..n]);
        }
        self.request.body = buffer[..self.content_length].to_vec();
        buffer.drain(..self.content_length);
        Ok(self.request)
    }
}

/// Per-connection response behaviour, set by a server loop that supports
/// keep-alive and CORS (the Management listeners). Other servers never set
/// it, so their responses keep `Connection: close`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum KeepAlive {
    /// Close after the response (default).
    #[default]
    Off,
    /// The next `write_http_response` may keep the connection open.
    Requested,
    /// A complete, length-delimited response was written and the
    /// connection stays open for the next request.
    Kept,
}

thread_local! {
    static KEEP_ALIVE: std::cell::Cell<KeepAlive> = const { std::cell::Cell::new(KeepAlive::Off) };
    static EXTRA_RESPONSE_HEADERS: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

pub fn set_keep_alive(state: KeepAlive) {
    KEEP_ALIVE.with(|cell| cell.set(state));
}

pub fn keep_alive() -> KeepAlive {
    KEEP_ALIVE.with(std::cell::Cell::get)
}

/// Headers (each line ending in `\r\n`) added to every response written on
/// this thread until replaced, e.g. CORS headers.
pub fn set_extra_response_headers(headers: String) {
    EXTRA_RESPONSE_HEADERS.with(|cell| *cell.borrow_mut() = headers);
}

pub fn extra_response_headers() -> String {
    EXTRA_RESPONSE_HEADERS.with(|cell| cell.borrow().clone())
}

/// End request latency at a successfully flushed handshake. The stream
/// can then stay open indefinitely without contributing idle time.
pub(crate) fn write_sse_head(stream: &mut impl Write, head: &[u8]) -> std::io::Result<()> {
    timing::phase(HttpPhase::Write);
    stream.write_all(head)?;
    stream.flush()?;
    timing::sse_ready();
    Ok(())
}

/// Status line and headers of a `text/event-stream` response.
pub fn sse_response_head() -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n{}Connection: keep-alive\r\n\r\n",
        extra_response_headers()
    )
}

pub fn require_bridge_token(
    request: &SimpleHttpRequest,
    token: Option<&str>,
) -> anyhow::Result<()> {
    require_service_bridge_token(request, token, "desktop notify")
}

pub fn require_service_bridge_token(
    request: &SimpleHttpRequest,
    token: Option<&str>,
    service: &str,
) -> anyhow::Result<()> {
    let Some(token) = token.filter(|token| !token.is_empty()) else {
        return Ok(());
    };
    let expected = format!("Bearer {token}");
    let actual = request
        .headers
        .get("authorization")
        .map(String::as_str)
        .unwrap_or("");
    if actual != expected {
        anyhow::bail!("Unauthorized {service} request");
    }
    Ok(())
}

thread_local! {
    static ACCEPT_GZIP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// JSON bodies at least this large are gzipped when the client accepts it.
pub const GZIP_MIN_BYTES: usize = 1024;

/// Whether the current request's client accepts gzip (set per request by the
/// Management server; responses on this thread honour it).
pub fn set_accept_gzip(accept: bool) {
    ACCEPT_GZIP.with(|cell| cell.set(accept));
}

/// `Accept-Encoding` lists `gzip` (or `*`) without `q=0`.
pub fn accepts_gzip(header: Option<&str>) -> bool {
    header.is_some_and(|header| {
        header.split(',').any(|part| {
            let mut fields = part.split(';').map(str::trim);
            let coding = fields.next().unwrap_or_default().to_ascii_lowercase();
            let refused = fields.any(|param| {
                param
                    .strip_prefix("q=")
                    .and_then(|q| q.trim().parse::<f32>().ok())
                    .is_some_and(|q| q <= 0.0)
            });
            (coding == "gzip" || coding == "*") && !refused
        })
    })
}

pub fn gzip_bytes(body: &[u8]) -> std::io::Result<Vec<u8>> {
    use flate2::write::GzEncoder;
    let mut encoder = GzEncoder::new(Vec::with_capacity(body.len() / 4), flate2::Compression::fast());
    encoder.write_all(body)?;
    encoder.finish()
}

pub fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
) -> anyhow::Result<()> {
    let keep = keep_alive() == KeepAlive::Requested;
    timing::phase(HttpPhase::Encode);
    let compressed = if ACCEPT_GZIP.with(|cell| cell.get())
        && content_type.starts_with("application/json")
        && body.len() >= GZIP_MIN_BYTES
    {
        gzip_bytes(body).ok()
    } else {
        None
    };
    let (body, encoding) = match &compressed {
        Some(gzipped) => (gzipped.as_slice(), "Content-Encoding: gzip\r\nVary: Accept-Encoding\r\n"),
        None => (body, ""),
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{encoding}{}Connection: {}\r\n\r\n",
        body.len(),
        extra_response_headers(),
        if keep { "keep-alive" } else { "close" },
    );
    // The body is built: socket delivery must not retain native-reader capacity.
    crate::management::v2::control_capacity::response_body_ready();
    timing::phase(HttpPhase::Write);
    if let Err(error) = write_response_parts(stream, &[response.as_bytes(), body], RESPONSE_WRITE_TIMEOUT) {
        close_after_response(stream);
        return Err(error).context("Failed to write HTTP response");
    }
    timing::response(status);
    if keep {
        set_keep_alive(KeepAlive::Kept);
        stream.flush().ok();
    } else {
        close_after_response(stream);
    }
    Ok(())
}

pub(crate) fn write_http_head_response(
    stream: &mut TcpStream, status: u16, reason: &str, content_type: &str, length: usize,
) -> anyhow::Result<()> {
    let keep = keep_alive() == KeepAlive::Requested;
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {length}\r\n{}Connection: {}\r\n\r\n",
        extra_response_headers(), if keep { "keep-alive" } else { "close" },
    );
    crate::management::v2::control_capacity::response_body_ready();
    timing::phase(HttpPhase::Write);
    if let Err(error) = write_response_parts(stream, &[response.as_bytes()], RESPONSE_WRITE_TIMEOUT) {
        close_after_response(stream);
        return Err(error).context("Failed to write HTTP response");
    }
    timing::response(status);
    if keep {
        set_keep_alive(KeepAlive::Kept);
    } else {
        close_after_response(stream);
    }
    Ok(())
}

pub(crate) fn write_response_parts(stream: &mut TcpStream, parts: &[&[u8]], budget: Duration) -> std::io::Result<()> {
    write_response_parts_clock(stream, parts, budget, Instant::now)
}

/// Streaming responses can enforce a policy across every write/retry rather
/// than resetting a whole-transfer budget for each buffer.
pub(crate) fn write_response_parts_checked(
    stream: &mut TcpStream,
    parts: &[&[u8]],
    budget: Duration,
    progress: impl FnMut(usize) -> std::io::Result<()>,
) -> std::io::Result<()> {
    write_response_parts_checked_clock(stream, parts, budget, Instant::now, progress)
}

fn write_response_parts_clock(stream: &mut TcpStream, parts: &[&[u8]], budget: Duration, now: impl FnMut() -> Instant) -> std::io::Result<()> {
    write_response_parts_checked_clock(stream, parts, budget, now, |_| Ok(()))
}

fn write_response_parts_checked_clock(
    stream: &mut TcpStream,
    parts: &[&[u8]],
    budget: Duration,
    mut now: impl FnMut() -> Instant,
    mut progress: impl FnMut(usize) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let previous = stream.write_timeout()?;
    let stall = previous.map_or(budget, |timeout| timeout.min(budget));
    let mut last_progress = now();
    // A timed-out blocking send leaves a Winsock socket indeterminate. Use
    // nonblocking sends so WouldBlock is retryable and progress is measurable.
    stream.set_nonblocking(true)?;
    let result = (|| {
        for part in parts {
            let mut remaining = *part;
            while !remaining.is_empty() {
                progress(0)?;
                if now().duration_since(last_progress) >= stall {
                    return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP response write deadline expired"));
                }
                match stream.write(&remaining[..remaining.len().min(16 * 1024)]) {
                    Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
                    Ok(written) => {
                        remaining = &remaining[written..];
                        last_progress = now();
                        progress(written)?;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    })();
    let restore = stream.set_nonblocking(false);
    result.and(restore)
}

/// End a `Connection: close` response so the client reads EOF now, even while
/// the handler still holds the stream. macOS (BSD) refuses `shutdown(Both)`
/// with ENOTCONN once the client has half-closed its side (it sent the whole
/// request and shut down writing); shutting down our write side still works
/// there. Linux accepts `Both` in that state.
pub fn close_after_response(stream: &TcpStream) {
    if stream.shutdown(Shutdown::Both).is_err() {
        let _ = stream.shutdown(Shutdown::Write);
    }
}

pub fn write_json_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    value: &Value,
) -> anyhow::Result<()> {
    timing::phase(HttpPhase::Serialize);
    let body = serde_json::to_vec(value)?;
    write_http_response(stream, status, reason, "application/json", &body)?;
    timing::json_written(value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_nonreading_client_cannot_hold_response_capacity_forever() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        // Also bounds a broken implementation so the regression fails rather
        // than leaving the test runner stuck in write_all.
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(2));
            drop(client);
        });
        let body = vec![0; 32 * 1024 * 1024];
        let started = Instant::now();
        let error = write_response_parts(&mut server, &[b"head", &body], Duration::from_millis(150)).unwrap_err();
        assert!(matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut), "{error}");
        assert!(started.elapsed() < Duration::from_secs(1), "response did not respect its total budget");
        assert_eq!(server.write_timeout().unwrap(), None);
        release.join().unwrap();
    }

    #[test]
    fn progressing_response_has_no_total_lifetime_cap() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let parts = vec![b"x".as_slice(); 4000];
        let origin = Instant::now();
        let mut ticks = 0;
        write_response_parts_clock(&mut server, &parts, Duration::from_secs(1), || {
            ticks += 1;
            origin + Duration::from_millis(ticks * 100)
        }).unwrap();
        assert!(ticks * 100 > 600_000, "progress continued beyond the former ten-minute cap");
        let mut received = vec![0; 4000];
        client.read_exact(&mut received).unwrap();
        assert!(received.iter().all(|byte| *byte == b'x'));
    }

    #[test]
    fn progressing_download_can_outlive_the_stall_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let body = vec![7; 16 * 1024 * 1024];
        let size = body.len();
        let reader = std::thread::spawn(move || {
            let mut bytes = 0;
            let mut block = [0; 32 * 1024];
            while bytes < size {
                let n = client.read(&mut block).unwrap();
                assert!(n > 0);
                bytes += n;
                std::thread::sleep(Duration::from_millis(1));
            }
            bytes
        });
        let started = Instant::now();
        write_response_parts(&mut server, &[&body], Duration::from_millis(200)).unwrap();
        assert!(started.elapsed() > Duration::from_millis(200));
        assert_eq!(reader.join().unwrap(), size);
    }

    #[test]
    fn response_budget_preserves_a_stricter_caller_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        let prior = Duration::from_secs(2);
        server.set_write_timeout(Some(prior)).unwrap();
        write_response_parts(&mut server, &[b"one", b"two"], Duration::from_secs(30)).unwrap();
        assert_eq!(server.write_timeout().unwrap(), Some(prior));
        let mut bytes = [0; 6];
        client.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"onetwo");
    }

    #[test]
    #[ignore = "explicit 30-second nonreading-client management admission experiment; run alone"]
    fn slow_responses_release_heavy_read_permits() {
        use crate::management::v2::control_capacity;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut clients = Vec::new();
        let mut workers = Vec::new();
        for session in 0..2 {
            clients.push(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            let (mut server, _) = listener.accept().unwrap();
            workers.push(std::thread::spawn(move || {
                let request = SimpleHttpRequest { method: "GET".into(), path: format!("/v2/sessions/fixture-{session}/history"), headers: Default::default(), body: Vec::new() };
                let _permit = control_capacity::response_permit_scope(control_capacity::admit_request(&request, None).unwrap());
                let body = vec![b'x'; 32 * 1024 * 1024];
                let started = Instant::now();
                let error = write_http_response(&mut server, 200, "OK", "application/json", &body).unwrap_err();
                (started.elapsed(), error)
            }));
        }
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        let watchdog = std::thread::spawn(move || {
            // Baseline remains finite: a missing write deadline is released by
            // closing the clients after 35 seconds, and fails the assertions.
            let _ = wait.recv_timeout(Duration::from_secs(35));
            drop(clients);
        });
        std::thread::sleep(Duration::from_secs(1));
        assert_eq!(control_capacity::snapshot()["heavyReadsActive"], 0, "built bodies release native-reader permits before delivery");
        assert!(workers.iter().all(|worker| !worker.is_finished()));
        let results: Vec<_> = workers.into_iter().map(|worker| worker.join().unwrap()).collect();
        let _ = release.send(());
        watchdog.join().unwrap();
        for (elapsed, error) in results {
            println!("response release: {:.3}s, {error:#}", elapsed.as_secs_f64());
            assert!(elapsed < Duration::from_secs(33));
            let io_error = error.downcast_ref::<std::io::Error>().unwrap();
            assert!(matches!(io_error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut));
        }
        assert_eq!(control_capacity::snapshot()["heavyReadsActive"], 0);
        let request = SimpleHttpRequest { method: "GET".into(), path: "/v2/sessions/healthy/history".into(), headers: Default::default(), body: Vec::new() };
        assert!(control_capacity::admit_request(&request, None).is_ok());
    }

    /// A client that half-closes after its request still reads EOF right
    /// after the response, while the handler keeps the stream (macOS:
    /// `shutdown(Both)` fails with ENOTCONN in that state).
    #[test]
    fn response_reaches_eof_for_a_half_closed_client() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        // Before the exchange: macOS refuses setsockopt (EINVAL) once the
        // connection is fully shut down.
        client.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
        client.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        read_simple_http_request(&mut server).unwrap();
        write_http_response(&mut server, 200, "OK", "text/plain", b"ok").unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).expect("EOF while the server still holds the stream");
        assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(response.ends_with(b"\r\n\r\nok"));
        drop(server);
    }

    #[test]
    fn accept_encoding_parsing() {
        assert!(accepts_gzip(Some("gzip, deflate, br")));
        assert!(accepts_gzip(Some("br;q=1.0, GZIP;q=0.5")));
        assert!(accepts_gzip(Some("*")));
        assert!(!accepts_gzip(Some("gzip;q=0")));
        assert!(!accepts_gzip(Some("identity")));
        assert!(!accepts_gzip(None));
    }

    fn respond_raw(accept: bool, content_type: &'static str, body: Vec<u8>) -> Vec<u8> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            set_accept_gzip(accept);
            write_http_response(&mut stream, 200, "OK", content_type, &body).unwrap();
            set_accept_gzip(false);
        });
        let mut client = TcpStream::connect(address).unwrap();
        let mut raw = Vec::new();
        client.read_to_end(&mut raw).unwrap();
        server.join().unwrap();
        raw
    }

    fn split_head(raw: &[u8]) -> (String, Vec<u8>) {
        let at = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        (String::from_utf8_lossy(&raw[..at]).into_owned(), raw[at + 4..].to_vec())
    }

    #[test]
    fn json_responses_are_gzipped_only_when_accepted_and_large() {
        use std::io::Read as _;
        let body = serde_json::to_vec(&serde_json::json!({ "text": "x".repeat(4000) })).unwrap();
        let (head, payload) = split_head(&respond_raw(true, "application/json", body.clone()));
        assert!(head.contains("Content-Encoding: gzip"), "{head}");
        assert!(head.contains(&format!("Content-Length: {}", payload.len())), "{head}");
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(payload.as_slice()).read_to_end(&mut decoded).unwrap();
        assert_eq!(decoded, body);

        let (head, payload) = split_head(&respond_raw(false, "application/json", body.clone()));
        assert!(!head.contains("Content-Encoding"));
        assert_eq!(payload, body);
        let (head, _) = split_head(&respond_raw(true, "application/json", b"{}".to_vec()));
        assert!(!head.contains("Content-Encoding"), "small bodies stay plain");
        let (head, _) = split_head(&respond_raw(true, "text/plain", vec![b'x'; 4000]));
        assert!(!head.contains("Content-Encoding"), "only JSON is compressed");
    }

    #[test]
    fn shared_auth_failure_names_the_calling_service_without_leaking_the_token() {
        let request = SimpleHttpRequest {
            method: "GET".to_string(),
            path: "/api/agents".to_string(),
            headers: HashMap::new(),
            body: Vec::new(),
        };
        let error =
            require_service_bridge_token(&request, Some("secret-bearing-token"), "Agent Bus")
                .unwrap_err()
                .to_string();
        assert_eq!(error, "Unauthorized Agent Bus request");
        assert!(!error.contains("secret-bearing-token"));
        assert!(!error.contains("desktop notify"));
    }

    #[test]
    fn keep_alive_reads_consecutive_requests_from_one_buffer() {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut stream = TcpStream::connect(address).unwrap();
            stream
                .write_all(b"POST /a HTTP/1.1\r\nContent-Length: 3\r\n\r\nabcGET /b HTTP/1.1\r\n\r\n")
                .unwrap();
            stream
        });
        let (mut stream, _) = listener.accept().unwrap();
        let _client = client.join().unwrap();
        let mut buffer = Vec::new();
        let idle = Some(Duration::from_millis(200));
        let first = read_next_http_request(&mut stream, &mut buffer, 1024, idle)
            .unwrap()
            .unwrap();
        assert_eq!((first.path.as_str(), first.body.as_slice()), ("/a", &b"abc"[..]));
        let second = read_next_http_request(&mut stream, &mut buffer, 1024, idle)
            .unwrap()
            .unwrap();
        assert_eq!(second.path, "/b");
        // Idle: nothing more arrives before the timeout.
        assert!(read_next_http_request(&mut stream, &mut buffer, 1024, idle)
            .unwrap()
            .is_none());
    }
    #[test]
    fn stream_disconnect_probe_is_nonblocking_and_preserves_bytes_and_timeouts() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        server.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
        assert!(!stream_disconnected(&server).unwrap());
        client.write_all(b"x").unwrap();
        assert!(!stream_disconnected(&server).unwrap());
        let mut byte = [0];
        server.read_exact(&mut byte).unwrap();
        assert_eq!(byte, *b"x");
        assert_eq!(server.read_timeout().unwrap(), Some(Duration::from_secs(2)));
        assert_eq!(server.write_timeout().unwrap(), Some(Duration::from_secs(3)));
        // A subsequent blocking read still waits for a writer; the probe must
        // not accidentally leave the connection in nonblocking mode.
        let writer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            client.write_all(b"y").unwrap();
            client.shutdown(Shutdown::Both).unwrap();
        });
        server.read_exact(&mut byte).unwrap();
        assert_eq!(byte, *b"y");
        writer.join().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !stream_disconnected(&server).unwrap() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
    }

    #[test]
    fn stream_probe_preserves_http_send_half_close() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        // Drain the FIN before probing, without closing the server's write side.
        assert_eq!(server.read(&mut [0]).unwrap(), 0);
        for _ in 0..2 {
            assert!(!stream_disconnected(&server).unwrap());
            let mut byte = [0];
            client.read_exact(&mut byte).unwrap();
            assert_eq!(byte, *b"\n");
        }
        server.write_all(b"event: test\ndata: {}\n\n").unwrap();
        let mut event = [0; 22];
        client.read_exact(&mut event).unwrap();
        assert_eq!(&event, b"event: test\ndata: {}\n\n");
    }

}
