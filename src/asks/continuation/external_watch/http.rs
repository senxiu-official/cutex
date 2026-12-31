use super::*;
use std::{
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream},
    time::Instant,
};

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct Endpoint {
    pub addr: SocketAddr,
    authority: String,
    resource: String,
}

// Do not let a URL library turn alternate integer hosts or escape sequences
// into approved addresses. Never resolve a hostname, consult a proxy or follow
// a Location. Only origin-form request targets reach the socket.
pub(super) fn parse(url: &str) -> Check<Endpoint> {
    if url.len() > 4096 || !url.bytes().all(|b| b.is_ascii_graphic()) || url.contains(['#', '\\']) {
        return Err(INVALID);
    }
    let url = url.strip_prefix("http://").ok_or(INVALID)?;
    let (authority, path) = url.split_at(url.find(['/', '?']).unwrap_or(url.len()));
    let (ip, tail) = if let Some(tail) = authority.strip_prefix("127.0.0.1") {
        (IpAddr::V4(Ipv4Addr::LOCALHOST), tail)
    } else if let Some(tail) = authority.strip_prefix("[::1]") {
        (IpAddr::V6(Ipv6Addr::LOCALHOST), tail)
    } else {
        return Err(INVALID);
    };
    let port = if tail.is_empty() {
        80
    } else {
        let text = tail.strip_prefix(':').ok_or(INVALID)?;
        let port = text.parse::<u16>().map_err(|_| INVALID)?;
        if port == 0 || port.to_string() != text {
            return Err(INVALID);
        }
        port
    };
    if path.starts_with("//") {
        return Err(INVALID);
    }
    let resource = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    Ok(Endpoint {
        addr: SocketAddr::new(ip, port),
        authority: authority.into(),
        resource,
    })
}

pub(super) fn status(line: &[u8]) -> Option<u16> {
    let line = line.strip_suffix(b"\r\n")?;
    let rest = line
        .strip_prefix(b"HTTP/1.1 ")
        .or_else(|| line.strip_prefix(b"HTTP/1.0 "))?;
    if rest.get(3) != Some(&b' ')
        || !rest[..3].iter().all(u8::is_ascii_digit)
        || rest[4..]
            .iter()
            .any(|&b| (b < 32 && b != b'\t') || b == 127)
    {
        return None;
    }
    let code = std::str::from_utf8(&rest[..3]).ok()?.parse::<u16>().ok()?;
    (100..=599).contains(&code).then_some(code)
}

fn probe(
    ctx: &Context,
    cancel: &Cancel,
    endpoint: &Endpoint,
    authorize: &impl Fn() -> Check<()>,
) -> Check<Option<u16>> {
    let budget = left(ctx).min(Duration::from_secs(2));
    let deadline = Instant::now() + budget;
    let remaining = || {
        deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(500))
    };
    let Ok(mut stream) = TcpStream::connect_timeout(&endpoint.addr, remaining()) else {
        return Ok(None);
    };
    authorize()?;
    if check(ctx, cancel).is_some() || remaining().is_zero() {
        return Ok(None);
    }
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        endpoint.resource, endpoint.authority
    );
    if stream.set_write_timeout(Some(remaining())).is_err()
        || stream.write_all(request.as_bytes()).is_err()
        || stream.set_read_timeout(Some(remaining())).is_err()
    {
        return Ok(None);
    }
    let mut line = Vec::with_capacity(128);
    // One byte at a time to avoid a buffered read pulling in the response body.
    while line.len() < 4096 && !cancel.is_cancelled() && Instant::now() < deadline {
        let mut byte = [0_u8; 1];
        if stream.read_exact(&mut byte).is_err() {
            return Ok(None);
        }
        line.push(byte[0]);
        if byte[0] == b'\n' {
            return Ok(status(&line));
        }
    }
    Ok(None)
}

pub(super) fn watch(
    ctx: &Context,
    cancel: &Cancel,
    endpoint: &Endpoint,
    authorize: &impl Fn() -> Check<()>,
) -> Check<Outcome> {
    let mut delay = Duration::from_secs(1);
    loop {
        if let Some(done) = check(ctx, cancel) {
            return Ok(done);
        }
        authorize()?;
        if let Some(done) = check(ctx, cancel) {
            return Ok(done);
        }
        if let Some(status) = probe(ctx, cancel, endpoint, authorize)? {
            return Ok(Outcome::Http { status });
        }
        if cancel.wait(delay.min(left(ctx))) {
            return Ok(Outcome::Cancelled);
        }
        delay = (delay * 2).min(Duration::from_secs(30));
    }
}
