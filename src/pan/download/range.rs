use super::*;

const MIN_BYTES_PER_SECOND: u64 = 16 * 1024;
const SLOW_WINDOW: Duration = Duration::from_secs(20);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Complete,
    Stopped,
    Expired,
}

pub(super) struct Source<'a> {
    pub agent: &'a ureq::Agent,
    pub provider: &'a provider::Provider,
    pub url: &'a url::Url,
    pub size: u64,
}

// The first range may stream directly to disk. The caller commits it only
// after this function validates the entire response. Later ranges buffer
// their responses so an interruption still leaves a contiguous partial.
impl Source<'_> {
    pub(super) fn read(
        &self,
        start: u64,
        end: u64,
        mut active: impl FnMut() -> Result<bool>,
        mut consume: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Outcome> {
        if !active()? {
            return Ok(Outcome::Stopped);
        }
        let request_range = format!("bytes={start}-{end}");
        // A large range gets proportionally more time. The shared agent also
        // bounds idle reads, while the window below catches continuous drips.
        let budget =
            SLOW_WINDOW + Duration::from_secs((end - start + 1).div_ceil(MIN_BYTES_PER_SECOND));
        let mut url = self.url.clone();
        let mut redirects = 0;
        let mut response = loop {
            let r = self
                .agent
                .get(url.as_str())
                .header("User-Agent", "pan.baidu.com")
                .header("Accept-Encoding", "identity")
                .header("Range", &request_range)
                .config()
                .timeout_recv_body(Some(budget))
                .build()
                .call()
                .map_err(|_| network_error())?;
            if !r.status().is_redirection() {
                break r;
            }
            redirects += 1;
            if redirects > 5 {
                return Err(provider_error("Too many download redirects"));
            }
            let next = r
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .and_then(|location| url.join(location).ok())
                .ok_or_else(|| provider_error("Invalid download redirect"))?;
            // Redirect targets carry their own signed query, with no OAuth
            // credential copied from the initial dlink.
            url = self.provider.download_url(next.as_str(), None)?;
        };
        let expected = match response.status().as_u16() {
            403 | 410 => return Ok(Outcome::Expired),
            429 => {
                return Err(Error::new(
                    "pan_rate_limited",
                    "Baidu download quota exceeded",
                    true,
                ))
            }
            206 => {
                let parsed = response
                    .headers()
                    .get("content-range")
                    .and_then(|value| value.to_str().ok())
                    .and_then(parse_range);
                match parsed {
                    Some((a, b, total))
                        if a == start && b >= a && b <= end && total == self.size =>
                    {
                        b - a + 1
                    }
                    _ => {
                        return Err(mismatch(
                            "Download range does not match the requested bytes",
                        ))
                    }
                }
            }
            200 if start == 0 && end + 1 == self.size => self.size,
            _ => return Err(mismatch("Baidu did not honor the requested byte range")),
        };
        if let Some(length) = response.headers().get("content-length") {
            if length.to_str().ok().and_then(|v| v.parse::<u64>().ok()) != Some(expected) {
                return Err(mismatch(
                    "Download response length does not match its range",
                ));
            }
        }
        let mut reader = response.body_mut().as_reader();
        let mut received = 0;
        let mut window_start = Instant::now();
        let mut window_bytes = 0;
        let mut checked = window_start;
        let mut buf = [0u8; 64 * 1024];
        while received < expected {
            let cap = ((expected - received) as usize).min(buf.len());
            let n = reader.read(&mut buf[..cap]).map_err(body_error)?;
            if n == 0 {
                return Err(network_error());
            }
            received += n as u64;
            window_bytes += n as u64;
            let elapsed = window_start.elapsed();
            if elapsed >= SLOW_WINDOW && received < expected {
                if window_bytes as f64 / elapsed.as_secs_f64() < MIN_BYTES_PER_SECOND as f64 {
                    return Err(slow_error());
                }
                window_start = Instant::now();
                window_bytes = 0;
            }
            if checked.elapsed() >= Duration::from_millis(200) {
                if !active()? {
                    return Ok(Outcome::Stopped);
                }
                checked = Instant::now();
            }
            consume(&buf[..n])?;
        }
        if reader.read(&mut buf[..1]).map_err(body_error)? != 0 {
            return Err(mismatch("Download exceeded the expected range"));
        }
        Ok(Outcome::Complete)
    }
}

fn parse_range(value: &str) -> Option<(u64, u64, u64)> {
    let (span, total) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (a, b) = span.split_once('-')?;
    Some((a.parse().ok()?, b.parse().ok()?, total.parse().ok()?))
}

fn mismatch(message: &str) -> Error {
    Error::new("pan_range_mismatch", message, false)
}

fn provider_error(message: &str) -> Error {
    Error::new("pan_provider_error", message, false)
}

fn network_error() -> Error {
    Error::new(
        "pan_network_error",
        "Download interrupted; resume to retry",
        true,
    )
}

fn slow_error() -> Error {
    Error::new(
        "pan_network_error",
        "Download transfer is too slow; resume to retry",
        true,
    )
}

fn body_error(error: std::io::Error) -> Error {
    if error.kind() == std::io::ErrorKind::TimedOut
        || error
            .get_ref()
            .and_then(|cause| cause.downcast_ref::<ureq::Error>())
            .is_some_and(|cause| matches!(cause, ureq::Error::Timeout(_)))
    {
        slow_error()
    } else {
        network_error()
    }
}
