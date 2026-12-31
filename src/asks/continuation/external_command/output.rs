//! One shared pipe preserves write order and a single byte budget. Continue
//! draining even when output is suppressed, including after a sensitive prefix
//! has rolled out of the tail.
use super::*;
use std::io::Read;
pub(super) const MAX: usize = 8192;
const REDACTED: &str = "[redacted sensitive output]";

// Lower-case ASCII with whitespace and invisible characters removed. Keep a
// normalized overlap even if a marker straddles a read or a long run of controls.
const MARKERS: &[&str] = &[
    "authorization",
    "bearer",
    "token",
    "password",
    "passwd",
    "secret",
    "api_key",
    "api-key",
    "apikey",
    "privatekey",
    "cookie",
    "credential",
    "beginopenssh",
    "beginrsa",
    "sk-",
    "ghp_",
    "github_pat_",
    "akia",
    "xoxb-",
    "xoxp-",
    "eyj",
    "ssh-rsa",
    "://",
];

#[derive(Default)]
struct Tail {
    output: std::collections::VecDeque<u8>,
    line: Vec<u8>,
    scan: Vec<u8>,
    hidden: bool,
    marked: bool,
    protect_next: bool,
    nonblank: bool,
    pem: bool,
}

impl Tail {
    fn push(&mut self, bytes: &[u8]) {
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            let end = part.last() == Some(&b'\n');
            let fragment = &part[..part.len() - usize::from(end)];
            self.scan.extend(
                fragment
                    .iter()
                    .filter(|b| b.is_ascii_graphic())
                    .map(u8::to_ascii_lowercase),
            );
            // Only ASCII was appended. Never decode a partial UTF-8 sequence
            // until the complete retained output is available.
            let normalized = std::str::from_utf8(&self.scan).expect("ASCII only");
            if normalized.contains("-----begin") && normalized.contains("privatekey") {
                self.pem = true;
            }
            // A label and its value may be printed on separate lines. Keep
            // detecting labels even on a line already hidden as a value.
            self.marked |= MARKERS.iter().any(|word| normalized.contains(word));
            self.hidden |= self.pem || self.marked || self.protect_next;
            if self.protect_next && !self.nonblank {
                self.nonblank = fragment.iter().any(u8::is_ascii_graphic)
                    || std::str::from_utf8(fragment).is_ok_and(|s| {
                        s.chars().any(|c| {
                            !c.is_whitespace()
                                && !c.is_control()
                                && !matches!(c, '\u{200b}'..='\u{200f}' | '\u{feff}')
                        })
                    });
            }
            if self.pem && normalized.contains("-----end") && normalized.contains("privatekey") {
                self.pem = false;
            }
            if !self.hidden {
                self.line.extend_from_slice(fragment);
                if self.line.len() >= 2 * MAX {
                    self.line.drain(..self.line.len() - MAX);
                }
            }
            if end {
                self.finish_line(true);
            } else if self.scan.len() > 64 {
                self.scan.drain(..self.scan.len() - 64);
            }
        }
    }

    fn finish_line(&mut self, newline: bool) {
        if self.hidden {
            self.output.extend(REDACTED.as_bytes());
        } else {
            if newline && self.line.last() == Some(&b'\r') {
                self.line.pop();
            }
            self.output.extend(&self.line);
        }
        if newline {
            self.output.push_back(b'\n');
        }
        if self.output.len() > MAX {
            self.output.drain(..self.output.len() - MAX);
        }
        self.line.clear();
        self.scan.clear();
        // A blank separator (including CRLF split between reads) cannot
        // consume the pending value. A fresh label always re-arms it.
        self.protect_next = self.marked || (self.protect_next && !self.nonblank);
        self.marked = false;
        self.nonblank = false;
        self.hidden = false;
    }

    fn finish(mut self) -> String {
        if self.hidden || !self.line.is_empty() {
            self.finish_line(false);
        }
        let raw = String::from_utf8_lossy(self.output.make_contiguous());
        let mut out = String::with_capacity(raw.len().min(MAX));
        for c in raw.chars().rev() {
            let c = match c {
                '\n' => c,
                '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' | '\u{200b}'..='\u{200f}' => ' ',
                _ if c.is_control() => ' ',
                _ => c,
            };
            if out.len() + c.len_utf8() > MAX {
                break;
            }
            out.push(c);
        }
        out.chars().rev().collect()
    }
}

pub(super) fn sanitize(raw: &str) -> String {
    // Receipts and fresh output apply exactly the same line policy.
    read(raw.as_bytes()).unwrap_or_else(|_| REDACTED.into())
}

fn read(mut input: impl Read) -> Check<String> {
    let mut tail = Tail::default();
    let mut block = [0u8; MAX];
    loop {
        match input.read(&mut block) {
            Ok(0) => return Ok(tail.finish()),
            Ok(n) => tail.push(&block[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err("commandDrainFailed"),
        }
    }
}
pub(super) fn drain(
    input: std::io::PipeReader,
) -> Check<crossbeam_channel::Receiver<Check<String>>> {
    let (tx, rx) = crossbeam_channel::bounded(1);
    std::thread::Builder::new()
        .name("command-output".into())
        .spawn(move || {
            let _ = tx.send(read(input));
        })
        .map_err(|_| "commandDrainUnavailable")?;
    Ok(rx)
}

#[test]
fn tail_is_bounded_utf8_and_suppresses_secrets_across_reads() {
    let text = "界".repeat(MAX) + "\x1bEND";
    let tail = read(text.as_bytes()).unwrap();
    assert!(tail.len() <= MAX && tail.ends_with(" END"));
    let text = "x".repeat(MAX - 2) + "sk-test-value\n" + &"z".repeat(MAX * 2);
    assert_eq!(
        read(text.as_bytes()).unwrap(),
        format!("{REDACTED}\n{REDACTED}")
    );
    assert_eq!(
        read(b"Authorization: test-value".as_slice()).unwrap(),
        REDACTED
    );
}

#[test]
fn redaction_is_line_local_before_truncation_and_on_recovery() {
    let text = format!(
        "before\nAuthorization: {}\nafter\n{}api_key=hidden",
        "x".repeat(3 * MAX),
        "y".repeat(2 * MAX)
    );
    let expected = format!("before\n{REDACTED}\n{REDACTED}\n{REDACTED}");
    assert_eq!(read(text.as_bytes()).unwrap(), expected);
    assert_eq!(sanitize(&expected), expected);
    let mut tail = Tail::default();
    tail.push(b"one\npass");
    tail.push(&[0u8; MAX]);
    tail.push(b"word=fake\nsafe\n-----BEGIN RSA PRIVATE KEY-----\nbody");
    tail.push(b"\n-----END RSA PRIVATE KEY-----\nthree\n");
    assert_eq!(
        tail.finish(),
        format!("one\n{}", format!("{REDACTED}\n").repeat(6))
    );
}

#[test]
fn split_marker_outside_the_retained_bytes_still_hides_the_suffix() {
    let text = "x".repeat(MAX - 2) + "sk-test-value" + &"q".repeat(MAX * 4) + "\nhidden\nkept";
    assert_eq!(
        read(text.as_bytes()).unwrap(),
        format!("{REDACTED}\n{REDACTED}\nkept")
    );
    let text = "界".repeat(4096) + "\nprivate key: fixture\nhidden\nfinal";
    let limited = sanitize(&text);
    assert!(limited.len() <= MAX && limited.ends_with(&format!("\n{REDACTED}\nfinal")));
    assert!(!limited.contains("fixture"));
}

#[test]
fn next_value_is_hidden_across_blank_lines_crlf_and_chunk_boundaries() {
    let input = format!(
        "visible\r\nAuthoriZation:\r\n\r\n \t\r\n{}\r\nsafe\r\npassword\napi_key\nvalue\nend",
        "hidden".repeat(MAX)
    );
    for chunk in [1, 3, 17, MAX] {
        let mut tail = Tail::default();
        for part in input.as_bytes().chunks(chunk) {
            tail.push(part);
        }
        let result = tail.finish();
        assert_eq!(
            result,
            format!(
                "visible\n{}safe\n{}end",
                format!("{REDACTED}\n").repeat(4),
                format!("{REDACTED}\n").repeat(3)
            )
        );
        assert_eq!(sanitize(&result), result);
    }
    assert_eq!(
        sanitize("token:\n\nundelimited"),
        format!("{REDACTED}\n{REDACTED}\n{REDACTED}")
    );
}
