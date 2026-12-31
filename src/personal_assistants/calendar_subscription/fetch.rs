use crate::platform::lock_accounting::checked_operation;
use serde::{Deserialize, Serialize};
use std::{io::Read, net::IpAddr, time::Duration};
use ureq::{
    config::Config,
    http::Uri,
    unversioned::{
        resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver},
        transport::{DefaultConnector, NextTimeout},
    },
};
use url::{Host, Url};

const MAX_BYTES: usize = 1024 * 1024;

#[derive(Clone, Default, Deserialize, Serialize)]
pub(super) struct Validators {
    etag: Option<String>,
    last_modified: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
enum Category {
    Network,
    Http,
    Parse,
    Limit,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Failure {
    category: Category,
    http_status: Option<u16>,
}

impl Failure {
    pub(super) fn network() -> Self {
        Self {
            category: Category::Network,
            http_status: None,
        }
    }
    pub(super) fn parse() -> Self {
        Self {
            category: Category::Parse,
            http_status: None,
        }
    }
    pub(super) fn limit() -> Self {
        Self {
            category: Category::Limit,
            http_status: None,
        }
    }
}

pub(super) fn validate_url(raw: &str) -> Option<Url> {
    if raw.len() > 4096 || raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    let valid_host = match url.host()? {
        Host::Domain(name) => {
            name.contains('.')
                && !name
                    .trim_end_matches('.')
                    .to_ascii_lowercase()
                    .ends_with(".localhost")
        }
        Host::Ipv4(ip) => public_ip(ip.into()),
        Host::Ipv6(ip) => public_ip(ip.into()),
    };
    valid_host.then_some(url)
}

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => match ip.octets() {
            [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 88, 99, _]
            | [192, 168, ..]
            | [198, 18 | 19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _] => false,
            _ => true,
        },
        IpAddr::V6(ip) => {
            let [first, second, ..] = ip.segments();
            (0x2000..0x4000).contains(&first)
                && first != 0x2002
                && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
        }
    }
}

#[derive(Debug)]
struct PublicResolver;

impl Resolver for PublicResolver {
    fn resolve(
        &self,
        uri: &Uri,
        config: &Config,
        timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let addresses = DefaultResolver::default().resolve(uri, config, timeout)?;
        if addresses.iter().all(|address| public_ip(address.ip())) {
            Ok(addresses)
        } else {
            Err(ureq::Error::HostNotFound)
        }
    }
}

pub(super) fn get(
    url: &Url,
    validators: &Validators,
) -> Result<Option<(Vec<u8>, Validators)>, Failure> {
    let config = ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(25)))
        .build();
    let agent = ureq::Agent::with_parts(config, DefaultConnector::default(), PublicResolver);
    get_with_agent(&agent, url, validators)
}

fn get_with_agent(
    agent: &ureq::Agent,
    url: &Url,
    validators: &Validators,
) -> Result<Option<(Vec<u8>, Validators)>, Failure> {
    let mut request = agent
        .get(url.as_str())
        .header("Accept", "text/calendar, */*;q=0.1");
    if let Some(etag) = &validators.etag {
        request = request.header("If-None-Match", etag);
    }
    if let Some(last_modified) = &validators.last_modified {
        request = request.header("If-Modified-Since", last_modified);
    }
    let response = checked_operation!(Http, request.call()).map_err(|_| Failure::network())?;
    match response.status().as_u16() {
        304 if validators.etag.is_some() || validators.last_modified.is_some() => return Ok(None),
        200 => (),
        status => {
            return Err(Failure {
                category: Category::Http,
                http_status: Some(status),
            })
        }
    }
    let header = |name| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    if header("content-length")
        .and_then(|size| size.parse::<usize>().ok())
        .is_some_and(|size| size > MAX_BYTES)
    {
        return Err(Failure::limit());
    }
    let etag = header("etag")
        .filter(|etag| {
            let tag = etag.strip_prefix("W/").unwrap_or(etag);
            tag.len() <= 256
                && tag
                    .strip_prefix('"')
                    .and_then(|tag| tag.strip_suffix('"'))
                    .is_some_and(|opaque| {
                        opaque
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"._-+:=".contains(&b))
                    })
        })
        .map(str::to_owned);
    const HTTP_DATE: &str = "%a, %d %b %Y %H:%M:%S GMT";
    let last_modified = header("last-modified")
        .and_then(|value| chrono::NaiveDateTime::parse_from_str(value, HTTP_DATE).ok())
        .map(|time| time.format(HTTP_DATE).to_string());
    let mut body = Vec::new();
    response
        .into_body()
        .into_reader()
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|_| Failure::network())?;
    if body.len() > MAX_BYTES {
        return Err(Failure::limit());
    }
    Ok(Some((
        body,
        Validators {
            etag,
            last_modified,
        },
    )))
}

#[cfg(test)]
#[path = "fetch_tests.rs"]
mod tests;
