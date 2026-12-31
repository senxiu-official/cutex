//! Network policy scoped to the owner-confirmed draft gateway probe.
//! Saved profiles and explicit local runtime settings use their own transports.
use std::{net::IpAddr, time::Duration};
use ureq::{
    config::Config,
    http::Uri,
    unversioned::{
        resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver},
        transport::{DefaultConnector, NextTimeout},
    },
    Agent, Timeout,
};
use url::{Host, Url};

use super::{Failure, OutboundProxy};

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !matches!(
            ip.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
        ),
        IpAddr::V6(ip) => {
            // Global unicast only. Reject transition, mapped, special-purpose
            // and documentation ranges, including 3fff::/20.
            let [first, second, ..] = ip.segments();
            (0x2000..0x4000).contains(&first)
                && first != 0x2002
                && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
                && !(first == 0x3fff && second < 0x1000)
        }
    }
}

pub(super) fn allowed(url: &Url) -> bool {
    if url.scheme() != "https" || url.port() == Some(0) {
        return false;
    }
    match url.host() {
        Some(Host::Ipv4(ip)) => public_ip(ip.into()),
        Some(Host::Ipv6(ip)) => public_ip(ip.into()),
        Some(Host::Domain(domain)) => {
            let host = domain.strip_suffix('.').unwrap_or(domain);
            host.contains('.')
                && !host.split('.').any(str::is_empty)
                && ![
                    "localhost",
                    "local",
                    "lan",
                    "internal",
                    "localdomain",
                    "home.arpa",
                    "onion",
                ]
                .iter()
                .any(|suffix| host == *suffix || host.ends_with(&format!(".{suffix}")))
        }
        None => false,
    }
}

#[derive(Debug)]
pub(super) enum Refusal {
    Restricted,
    Network(Failure),
}

#[derive(Clone, Debug)]
pub(super) struct Pinned {
    origin: Uri,
    addrs: ResolvedSocketAddrs,
}

fn config(remaining: Duration) -> Config {
    Agent::config_builder()
        .proxy(None)
        .https_only(true)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(remaining))
        .build()
}

impl Pinned {
    pub(super) fn new(
        url: &Url,
        proxy: &OutboundProxy,
        remaining: Duration,
    ) -> Result<Self, Refusal> {
        Self::with_resolver(url, proxy, remaining, &DefaultResolver::default())
    }

    fn with_resolver(
        url: &Url,
        proxy: &OutboundProxy,
        remaining: Duration,
        resolver: &impl Resolver,
    ) -> Result<Self, Refusal> {
        if !allowed(url) {
            return Err(Refusal::Restricted);
        }
        let origin = url
            .as_str()
            .parse::<Uri>()
            .map_err(|_| Refusal::Restricted)?;
        // A CONNECT proxy would resolve this user-selected host remotely.
        // Respect explicit exclusions, and never silently bypass a required proxy.
        let proxy = proxy.ureq_proxy().map_err(|_| Refusal::Restricted)?;
        if proxy.is_some_and(|p| !p.is_no_proxy(&origin)) {
            return Err(Refusal::Restricted);
        }
        let timeout = NextTimeout {
            after: remaining.into(),
            reason: Timeout::Resolve,
        };
        let addrs = resolver
            .resolve(&origin, &config(remaining), timeout)
            .map_err(|error| Refusal::Network(super::transport(error)))?;
        if addrs.is_empty()
            || addrs.iter().any(|addr| {
                !public_ip(addr.ip()) || Some(addr.port()) != url.port_or_known_default()
            })
        {
            return Err(Refusal::Restricted);
        }
        Ok(Self { origin, addrs })
    }

    pub(super) fn agent(&self, remaining: Duration) -> Agent {
        // Preserve the URL hostname for TLS verification and the Host header.
        Agent::with_parts(config(remaining), DefaultConnector::default(), self.clone())
    }
}

impl Resolver for Pinned {
    fn resolve(
        &self,
        uri: &Uri,
        config: &Config,
        _: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        if config.proxy().is_some()
            || uri.scheme() != self.origin.scheme()
            || uri.authority() != self.origin.authority()
        {
            return Err(ureq::Error::HostNotFound);
        }
        Ok(self.addrs.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct FakeDns {
        replies: &'static [&'static str],
        calls: AtomicUsize,
    }
    impl FakeDns {
        fn new(replies: &'static [&'static str]) -> Self {
            Self {
                replies,
                calls: AtomicUsize::new(0),
            }
        }
    }
    impl Resolver for FakeDns {
        fn resolve(
            &self,
            _: &Uri,
            _: &Config,
            _: NextTimeout,
        ) -> Result<ResolvedSocketAddrs, ureq::Error> {
            let mut result = self.empty();
            let first = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
            for ip in if first {
                self.replies
            } else {
                &["127.0.0.1:443"][..]
            } {
                result.push(ip.parse().unwrap());
            }
            Ok(result)
        }
    }

    #[test]
    fn gateway_rejects_private_mixed_empty_and_wrong_port_answers() {
        let url = Url::parse("https://gateway.example/v1/models").unwrap();
        for replies in [
            &[][..],
            &["169.254.169.254:443"],
            &["[::ffff:10.0.0.1]:443"],
            &["1.1.1.1:443", "192.168.255.255:443"],
            &["[fd10::1]:443", "1.1.1.1:443"],
            &["1.1.1.1:80"],
        ] {
            let result = Pinned::with_resolver(
                &url,
                &OutboundProxy::Direct,
                super::super::TIMEOUT,
                &FakeDns::new(replies),
            );
            assert!(matches!(result, Err(Refusal::Restricted)));
        }
    }

    #[test]
    fn gateway_pins_dns_for_all_reads_and_never_bypasses_a_proxy() {
        let url = Url::parse("https://gateway.example/v1/models").unwrap();
        let timeout = super::super::TIMEOUT;
        let proxy = |no_proxy| OutboundProxy::Manual {
            url: "http://127.0.0.1:8080".into(),
            no_proxy,
        };
        let dns = FakeDns::new(&["1.1.1.1:443", "[2606:4700:4700::1111]:443"]);
        assert!(matches!(
            Pinned::with_resolver(&url, &proxy(None), timeout, &dns),
            Err(Refusal::Restricted)
        ));
        assert_eq!(dns.calls.load(Ordering::SeqCst), 0);
        let pin =
            Pinned::with_resolver(&url, &proxy(Some("gateway.example".into())), timeout, &dns)
                .unwrap();
        let agent = pin.agent(timeout);
        assert!(agent.config().https_only() && agent.config().proxy().is_none());
        assert_eq!(agent.config().max_redirects(), 0);
        let resolve = |uri: &str| {
            pin.resolve(
                &uri.parse().unwrap(),
                agent.config(),
                NextTimeout {
                    after: timeout.into(),
                    reason: Timeout::Resolve,
                },
            )
        };
        for path in ["models", "responses", "models"] {
            let result = resolve(&format!("https://gateway.example/v1/{path}")).unwrap();
            assert_eq!(result.len(), 2);
            assert!(result.iter().all(|addr| public_ip(addr.ip())));
        }
        assert!(resolve("https://different.example/v1/models").is_err());
        assert!(resolve("https://gateway.example:9443/v1/models").is_err());
        assert!(resolve("http://gateway.example/v1/models").is_err());
        assert_eq!(dns.calls.load(Ordering::SeqCst), 1);
    }
}
