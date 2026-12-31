use super::*;
use std::{
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    thread,
};

const FAKE: &str = "sk-test-never-log-this-value";
fn check(id: &str, url: Option<&str>) -> Check {
    Check {
        preset: id.into(),
        api_key: FAKE.into(),
        base_url: url.map(str::to_owned),
        confirm_send: true,
        public_gateway_only: None,
    }
}

#[test]
fn key_check_plans_are_exact_same_origin_and_no_network() {
    for (id, expected) in [
        ("openai", "https://api.openai.com/v1/models"),
        ("anthropic", "https://api.anthropic.com/v1/models"),
        ("deepseek", "https://api.deepseek.com/user/balance"),
        ("moonshot-cn", "https://api.moonshot.cn/v1/users/me/balance"),
        ("moonshot", "https://api.moonshot.ai/v1/users/me/balance"),
        ("openrouter", "https://openrouter.ai/api/v1/key"),
        (
            "zhipu",
            "https://open.bigmodel.cn/api/coding/paas/v4/models",
        ),
    ] {
        let planned = plan(&check(id, None)).unwrap();
        assert_eq!(planned.url.as_str(), expected);
        assert_eq!(planned.url.origin(), planned.responses.origin());
    }
    for preset in providers::API_KEY_PRESETS {
        if preset.id == "custom" {
            continue;
        }
        for id in std::iter::once(preset.id).chain(preset.aliases.iter().copied()) {
            assert!(
                plan(&check(id, Some("https://gateway.example/v1"))).is_none(),
                "{id}"
            );
            assert_eq!(
                plan(&check(id, None)).is_some(),
                preset.base_url.is_some(),
                "{id}"
            );
        }
    }
    {
        let planned = plan(&check("custom", Some("https://example.invalid/apiv1/"))).unwrap();
        assert!(planned.read == Read::Gateway);
        assert_eq!(planned.url.as_str(), "https://example.invalid/apiv1/models");
        assert_eq!(
            planned.responses.as_str(),
            "https://example.invalid/apiv1/responses"
        );
    }
    for chat in [
        "https://example.invalid/v1/chat/completions",
        "https://open.bigmodel.cn/api/coding/paas/v4",
    ] {
        assert!(plan(&check("custom", Some(chat))).unwrap().read == Read::ChatOnly);
    }
    for (id, url) in [
        ("unknown", None),
        ("custom", None),
        ("anthropic", Some("https://example.invalid/v1")),
    ] {
        assert!(plan(&check(id, url)).is_none());
    }
}

#[test]
fn key_check_rejects_unsafe_or_unconfirmed_requests_before_transport() {
    let _guard = crate::config::paths::test_home_env_lock();
    let config = crate::config::store::load_codez_config();
    for port in [
        crate::management::service::management_port(&config),
        crate::agent_bus::service::agent_bus_port(&config),
    ] {
        assert!(plan(&check(
            "custom",
            Some(&format!("http://127.0.0.1:{port}/v1"))
        ))
        .is_none());
    }
    for base in [
        "https://relay.example/...",
        "http://example.invalid",
        "http://0.0.0.0",
        "http://127.0.0.1:9999/v1",
        "https://localhost:9999/v1",
        "https://127.1",
        "https://2130706433",
        "https://0x7f000001",
        "https://169.254.169.254",
        "https://10.0.0.1",
        "https://172.31.255.255",
        "https://192.168.255.255",
        "https://100.64.0.1",
        "https://192.0.2.1",
        "https://[::1]",
        "https://[::ffff:127.0.0.1]",
        "https://[fd00::1]",
        "https://[fe80::1]",
        "https://[2001:db8::1]",
        "https://[3fff:100::1]",
        "https://[2002::1]",
        "https://[64:ff9b::1]",
        "https://[ff02::1]",
        "https://router",
        "https://host.localhost.",
        "https://router.local",
        "https://gateway.example:0/v1",
        "https://metadata.google.internal",
        "https://name:pass@example.invalid",
        "https://example.invalid?auth=1",
        "https://example.invalid#fragment",
        "https://example.invalid\\@test",
        "file:///tmp/foo",
        "https://example.invalid/sk-test-never-log-this-value",
    ] {
        assert!(plan(&check("custom", Some(base))).is_none());
    }
    let mut guarded = check("custom", Some("https://gateway.example/v1"));
    guarded.public_gateway_only = Some(true);
    assert!(plan(&guarded).is_some());
    guarded.public_gateway_only = Some(false);
    assert!(plan(&guarded).is_none());
    let mut request = check("openai", None);
    request.public_gateway_only = Some(true);
    assert!(plan(&request).is_none());
    request.public_gateway_only = None;
    request.confirm_send = false;
    assert!(plan(&request).is_none());
    request.confirm_send = true;
    for key in [
        "",
        "header\r\nx-api-key: bad",
        "a b",
        &"x".repeat(MAX_API_KEY_BYTES + 1),
    ] {
        request.api_key = key.into();
        assert!(plan(&request).is_none());
    }
}

// The fixture injects a loopback-only transport below the production policy.
fn run(plan: &Plan, key: &str, proxy: &OutboundProxy, timeout: Duration) -> Value {
    assert_eq!(plan.url.host_str(), Some("127.0.0.1"));
    assert_eq!(plan.responses.host_str(), Some("127.0.0.1"));
    run_with(plan, key, Instant::now() + timeout, |remaining| {
        model_discovery::provider_agent(remaining, proxy).map_err(|_| "network_unreachable")
    })
}

fn mock(read: Read, steps: Vec<(&'static str, u16, Value)>) -> Value {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let plan = Plan {
        read,
        url: Url::parse(&format!("{origin}/prefix/models")).unwrap(),
        responses: Url::parse(&format!("{origin}/prefix/responses")).unwrap(),
    };
    let remote = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        for (index, (method, status, body)) in steps.into_iter().enumerate() {
            let start = Instant::now();
            let (mut stream, _) = loop {
                if let Ok(pair) = listener.accept() {
                    break pair;
                }
                assert!(start.elapsed() < Duration::from_secs(3));
                thread::sleep(Duration::from_millis(5));
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let lines = BufReader::new(&stream)
                .lines()
                .map(Result::unwrap)
                .take_while(|s| !s.is_empty())
                .collect::<Vec<_>>();
            assert_eq!(lines[0], format!("{method} HTTP/1.1"));
            let headers = lines[1..].join("\n").to_ascii_lowercase();
            if index == 0 {
                if read == Read::Anthropic {
                    assert!(
                        headers.contains(&format!("x-api-key: {FAKE}"))
                            && headers.contains("anthropic-version: 2023-06-01")
                    );
                    assert!(!headers.contains("authorization:"));
                } else {
                    assert!(headers.contains(&format!("authorization: bearer {FAKE}")));
                }
            } else {
                assert!(!headers.contains(FAKE));
            }
            let text = body.to_string();
            write!(stream,"HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",text.len()).unwrap();
        }
    });
    let result = run(&plan, FAKE, &OutboundProxy::Direct, Duration::from_secs(4));
    remote.join().unwrap();
    assert!(!result.to_string().contains(FAKE));
    result
}

fn one(read: Read, status: u16, body: Value) -> Value {
    mock(read, vec![("GET /prefix/models", status, body)])
}

#[test]
fn key_check_official_read_only_and_balance() {
    let list = json!({"data":[{"id":FAKE}]});
    for read in [Read::Models, Read::Anthropic] {
        let result = one(read, 200, list.clone());
        assert_eq!(result["status"], "ok");
        assert_eq!(
            result["responses"],
            if read == Read::Models {
                "supported"
            } else {
                "not_applicable"
            }
        );
        assert_eq!(result["balance"]["status"], "unavailable");
        for malformed in [
            json!({"data":[]}),
            json!({"success":false,"code":404}),
            json!({"error":{"message":FAKE}}),
        ] {
            assert_eq!(one(read, 200, malformed)["status"], "unknown");
        }
    }
    for available in [true, false] {
        let amount = if available { "123.405" } else { "0.00" };
        let result = one(
            Read::DeepSeek,
            200,
            json!({"is_available":available,"balance_infos":[{"total_balance":amount,"currency":"CNY","debug":FAKE}]}),
        );
        assert_eq!(result["connection"], "verified");
        assert_eq!(
            result["balance"],
            json!({"status":"available","currency":"CNY","amount":amount})
        );
        assert_eq!(result["status"], if available { "ok" } else { "failed" });
    }
    let kimi = one(
        Read::Moonshot("USD"),
        200,
        json!({"data":{"available_balance":12.5}}),
    );
    assert_eq!(
        kimi["balance"],
        json!({"status":"available","currency":"USD","amount":"12.5"})
    );
    assert_eq!(
        one(
            Read::Moonshot("CNY"),
            200,
            json!({"data":{"available_balance":0}})
        )["failureKind"],
        "insufficient_balance"
    );
    assert_eq!(
        one(
            Read::OpenRouter,
            200,
            json!({"data":{"usage":2,"limit_remaining":3}})
        )["balance"]["status"],
        "unavailable"
    );
    for (amount, currency) in [(FAKE, "USD"), ("4", FAKE), ("4\n5", "CNY")] {
        let result = one(
            Read::DeepSeek,
            200,
            json!({"is_available":true,"balance_infos":[{"total_balance":amount,"currency":currency}]}),
        );
        assert_eq!(result["status"], "unknown");
        assert_eq!(result["balance"]["status"], "unknown");
    }
    assert!(balance(&json!("123456"), "CNY", "123456").is_none());
}

#[test]
fn key_check_failures_do_not_echo_provider_or_guess_region() {
    for (status, code, expected, retryable) in [
        (401, FAKE, "key_invalid", false),
        (403, FAKE, "permission_denied", false),
        (
            403,
            "unsupported_country_region_territory",
            "region_blocked",
            false,
        ),
        (402, FAKE, "insufficient_balance", false),
        (
            429,
            "credit_balance_exhausted",
            "insufficient_balance",
            false,
        ),
        (429, "insufficient_quota", "quota_exceeded", false),
        (429, "rate_limit_exceeded", "rate_limited", true),
        (504, FAKE, "timeout", true),
        (529, FAKE, "provider_busy", true),
        (404, FAKE, "unknown", false),
    ] {
        let result = one(
            Read::Models,
            status,
            json!({"error":{"code":code,"message":FAKE}}),
        );
        assert_eq!(result["failureKind"], expected);
        assert_eq!(result["retryable"], retryable);
    }
}

#[test]
fn key_check_gateway_requires_explicit_route_and_authentication_evidence() {
    let list = json!({"data":[{"id":"m"}]});
    let get = "GET /prefix/models";
    let options = "OPTIONS /prefix/responses";
    for status in [200, 204, 404, 405] {
        let result = mock(
            Read::Gateway,
            vec![(get, 200, list.clone()), (options, status, json!({}))],
        );
        assert_eq!(result["status"], "unknown");
        assert_eq!(result["responses"], "unknown");
    }
    let chat = json!({"data":[{"id":"m","supported_endpoints":["/v1/chat/completions"]}]});
    let result = one(Read::Gateway, 200, chat);
    assert_eq!(result["failureKind"], "gateway_not_responses_compatible");
    let result = mock(
        Read::Gateway,
        vec![
            (get, 404, json!({})),
            (
                options,
                404,
                json!({"error":{"code":"unsupported_endpoint"}}),
            ),
        ],
    );
    assert_eq!(result["responses"], "unsupported");
    for status in [200, 401] {
        let result = mock(
            Read::Gateway,
            vec![
                (get, 200, list.clone()),
                (
                    options,
                    200,
                    json!({"supported_endpoints":["/v1/responses"]}),
                ),
                (get, status, list.clone()),
            ],
        );
        assert_eq!(result["responses"], "supported");
        assert_eq!(
            result["status"],
            if status == 401 { "ok" } else { "unknown" }
        );
    }
}

#[test]
fn key_check_timeout_and_no_cross_origin_redirect() {
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    target.set_nonblocking(true).unwrap();
    let location = format!("http://{}/{FAKE}", target.local_addr().unwrap());
    let source = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = Url::parse(&format!("http://{}/models", source.local_addr().unwrap())).unwrap();
    let plan = Plan {
        read: Read::Models,
        url: url.clone(),
        responses: url,
    };
    let redirect = thread::spawn(move || {
        let (mut stream, _) = source.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let _ = BufReader::new(&stream)
            .lines()
            .map(Result::unwrap)
            .take_while(|line| !line.is_empty())
            .count();
        write!(stream,"HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
    });
    let result = run(&plan, FAKE, &OutboundProxy::Direct, Duration::from_secs(2));
    redirect.join().unwrap();
    assert_eq!(result["status"], "unknown");
    assert!(!result.to_string().contains(FAKE));
    assert_eq!(
        target.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let mut slow = plan;
    slow.url = Url::parse(&format!("http://{}/models", target.local_addr().unwrap())).unwrap();
    let timed = run(
        &slow,
        FAKE,
        &OutboundProxy::Direct,
        Duration::from_millis(100),
    );
    assert_eq!(timed["failureKind"], "timeout");
    drop(target);
    let unreachable = run(&slow, FAKE, &OutboundProxy::Direct, Duration::from_secs(1));
    assert_eq!(unreachable["failureKind"], "network_unreachable");
}

#[test]
fn public_route_echo_keeps_explicit_gateway_check_available() {
    use crate::profiles::interface_urls::public_base_url;
    let shown = public_base_url("https://api.z.ai/api/paas/v4").unwrap();
    assert!(plan(&check("custom", Some(&shown))).is_some());
    let hidden = public_base_url("https://relay.example/private-route").unwrap();
    assert!(plan(&check("custom", Some(&hidden))).is_none());
}
