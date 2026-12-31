use crate::platform::lock_accounting::checked_operation;
use std::{
    io::{self, Read},
    time::{Duration, Instant},
};

use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    Failure, MAX_BYTES, Protocol, Provider, clean_model, endpoint, is_reserved, read, root, storage,
};
use crate::config::proxy_outbound::OutboundProxy;
use crate::profiles::stored_keys::SecretKey;

const TIMEOUT: Duration = Duration::from_secs(15);
const MAX_REPLY_BYTES: u64 = 64 * 1024;
const PROMPT: &str = "Reply OK.";

#[derive(Deserialize)]
#[serde(untagged)]
enum Input {
    Saved(Saved),
    Draft(DraftInput),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Saved {
    profile_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DraftInput {
    draft: Settings,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Settings {
    protocol: Protocol,
    base_url: String,
    model: String,
    api_key: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ErrorClass {
    Auth,
    ModelNotFound,
    QuotaOrRateLimit,
    Network,
    Tls,
    Timeout,
    BadEndpoint,
    Other,
}

impl ErrorClass {
    fn response(self) -> Value {
        let (class, message) = match self {
            Self::Auth => ("auth", "The API key was rejected or lacks permission."),
            Self::ModelNotFound => ("modelNotFound", "The model is unavailable to this API key."),
            Self::QuotaOrRateLimit => (
                "quotaOrRateLimit",
                "The provider reported a quota or rate limit.",
            ),
            Self::Network => ("network", "Could not reach the provider."),
            Self::Tls => (
                "tls",
                "Could not establish a secure connection to the provider.",
            ),
            Self::Timeout => ("timeout", "The provider request timed out."),
            Self::BadEndpoint => (
                "badEndpoint",
                "The URL did not provide the selected API protocol.",
            ),
            Self::Other => ("other", "The provider could not complete the test request."),
        };
        json!({ "class": class, "message": message })
    }
}

pub(super) fn apply(body: &[u8]) -> Result<(u16, Value), Failure> {
    if body.len() as u64 > MAX_BYTES {
        return Err(Failure::Invalid);
    }
    let input = serde_json::from_slice(body).map_err(|_| Failure::Invalid)?;
    let settings = match input {
        Input::Saved(Saved { profile_id }) => {
            if profile_id != profile_id.trim() || !is_reserved(&profile_id) {
                return Err(Failure::Invalid);
            }
            let record = storage(read(&storage(root())?, &profile_id))?.ok_or(Failure::Missing)?;
            Settings {
                protocol: record.protocol,
                base_url: record.base_url,
                model: record.model,
                api_key: record.api_key,
            }
        }
        Input::Draft(DraftInput { draft }) => {
            if crate::profiles::interface_urls::has_hidden_path(&draft.base_url) {
                return Err(Failure::Invalid);
            }
            draft
        }
    };
    let started = Instant::now();
    let result = settings
        .provider()
        .and_then(|profile| probe(&profile, TIMEOUT, &OutboundProxy::host()));
    let latency_ms = started.elapsed().as_millis() as u64;
    let (ok, model, error) = match result {
        Ok(model) => (true, model, Value::Null),
        Err(error) => (false, None, error.response()),
    };
    Ok((
        200,
        json!({
            "contractVersion": 2, "ok": ok, "latencyMs": latency_ms,
            "model": model, "error": error,
        }),
    ))
}

impl Settings {
    fn provider(self) -> Result<Provider, ErrorClass> {
        Ok(Provider {
            protocol: self.protocol,
            endpoint: endpoint(self.protocol, self.base_url.trim())
                .map_err(|_| ErrorClass::BadEndpoint)?,
            model: clean_model(&self.model)
                .map_err(|_| ErrorClass::ModelNotFound)?
                .to_owned(),
            key: SecretKey::new(&self.api_key).map_err(|_| ErrorClass::Auth)?,
        })
    }
}

fn probe(
    profile: &Provider,
    timeout: Duration,
    proxy: &OutboundProxy,
) -> Result<Option<String>, ErrorClass> {
    let agent = crate::profiles::model_discovery::provider_agent(timeout, proxy)
        .map_err(|_| ErrorClass::Network)?;
    let request = agent
        .post(profile.endpoint.as_str())
        .header("accept", "application/json");
    let (request, body) = match profile.protocol {
        Protocol::Responses => (
            request.header("authorization", format!("Bearer {}", profile.key.expose())),
            // OpenAI's Responses API accepts a minimum of 16 output tokens.
            json!({"model":profile.model,"input":PROMPT,"stream":false,"store":false,"max_output_tokens":16}),
        ),
        Protocol::Messages => (
            request
                .header("x-api-key", profile.key.expose())
                .header("anthropic-version", "2023-06-01"),
            json!({"model":profile.model,"messages":[{"role":"user","content":PROMPT}],"stream":false,"max_tokens":1}),
        ),
    };
    let mut reply = checked_operation!(Http, request.send_json(body)).map_err(transport_failure)?;
    let status = reply.status().as_u16();
    let mut bytes = Vec::new();
    reply
        .body_mut()
        .as_reader()
        .take(MAX_REPLY_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| transport_failure(error.into()))?;
    let body = if bytes.len() as u64 <= MAX_REPLY_BYTES {
        serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    if !(200..300).contains(&status) || !body["error"].is_null() || body["type"] == "error" {
        return Err(upstream_failure(status, &body["error"]));
    }
    let output = match profile.protocol {
        Protocol::Responses => &body["output"],
        Protocol::Messages => &body["content"],
    };
    if !output.is_array() {
        return Err(ErrorClass::BadEndpoint);
    }
    if matches!(
        body["status"].as_str(),
        Some("failed" | "cancelled" | "queued" | "in_progress")
    ) {
        return Err(ErrorClass::Other);
    }
    // Providers control the model field. Only return a bounded model identifier
    // and never return the supplied key, even if the server echoed it there.
    Ok(body["model"]
        .as_str()
        .filter(|model| {
            !model.is_empty()
                && model.len() <= 256
                && !model.contains(profile.key.expose())
                && model
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:/@+".contains(&byte))
        })
        .map(str::to_owned))
}

fn upstream_failure(status: u16, error: &Value) -> ErrorClass {
    let tag = |names: &[&str]| {
        ["code", "type"].iter().any(|key| {
            error[*key]
                .as_str()
                .is_some_and(|value| names.contains(&value))
        })
    };
    if status == 401
        || tag(&[
            "invalid_api_key",
            "authentication_error",
            "authorization_error",
            "permission_error",
        ])
    {
        ErrorClass::Auth
    } else if tag(&["model_not_found", "invalid_model", "unknown_model"])
        || (status == 404
            && error["type"] == "not_found_error"
            && error["message"]
                .as_str()
                .is_some_and(|message| message.starts_with("model:")))
    {
        ErrorClass::ModelNotFound
    } else if matches!(status, 402 | 429)
        || tag(&[
            "insufficient_quota",
            "rate_limit_error",
            "rate_limit_exceeded",
            "billing_hard_limit_reached",
            "credit_balance_too_low",
        ])
        || (status == 400
            && error["type"] == "invalid_request_error"
            && error["message"]
                .as_str()
                .is_some_and(|message| message.to_ascii_lowercase().contains("credit balance")))
    {
        ErrorClass::QuotaOrRateLimit
    } else {
        match status {
            403 => ErrorClass::Auth,
            408 | 504 => ErrorClass::Timeout,
            300..=399 | 404 | 405 | 410 | 415 => ErrorClass::BadEndpoint,
            _ => ErrorClass::Other,
        }
    }
}

fn transport_failure(error: ureq::Error) -> ErrorClass {
    use ureq::Error::*;
    match error {
        Timeout(_) => ErrorClass::Timeout,
        Tls(_) | TlsRequired | Rustls(_) => ErrorClass::Tls,
        Io(error)
            if matches!(
                error.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            ErrorClass::Timeout
        }
        Io(error)
            if error
                .get_ref()
                .is_some_and(|cause| cause.is::<rustls::Error>()) =>
        {
            ErrorClass::Tls
        }
        Io(_) | ConnectionFailed | HostNotFound | ConnectProxyFailed(_) | InvalidProxyUrl => {
            ErrorClass::Network
        }
        BadUri(_) | RequireHttpsOnly(_) | RedirectFailed | TooManyRedirects | Protocol(_) => {
            ErrorClass::BadEndpoint
        }
        Http(_) => ErrorClass::Auth,
        _ => ErrorClass::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::server::{read_simple_http_request, write_json_response};
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::thread::{self, JoinHandle};

    const KEY: &str = "fixture-write-only-key";

    fn fake(
        scheme: &str,
        serve: impl FnOnce(TcpStream) + Send + 'static,
    ) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = format!("{scheme}://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let thread = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            let stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "probe did not connect");
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("loopback fixture: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(4)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(4)))
                .unwrap();
            serve(stream);
        });
        (url, thread)
    }

    fn fixture(base_url: String) -> Settings {
        Settings {
            protocol: Protocol::Responses,
            base_url,
            model: "fixture".into(),
            api_key: KEY.into(),
        }
    }

    fn check_format(response: &Value) {
        super::super::super::schema_export::assert_valid(
            "feature-profiles",
            "testResult",
            response,
        );
        assert!(!response.to_string().contains(KEY));
    }

    #[test]
    fn feature_profiles_connectivity_tests_saved_and_draft_protocols() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (base, openai) = fake("http", |mut stream| {
            let request = read_simple_http_request(&mut stream).unwrap();
            assert_eq!(
                (request.method.as_str(), request.path.as_str()),
                ("POST", "/v1/responses")
            );
            assert!(
                request
                    .headers
                    .get("authorization")
                    .is_some_and(|header| header == &format!("Bearer {KEY}"))
            );
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(
                body,
                json!({"model":"fixture","input":"Reply OK.","stream":false,"store":false,"max_output_tokens":16})
            );
            write_json_response(
                &mut stream,
                200,
                "OK",
                &json!({
                    "status":"incomplete","model":"fixture-actual","output":[]
                }),
            )
            .unwrap();
        });
        let (_, created) = super::super::apply(
            "POST",
            None,
            &serde_json::to_vec(&json!({
                "name":"Fixture","protocol":"openaiResponses","baseUrl":base,
                "model":"fixture","quotaType":"balance","apiKey":KEY,
            }))
            .unwrap(),
        )
        .ok()
        .unwrap();
        let id = created["profile"]["id"].as_str().unwrap();
        let saved = json!({"profileId":id});
        super::super::super::schema_export::assert_valid("feature-profiles", "testRequest", &saved);
        let (_, result) = apply(&serde_json::to_vec(&saved).unwrap()).ok().unwrap();
        openai.join().unwrap();
        check_format(&result);
        assert_eq!(result["ok"], true);
        assert_eq!(result["model"], "fixture-actual");
        assert_eq!(result["error"], Value::Null);

        let (base, messages) = fake("http", |mut stream| {
            let request = read_simple_http_request(&mut stream).unwrap();
            assert_eq!(
                (request.method.as_str(), request.path.as_str()),
                ("POST", "/v1/messages")
            );
            assert!(
                request
                    .headers
                    .get("x-api-key")
                    .is_some_and(|header| header == KEY)
            );
            assert!(
                request
                    .headers
                    .get("anthropic-version")
                    .is_some_and(|header| header == "2023-06-01")
            );
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(
                body,
                json!({"model":"fixture","messages":[{"role":"user","content":"Reply OK."}],"stream":false,"max_tokens":1})
            );
            write_json_response(
                &mut stream,
                200,
                "OK",
                &json!({"model": KEY, "content": []}),
            )
            .unwrap();
        });
        let draft = json!({"draft":{"protocol":"anthropicMessages","baseUrl":base,"model":"fixture","apiKey":KEY}});
        super::super::super::schema_export::assert_valid("feature-profiles", "testRequest", &draft);
        let (_, result) = apply(&serde_json::to_vec(&draft).unwrap()).ok().unwrap();
        messages.join().unwrap();
        check_format(&result);
        assert_eq!(result["ok"], true);
        assert_eq!(result["model"], Value::Null);
        assert_eq!(
            super::super::records(&root().unwrap())
                .unwrap()
                .profiles
                .len(),
            1
        );
    }

    #[test]
    fn feature_profiles_connectivity_classifies_provider_errors_without_echo() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        for (status, reply, class) in [
            (401, json!({"error":{"message":KEY}}), "auth"),
            (
                404,
                json!({"error":{"code":"model_not_found","message":KEY}}),
                "modelNotFound",
            ),
            (429, json!({"error":{"message":KEY}}), "quotaOrRateLimit"),
            (
                400,
                json!({"error":{"type":"invalid_request_error","message":format!("Credit balance: {KEY}")}}),
                "quotaOrRateLimit",
            ),
            (
                404,
                json!({"error":{"type":"not_found_error","message":format!("model: {KEY}")}}),
                "modelNotFound",
            ),
            (404, json!({"message":KEY}), "badEndpoint"),
            (200, json!({"unrelated":KEY}), "badEndpoint"),
            (503, json!({"error":{"message":KEY}}), "other"),
        ] {
            let (base, server) = fake("http", move |mut stream| {
                read_simple_http_request(&mut stream).unwrap();
                write_json_response(&mut stream, status, "fixture", &reply).unwrap();
            });
            let input = json!({"draft":{"protocol":"openaiResponses","baseUrl":base,"model":"fixture","apiKey":KEY}});
            let (status, result) = apply(&serde_json::to_vec(&input).unwrap()).ok().unwrap();
            server.join().unwrap();
            check_format(&result);
            assert_eq!(status, 200);
            assert_eq!(result["ok"], false);
            assert_eq!(result["error"]["class"], class);
        }
    }

    #[test]
    fn feature_profiles_connectivity_classifies_loopback_transport_failures() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let (base, server) = fake("http", |mut stream| {
            read_simple_http_request(&mut stream).unwrap();
        });
        let result = probe(
            &fixture(base).provider().unwrap(),
            TIMEOUT,
            &OutboundProxy::Direct,
        );
        server.join().unwrap();
        assert_eq!(result, Err(ErrorClass::Network));

        let (base, server) = fake("https", |mut stream| {
            let mut hello = [0; 4096];
            assert!(stream.read(&mut hello).unwrap() > 0);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
                .unwrap();
        });
        let result = probe(
            &fixture(base).provider().unwrap(),
            TIMEOUT,
            &OutboundProxy::Direct,
        );
        server.join().unwrap();
        assert_eq!(result, Err(ErrorClass::Tls));

        let (base, server) = fake("http", |mut stream| {
            read_simple_http_request(&mut stream).unwrap();
            // Advertise a body, then stall. The global timeout also covers reads.
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 24\r\n\r\n")
                .unwrap();
            thread::sleep(Duration::from_millis(800));
        });
        let result = probe(
            &fixture(base).provider().unwrap(),
            Duration::from_millis(300),
            &OutboundProxy::Direct,
        );
        server.join().unwrap();
        assert_eq!(result, Err(ErrorClass::Timeout));
    }

    #[test]
    fn feature_profiles_connectivity_refuses_to_follow_redirects() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let target = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        target.set_nonblocking(true).unwrap();
        let location = format!("http://{}/redirect", target.local_addr().unwrap());
        let (base, server) = fake("http", move |mut stream| {
            read_simple_http_request(&mut stream).unwrap();
            write!(stream, "HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        });
        let result = probe(
            &fixture(base).provider().unwrap(),
            TIMEOUT,
            &OutboundProxy::Direct,
        );
        server.join().unwrap();
        assert_eq!(result, Err(ErrorClass::BadEndpoint));
        assert!(matches!(target.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock));
    }
}
