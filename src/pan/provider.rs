use super::store::{App, Auth, Secrets, Token, AUTH_LOCK};
use super::*;
use crate::platform::lock_accounting::checked_operation;
use std::time::{Duration, Instant};
use ureq::unversioned::{
    resolver::DefaultResolver,
    transport::{Buffers, ConnectionDetails, Connector, DefaultConnector, NextTimeout, Transport},
};
use uuid::Uuid;

#[cfg(test)]
mod concurrency_tests;

const OAUTH_LOCK: &str = "auth-oauth.lock";
const PROFILE_LOCK: &str = "auth-profile.lock";
const REFRESH_WAIT: Duration = Duration::from_millis(250);

#[derive(Debug)]
struct DownloadIdleConnector;

impl Connector<Box<dyn Transport>> for DownloadIdleConnector {
    type Out = DownloadIdleTransport;

    fn connect(
        &self,
        _: &ConnectionDetails,
        chained: Option<Box<dyn Transport>>,
    ) -> std::result::Result<Option<Self::Out>, ureq::Error> {
        Ok(chained.map(DownloadIdleTransport))
    }
}

// ureq 3.4 has a whole-body deadline but exposes the underlying socket wait.
// Bound a silent body read without changing DNS, proxy, TLS or pooling.
#[derive(Debug)]
struct DownloadIdleTransport(Box<dyn Transport>);

impl Transport for DownloadIdleTransport {
    fn buffers(&mut self) -> &mut dyn Buffers {
        self.0.buffers()
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> std::result::Result<(), ureq::Error> {
        self.0.transmit_output(amount, timeout)
    }

    fn await_input(&mut self, mut timeout: NextTimeout) -> std::result::Result<bool, ureq::Error> {
        if timeout.reason == ureq::Timeout::RecvBody {
            timeout.after = timeout.after.min(Duration::from_secs(20).into());
        }
        self.0.await_input(timeout)
    }

    fn is_open(&mut self) -> bool {
        self.0.is_open()
    }

    fn is_tls(&self) -> bool {
        self.0.is_tls()
    }
}

#[derive(Clone)]
pub(super) struct Provider {
    api: String,
    oauth: String,
    test: bool,
    #[cfg(test)]
    mock_json: Option<Arc<MockJson>>,
}
#[cfg(test)]
type MockJson = dyn Fn(&str, &[(&str, String)]) -> Result<Value> + Send + Sync;

impl Provider {
    pub fn production() -> Self {
        Self {
            api: "https://pan.baidu.com".into(),
            oauth: "https://openapi.baidu.com".into(),
            test: false,
            #[cfg(test)]
            mock_json: None,
        }
    }
    #[cfg(test)]
    pub fn fixture(base: &str) -> Self {
        Self {
            api: base.into(),
            oauth: base.into(),
            test: true,
            mock_json: None,
        }
    }
    pub fn agent(&self) -> Result<ureq::Agent> {
        self.http_agent(false)
    }
    pub(super) fn transfer_agent(&self) -> Result<ureq::Agent> {
        self.http_agent(true)
    }
    fn http_agent(&self, transfer: bool) -> Result<ureq::Agent> {
        let proxy = if self.test {
            crate::config::proxy_outbound::OutboundProxy::Direct
        } else {
            crate::config::proxy_outbound::OutboundProxy::host()
        };
        let builder = ureq::Agent::config_builder()
            .max_redirects(0)
            .http_status_as_error(false);
        let builder = if transfer {
            builder
                .timeout_resolve(Some(Duration::from_secs(15)))
                .timeout_connect(Some(Duration::from_secs(15)))
                .timeout_send_request(Some(Duration::from_secs(15)))
                .timeout_recv_response(Some(Duration::from_secs(30)))
        } else {
            builder.timeout_global(Some(Duration::from_secs(60)))
        };
        let config = proxy
            .apply(builder)
            .map_err(|_| {
                Error::new(
                    "pan_network_error",
                    "The host outbound proxy is invalid or unsupported",
                    false,
                )
            })?
            .build();
        if transfer {
            Ok(ureq::Agent::with_parts(
                config,
                DefaultConnector::default().chain(DownloadIdleConnector),
                DefaultResolver::default(),
            ))
        } else {
            Ok(config.new_agent())
        }
    }
    fn json(&self, oauth: bool, path: &str, args: &[(&str, String)]) -> Result<Value> {
        #[cfg(test)]
        if let Some(mock) = &self.mock_json {
            return mock(path, args);
        }
        let base = if oauth { &self.oauth } else { &self.api };
        let mut url = url::Url::parse(&format!("{base}{path}"))
            .map_err(|_| Error::invalid("invalid provider address"))?;
        url.query_pairs_mut()
            .extend_pairs(args.iter().map(|(k, v)| (*k, v.as_str())));
        let mut response = checked_operation!(Http, self
            .agent()?
            .get(url.as_str())
            .header("User-Agent", "pan.baidu.com")
            .call())
            .map_err(|_| {
                Error::new(
                    "pan_network_error",
                    "Baidu request failed or timed out",
                    true,
                )
            })?;
        let status = response.status().as_u16();
        let body = response
            .body_mut()
            .with_config()
            .limit(4 * 1024 * 1024)
            .read_json::<Value>();
        if !response.status().is_success() {
            let error = if status == 429 {
                Error::new("pan_rate_limited", "Baidu request quota exceeded", true)
            } else {
                Error::new(
                    "pan_provider_error",
                    "Baidu returned an HTTP error",
                    status >= 500,
                )
            };
            return Err(match body {
                Ok(reply) => error.with_provider_reply(&reply),
                Err(_) => error,
            });
        }
        body.map_err(|_| {
            Error::new(
                "pan_provider_error",
                "Baidu returned invalid or oversized JSON",
                false,
            )
        })
    }
    pub fn download_url(&self, raw: &str, token: Option<&str>) -> Result<url::Url> {
        let mut url = url::Url::parse(raw)
            .map_err(|_| Error::new("pan_provider_error", "Invalid download address", false))?;
        let host = url.host_str().unwrap_or("");
        let valid = url.scheme() == "https"
            && ["baidu.com", "baidupcs.com", "baidubce.com"]
                .iter()
                .any(|suffix| host == *suffix || host.ends_with(&format!(".{suffix}")))
            && url.port().is_none();
        let local_fixture = self.test
            && url.scheme() == "http"
            && url.origin() == url::Url::parse(&self.api).unwrap().origin();
        if (!valid && !local_fixture)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::new(
                "pan_provider_error",
                "Baidu returned an unsupported download origin",
                false,
            ));
        }
        if let Some(token) = token {
            let pairs: Vec<(String, String)> = url
                .query_pairs()
                .filter(|(k, _)| k != "access_token")
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            url.set_query(None);
            url.query_pairs_mut()
                .extend_pairs(pairs)
                .append_pair("access_token", token);
        }
        Ok(url)
    }
}
fn check(v: &Value) -> Result<()> {
    let errno = provider_errno(v).unwrap_or(0);
    if errno == 0 && v.get("error").is_none() {
        return Ok(());
    }
    Err((match errno {
        -6 | 110 | 111 | 20016 | 20017 | 31045 => needs_auth(),
        20012 => Error::new("pan_rate_limited", "Baidu API quota exceeded", true),
        20013 | 31024 | 31066 => Error::new(
            "pan_permission_denied",
            "Baidu refused this operation or directory",
            false,
        ),
        31034 | 31061 | 12 => Error::new("pan_not_found", "Netdisk file not found", false),
        _ => Error::new(
            "pan_provider_error",
            "Baidu rejected the request; check application permissions and account",
            false,
        ),
    })
    .with_provider_reply(v))
}
pub(super) fn needs_auth() -> Error {
    Error::new("pan_needs_auth", "Connect the Baidu account again", false)
}
fn auth_busy() -> Error {
    Error::new(
        "pan_connection_busy",
        "A Baidu account operation is in progress",
        true,
    )
}
fn auth_not_found() -> Error {
    Error::new("pan_not_found", "Authorization attempt not found", false)
}
impl Service {
    pub fn connection(&self) -> Result<Value> {
        Ok(connection(&self.enrich_account(None)?))
    }
    pub fn configure(&self, body: &Value) -> Result<Value> {
        let app: App = serde_json::from_value(body.clone())
            .map_err(|_| Error::invalid("appId, clientId and clientSecret are required"))?;
        if [&app.app_id, &app.client_id, &app.client_secret]
            .iter()
            .any(|s| s.trim().is_empty() || s.len() > 4096)
        {
            return Err(Error::invalid("invalid application credentials"));
        }
        let _guard = self.lock(AUTH_LOCK)?;
        let mut secrets = self.live_secrets()?;
        if secrets.token.is_some() {
            return Err(Error::new(
                "pan_connection_busy",
                "Disconnect before changing application",
                false,
            ));
        }
        secrets.app = Some(app);
        secrets.auth = None;
        secrets.auth_operation = None;
        self.save_secrets(&secrets)?;
        Ok(connection(&secrets))
    }
    pub fn disconnect(&self) -> Result<Value> {
        let _guard = self.lock(AUTH_LOCK)?;
        // Hold the account lock while fencing creation of new jobs and
        // persisting cancellation of all existing active jobs.
        loop {
            let ids = self.cancellable_tasks()?;
            if ids.is_empty() {
                break;
            }
            for id in ids {
                self.control(&id, "cancel")?;
            }
        }
        self.save_secrets(&Secrets::default())?;
        Ok(json!({"disconnected":true}))
    }
    pub fn begin_auth(&self) -> Result<Value> {
        let (app, operation, _oauth) = {
            let _guard = self.lock(AUTH_LOCK)?;
            let mut s = self.live_secrets()?;
            let app = s.app.clone().ok_or_else(|| {
                Error::new(
                    "pan_not_configured",
                    "Configure the existing Baidu application first",
                    false,
                )
            })?;
            if s.token.is_some() {
                return Err(Error::new(
                    "pan_connection_busy",
                    "The account is already connected",
                    false,
                ));
            }
            if let Some(a) = &s.auth {
                if a.state == "pending" && a.expires > chrono::Utc::now().timestamp() {
                    return Ok(auth_view(a, &s));
                }
            }
            let oauth = self.try_lock(OAUTH_LOCK)?.ok_or_else(auth_busy)?;
            let operation = self.claim_authorization(&mut s)?;
            (app, operation, oauth)
        };
        let reply = self.request_device_code(&app);
        let s = self.finish_authorization(operation, |s| {
            s.auth = Some(reply?);
            Ok(())
        })?;
        Ok(auth_view(s.auth.as_ref().unwrap(), &s))
    }
    fn request_device_code(&self, app: &App) -> Result<Auth> {
        let v = self.provider.json(
            true,
            "/oauth/2.0/device/code",
            &[
                ("response_type", "device_code".into()),
                ("client_id", app.client_id.clone()),
                ("scope", "basic,netdisk".into()),
            ],
        )?;
        check(&v)?;
        let get = |k: &str| {
            v[k].as_str()
                .filter(|x| !x.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    Error::new(
                        "pan_provider_error",
                        "Baidu returned incomplete device authorization",
                        false,
                    )
                })
        };
        let url = get("verification_url")?;
        let u = url::Url::parse(&url)
            .map_err(|_| Error::new("pan_provider_error", "Invalid authorization URL", false))?;
        if !self.provider.test
            && (u.scheme() != "https" || u.host_str() != Some("openapi.baidu.com"))
        {
            return Err(Error::new(
                "pan_provider_error",
                "Unexpected authorization origin",
                false,
            ));
        }
        Ok(Auth {
            id: Uuid::new_v4().to_string(),
            code: get("device_code")?,
            url,
            user: get("user_code")?,
            expires: chrono::Utc::now().timestamp()
                + v["expires_in"].as_i64().unwrap_or(300).clamp(1, 3600),
            interval: v["interval"].as_i64().unwrap_or(5).clamp(5, 60),
            next_poll: 0,
            state: "pending".into(),
            error: None,
        })
    }
    pub fn poll_auth(&self, id: &str) -> Result<Value> {
        let (app, mut auth, at, operation, oauth) = {
            let _guard = self.lock(AUTH_LOCK)?;
            let mut s = self.live_secrets()?;
            let mut auth = s
                .auth
                .clone()
                .filter(|a| a.id == id)
                .ok_or_else(auth_not_found)?;
            let at = chrono::Utc::now().timestamp();
            if auth.state != "pending" || (at < auth.next_poll && at < auth.expires) {
                return Ok(auth_view(&auth, &s));
            }
            let Some(oauth) = self.try_lock(OAUTH_LOCK)? else {
                return Ok(auth_view(&auth, &s));
            };
            if at >= auth.expires {
                auth.state = "expired".into();
                s.auth = Some(auth.clone());
                self.save_secrets(&s)?;
                return Ok(auth_view(&auth, &s));
            }
            let app = s.app.clone().ok_or_else(needs_auth)?;
            auth.next_poll = at + auth.interval;
            s.auth = Some(auth.clone());
            let operation = self.claim_authorization(&mut s)?;
            (app, auth, at, operation, oauth)
        };
        let reply = self.provider.json(
            true,
            "/oauth/2.0/token",
            &[
                ("grant_type", "device_token".into()),
                ("code", auth.code.clone()),
                ("client_id", app.client_id),
                ("client_secret", app.client_secret),
            ],
        );
        let s = self.finish_authorization(operation, |s| {
            let v = reply?;
            match v["error"].as_str() {
                Some("authorization_pending") => {}
                Some("slow_down") => {
                    auth.interval = (auth.interval + 5).min(60);
                    auth.next_poll = at + auth.interval;
                }
                Some("expired_token") => auth.state = "expired".into(),
                Some(_) => {
                    auth.state = "failed".into();
                    auth.error = Some(needs_auth());
                }
                None => {
                    s.token = Some(self.token_from(&v, operation)?);
                    auth.state = "connected".into();
                }
            }
            s.auth = Some(auth.clone());
            Ok(())
        })?;
        drop(oauth);
        if auth.state == "connected" {
            let current = self.enrich_account(Some(operation))?;
            let auth = current
                .auth
                .as_ref()
                .filter(|a| a.id == id)
                .ok_or_else(auth_not_found)?;
            return Ok(auth_view(auth, &current));
        }
        Ok(auth_view(&auth, &s))
    }
    pub fn authorize_code(&self, body: &Value) -> Result<Value> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Code {
            code: String,
            redirect_uri: String,
        }
        let code: Code = serde_json::from_value(body.clone())
            .map_err(|_| Error::invalid("code and redirectUri required"))?;
        if code.code.is_empty() || code.redirect_uri.is_empty() {
            return Err(Error::invalid("code and redirectUri required"));
        }
        let (app, operation, oauth) = {
            let _guard = self.lock(AUTH_LOCK)?;
            let mut s = self.live_secrets()?;
            if s.token.is_some() {
                return Err(Error::new(
                    "pan_connection_busy",
                    "Disconnect before replacing account authorization",
                    false,
                ));
            }
            let app = s.app.clone().ok_or_else(needs_auth)?;
            let oauth = self.try_lock(OAUTH_LOCK)?.ok_or_else(auth_busy)?;
            let operation = self.claim_authorization(&mut s)?;
            (app, operation, oauth)
        };
        let reply = self.provider.json(
            true,
            "/oauth/2.0/token",
            &[
                ("grant_type", "authorization_code".into()),
                ("code", code.code),
                ("redirect_uri", code.redirect_uri),
                ("client_id", app.client_id),
                ("client_secret", app.client_secret),
            ],
        );
        self.finish_authorization(operation, |s| {
            let v = reply?;
            check(&v)?;
            s.token = Some(self.token_from(&v, operation)?);
            s.auth = None;
            Ok(())
        })?;
        drop(oauth);
        let s = self.enrich_account(Some(operation))?;
        if !s
            .token
            .as_ref()
            .is_some_and(|t| t.connection_id == operation)
        {
            return Err(needs_auth());
        }
        Ok(connection(&s))
    }
    // Hold the OAuth lock until the claim has been committed or invalidated.
    // A stale result cannot write credentials after configure or disconnect.
    fn claim_authorization(&self, secrets: &mut Secrets) -> Result<Uuid> {
        let operation = Uuid::new_v4();
        secrets.auth_operation = Some(operation);
        self.save_secrets(secrets)?;
        Ok(operation)
    }
    fn finish_authorization(
        &self,
        operation: Uuid,
        apply: impl FnOnce(&mut Secrets) -> Result<()>,
    ) -> Result<Secrets> {
        let _guard = self.lock(AUTH_LOCK)?;
        let mut secrets = self.secrets()?;
        if secrets.auth_operation != Some(operation) {
            return Err(auth_not_found());
        }
        secrets.auth_operation = None;
        let result = apply(&mut secrets);
        self.save_secrets(&secrets)?;
        result?;
        Ok(secrets)
    }
    fn token_from(&self, v: &Value, connection_id: Uuid) -> Result<Token> {
        let access = v["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(needs_auth)?
            .to_string();
        let refresh = v["refresh_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(needs_auth)?
            .to_string();
        Ok(Token {
            access,
            refresh,
            expires: chrono::Utc::now().timestamp()
                + v["expires_in"]
                    .as_i64()
                    .unwrap_or(2592000)
                    .clamp(1, 31536000),
            account: Value::Null,
            connection_id,
            revision: 0,
            refreshing: false,
        })
    }
    fn enrich_account(&self, expected: Option<Uuid>) -> Result<Secrets> {
        let (connection_id, access, _profile) = {
            let _guard = self.lock(AUTH_LOCK)?;
            let s = self.live_secrets()?;
            let Some(token) = s.token.as_ref().filter(|t| {
                t.account.is_null()
                    && !t.refreshing
                    && expected.is_none_or(|id| t.connection_id == id)
            }) else {
                return Ok(s);
            };
            let Some(profile) = self.try_lock(PROFILE_LOCK)? else {
                return Ok(s);
            };
            (token.connection_id, token.access.clone(), profile)
        };
        let account = self.account_info(&access);
        let _guard = self.lock(AUTH_LOCK)?;
        let mut s = self.live_secrets()?;
        if let Ok(account) = account {
            if let Some(token) = s
                .token
                .as_mut()
                .filter(|t| t.connection_id == connection_id && t.account.is_null())
            {
                token.account = account;
                self.save_secrets(&s)?;
            }
        }
        Ok(s)
    }
    fn account_info(&self, access: &str) -> Result<Value> {
        let mut user = self.provider.json(
            false,
            "/rest/2.0/xpan/nas",
            &[
                ("method", "uinfo".into()),
                ("access_token", access.to_string()),
            ],
        )?;
        check(&user)?;
        if user["data"].is_object() {
            user = user["data"].clone();
        }
        let id = user["uk"]
            .as_str()
            .map(str::to_string)
            .or_else(|| user["uk"].as_u64().map(|n| n.to_string()))
            .ok_or_else(|| {
                Error::new(
                    "pan_provider_error",
                    "Baidu returned no account identity",
                    false,
                )
            })?;
        let account = json!({"id":id,"name":user["baidu_name"].as_str().or_else(||user["netdisk_name"].as_str()).unwrap_or(""),"vipType":user["vip_type"].as_u64().unwrap_or(0)});
        Ok(account)
    }
    pub(super) fn access_token(&self) -> Result<String> {
        Ok(self.access_token_for(None)?.access)
    }
    fn access_token_for(&self, mut expected: Option<Uuid>) -> Result<Token> {
        let deadline = Instant::now() + REFRESH_WAIT;
        let (app, token, _refresh) = loop {
            let guard = self.lock(AUTH_LOCK)?;
            let mut s = self.live_secrets()?;
            let token = s.token.as_mut().ok_or_else(needs_auth)?;
            if *expected.get_or_insert(token.connection_id) != token.connection_id {
                return Err(needs_auth());
            }
            if !token.refreshing && token.expires > chrono::Utc::now().timestamp() + 60 {
                return Ok(token.clone());
            }
            // A live refreshing marker may turn orphaned after live_secrets().
            // Recheck it on the next iteration instead of replaying it.
            if !token.refreshing {
                if let Some(refresh) = self.try_refresh_lock()? {
                    let app = s.app.clone().ok_or_else(needs_auth)?;
                    token.refreshing = true;
                    let token = token.clone();
                    self.save_secrets(&s)?;
                    break (app, token, refresh);
                }
            }
            drop(guard);
            if Instant::now() >= deadline {
                return Err(auth_busy());
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let reply = self.provider.json(
            true,
            "/oauth/2.0/token",
            &[
                ("grant_type", "refresh_token".into()),
                ("refresh_token", token.refresh.clone()),
                ("client_id", app.client_id),
                ("client_secret", app.client_secret),
            ],
        );
        let _guard = self.lock(AUTH_LOCK)?;
        let mut s = self.secrets()?;
        let current = s
            .token
            .as_ref()
            .filter(|current| current.refreshing && current.same_revision(&token))
            .ok_or_else(needs_auth)?;
        let result = reply.and_then(|reply| self.token_from(&reply, current.connection_id));
        if let Ok(mut new) = result {
            new.account = current.account.clone();
            new.revision = current.revision + 1;
            s.token = Some(new.clone());
            self.save_secrets(&s)?;
            return Ok(new);
        }
        // Invalid or uncertain refreshes require reconnecting. If saving the
        // cleared state fails, the persisted marker still forbids replay.
        s.token = None;
        s.auth = None;
        self.save_secrets(&s)?;
        Err(needs_auth())
    }
    pub(super) fn call(&self, path: &str, args: &[(&str, String)]) -> Result<Value> {
        let mut token = self.access_token_for(None)?;
        let mut args = args.to_vec();
        args.push(("access_token", token.access.clone()));
        let mut v = self.provider.json(false, path, &args)?;
        if matches!(provider_errno(&v), Some(20016 | 111)) {
            {
                let _guard = self.lock(AUTH_LOCK)?;
                let mut s = self.secrets()?;
                if let Some(current) = s
                    .token
                    .as_mut()
                    .filter(|current| !current.refreshing && current.same_revision(&token))
                {
                    current.expires = 0;
                    self.save_secrets(&s)?;
                }
            }
            token = self
                .access_token_for(Some(token.connection_id))
                .map_err(|e| e.with_provider_reply(&v))?;
            args.last_mut().unwrap().1 = token.access.clone();
            v = self.provider.json(false, path, &args)?;
        }
        if let Err(e) = check(&v) {
            if e.code == "pan_needs_auth" {
                let _guard = self.lock(AUTH_LOCK)?;
                let mut s = self.secrets()?;
                if s
                    .token
                    .as_ref()
                    .is_some_and(|current| !current.refreshing && current.same_revision(&token))
                {
                    s.token = None;
                    s.auth = None;
                    self.save_secrets(&s)?;
                }
            }
            return Err(e);
        }
        Ok(v)
    }
}
fn connection(s: &Secrets) -> Value {
    json!({"configured":s.app.is_some(),"state":if s.token.is_some(){"connected"}else if s.app.is_some(){"needsAuth"}else{"disconnected"},
        "appId":s.app.as_ref().map(|a|&a.app_id),"clientId":s.app.as_ref().map(|a|&a.client_id),
        "account":s.token.as_ref().map(|t|&t.account),"expiresAt":s.token.as_ref().map(|t|instant(t.expires))})
}
fn auth_view(a: &Auth, s: &Secrets) -> Value {
    let mut v = json!({"id":a.id,"state":a.state,"verificationUrl":a.url,"userCode":a.user,"expiresAt":instant(a.expires),"intervalSeconds":a.interval});
    if a.state == "connected" {
        v["connection"] = connection(s);
    }
    if let Some(e) = &a.error {
        v["error"] = json!(e);
    }
    v
}
