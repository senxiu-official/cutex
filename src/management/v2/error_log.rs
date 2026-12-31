//! Bounded local diagnostic log. Never records request bodies or credentials.
use std::{cell::RefCell, io::Write, sync::Mutex};
use serde_json::{json, Value};
thread_local! { static REQUEST:RefCell<Value>=const {RefCell::new(Value::Null)}; }
static LOCK:Mutex<()>=Mutex::new(());
pub struct Scope(Value);

// Untrusted diagnostics only. Never use these hints for authorization,
// priority or metrics keys. Never log a raw client string or User-Agent.
fn build(value: &str) -> Option<&str> {
    fn component(s: &str) -> bool {
        (1..=5).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
            && (s == "0" || !s.starts_with('0'))
    }
    if value.len() > 24 { return None; }
    if let Some(revision) = value.strip_prefix('r') {
        return component(revision).then_some(value);
    }
    let version = match value.split_once("-r") {
        Some((v, r)) if component(r) => v,
        Some(_) => return None,
        None => value,
    };
    let mut parts = version.split('.');
    ((0..3).all(|_| parts.next().is_some_and(component)) && parts.next().is_none()).then_some(value)
}

fn source(request: &crate::http::server::SimpleHttpRequest) -> Value {
    let get = |key: &str| request.headers.get(key).map(String::as_str);
    let kind = match get("x-cutex-client") {
        Some(v @ ("desktop" | "mobile" | "web" | "cli" | "daemon" | "other")) => v,
        _ => "unknown",
    };
    // Desktop "background" means a read scheduled at background priority.
    // Foreground reads and writes use "foreground", regardless of window focus.
    let state = match get("x-cutex-client-state") {
        Some(v @ ("foreground" | "background")) => v,
        _ => "unknown",
    };
    let build = get("x-cutex-build").and_then(build).unwrap_or("unknown");
    json!({"type":kind, "build":build, "state":state})
}

pub(super) fn client() -> Option<Value> {
    REQUEST.with(|r| r.borrow().get("client").cloned())
}

/// Attach path-free operation diagnostics to the same eventId returned as diagnosticId.
pub fn operation_scope(key: &str, value: Value) -> Scope {
    let mut context = REQUEST.with(|r| r.borrow().clone());
    if !context.is_object() { context = json!({}); }
    context[key] = value;
    Scope(REQUEST.with(|r| r.replace(context)))
}
impl Drop for Scope {fn drop(&mut self){REQUEST.with(|r|*r.borrow_mut()=self.0.take());}}
pub fn scope(request:&crate::http::server::SimpleHttpRequest)->Scope {
    // These endpoints carry credentials or other sensitive input. Even malformed
    // requests must never copy body values into diagnostic identifier fields.
    let path = request.path.split('?').next().unwrap_or("");
    let body:Value=if path == super::profile_link::SECRET_PATH || super::text_rewrite::is_path(path)
        || path == super::profiles_api::KEY_CHECK_PATH
        || super::feature_profiles::is_path(path) || crate::pan::api::is_path(path)
        || super::voice::session(path).is_some()
        || super::service_notifications::parse_route(path).is_some() {
        Value::Null
    } else {serde_json::from_slice(&request.body).unwrap_or(Value::Null)};
    let mut ids=serde_json::Map::new();
    for key in ["action_id","actionId","requestId","cutex_session_id","session_id","threadId","native_id"] {
        if let Some(value)=body.get(key).and_then(Value::as_str){ids.insert(key.into(),json!(value.chars().take(200).collect::<String>()));}
    }
    let context=json!({"method":request.method,"path":request.path.split('?').next().unwrap_or("").chars().take(512).collect::<String>(),"ids":ids,"client":source(request)});
    Scope(REQUEST.with(|r|r.replace(context)))
}
pub fn record(status:u16,request_id:Option<&str>,code:&str,message:&str)->Option<String> {
    let event_id=uuid::Uuid::new_v4().to_string();
    let result=(||->anyhow::Result<()> {
        let _lock=LOCK.lock().map_err(|_|anyhow::anyhow!("diagnostic lock poisoned"))?;
        let dir=crate::config::paths::runtime_dir()?.join("service-logs");std::fs::create_dir_all(&dir)?;
        let path=dir.join("management-errors.jsonl");
        if std::fs::metadata(&path).is_ok_and(|m|m.len()>2*1024*1024) {
            let old=path.with_extension("jsonl.1");if old.exists(){std::fs::remove_file(&old)?;}std::fs::rename(&path,old)?;
        }
        let mut options=std::fs::OpenOptions::new();options.create(true).append(true);
        #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
        let mut f=options.open(path)?;
        let entry=json!({"time":chrono::Utc::now().to_rfc3339(),"eventId":event_id,"requestId":request_id,"httpStatus":status,"code":code,"message":message.chars().take(4096).collect::<String>(),"request":REQUEST.with(|r|r.borrow().clone())});
        writeln!(f,"{}",serde_json::to_string(&entry)?)?;Ok(())
    })();
    match result {Ok(())=>Some(event_id),Err(e)=>{eprintln!("Management diagnostic log unavailable: {e}");None}}
}

#[cfg(test)]
mod client_tests {
    use super::*;

    #[test]
    fn client_hints_are_bounded_request_scoped_and_not_inferred() {
        let mut request = crate::http::server::SimpleHttpRequest {
            method: "GET".into(), path: "/v2/sessions".into(),
            headers: Default::default(), body: Vec::new(),
        };
        let unknown = json!({"type":"unknown","build":"unknown","state":"unknown"});
        let _outer = scope(&request);
        assert_eq!(client().unwrap(), unknown);
        for name in ["x-cutex-client", "x-cutex-build", "x-cutex-client-state", "user-agent"] {
            request.headers.insert(name.into(), "Bearer secret/injection".into());
        }
        assert_eq!(source(&request), unknown);
        for bad in ["12345678", "01.2.3", "r-1", "r123456", "0.1.2-r3\nsecret", "1.2.3+private"] {
            assert_eq!(build(bad), None);
        }
        for good in ["0.2.12-r328", "1.0.0", "r347"] {
            request.headers.insert("x-cutex-client".into(), "desktop".into());
            request.headers.insert("x-cutex-build".into(), good.into());
            request.headers.insert("x-cutex-client-state".into(), "background".into());
            let _nested = scope(&request);
            let _operation = operation_scope("op", json!("test"));
            assert_eq!(client().unwrap(), json!({"type":"desktop","build":good,"state":"background"}));
            REQUEST.with(|r| assert!(!r.borrow().to_string().contains("secret")));
        }
        assert_eq!(client().unwrap(), unknown);
    }
}
