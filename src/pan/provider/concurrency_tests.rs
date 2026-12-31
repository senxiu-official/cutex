use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Mutex,
};

struct Offline {
    dir: PathBuf,
    service: Arc<Service>,
}

impl Offline {
    fn new(mock: impl Fn(&str, &[(&str, String)]) -> Result<Value> + Send + Sync + 'static) -> Self {
        let dir = std::env::temp_dir().join(format!("cutex-pan-offline-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut provider = Provider::fixture("http://offline.invalid");
        provider.mock_json = Some(Arc::new(mock));
        let service = Arc::new(Service::open(dir.join("pan"), provider).unwrap());
        configure(&service);
        Self { dir, service }
    }

    fn reopen(&self) -> Arc<Service> {
        Arc::new(Service::open(self.service.root.clone(), self.service.provider.clone()).unwrap())
    }

    fn target(&self) -> &str {
        self.dir.to_str().unwrap()
    }
}

impl Drop for Offline {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

fn configure(service: &Service) {
    service.configure(&json!({
        "appId":"fixture-app", "clientId":"fixture-client", "clientSecret":"fixture-secret"
    })).unwrap();
}

fn connect(service: &Service) -> Result<Value> {
    service.authorize_code(&json!({"code":"fixture-code", "redirectUri":"oob"}))
}

fn token_reply() -> Value {
    json!({"access_token":"fixture-access", "refresh_token":"fixture-refresh", "expires_in":3600})
}

fn file_reply() -> Value {
    json!({"errno":0,"list":[{"fs_id":7,"path":"/file","size":64}]})
}

fn expire(service: &Service) {
    let _account = service.lock(AUTH_LOCK).unwrap();
    let mut secrets = service.secrets().unwrap();
    secrets.token.as_mut().unwrap().expires = 0;
    service.save_secrets(&secrets).unwrap();
}

fn reply_gate() -> (mpsc::Receiver<()>, mpsc::Sender<()>, impl Fn() + Send + Sync) {
    let (entered, observed) = mpsc::channel();
    let (release, waiting) = mpsc::channel();
    let waiting = Mutex::new(waiting);
    let pause = move || {
        entered.send(()).unwrap();
        waiting.lock().unwrap().recv_timeout(Duration::from_secs(10)).unwrap();
    };
    (observed, release, pause)
}

#[test]
fn profile_lookup_allows_download_admission_and_cannot_enrich_replacement() {
    let (entered, release, pause) = reply_gate();
    let profiles = Arc::new(AtomicUsize::new(0));
    let count = profiles.clone();
    let f = Offline::new(move |path, _| match path {
        "/oauth/2.0/token" => Ok(token_reply()),
        "/rest/2.0/xpan/nas" if count.fetch_add(1, Ordering::SeqCst) == 0 => {
            pause();
            Ok(json!({"uk":"old-account"}))
        }
        "/rest/2.0/xpan/nas" => Ok(json!({"uk":"replacement"})),
        "/rest/2.0/xpan/file" | "/rest/2.0/xpan/multimedia" => Ok(file_reply()),
        _ => panic!("Unexpected mock request {path}"),
    });
    let other = f.reopen();
    let old = std::thread::spawn(move || connect(&other));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();

    assert_eq!(f.service.connection().unwrap()["state"], "connected");
    assert_eq!(profiles.load(Ordering::SeqCst), 1);
    let _worker = f.service.lock("worker.lock").unwrap();
    let download = f.service.start_download("before-switch", "/file", f.target(), Caller::owner())
        .unwrap();
    assert_eq!(f.service.disconnect().unwrap()["disconnected"], true);
    assert_eq!(f.service.download(&download.id).unwrap().state, "cancelled");
    configure(&f.service);
    assert_eq!(connect(&f.service).unwrap()["account"], Value::Null);
    assert_eq!(profiles.load(Ordering::SeqCst), 1);

    release.send(()).unwrap();
    assert_eq!(old.join().unwrap().unwrap_err().code, "pan_needs_auth");
    assert_eq!(f.service.connection().unwrap()["account"]["id"], "replacement");
}

#[test]
fn blocked_refresh_is_single_flight_and_cannot_restore_replaced_credentials() {
    let (entered, release, pause) = reply_gate();
    let refreshes = Arc::new(AtomicUsize::new(0));
    let count = refreshes.clone();
    let f = Offline::new(move |path, args| match path {
        "/oauth/2.0/token" if args[0].1 == "refresh_token" => {
            count.fetch_add(1, Ordering::SeqCst);
            pause();
            Ok(json!({"access_token":"stale-access","refresh_token":"stale-refresh"}))
        }
        "/oauth/2.0/token" => Ok(token_reply()),
        "/rest/2.0/xpan/nas" => Ok(json!({"uk":"fixture-account"})),
        _ => panic!("Unexpected mock request {path}"),
    });
    connect(&f.service).unwrap();
    expire(&f.service);
    let other = f.reopen();
    let old = std::thread::spawn(move || other.access_token());
    entered.recv_timeout(Duration::from_secs(5)).unwrap();

    assert_eq!(f.service.connection().unwrap()["state"], "connected");
    let busy = f.service.access_token().unwrap_err();
    assert_eq!(busy.code, "pan_connection_busy");
    assert!(busy.retryable);
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "pan::provider::concurrency_tests::refresh_process_probe"])
        .env("CUTEX_TEST_PAN_REFRESH_PROBE", f.service.root())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(child.status.success() && stdout.contains("1 passed"), "{stdout}");
    assert_eq!(refreshes.load(Ordering::SeqCst), 1);
    f.service.disconnect().unwrap();
    assert_eq!(f.service.connection().unwrap()["state"], "disconnected");
    configure(&f.service);
    connect(&f.service).unwrap();
    assert_eq!(f.service.access_token().unwrap(), "fixture-access");

    release.send(()).unwrap();
    assert_eq!(old.join().unwrap().unwrap_err().code, "pan_needs_auth");
    assert_eq!(f.service.access_token().unwrap(), "fixture-access");
}

#[test]
fn refresh_process_probe() {
    let Some(root) = std::env::var_os("CUTEX_TEST_PAN_REFRESH_PROBE") else {
        return;
    };
    let mut provider = Provider::fixture("http://offline.invalid");
    provider.mock_json = Some(Arc::new(|path, _| panic!("Unexpected mock request {path}")));
    let service = Service::open(PathBuf::from(root), provider).unwrap();
    assert_eq!(service.access_token().unwrap_err().code, "pan_connection_busy");
}

#[test]
fn orphaned_refresh_requires_reconnect_without_replay() {
    let f = Offline::new(|path, args| match path {
        "/oauth/2.0/token" if args[0].1 == "authorization_code" => Ok(token_reply()),
        "/rest/2.0/xpan/nas" => Ok(json!({"uk":"fixture-account"})),
        _ => panic!("Unexpected mock request {path}"),
    });
    connect(&f.service).unwrap();
    {
        let _account = f.service.lock(AUTH_LOCK).unwrap();
        let _refresh = f.service.try_refresh_lock().unwrap().unwrap();
        let mut secrets = f.service.secrets().unwrap();
        secrets.token.as_mut().unwrap().refreshing = true;
        f.service.save_secrets(&secrets).unwrap();
    }
    let other = f.reopen();
    assert_eq!(other.access_token().unwrap_err().code, "pan_needs_auth");
    assert_eq!(other.connection().unwrap()["state"], "needsAuth");
}

#[test]
fn device_poll_ignores_duplicates_and_cannot_commit_after_reconfiguration() {
    let (entered, release, pause) = reply_gate();
    let f = Offline::new(move |path, _| match path {
        "/oauth/2.0/device/code" => Ok(json!({
            "device_code":"fixture-device","user_code":"fixture-user",
            "verification_url":"http://offline.invalid/device"
        })),
        "/oauth/2.0/token" => {
            pause();
            Ok(token_reply())
        }
        _ => panic!("Unexpected mock request {path}"),
    });
    let auth = f.service.begin_auth().unwrap();
    let id = auth["id"].as_str().unwrap().to_string();
    let other = f.reopen();
    let old_id = id.clone();
    let old = std::thread::spawn(move || other.poll_auth(&old_id));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();

    // Make the poll due again while the first response is still outstanding.
    {
        let _account = f.service.lock(AUTH_LOCK).unwrap();
        let mut s = f.service.secrets().unwrap();
        s.auth.as_mut().unwrap().next_poll = 0;
        f.service.save_secrets(&s).unwrap();
    }
    assert_eq!(f.service.poll_auth(&id).unwrap()["state"], "pending");
    assert_eq!(connect(&f.service).unwrap_err().code, "pan_connection_busy");
    configure(&f.service);
    release.send(()).unwrap();
    assert_eq!(old.join().unwrap().unwrap_err().code, "pan_not_found");
    assert_eq!(f.service.connection().unwrap()["state"], "needsAuth");
    assert_eq!(f.service.poll_auth(&id).unwrap_err().code, "pan_not_found");
}

#[test]
fn metadata_from_previous_account_cannot_queue_download() {
    let (entered, release, pause) = reply_gate();
    let f = Offline::new(move |path, _| match path {
        "/oauth/2.0/token" => Ok(token_reply()),
        "/rest/2.0/xpan/nas" => Ok(json!({"uk":"fixture-account"})),
        "/rest/2.0/xpan/file" => Ok(file_reply()),
        "/rest/2.0/xpan/multimedia" => {
            pause();
            Ok(file_reply())
        }
        _ => panic!("Unexpected mock request {path}"),
    });
    connect(&f.service).unwrap();
    let other = f.reopen();
    let target = f.target().to_string();
    let old = std::thread::spawn(move || {
        other.start_download("from-old-account", "/file", &target, Caller::owner())
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    f.service.disconnect().unwrap();
    configure(&f.service);
    connect(&f.service).unwrap();
    release.send(()).unwrap();
    assert_eq!(old.join().unwrap().unwrap_err().code, "pan_needs_auth");
    assert!(f.service.downloads(10).unwrap().is_empty());
}

#[test]
fn late_token_error_cannot_retry_against_replacement() {
    let (entered, release, pause) = reply_gate();
    let f = Offline::new(move |path, args| match path {
        "/oauth/2.0/token" if args[0].1 == "authorization_code" => Ok(token_reply()),
        "/rest/2.0/xpan/nas" => Ok(json!({"uk":"fixture-account"})),
        "/rest/2.0/xpan/file" => {
            pause();
            Ok(json!({"errno":111}))
        }
        _ => panic!("Unexpected mock request {path}"),
    });
    connect(&f.service).unwrap();
    let other = f.reopen();
    let old = std::thread::spawn(move || other.files("/", 0, 100));
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    f.service.disconnect().unwrap();
    configure(&f.service);
    connect(&f.service).unwrap();

    release.send(()).unwrap();
    assert_eq!(old.join().unwrap().unwrap_err().code, "pan_needs_auth");
    assert_eq!(f.service.access_token().unwrap(), "fixture-access");
}
