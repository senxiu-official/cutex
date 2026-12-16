use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::profile_quota_agents::{self as quota, alert_mode, alerts::Outbox, View};
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;
use std::sync::{Mutex, MutexGuard};

pub const PATH: &str = "/v2/profile-quota-alerts";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetMode {
    mode: alert_mode::Mode,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SetWindow {
    window_id: String,
    reset_at: i64,
    armed: bool,
}

fn window_write_lock() -> anyhow::Result<MutexGuard<'static, ()>> {
    // Alias Profiles can address the same quota window. Serialize the full
    // cached read and validation with the write, outside the SQLite lock.
    static WRITES: Mutex<()> = Mutex::new(());
    WRITES
        .lock()
        .map_err(|_| anyhow::anyhow!("quota alert window update unavailable"))
}

fn current_cycle(view: &View, request: &SetWindow, now: i64) -> bool {
    request.reset_at > now
        && view.windows.iter().any(|window| {
            window.id == request.window_id
                && window.state == "known"
                && window.reset_at == Some(request.reset_at)
        })
}

#[derive(Debug, Eq, PartialEq)]
enum WindowUpdate {
    Applied,
    CycleChanged,
    ModeChanged,
}

fn update_window(
    store: &Outbox,
    view: &View,
    request: &SetWindow,
    now: i64,
) -> anyhow::Result<WindowUpdate> {
    if request.armed && !current_cycle(view, request, now) {
        return Ok(WindowUpdate::CycleChanged);
    }
    if !alert_mode::set_window(
        store,
        &view.pool_id,
        &request.window_id,
        request.reset_at,
        request.armed,
        now,
    )? {
        return Ok(WindowUpdate::ModeChanged);
    }
    Ok(WindowUpdate::Applied)
}

fn status(store: &Outbox, view: &View, now: i64) -> anyhow::Result<Value> {
    let mode = alert_mode::mode(store)?;
    let mut windows = Vec::with_capacity(view.windows.len());
    for window in &view.windows {
        let reset_at = window
            .reset_at
            .filter(|at| window.state == "known" && *at > now);
        let armed = match reset_at {
            Some(reset) if mode == alert_mode::Mode::ThisCycle => {
                alert_mode::window_armed(store, &view.pool_id, &window.id, reset, now)?
            }
            _ => false,
        };
        windows.push(json!({"id":window.id,"resetAt":reset_at,"armed":armed}));
    }
    Ok(json!({"mode":mode,"windows":windows}))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    root: bool,
    profile: Option<&str>,
) -> anyhow::Result<()> {
    let error = |stream: &mut TcpStream, status, reason, code, message| {
        super::server::write_v2_error(stream, status, reason, code, message, false, json!({}))
    };
    if !root
        || !crate::management::users::caller_is_owner()
        || crate::management::listeners::current_client_token()
            .is_some_and(|token| token.scope != crate::management::client_tokens::DeviceScope::Full)
    {
        return error(
            stream,
            403,
            "Forbidden",
            "owner_required",
            "Owner Management authority is required",
        );
    }
    if !matches!(request.method.as_str(), "GET" | "PUT") {
        return error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "Use GET or PUT",
        );
    }
    let store = Outbox::open_default()?;
    let write = request.method == "PUT";
    let Some(profile) = profile else {
        if write {
            let Ok(body) = serde_json::from_slice::<SetMode>(&request.body) else {
                return error(
                    stream,
                    400,
                    "Bad Request",
                    "invalid_request",
                    "A valid quota alert mode is required",
                );
            };
            alert_mode::set_mode(&store, body.mode)?;
        }
        return write_json_response(
            stream,
            200,
            "OK",
            &json!({"mode":alert_mode::mode(&store)?}),
        );
    };
    let _write = write.then(window_write_lock).transpose()?;
    let accounts = quota::profiles()?;
    let Some(account) = accounts
        .iter()
        .find(|a| a.id == profile || a.name == profile)
    else {
        return super::profiles_api::not_found(stream, profile);
    };
    let now = chrono::Utc::now().timestamp();
    let view = quota::view(account, &accounts, &[], now, &[])?;
    if write {
        let Ok(body) = serde_json::from_slice::<SetWindow>(&request.body) else {
            return error(
                stream,
                400,
                "Bad Request",
                "invalid_request",
                "A window, reset time and armed state are required",
            );
        };
        let now = chrono::Utc::now().timestamp();
        match update_window(&store, &view, &body, now)? {
            WindowUpdate::CycleChanged => {
                return error(
                    stream,
                    409,
                    "Conflict",
                    "quota_alert_cycle_changed",
                    "Refresh the quota window before arming this cycle",
                )
            }
            WindowUpdate::ModeChanged => {
                return error(
                    stream,
                    409,
                    "Conflict",
                    "quota_alert_mode_changed",
                    "The host is no longer in this-cycle mode",
                )
            }
            WindowUpdate::Applied => {}
        }
        let now = chrono::Utc::now().timestamp();
        let current = quota::view(account, &accounts, &[], now, &[])?;
        return write_json_response(stream, 200, "OK", &status(&store, &current, now)?);
    }
    write_json_response(stream, 200, "OK", &status(&store, &view, now)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(alias: &str, reset: i64) -> View {
        View {
            id: alias.into(),
            name: alias.into(),
            provider: "provider".into(),
            pool_id: "shared".into(),
            auto_pick: false,
            state: "known".into(),
            windows: vec![quota::Window {
                id: "5h".into(),
                label: None,
                state: "known".into(),
                remaining_percent: Some(12.0),
                reset_at: Some(reset),
                observed_at: Some(1000),
                forecast: quota::Forecast::default(),
            }],
            busy_member_count: 0,
            queued_member_count: 0,
            members: Vec::new(),
            members_truncated: false,
            top_consumers: None,
        }
    }

    #[test]
    fn profile_quota_alert_modes_late_old_cycle_cannot_override_a_new_alias_request() {
        let root = std::env::temp_dir().join(format!("quota-write-{}", uuid::Uuid::new_v4()));
        let store = Outbox::open(&root).unwrap();
        alert_mode::set_mode(&store, alert_mode::Mode::ThisCycle).unwrap();
        let (waiting, pending) = std::sync::mpsc::channel();
        let (unblock, ready) = std::sync::mpsc::channel();
        let old_root = root.clone();
        let older = std::thread::spawn(move || {
            let store = Outbox::open(&old_root).unwrap();
            let request = SetWindow {
                window_id: "5h".into(),
                reset_at: 2001,
                armed: true,
            };
            waiting.send(()).unwrap();
            ready.recv().unwrap();
            let _guard = window_write_lock().unwrap();
            update_window(&store, &sample("first alias", 5000), &request, 1000).unwrap()
        });
        pending.recv().unwrap();
        {
            let _guard = window_write_lock().unwrap();
            let request = SetWindow {
                window_id: "5h".into(),
                reset_at: 5000,
                armed: true,
            };
            assert_eq!(
                update_window(&store, &sample("second alias", 5000), &request, 1000).unwrap(),
                WindowUpdate::Applied
            );
        }
        unblock.send(()).unwrap();
        assert_eq!(older.join().unwrap(), WindowUpdate::CycleChanged);
        assert!(alert_mode::window_armed(&store, "shared", "5h", 5000, 1000).unwrap());
        assert!(!alert_mode::window_armed(&store, "shared", "5h", 2001, 1000).unwrap());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
