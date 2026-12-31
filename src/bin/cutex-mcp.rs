fn main() {
    cutex::platform::lock_accounting::runtime::start().expect("initialize private lock trace");
    cutex::config::proxy::ensure_process_loopback_no_proxy();
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--pa-file-write-check")) {
        if cutex::personal_assistants::write_check::run_command_hook().is_err() {
            eprintln!("Personal Assistant project-write check failed; the edit is blocked. Check the runtime identity, verified facade and cutex connection before retrying.");
            std::process::exit(2);
        }
        return;
    }
    if cutex::agent_bus::mcp::run().is_err() {
        eprintln!("Cutex MCP configuration or protocol failure");
        std::process::exit(2);
    }
}
