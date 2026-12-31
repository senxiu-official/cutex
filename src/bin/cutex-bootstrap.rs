//! Standalone, per-user entry point for hosts with an older desktop.
use std::io::{self, IsTerminal};

fn main() {
    let result = cutex::upgrade::bootstrap::run();
    if let Err(error) = &result {
        eprintln!("TethysUNE Core · {error:#}");
    } else {
        println!("TethysUNE Core 后端已就绪。请返回桌面重新连接。");
    }
    if cfg!(windows) && io::stdin().is_terminal() {
        eprintln!("按回车键关闭窗口。");
        let _ = io::stdin().read_line(&mut String::new());
    }
    if result.is_err() {
        std::process::exit(1);
    }
}
