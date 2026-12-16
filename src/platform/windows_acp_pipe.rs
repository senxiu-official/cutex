//! Private ACP bootstrap on Windows. The server handle is never inheritable.

use anyhow::{ensure, Context};
use std::fs::File;
use std::io::{self, Write};
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::time::{Duration, Instant};
use windows_sys::Win32::Foundation::{
    ERROR_NO_DATA, ERROR_PIPE_CONNECTED, ERROR_PIPE_LISTENING, INVALID_HANDLE_VALUE, LocalFree,
};
use windows_sys::Win32::Security::Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW;
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId,
    PIPE_NOWAIT, PIPE_REJECT_REMOTE_CLIENTS,
};

pub struct Bootstrap {
    pub name: String,
    server: File,
}

impl Bootstrap {
    pub fn new() -> anyhow::Result<Self> {
        let name = format!(r"\\.\pipe\cutex-acp-{}", uuid::Uuid::new_v4());
        let wide: Vec<_> = name.encode_utf16().chain([0]).collect();
        let sddl: Vec<_> = "D:P(A;;GA;;;OW)".encode_utf16().chain([0]).collect();
        let mut descriptor = std::ptr::null_mut();
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl.as_ptr(), 1, &mut descriptor, std::ptr::null_mut())
        } == 0 {
            return Err(io::Error::last_os_error()).context("create owner-only ACP pipe ACL");
        }
        let attributes = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        let handle = unsafe {
            CreateNamedPipeW(wide.as_ptr(), PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS, 1, 4096, 4096, 0, &attributes)
        };
        let error = (handle == INVALID_HANDLE_VALUE).then(io::Error::last_os_error);
        unsafe { LocalFree(descriptor); }
        if let Some(error) = error { return Err(error).context("create ACP bootstrap pipe"); }
        Ok(Self { name, server: unsafe { File::from_raw_handle(handle) } })
    }

    pub fn authenticate(mut self, pid: u32, token: &[u8], deadline: Instant) -> anyhow::Result<File> {
        let handle = self.server.as_raw_handle();
        loop {
            ensure!(Instant::now() < deadline, "acp_daemon_bootstrap_timeout");
            let connected = unsafe { ConnectNamedPipe(handle, std::ptr::null_mut()) };
            if connected == 0 {
                match io::Error::last_os_error().raw_os_error().map(|error| error as u32) {
                    Some(ERROR_PIPE_LISTENING) => {
                        std::thread::sleep(Duration::from_millis(25));
                        continue;
                    }
                    Some(ERROR_NO_DATA) => {
                        unsafe { DisconnectNamedPipe(handle); }
                        continue;
                    }
                    Some(ERROR_PIPE_CONNECTED) => {}
                    _ => return Err(io::Error::last_os_error()).context("connect ACP bootstrap pipe"),
                }
            }
            let mut owner = 0;
            if unsafe { GetNamedPipeClientProcessId(handle, &mut owner) } != 0 && owner == pid {
                self.server.write_all(token)?;
                return Ok(self.server);
            }
            unsafe { DisconnectNamedPipe(handle); }
        }
    }
}
