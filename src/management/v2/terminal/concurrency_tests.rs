use super::*;
use std::io;
use std::sync::atomic::AtomicUsize;
use std::thread;
use std::time::Instant;

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Default)]
struct Signal {
    calls: Arc<AtomicUsize>,
    blocked: Option<Arc<std::sync::Barrier>>,
}

impl portable_pty::ChildKiller for Signal {
    fn kill(&mut self) -> io::Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(blocked) = &self.blocked {
            blocked.wait();
        }
        Ok(())
    }

    fn clone_killer(&self) -> Killer {
        Box::new(self.clone())
    }
}

fn fake(writer: impl Write + Send + 'static, signal: Signal) -> Arc<Terminal> {
    let id = format!("mock-{}", uuid::Uuid::new_v4());
    let terminal = Arc::new(Terminal {
        id: id.clone(),
        scope_kind: "session",
        root_id: id.clone(),
        cwd: String::new(),
        shell: String::new(),
        pid: None,
        created_at: String::new(),
        writer: Slot::new(Box::new(writer), "terminal_writer"),
        master: Mutex::new(None),
        killer: Slot::new(Box::new(signal), "terminal_signal"),
        state: Mutex::new(TerminalState {
            scrollback: VecDeque::new(),
            end_offset: 0,
            exited: false,
            exit_code: None,
            subscribers: Vec::new(),
            cols: 80,
            rows: 24,
        }),
    });
    registry().lock().unwrap().insert(id, terminal.clone());
    terminal
}

fn until(ready: impl Fn() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !ready() {
        assert!(
            Instant::now() < deadline,
            "terminal operation did not progress"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

struct Writer {
    chunks: mpsc::Sender<Vec<u8>>,
    resume: Option<mpsc::Receiver<()>>,
    fault: Option<&'static str>,
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.resume.is_none() && self.fault == Some("partial") {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let n = bytes.len().min(2);
        self.chunks.send(bytes[..n].to_vec()).unwrap();
        if self.fault != Some("flush") {
            if let Some(rx) = self.resume.take() {
                rx.recv_timeout(TIMEOUT).unwrap();
            }
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.chunks.send(Vec::new()).unwrap();
        if let Some(rx) = self.resume.take() {
            rx.recv_timeout(TIMEOUT).unwrap();
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }
}

fn blocked(
    fault: Option<&'static str>,
) -> (Arc<Terminal>, mpsc::Receiver<Vec<u8>>, mpsc::Sender<()>) {
    let (chunks, observed) = mpsc::channel();
    let (resume, waiting) = mpsc::channel();
    let writer = Writer {
        chunks,
        resume: Some(waiting),
        fault,
    };
    (fake(writer, Signal::default()), observed, resume)
}

fn submit(terminal: &Terminal, data: &str) -> thread::JoinHandle<WorkspaceResult<Value>> {
    let id = terminal.id.clone();
    let body = json!({"data": data}).to_string();
    thread::spawn(move || input(&id, body.as_bytes()))
}

#[test]
fn fifo_includes_flush_and_backpressure_does_not_block_another_terminal() {
    let (terminal, observed, resume) = blocked(None);
    let first = submit(&terminal, "abcd");
    assert_eq!(observed.recv_timeout(TIMEOUT).unwrap(), b"ab");
    let mut pending = Vec::new();
    for n in 0..8 {
        pending.push(submit(&terminal, &n.to_string()));
        until(|| terminal.writer.waiting() == n + 1);
    }
    assert_eq!(
        input(&terminal.id, br#"{"data":"x"}"#).unwrap_err().status,
        429
    );
    let other = fake(io::sink(), Signal::default());
    assert_eq!(
        input(&other.id, br#"{"data":"xyz"}"#).unwrap()["written"],
        3
    );
    kill(&other.id).unwrap();
    assert!(observed.try_recv().is_err());
    resume.send(()).unwrap();
    assert_eq!(first.join().unwrap().unwrap()["written"], 4);
    assert_eq!(observed.recv_timeout(TIMEOUT).unwrap(), b"cd");
    assert!(observed.recv_timeout(TIMEOUT).unwrap().is_empty());
    for (n, request) in pending.into_iter().enumerate() {
        assert_eq!(request.join().unwrap().unwrap()["written"], 1);
        assert_eq!(
            observed.recv_timeout(TIMEOUT).unwrap(),
            n.to_string().as_bytes()
        );
        assert!(observed.recv_timeout(TIMEOUT).unwrap().is_empty());
    }
    kill(&terminal.id).unwrap();
}

#[test]
fn close_rejects_queued_input_and_preserves_partial_write_and_flush_failures() {
    for fault in ["partial", "flush"] {
        let (terminal, observed, resume) = blocked(Some(fault));
        let first = submit(&terminal, "abcd");
        assert_eq!(observed.recv_timeout(TIMEOUT).unwrap(), b"ab");
        if fault == "flush" {
            assert_eq!(observed.recv_timeout(TIMEOUT).unwrap(), b"cd");
            assert!(observed.recv_timeout(TIMEOUT).unwrap().is_empty());
        }
        let pending = submit(&terminal, "never");
        until(|| terminal.writer.waiting() == 1);
        kill(&terminal.id).unwrap();
        assert_eq!(pending.join().unwrap().unwrap_err().code, "terminal_exited");
        assert!(!first.is_finished());
        resume.send(()).unwrap();
        let error = first.join().unwrap().unwrap_err();
        assert_eq!(error.code, "terminal_write_failed");
        assert!(error.message.contains(if fault == "flush" {
            "4 bytes"
        } else {
            "2 of 4"
        }));
        assert!(observed.try_recv().is_err());
    }
}

#[test]
fn blocked_hangup_is_unique_and_does_not_block_the_registry_or_the_exit_event() {
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let calls = Arc::new(AtomicUsize::new(0));
    let terminal = fake(
        io::sink(),
        Signal {
            calls: calls.clone(),
            blocked: Some(barrier.clone()),
        },
    );
    let id = terminal.id.clone();
    let closing = thread::spawn(move || kill(&id));
    until(|| calls.load(Ordering::SeqCst) == 1);
    terminal.mark_exited(None);
    assert_eq!(kill(&terminal.id).unwrap_err().code, "terminal_not_found");
    barrier.wait();
    assert_eq!(closing.join().unwrap().unwrap()["killed"], true);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[cfg(unix)]
mod unix {
    use super::*;
    use portable_pty::{Child, ChildKiller, ExitStatus};

    #[derive(Debug, Default)]
    struct Process {
        probes: usize,
        waits: usize,
        wake: Option<mpsc::Receiver<()>>,
    }
    impl ChildKiller for Process {
        fn kill(&mut self) -> io::Result<()> {
            panic!("the test child must never receive an OS signal")
        }
        fn clone_killer(&self) -> Killer {
            Box::new(Signal::default())
        }
    }
    impl Child for Process {
        fn process_id(&self) -> Option<u32> {
            None
        }
        fn wait(&mut self) -> io::Result<ExitStatus> {
            self.waits += 1;
            if let Some(rx) = self.wake.take() {
                rx.recv_timeout(TIMEOUT).unwrap();
            }
            Ok(ExitStatus::with_exit_code(7))
        }
        fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
            self.probes += 1;
            Ok((self.probes == 2).then(|| ExitStatus::with_exit_code(9)))
        }
    }

    #[test]
    fn no_pid_and_unsupported_waitid_do_not_disable_hangup_or_reap_twice() {
        let (tx, rx) = mpsc::channel();
        let mut child = Process {
            wake: Some(rx),
            ..Default::default()
        };
        let killer = Arc::new(Slot::new(child.clone_killer(), "terminal_signal"));
        let handle = killer.clone();
        let waiting = thread::spawn(move || {
            assert_eq!(wait_child(&handle, &mut child, None, |_| panic!()), Some(7));
            assert_eq!((child.waits, child.probes), (1, 0));
        });
        killer.with(|k| k.kill()).unwrap().unwrap();
        tx.send(()).unwrap();
        waiting.join().unwrap();

        let mut child = Process::default();
        let killer = Slot::new(child.clone_killer(), "terminal_signal");
        let result = wait_child(&killer, &mut child, Some(1), |_| {
            Err(io::Error::from_raw_os_error(libc::EINVAL))
        });
        assert_eq!(result, Some(9));
        assert_eq!((child.waits, child.probes), (0, 2));
        assert_eq!(killer.with(|_| ()), Err(Unavailable::Closed));
    }

    #[test]
    fn escalation_and_waiter_never_reference_a_reused_process() {
        let mut child = Process::default();
        let killer = Arc::new(Slot::new(child.clone_killer(), "terminal_signal"));
        let (entered, observe) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let handle = killer.clone();
        let escalator = thread::spawn(move || {
            after_grace(&handle, Duration::ZERO, || {
                entered.send(()).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
            })
        });
        observe.recv_timeout(TIMEOUT).unwrap();
        let handle = killer.clone();
        let waiter = thread::spawn(move || {
            assert_eq!(
                wait_child(&handle, &mut child, Some(1), |_| Ok(())),
                Some(7)
            );
            assert_eq!((child.waits, child.probes), (1, 0));
        });
        until(|| killer.waiting() == 1);
        release.send(()).unwrap();
        escalator.join().unwrap();
        waiter.join().unwrap();
        after_grace(&killer, Duration::ZERO, || {
            panic!("late process group signal")
        });
        assert_eq!(
            killer.with(|_| panic!("late hangup")),
            Err(Unavailable::Closed)
        );

        let mut child = Process::default();
        let retired = Slot::new(child.clone_killer(), "terminal_signal");
        assert_eq!(
            wait_child(&retired, &mut child, Some(1), |_| Err(
                io::Error::from_raw_os_error(libc::ECHILD)
            )),
            None
        );
        assert_eq!((child.waits, child.probes), (0, 0));
        after_grace(&retired, Duration::ZERO, || {
            panic!("signalled after ECHILD")
        });
    }
}
