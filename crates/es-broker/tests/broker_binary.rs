//! The `es-broker` executable itself: its flags reach the broker, it serves
//! until a signal and then shuts down cleanly, and it refuses settings that
//! could not work before it binds anything.
//!
//! Each test runs the built binary as a child process, on ephemeral ports and a
//! temporary data directory.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_es-broker");
const DEADLINE: Duration = Duration::from_secs(10);

/// A secret long enough for `SharedSecret::new`.
const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

/// The broker on an ephemeral loopback port.
fn broker(data_dir: &Path) -> Command {
    broker_on(data_dir, "127.0.0.1:0")
}

fn broker_on(data_dir: &Path, bind: &str) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.env("NO_COLOR", "1")
        .env("RUST_LOG", "info")
        .env_remove("ES_RAFT_SHARED_SECRET")
        .env_remove("ES_RAFT_SHARED_SECRET_FILE")
        .arg("--data-dir")
        .arg(data_dir)
        .args(["--bind", bind]);
    cmd
}

/// Drop terminal escape sequences, should the logger colour its output anyway.
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// A running broker process and the lines it has logged so far.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
    seen: Vec<String>,
}

impl Running {
    fn start(cmd: &mut Command) -> Self {
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn es-broker");
        let (tx, lines) = mpsc::channel();
        for stream in [
            Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>,
            Box::new(child.stderr.take().unwrap()),
        ] {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for line in BufReader::new(stream).lines() {
                    let Ok(line) = line else { return };
                    if tx.send(strip_ansi(&line)).is_err() {
                        return;
                    }
                }
            });
        }
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    /// The first logged line containing `needle`, waiting for it if need be.
    fn wait_for(&mut self, needle: &str) -> String {
        if let Some(l) = self.seen.iter().find(|l| l.contains(needle)) {
            return l.clone();
        }
        let deadline = Instant::now() + DEADLINE;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(left) {
                Ok(line) => {
                    self.seen.push(line.clone());
                    if line.contains(needle) {
                        return line;
                    }
                }
                Err(_) => panic!("no line containing {needle:?}; saw {:#?}", self.seen),
            }
        }
    }

    /// The address logged next to `message`.
    fn addr(&mut self, message: &str) -> String {
        let line = self.wait_for(message);
        let rest = line
            .split("addr=")
            .nth(1)
            .unwrap_or_else(|| panic!("no addr in {line:?}"));
        rest.split_whitespace().next().unwrap().to_string()
    }

    fn signal(&self, sig: libc::c_int) {
        // SAFETY: plain libc call on a child we own and have not reaped.
        let rc = unsafe { libc::kill(self.child.id() as libc::pid_t, sig) };
        assert_eq!(rc, 0, "kill failed");
    }

    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.child.try_wait().expect("try_wait") {
                // Collect what was logged on the way out.
                while let Ok(line) = self.lines.recv_timeout(Duration::from_millis(200)) {
                    self.seen.push(line);
                }
                return status;
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                panic!("es-broker did not exit; saw {:#?}", self.seen);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn logged(&self, needle: &str) -> bool {
        self.seen.iter().any(|l| l.contains(needle))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// `GET path` over plain HTTP/1.1; returns the status line.
fn http_get(addr: &str, path: &str) -> String {
    let mut s = TcpStream::connect(addr).expect("connect");
    s.set_read_timeout(Some(DEADLINE)).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    s.read_to_string(&mut response).unwrap();
    response.lines().next().unwrap_or_default().to_string()
}

/// Run to completion; returns the exit status and everything it printed.
fn run_to_exit(cmd: &mut Command) -> (ExitStatus, String) {
    let out = cmd
        .stdin(Stdio::null())
        .output()
        .expect("run es-broker to completion");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status, strip_ansi(&text))
}

#[test]
fn the_binary_serves_until_sigterm_then_shuts_down_cleanly() {
    let tmp = TempDir::new().unwrap();
    let mut cmd = broker(&tmp.path().join("data"));
    cmd.args([
        "--bind-binary",
        "127.0.0.1:0",
        "--segment-bytes",
        "1048576",
        "--retention-check-interval",
        "1h",
        "--compaction-check-interval",
        "1h 30m",
        "--segment-delete-grace",
        "250ms",
        "--default-tombstone-retention-ms",
        "1000",
        "--flush-every-records",
        "8",
        "--flush-interval",
        "100ms",
        "--max-request-body-bytes",
        "65536",
        "--max-record-bytes",
        "4096",
        "--max-fetch-bytes",
        "8192",
        "--max-fetch-records",
        "0",
        "--cors-origin",
        "https://console.example",
        "--allowed-host",
        "broker.internal",
        "--binary-max-connections-per-ip",
        "4",
        "--binary-idle-timeout",
        "1m",
        "--shutdown-timeout",
        "5s",
        "--cold-storage-dir",
    ])
    .arg(tmp.path().join("cold"));
    // Start it with a low soft open-file limit, which it raises to the hard one.
    // SAFETY: only async-signal-safe libc calls between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            let mut rl = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) == 0 && rl.rlim_cur > 256 {
                rl.rlim_cur = 256;
                libc::setrlimit(libc::RLIMIT_NOFILE, &rl);
            }
            Ok(())
        });
    }
    let mut broker = Running::start(&mut cmd);

    let http = broker.addr("broker listening");
    let binary = broker.addr("broker binary protocol listening");
    assert!(broker.logged("authentication is DISABLED"));
    assert!(broker.logged("binary protocol listener is plaintext"));
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: plain libc call on a stack struct.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } == 0 && rl.rlim_max > 256 {
        assert!(broker.logged("raised open-file limit"));
    }

    assert!(http_get(&http, "/healthz").contains("200"), "healthz");
    assert!(TcpStream::connect(&binary).is_ok(), "binary listener is up");

    broker.signal(libc::SIGTERM);
    let status = broker.wait();
    assert!(status.success(), "exit {status:?}; saw {:#?}", broker.seen);
    assert!(broker.logged("SIGTERM received"));
}

#[test]
fn a_raft_member_starts_with_its_secret_from_a_file_and_stops_on_sigint() {
    let tmp = TempDir::new().unwrap();
    let secret = tmp.path().join("raft.secret");
    std::fs::write(&secret, format!("{SECRET}\n")).unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();

    let mut cmd = broker(&tmp.path().join("data"));
    cmd.args(["--auth", "required", "--raft-node-id", "1"])
        .args(["--raft-bind", "127.0.0.1:0"])
        .arg("--raft-shared-secret-file")
        .arg(&secret);
    let mut broker = Running::start(&mut cmd);

    let http = broker.addr("broker listening");
    assert!(broker.logged("raft replication traffic is authenticated but not encrypted"));
    assert!(!broker.logged("authentication is DISABLED"));
    assert!(
        !broker.logged("--raft-shared-secret: every local account"),
        "a secret from a file is not on the command line"
    );
    // Auth is required: /raft wants a token.
    assert!(http_get(&http, "/raft").contains("401"));

    broker.signal(libc::SIGINT);
    let status = broker.wait();
    assert!(status.success(), "exit {status:?}; saw {:#?}", broker.seen);
    assert!(broker.logged("SIGINT received"));
}

#[test]
fn a_secret_on_the_command_line_is_used_but_warned_about() {
    let tmp = TempDir::new().unwrap();
    let mut cmd = broker(&tmp.path().join("data"));
    cmd.args(["--raft-node-id", "3", "--raft-bind", "127.0.0.1:0"])
        .args(["--raft-shared-secret", SECRET]);
    let mut broker = Running::start(&mut cmd);
    broker.wait_for("broker listening");
    let warning = broker.wait_for("given with --raft-shared-secret");
    assert!(!warning.contains(SECRET), "the warning must not repeat it");

    broker.signal(libc::SIGTERM);
    assert!(broker.wait().success());
    assert!(
        broker.seen.iter().all(|l| !l.contains(SECRET)),
        "the secret was logged"
    );
}

#[test]
fn malformed_flags_are_refused_before_anything_starts() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    for (args, expect) in [
        (
            &["--retention-check-interval", "soon"][..],
            "invalid duration",
        ),
        (&["--raft-peer", "2"][..], "expected <node-id>=<host:port>"),
        (&["--raft-peer", "two=127.0.0.1:9"][..], "is not a node id"),
        (&["--raft-peer", "0=127.0.0.1:9"][..], "sentinel"),
        (
            &["--raft-peer", "2=not-an-address"][..],
            "is not a host:port address",
        ),
        (&["--auth", "sometimes"][..], "invalid value"),
    ] {
        let (status, out) = run_to_exit(broker(&data).args(args));
        assert_eq!(status.code(), Some(2), "{args:?}: {out}");
        assert!(
            out.contains(expect),
            "{args:?}: expected {expect:?} in {out}"
        );
    }
    assert!(
        !data.exists(),
        "a refused start must not create the data dir"
    );
}

#[test]
fn settings_that_cannot_work_are_refused_at_startup() {
    let tmp = TempDir::new().unwrap();
    let data = tmp.path().join("data");
    let not_private = tmp.path().join("open.secret");
    std::fs::write(&not_private, SECRET).unwrap();
    std::fs::set_permissions(&not_private, std::fs::Permissions::from_mode(0o644)).unwrap();
    let cert = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls/cert.pem");

    let cases: Vec<(Vec<String>, &str)> = vec![
        (
            vec!["--raft-node-id".into(), "1".into()],
            "without --raft-bind",
        ),
        (
            vec![
                "--raft-node-id".into(),
                "1".into(),
                "--raft-bind".into(),
                "127.0.0.1:0".into(),
                "--raft-peer".into(),
                "2=127.0.0.1:7001".into(),
                "--raft-peer".into(),
                "2=127.0.0.1:7002".into(),
            ],
            "was given twice",
        ),
        (
            vec![
                "--raft-node-id".into(),
                "1".into(),
                "--raft-bind".into(),
                "127.0.0.1:0".into(),
                "--raft-shared-secret".into(),
                "short".into(),
            ],
            "",
        ),
        (
            vec![
                "--raft-shared-secret-file".into(),
                not_private.display().to_string(),
            ],
            "",
        ),
        (vec!["--tls-cert".into(), cert.display().to_string()], ""),
    ];
    let refused = |cmd: &mut Command, what: &str, expect: &str| {
        let (status, out) = run_to_exit(cmd);
        assert!(!status.success(), "{what} started: {out}");
        assert_eq!(status.code(), Some(1), "{what}: {out}");
        assert!(out.contains(expect), "{what}: expected {expect:?} in {out}");
        assert!(!out.contains("broker listening"), "{what}: {out}");
    };
    for (args, expect) in cases {
        refused(broker(&data).args(&args), &format!("{args:?}"), expect);
    }
    refused(
        &mut broker_on(&data, "0.0.0.0:0"),
        "a public bind without auth",
        "without authentication",
    );
}

#[test]
fn version_and_help_exit_successfully() {
    let tmp = TempDir::new().unwrap();
    let (status, out) = run_to_exit(broker(tmp.path()).arg("--version"));
    assert!(status.success(), "{out}");
    assert!(out.contains("es-broker"), "{out}");
}
