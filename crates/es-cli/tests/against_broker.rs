//! The `es` binary against a real broker: every subcommand, its output, and
//! the errors it reports.
//!
//! The broker runs in-process on an ephemeral port; the CLI runs as a child
//! process, exactly as an operator would run it, so what is checked is its
//! exit status and what it prints.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use es_broker::auth::AuthMode;
use es_broker::{spawn, BrokerHandle, Config};
use tempfile::TempDir;

/// A broker for one test, with its data and cold-storage directories.
struct Broker {
    tmp: TempDir,
    handle: BrokerHandle,
    /// The bootstrap admin key, when auth is required.
    admin: Option<String>,
}

impl Broker {
    async fn start(auth: bool) -> Self {
        let tmp = TempDir::new().unwrap();
        let mut cfg = Config::new(
            tmp.path().join("data"),
            "127.0.0.1:0".parse().unwrap(),
            1 << 20,
        );
        cfg.cold_storage_dir = Some(tmp.path().join("cold"));
        // A retention pass waits this long before deleting what it offloaded.
        cfg.segment_delete_grace = Duration::ZERO;
        if auth {
            cfg.auth_mode = AuthMode::Required;
        }
        let handle = spawn(cfg).await.unwrap();
        let admin = auth.then(|| {
            std::fs::read_to_string(tmp.path().join("data/bootstrap.key"))
                .unwrap()
                .trim()
                .to_string()
        });
        Broker { tmp, handle, admin }
    }

    fn url(&self) -> String {
        self.handle.base_url()
    }

    /// Run `es` with the admin key, if there is one.
    async fn es(&self, args: &[&str]) -> Run {
        self.es_as(self.admin.as_deref(), args).await
    }

    /// Run `es` with `token` in `ES_AUTH`, or with no token at all.
    async fn es_as(&self, token: Option<&str>, args: &[&str]) -> Run {
        let url = self.url();
        let mut full = vec!["--broker", url.as_str()];
        full.extend_from_slice(args);
        es(token, &full).await
    }

    /// Write `contents` to a file in the test's temp dir.
    fn file(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.tmp.path().join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    /// Ask the broker for a retention pass now rather than on its timer.
    async fn run_retention(&self) {
        let mut req = reqwest::Client::new().post(format!("{}/admin/run-retention", self.url()));
        if let Some(t) = &self.admin {
            req = req.bearer_auth(t);
        }
        let resp = req.send().await.unwrap();
        assert!(
            resp.status().is_success(),
            "run-retention: {}",
            resp.status()
        );
    }
}

/// What one run of the binary did.
#[derive(Debug)]
struct Run {
    success: bool,
    stdout: String,
    stderr: String,
}

impl Run {
    #[track_caller]
    fn ok(self) -> Self {
        assert!(self.success, "es failed: {}", self.stderr);
        self
    }

    #[track_caller]
    fn fails(self) -> Self {
        assert!(!self.success, "es succeeded: {}", self.stdout);
        self
    }

    #[track_caller]
    fn says(self, needle: &str) -> Self {
        assert!(
            self.stdout.contains(needle),
            "stdout lacks {needle:?}:\n{}",
            self.stdout
        );
        self
    }

    #[track_caller]
    fn complains(self, needle: &str) -> Self {
        assert!(
            self.stderr.contains(needle),
            "stderr lacks {needle:?}:\n{}",
            self.stderr
        );
        self
    }

    /// The value printed after `label` on its own line.
    fn field(&self, label: &str) -> String {
        self.stdout
            .lines()
            .find_map(|l| l.strip_prefix(label))
            .unwrap_or_else(|| panic!("no {label:?} in:\n{}", self.stdout))
            .trim()
            .to_string()
    }
}

/// Run the binary with exactly `args`, isolated from the caller's `ES_*`.
async fn es(token: Option<&str>, args: &[&str]) -> Run {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_es"));
    cmd.args(args)
        .env_remove("ES_BROKER")
        .env_remove("ES_AUTH")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if let Some(t) = token {
        cmd.env("ES_AUTH", t);
    }
    let out = tokio::time::timeout(Duration::from_secs(30), cmd.output())
        .await
        .expect("es did not exit within 30s")
        .unwrap();
    Run {
        success: out.status.success(),
        stdout: String::from_utf8(out.stdout).unwrap(),
        stderr: String::from_utf8(out.stderr).unwrap(),
    }
}

#[cfg(unix)]
fn chmod(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_is_created_configured_described_and_deleted() {
    let b = Broker::start(false).await;
    b.es(&["topic", "list"]).await.ok().says("(no topics)");

    b.es(&["topic", "create", "--name", "orders", "--partitions", "2"])
        .await
        .ok()
        .says("created topic 'orders' with 2 partition(s)");
    b.es(&[
        "topic",
        "create",
        "--name",
        "events",
        "--retention-ms",
        "60000",
        "--retention-bytes",
        "1048576",
        "--cleanup-policy",
        "compact,delete",
        "--segment-bytes",
        "4096",
        "--tombstone-retention-ms",
        "1000",
    ])
    .await
    .ok()
    .says("created topic 'events' with 1 partition(s)");

    let list = b.es(&["topic", "list"]).await.ok();
    assert!(
        list.stdout.lines().any(|l| l == "orders"),
        "{}",
        list.stdout
    );
    assert!(
        list.stdout.lines().any(|l| l == "events"),
        "{}",
        list.stdout
    );

    b.es(&["topic", "show-config", "--name", "events"])
        .await
        .ok()
        .says("cleanup_policy         = compact,delete")
        .says("segment_bytes          = 4096")
        .says("tombstone_retention_ms = 1000")
        .says("retention_ms           = 60000")
        .says("retention_bytes        = 1048576");

    b.es(&["topic", "describe", "--name", "orders"])
        .await
        .ok()
        .says("topic orders")
        .says("cleanup_policy         = delete")
        .says("retention_ms           = (unset, infinite)")
        .says("retention_bytes        = (unset, infinite)")
        .says("partition 0  start=     0  end=     0")
        .says("partition 1");

    b.es(&[
        "topic",
        "alter",
        "--name",
        "orders",
        "--cleanup-policy",
        "compact",
        "--retention-ms",
        "5000",
    ])
    .await
    .ok()
    .says("updated topic 'orders' config:")
    .says("cleanup_policy         = compact")
    .says("retention_ms           = 5000");
    // Only what is passed changes: the retention set above stays.
    b.es(&[
        "topic",
        "alter",
        "--name",
        "orders",
        "--cleanup-policy",
        "delete",
    ])
    .await
    .ok()
    .says("cleanup_policy         = delete")
    .says("retention_ms           = 5000");

    b.es(&["topic", "delete", "--name", "events"])
        .await
        .ok()
        .says("deleted topic 'events'");
    let list = b.es(&["topic", "list"]).await.ok();
    assert!(!list.stdout.contains("events"), "{}", list.stdout);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_request_surfaces_the_brokers_status_and_message() {
    let b = Broker::start(false).await;
    b.es(&["topic", "delete", "--name", "ghost"])
        .await
        .fails()
        .complains("delete topic failed: 404");
    b.es(&["topic", "describe", "--name", "ghost"])
        .await
        .fails()
        .complains("/topics/ghost failed: 404")
        .complains("ghost");
    b.es(&["topic", "create", "--name", "bad", "--segment-bytes", "1"])
        .await
        .fails()
        .complains("POST ")
        .complains("failed: 400")
        .complains("segment_bytes");
    b.es(&["topic", "alter", "--name", "ghost", "--retention-ms", "1"])
        .await
        .fails()
        .complains("PUT ")
        .complains("failed: 404");
    b.es(&[
        "commit",
        "--group",
        "g",
        "--topic",
        "ghost",
        "--partition",
        "0",
        "--offset",
        "0",
    ])
    .await
    .fails()
    .complains("commit failed: 404");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_are_produced_from_a_value_or_a_file_and_consumed_by_offset() {
    let b = Broker::start(false).await;
    b.es(&["topic", "create", "--name", "t"]).await.ok();

    b.es(&[
        "produce",
        "--topic",
        "t",
        "--key",
        "k",
        "--partition",
        "0",
        "--value",
        "hello",
    ])
    .await
    .ok()
    .says("partition=0 offset=0");

    // Blank lines are skipped, not produced as empty records.
    let file = b.file("records.txt", "one\n\ntwo\n");
    let file = file.to_str().unwrap();
    let out = b
        .es(&["produce", "--topic", "t", "--from-file", file])
        .await
        .ok();
    assert_eq!(
        out.stdout.lines().collect::<Vec<_>>(),
        ["partition=0 offset=1", "partition=0 offset=2"]
    );

    let out = b
        .es(&[
            "consume",
            "--topic",
            "t",
            "--partition",
            "0",
            "--offset",
            "0",
            "--max",
            "10",
        ])
        .await
        .ok()
        .says("-- next_offset=3 high_watermark=3 (3 record(s))");
    let lines: Vec<_> = out.stdout.lines().collect();
    assert!(lines[0].starts_with("p=0 off=0 ts="), "{}", out.stdout);
    assert!(
        lines[0].ends_with(r#"key=Some("k") value=hello"#),
        "{}",
        out.stdout
    );
    assert!(lines[1].ends_with("key=None value=one"), "{}", out.stdout);
    assert!(lines[2].ends_with("key=None value=two"), "{}", out.stdout);

    b.es(&[
        "consume",
        "--topic",
        "t",
        "--partition",
        "0",
        "--offset",
        "3",
    ])
    .await
    .ok()
    .says("-- next_offset=3 high_watermark=3 (0 record(s))");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn produce_and_consume_refuse_incomplete_arguments_before_any_request() {
    // Nothing listens here: each error must come before a connection is tried.
    let none = ["--broker", "http://127.0.0.1:1"];
    let run = |extra: &'static [&'static str]| {
        let mut args = none.to_vec();
        args.extend_from_slice(extra);
        async move { es(None, &args).await }
    };

    run(&["produce", "--topic", "t"])
        .await
        .fails()
        .complains("provide --value or --from-file");
    run(&[
        "produce",
        "--topic",
        "t",
        "--value",
        "v",
        "--producer-id",
        "p",
    ])
    .await
    .fails()
    .complains("--producer-id requires --sequence");
    run(&[
        "produce",
        "--topic",
        "t",
        "--from-file",
        "/nonexistent/records",
    ])
    .await
    .fails()
    .complains("open \"/nonexistent/records\"");
    run(&["consume", "--topic", "t", "--group", "g"])
        .await
        .fails()
        .complains("--group requires --partition");
    run(&["consume", "--topic", "t", "--offset", "0"])
        .await
        .fails()
        .complains("--partition is required");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idempotent_producer_is_deduplicated_listed_and_revoked() {
    let b = Broker::start(false).await;
    b.es(&["topic", "create", "--name", "t"]).await.ok();
    b.es(&["producer", "list"])
        .await
        .ok()
        .says("(no registered producers)");

    // Sequences count up from --sequence across the file's lines.
    let file = b.file("records.txt", "a\nb\n");
    let out = b
        .es(&[
            "produce",
            "--topic",
            "t",
            "--partition",
            "0",
            "--producer-id",
            "p1",
            "--sequence",
            "0",
            "--from-file",
            file.to_str().unwrap(),
        ])
        .await
        .ok();
    assert_eq!(
        out.stdout.lines().collect::<Vec<_>>(),
        ["partition=0 offset=0", "partition=0 offset=1"]
    );

    b.es(&[
        "produce",
        "--topic",
        "t",
        "--partition",
        "0",
        "--producer-id",
        "p1",
        "--sequence",
        "1",
        "--value",
        "b",
    ])
    .await
    .ok()
    .says("partition=0 offset=1 (duplicate)");

    b.es(&["producer", "list"])
        .await
        .ok()
        .says("producer p1")
        .says("  topic=t partition=0 last_seq=1 last_offset=1");

    b.es(&["producer", "revoke", "--id", "p1"])
        .await
        .ok()
        .says("revoked producer p1");
    b.es(&["producer", "list"])
        .await
        .ok()
        .says("(no registered producers)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_offsets_are_shown_and_reset_to_the_start_of_the_log() {
    let b = Broker::start(false).await;
    b.es(&["topic", "create", "--name", "t"]).await.ok();
    b.es(&["group", "show", "--name", "g"])
        .await
        .ok()
        .says("(no committed offsets for group 'g')");

    let file = b.file("records.txt", "a\nb\nc\n");
    b.es(&[
        "produce",
        "--topic",
        "t",
        "--from-file",
        file.to_str().unwrap(),
    ])
    .await
    .ok();
    b.es(&[
        "commit",
        "--group",
        "g",
        "--topic",
        "t",
        "--partition",
        "0",
        "--offset",
        "2",
    ])
    .await
    .ok()
    .says("committed");

    b.es(&["group", "show", "--name", "g"])
        .await
        .ok()
        .says("topic t")
        .says("  partition 0 -> offset 2");

    // A group consume starts at the group's committed offset.
    let group_consume = [
        "consume",
        "--topic",
        "t",
        "--group",
        "g",
        "--partition",
        "0",
    ];
    let out = b
        .es(&group_consume)
        .await
        .ok()
        .says("-- next_offset=3 high_watermark=3 (1 record(s))");
    assert!(out.stdout.contains("off=2 "), "{}", out.stdout);

    b.es(&["reset-offsets", "--topic", "t"])
        .await
        .ok()
        .says("reset 1 entries across 1 group(s)");
    b.es(&["group", "show", "--name", "g"])
        .await
        .ok()
        .says("  partition 0 -> offset 0");
    b.es(&group_consume).await.ok().says("(3 record(s))");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_that_cannot_be_reached_is_reported() {
    es(None, &["--broker", "http://127.0.0.1:1/", "topic", "list"])
        .await
        .fails()
        .complains("error sending request for url (http://127.0.0.1:1/topics)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_members_join_heartbeat_see_their_assignment_and_leave() {
    let b = Broker::start(false).await;
    b.es(&["topic", "create", "--name", "t"]).await.ok();

    // The coordinator names the first member; it gets the only partition.
    let first = b
        .es(&["group", "join", "--name", "g", "--topic", "t"])
        .await
        .ok()
        .says("assignment:\n  t/0");
    let a = first.field("member_id:");
    let gen_a: u64 = first.field("generation:").parse().unwrap();

    // Assignment is sticky, so a second member is left with nothing.
    let second = b
        .es(&[
            "group",
            "join",
            "--name",
            "g",
            "--topic",
            "t",
            "--member-id",
            "second",
        ])
        .await
        .ok()
        .says("member_id:  second")
        .says("assignment: (none)");
    let gen: u64 = second.field("generation:").parse().unwrap();
    assert!(gen > gen_a);

    b.es(&[
        "group",
        "heartbeat",
        "--name",
        "g",
        "--member-id",
        &a,
        "--generation",
        &gen_a.to_string(),
    ])
    .await
    .ok()
    .says(&format!("rebalance required (current_generation {gen})"));
    b.es(&[
        "group",
        "heartbeat",
        "--name",
        "g",
        "--member-id",
        &a,
        "--generation",
        &gen.to_string(),
    ])
    .await
    .ok()
    .says(&format!("ok (generation {gen})"));
    b.es(&[
        "group",
        "heartbeat",
        "--name",
        "g",
        "--member-id",
        "stranger",
        "--generation",
        &gen.to_string(),
    ])
    .await
    .ok()
    .says(&format!(
        "unknown member (current_generation {gen}); rejoin required"
    ));

    b.es(&["group", "assignment", "--name", "g", "--member-id", &a])
        .await
        .ok()
        .says(&format!("generation: {gen}"))
        .says("  t/0");
    b.es(&[
        "group",
        "assignment",
        "--name",
        "g",
        "--member-id",
        "second",
    ])
    .await
    .ok()
    .says("(no partitions assigned)");

    b.es(&["group", "leave", "--name", "g", "--member-id", "second"])
        .await
        .ok()
        .says("left");
    b.es(&[
        "group",
        "assignment",
        "--name",
        "g",
        "--member-id",
        "second",
    ])
    .await
    .fails()
    .complains("failed: 404")
    .complains("member not in group");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn api_keys_are_created_with_acls_listed_and_revoked() {
    let b = Broker::start(true).await;

    let created = b
        .es(&[
            "key",
            "create",
            "--name",
            "reader",
            "--acl",
            "read:orders.",
            "--acl",
            "write:orders.",
            "--acl",
            "admin:audit.",
            "--produce-bytes-per-sec",
            "1000",
            "--consume-bytes-per-sec",
            "2000",
        ])
        .await
        .ok()
        .says("name:   reader")
        .says("acl:    read:orders.")
        .says("acl:    write:orders.")
        .says("acl:    admin:audit.")
        .says("SECRET (shown once, save it now):");
    let id = created.field("key_id:");
    let secret = created
        .stdout
        .lines()
        .skip_while(|l| !l.starts_with("SECRET"))
        .nth(1)
        .unwrap()
        .trim()
        .to_string();

    // The new key works, within its grants and no further.
    b.es_as(Some(&secret), &["topic", "list"]).await.ok();
    b.es_as(
        Some(&secret),
        &["topic", "create", "--name", "billing.invoices"],
    )
    .await
    .fails()
    .complains("failed: 403");

    b.es(&["key", "list"])
        .await
        .ok()
        .says(&format!("{id}  reader\n"))
        .says("  acl: read:orders.")
        .says("  acl: write:orders.")
        .says("  acl: admin:audit.");

    b.es(&["key", "revoke", "--id", &id])
        .await
        .ok()
        .says(&format!("revoked {id}"));
    b.es(&["key", "list"])
        .await
        .ok()
        .says(&format!("{id}  reader [revoked]"));
    b.es_as(Some(&secret), &["topic", "list"])
        .await
        .fails()
        .complains("failed: 401");

    b.es(&["key", "revoke", "--id", "no-such-key"])
        .await
        .fails()
        .complains("revoke failed: 404");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_without_auth_lists_no_keys() {
    let b = Broker::start(false).await;
    b.es(&["key", "list"]).await.ok().says("(no keys)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_acl_rule_is_refused_before_any_request() {
    let none = "http://127.0.0.1:1";
    es(
        None,
        &[
            "--broker", none, "key", "create", "--name", "k", "--acl", "orders.",
        ],
    )
    .await
    .fails()
    .complains("--acl must be `action:prefix` (got 'orders.')");
    es(
        None,
        &[
            "--broker",
            none,
            "key",
            "create",
            "--name",
            "k",
            "--acl",
            "delete:orders.",
        ],
    )
    .await
    .fails()
    .complains("unknown acl action 'delete' (read|write|admin)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_kind_of_request_without_a_token_is_refused() {
    let b = Broker::start(true).await;
    b.es(&["topic", "create", "--name", "t"]).await.ok();

    let refused = [
        (vec!["topic", "list"], "GET "),
        (vec!["topic", "create", "--name", "u"], "POST "),
        (
            vec!["topic", "alter", "--name", "t", "--retention-ms", "1"],
            "PUT ",
        ),
        (
            vec!["topic", "delete", "--name", "t"],
            "delete topic failed",
        ),
        (
            vec![
                "commit",
                "--group",
                "g",
                "--topic",
                "t",
                "--partition",
                "0",
                "--offset",
                "0",
            ],
            "commit failed",
        ),
        (
            vec!["group", "leave", "--name", "g", "--member-id", "m"],
            "leave failed",
        ),
        (vec!["key", "revoke", "--id", "k"], "revoke failed"),
        (vec!["producer", "revoke", "--id", "p"], "revoke failed"),
    ];
    for (args, what) in refused {
        let run = b.es_as(None, &args).await.fails();
        assert!(
            run.stderr.contains(what) && run.stderr.contains("401"),
            "{args:?}: {}",
            run.stderr
        );
    }

    // The topic is still there: the refused delete did nothing.
    b.es(&["topic", "list"]).await.ok().says("t");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_token_is_read_from_the_first_line_of_a_private_auth_file() {
    let b = Broker::start(true).await;
    let token = b.admin.clone().unwrap();
    let path = b.file("token", &format!("  {token}  \nnot the token\n"));
    chmod(&path, 0o600);

    let run = b
        .es_as(
            None,
            &["--auth-file", path.to_str().unwrap(), "topic", "list"],
        )
        .await
        .ok()
        .says("(no topics)");
    assert!(!run.stderr.contains("warning"), "{}", run.stderr);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_auth_file_other_users_can_read_is_warned_about_but_used() {
    let b = Broker::start(true).await;
    let path = b.file("token", b.admin.as_deref().unwrap());
    chmod(&path, 0o644);

    b.es_as(
        None,
        &["--auth-file", path.to_str().unwrap(), "topic", "list"],
    )
    .await
    .ok()
    .says("(no topics)")
    .complains("is readable by other users (mode 644); run chmod 600 on it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_auth_file_is_an_error() {
    es(
        None,
        &[
            "--broker",
            "http://127.0.0.1:1",
            "--auth-file",
            "/nonexistent/token",
            "topic",
            "list",
        ],
    )
    .await
    .fails()
    .complains("read auth file \"/nonexistent/token\"");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_that_cannot_be_a_header_is_refused() {
    es(
        Some("bad\u{1}token"),
        &["--broker", "http://127.0.0.1:1", "topic", "list"],
    )
    .await
    .fails()
    .complains("invalid auth token");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_bound_for_a_remote_host_over_plain_http_is_warned_about() {
    // The produce is refused for want of a value, before any connection.
    es(
        Some("secret"),
        &[
            "--broker",
            "http://broker.example:9000",
            "produce",
            "--topic",
            "t",
        ],
    )
    .await
    .fails()
    .complains("warning: sending the auth token over plain http to broker.example")
    .complains("provide --value or --from-file");

    // Loopback is not the network.
    let run = es(
        Some("secret"),
        &["--broker", "http://127.0.0.1:1", "produce", "--topic", "t"],
    )
    .await
    .fails();
    assert!(!run.stderr.contains("warning"), "{}", run.stderr);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schemas_are_registered_inline_or_from_a_file_and_read_back() {
    let b = Broker::start(false).await;

    b.es(&[
        "schema",
        "register",
        "--subject",
        "orders-value",
        "--schema",
        r#"{"type":"object"}"#,
    ])
    .await
    .ok()
    .says("id: 1");

    let file = b.file("schema.json", r#"{"type":"string"}"#);
    b.es(&[
        "schema",
        "register",
        "--subject",
        "users-value",
        "--type",
        "json_schema",
        "--schema",
        file.to_str().unwrap(),
    ])
    .await
    .ok()
    .says("id: 2");

    b.es(&["schema", "get", "--id", "1"])
        .await
        .ok()
        .says(r#""subject": "orders-value""#)
        .says(r#""schema": "{\"type\":\"object\"}""#);
    b.es(&["schema", "list"])
        .await
        .ok()
        .says(r#""subject": "orders-value""#)
        .says(r#""subject": "users-value""#);
    b.es(&["schema", "latest", "--subject", "users-value"])
        .await
        .ok()
        .says(r#""id": 2"#)
        .says(r#""schema": "{\"type\":\"string\"}""#);

    b.es(&[
        "schema",
        "register",
        "--subject",
        "x-value",
        "--schema",
        "/nonexistent/schema.json",
    ])
    .await
    .fails()
    .complains("read schema file /nonexistent/schema.json");
    b.es(&["schema", "get", "--id", "99"])
        .await
        .fails()
        .complains("/schemas/99 failed: 404");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segments_offloaded_to_cold_storage_are_listed() {
    let b = Broker::start(false).await;
    b.es(&[
        "topic",
        "create",
        "--name",
        "t",
        "--segment-bytes",
        "128",
        "--retention-bytes",
        "1",
    ])
    .await
    .ok();
    let out = b
        .es(&["tiered", "list", "--topic", "t", "--partition", "0"])
        .await
        .ok();
    assert_eq!(out.stdout, "");

    // Enough records to seal several 128-byte segments.
    let lines: String = (0..20)
        .map(|i| format!("record-{i:04}-{}\n", "x".repeat(40)))
        .collect();
    let file = b.file("records.txt", &lines);
    b.es(&[
        "produce",
        "--topic",
        "t",
        "--from-file",
        file.to_str().unwrap(),
    ])
    .await
    .ok();
    b.run_retention().await;

    let out = b
        .es(&["tiered", "list", "--topic", "t", "--partition", "0"])
        .await
        .ok();
    let offsets: Vec<u64> = out
        .stdout
        .lines()
        .map(|l| l.parse().unwrap_or_else(|_| panic!("not an offset: {l}")))
        .collect();
    assert!(!offsets.is_empty(), "nothing offloaded");
    assert_eq!(offsets[0], 0);
    assert!(offsets.windows(2).all(|w| w[0] < w[1]), "{offsets:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tiered_listing_without_a_segments_array_is_printed_whole() {
    // A broker of another version, answering in a shape this CLI does not
    // know: one canned response, then the listener closes.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        let mut req = Vec::new();
        let mut buf = [0u8; 1024];
        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = conn.read(&mut buf).unwrap();
            assert!(n > 0, "request cut short");
            req.extend_from_slice(&buf[..n]);
        }
        let body = r#"{"remote":{"t/0":[0,7]}}"#;
        write!(
            conn,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        String::from_utf8(req).unwrap()
    });

    let broker = format!("http://{addr}");
    es(
        None,
        &[
            "--broker",
            &broker,
            "tiered",
            "list",
            "--topic",
            "t",
            "--partition",
            "0",
        ],
    )
    .await
    .ok()
    .says("{\n  \"remote\": {\n    \"t/0\": [\n      0,\n      7\n    ]\n  }\n}");

    let req = server.join().unwrap();
    assert!(req.starts_with("GET /admin/tiered/t/0 HTTP/1.1"), "{req}");
}
