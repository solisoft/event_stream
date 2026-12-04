//! The `es-tools` binary end to end: argument parsing, the defaults, the
//! dump → restore round trip, and the exit codes and messages of the cases
//! it refuses.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn es_tools(cwd: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_es-tools"))
        .args(args)
        .current_dir(cwd)
        .output()
        .expect("run es-tools")
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[track_caller]
fn assert_ok(o: &Output) {
    assert!(o.status.success(), "exit {:?}: {}", o.status, stderr(o));
}

#[track_caller]
fn assert_fails(o: &Output, code: i32, expect: &str) {
    assert_eq!(o.status.code(), Some(code), "{}", stderr(o));
    assert!(
        stderr(o).contains(expect),
        "expected {expect:?} in {}",
        stderr(o)
    );
}

/// A small broker data dir: two topics, a group, and an API key file.
fn data_dir(root: &Path, name: &str) -> PathBuf {
    let d = root.join(name);
    for t in ["orders", "audit"] {
        fs::create_dir_all(d.join(format!("topics/{t}/0"))).unwrap();
        fs::write(
            d.join(format!("topics/{t}/topic.json")),
            br#"{"partitions":1}"#,
        )
        .unwrap();
        fs::write(
            d.join(format!("topics/{t}/0/00000000000000000000.log")),
            b"",
        )
        .unwrap();
        fs::write(
            d.join(format!("topics/{t}/0/00000000000000000000.index")),
            b"",
        )
        .unwrap();
    }
    fs::create_dir_all(d.join("groups")).unwrap();
    fs::write(d.join("groups/g.json"), b"{}").unwrap();
    fs::write(d.join("api_keys.json"), b"{\"keys\":[]}").unwrap();
    d
}

#[test]
fn dump_and_restore_round_trip_with_the_default_paths() {
    let dir = tempfile::tempdir().unwrap();
    let original = data_dir(dir.path(), "data");

    let o = es_tools(dir.path(), &["dump"]);
    assert_ok(&o);
    assert!(
        stderr(&o).contains("backup created: backup.tar.gz"),
        "{}",
        stderr(&o)
    );
    assert!(dir.path().join("backup.tar.gz").is_file());

    fs::rename(&original, dir.path().join("orig")).unwrap();
    let o = es_tools(dir.path(), &["restore"]);
    assert_ok(&o);
    assert!(stderr(&o).contains("restore complete"), "{}", stderr(&o));
    let data = dir.path().join("data");
    assert!(data
        .join("topics/orders/0/00000000000000000000.log")
        .is_file());
    assert!(data.join("groups/g.json").is_file());
    // Keys are left out of a dump unless asked for.
    assert!(!data.join("api_keys.json").exists());
}

#[test]
fn keys_round_trip_only_when_both_sides_ask_for_them() {
    let dir = tempfile::tempdir().unwrap();
    data_dir(dir.path(), "src");
    let o = es_tools(
        dir.path(),
        &[
            "dump",
            "--data-dir",
            "src",
            "--output",
            "keys.tar.gz",
            "--include-keys",
            "--verify",
            "--topics",
            "orders, audit",
        ],
    );
    assert_ok(&o);
    assert!(stderr(&o).contains("2 topic(s)"), "{}", stderr(&o));

    let o = es_tools(
        dir.path(),
        &["restore", "--data-dir", "plain", "--input", "keys.tar.gz"],
    );
    assert_ok(&o);
    assert!(
        stderr(&o).contains("only with --with-keys"),
        "{}",
        stderr(&o)
    );
    assert!(!dir.path().join("plain/api_keys.json").exists());

    let o = es_tools(
        dir.path(),
        &[
            "restore",
            "--data-dir",
            "keyed",
            "--input",
            "keys.tar.gz",
            "--with-keys",
        ],
    );
    assert_ok(&o);
    assert_eq!(
        fs::read(dir.path().join("keyed/api_keys.json")).unwrap(),
        b"{\"keys\":[]}"
    );
}

#[test]
fn a_topic_filter_on_the_command_line_limits_the_dump() {
    let dir = tempfile::tempdir().unwrap();
    data_dir(dir.path(), "src");
    let o = es_tools(
        dir.path(),
        &[
            "dump",
            "--data-dir",
            "src",
            "--output",
            "a.tar.gz",
            "--topics",
            "audit",
        ],
    );
    assert_ok(&o);
    assert!(
        stderr(&o).contains("1 segment(s) across 1 topic(s)"),
        "{}",
        stderr(&o)
    );
    let o = es_tools(
        dir.path(),
        &["restore", "--data-dir", "dst", "--input", "a.tar.gz"],
    );
    assert_ok(&o);
    assert!(dir.path().join("dst/topics/audit/topic.json").is_file());
    assert!(!dir.path().join("dst/topics/orders").exists());
}

#[test]
fn restore_refuses_a_non_empty_data_dir_without_force() {
    let dir = tempfile::tempdir().unwrap();
    data_dir(dir.path(), "src");
    assert_ok(&es_tools(
        dir.path(),
        &["dump", "--data-dir", "src", "--output", "b.tar.gz"],
    ));
    let o = es_tools(
        dir.path(),
        &["restore", "--data-dir", "src", "--input", "b.tar.gz"],
    );
    assert_fails(&o, 1, "already exists and is not empty. Use --force");

    let o = es_tools(
        dir.path(),
        &[
            "restore",
            "--data-dir",
            "src",
            "--input",
            "b.tar.gz",
            "--force",
        ],
    );
    assert_ok(&o);
    assert!(
        stderr(&o).contains("existing data directory moved to"),
        "{}",
        stderr(&o)
    );
    // The old contents, keys included, are kept beside it.
    let aside = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().contains("src.pre-restore-"))
        .expect("old data kept");
    assert!(aside.join("api_keys.json").is_file());
}

#[test]
fn the_restore_ceilings_are_set_from_the_command_line() {
    let dir = tempfile::tempdir().unwrap();
    data_dir(dir.path(), "src");
    assert_ok(&es_tools(
        dir.path(),
        &["dump", "--data-dir", "src", "--output", "b.tar.gz"],
    ));
    let o = es_tools(
        dir.path(),
        &[
            "restore",
            "--data-dir",
            "d1",
            "--input",
            "b.tar.gz",
            "--max-entries",
            "2",
        ],
    );
    assert_fails(&o, 1, "more than 2 entries (--max-entries)");
    let o = es_tools(
        dir.path(),
        &[
            "restore",
            "--data-dir",
            "d2",
            "--input",
            "b.tar.gz",
            "--max-bytes",
            "10",
        ],
    );
    assert_fails(&o, 1, "more than 10 bytes (--max-bytes)");
    assert!(!dir.path().join("d1").exists());
    assert!(!dir.path().join("d2").exists());
}

#[test]
fn missing_inputs_fail_with_exit_code_1() {
    let dir = tempfile::tempdir().unwrap();
    let o = es_tools(dir.path(), &["dump", "--data-dir", "nope"]);
    assert_fails(&o, 1, "data-dir 'nope' does not exist");
    assert!(!dir.path().join("backup.tar.gz").exists());

    let o = es_tools(dir.path(), &["restore", "--input", "nope.tar.gz"]);
    assert_fails(&o, 1, "open archive 'nope.tar.gz'");
    assert!(!dir.path().join("data").exists());

    fs::write(dir.path().join("junk.tar.gz"), b"not a gzip stream").unwrap();
    let o = es_tools(dir.path(), &["restore", "--input", "junk.tar.gz"]);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(!dir.path().join("data").exists());
}

#[test]
fn bad_arguments_are_usage_errors() {
    let dir = tempfile::tempdir().unwrap();
    assert_fails(&es_tools(dir.path(), &[]), 2, "Usage: es-tools <COMMAND>");
    assert_fails(
        &es_tools(dir.path(), &["backup"]),
        2,
        "unrecognized subcommand 'backup'",
    );
    assert_fails(
        &es_tools(dir.path(), &["dump", "--bogus"]),
        2,
        "unexpected argument '--bogus'",
    );
    assert_fails(
        &es_tools(dir.path(), &["restore", "--max-bytes", "lots"]),
        2,
        "invalid value 'lots' for '--max-bytes",
    );
    // --with-keys is a restore flag; dump spells it --include-keys.
    assert_fails(
        &es_tools(dir.path(), &["dump", "--with-keys"]),
        2,
        "unexpected argument '--with-keys'",
    );
    assert!(
        fs::read_dir(dir.path()).unwrap().next().is_none(),
        "nothing written"
    );
}

#[test]
fn help_and_version_exit_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let o = es_tools(dir.path(), &["--version"]);
    assert_ok(&o);
    assert_eq!(
        String::from_utf8_lossy(&o.stdout).trim(),
        format!("es-tools {}", env!("CARGO_PKG_VERSION"))
    );
    let o = es_tools(dir.path(), &["restore", "--help"]);
    assert_ok(&o);
    let out = String::from_utf8_lossy(&o.stdout);
    for flag in ["--force", "--with-keys", "--max-bytes", "--max-entries"] {
        assert!(out.contains(flag), "{flag} missing from {out}");
    }
}
