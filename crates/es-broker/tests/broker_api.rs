//! The broker's in-process API, without any listener: opening a data
//! directory, topic administration, the consumer-group coordinator and the
//! produce/consume path both protocols share — mostly through their refusals.

use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use es_broker::auth::{AclAction, AclRule, ApiKey, ANONYMOUS_ADMIN};
use es_broker::broker::{topics_root, Broker};
use es_broker::coord::{AssignmentReply, GroupCoordinator, HeartbeatReply, MAX_TOPICS_PER_MEMBER};
use es_broker::dataplane::{self, DataError, IncomingRecord, MAX_RECORDS_PER_REQUEST};
use es_broker::topic::{CleanupPolicy, Topic, MAX_PARTITIONS};
use es_broker::Config;
use es_protocol::{CleanupPolicyDto, TopicConfigPatch};
use tempfile::TempDir;

fn config(dir: &Path) -> Config {
    Config::new(dir.to_path_buf(), "127.0.0.1:0".parse().unwrap(), 1 << 20)
}

fn open(dir: &Path) -> Arc<Broker> {
    Broker::open(config(dir)).expect("open broker")
}

fn key(id: &str, acls: &[(AclAction, &str)]) -> ApiKey {
    ApiKey {
        key_id: id.into(),
        name: id.into(),
        acls: acls
            .iter()
            .map(|(action, prefix)| AclRule {
                action: *action,
                topic_prefix: prefix.to_string(),
            })
            .collect(),
        produce_bytes_per_sec: None,
        consume_bytes_per_sec: None,
        created_at_ms: 0,
        disabled: false,
    }
}

fn record(value: &str, partition: Option<u32>, sequence: Option<i64>) -> IncomingRecord {
    IncomingRecord {
        key: None,
        value: value.as_bytes().to_vec(),
        partition,
        sequence,
    }
}

fn bad_request(r: Result<impl std::fmt::Debug, DataError>, why: &str) {
    match r {
        Err(DataError::BadRequest(m)) => assert!(m.contains(why), "expected {why:?}: {m}"),
        other => panic!("expected a bad request ({why:?}), got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Opening a data directory
// ---------------------------------------------------------------------------

#[test]
fn opening_skips_what_is_not_a_topic_and_sweeps_crash_leftovers() {
    let tmp = TempDir::new().unwrap();
    open(tmp.path())
        .create_topic("good", 1, None)
        .expect("create");

    let topics = topics_root(tmp.path());
    std::fs::write(topics.join("stray-file"), b"").unwrap();
    std::fs::create_dir(topics.join("not a topic")).unwrap();
    std::fs::create_dir(topics.join(std::ffi::OsStr::from_bytes(b"bad-\xff"))).unwrap();
    std::fs::create_dir(topics.join("orphan")).unwrap();
    std::fs::create_dir(topics.join("~creating-half-0001")).unwrap();
    std::fs::create_dir_all(tmp.path().join("raft/~deleting-gone-0002")).unwrap();
    std::fs::write(tmp.path().join("api_keys.json.a1b2.tmp"), b"{").unwrap();

    let broker = open(tmp.path());
    assert_eq!(broker.list_topics(), vec!["good"]);
    assert!(!topics.join("~creating-half-0001").exists());
    assert!(!tmp.path().join("raft/~deleting-gone-0002").exists());
    assert!(!tmp.path().join("api_keys.json.a1b2.tmp").exists());
    // Data the broker cannot account for is kept, not deleted.
    assert!(topics.join("orphan").exists());
    assert!(topics.join("not a topic").exists());
}

#[test]
fn a_topic_whose_partition_cannot_be_opened_stops_the_open() {
    let tmp = TempDir::new().unwrap();
    open(tmp.path()).create_topic("t", 1, None).unwrap();
    let p0 = topics_root(tmp.path()).join("t/0");
    std::fs::remove_dir_all(&p0).unwrap();
    std::fs::write(&p0, b"a file where the partition directory goes").unwrap();
    let err = Broker::open(config(tmp.path())).err().expect("refused");
    assert!(format!("{err:#}").contains("open topic t"), "{err:#}");
}

#[test]
fn raft_settings_that_cannot_form_a_cluster_are_refused() {
    let addr = |port: u16| std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let refused = |tweak: &dyn Fn(&mut Config), why: &str| {
        let tmp = TempDir::new().unwrap();
        let mut cfg = config(tmp.path());
        tweak(&mut cfg);
        let err = cfg.validate_raft().unwrap_err();
        assert!(err.to_string().contains(why), "expected {why:?}: {err}");
    };
    refused(
        &|c| c.raft_bind = Some(addr(7000)),
        "without --raft-node-id",
    );
    refused(
        &|c| {
            c.raft_peer_addrs.insert(2, addr(7002));
        },
        "--raft-peer was given without --raft-node-id",
    );
    let member = |c: &mut Config, id: u32| {
        c.raft_node_id = Some(id);
        c.raft_bind = Some(addr(7001));
    };
    refused(&|c| member(c, 0), "must not be 0");
    refused(
        &|c| {
            member(c, 1);
            c.raft_peer_addrs.insert(1, addr(7009));
        },
        "one of its own peers",
    );
    refused(
        &|c| {
            member(c, 1);
            c.raft_peer_addrs.insert(2, addr(7001));
        },
        "same address as --raft-bind",
    );
    refused(
        &|c| {
            member(c, 1);
            c.raft_peer_addrs.insert(2, addr(7002));
            c.raft_peer_addrs.insert(3, addr(7002));
        },
        "share the address",
    );

    // An even member count works; it is only warned about.
    let tmp = TempDir::new().unwrap();
    let mut cfg = config(tmp.path());
    member(&mut cfg, 1);
    cfg.raft_peer_addrs.insert(2, addr(7002));
    cfg.validate_raft().unwrap();
}

#[test]
fn limits_a_frame_cannot_carry_are_refused() {
    let tmp = TempDir::new().unwrap();
    let mut cfg = config(tmp.path());
    cfg.validate_limits().unwrap();
    cfg.max_record_bytes = 0;
    assert!(cfg.validate_limits().is_err());
    cfg.max_record_bytes = 1024;
    cfg.max_fetch_bytes = 64 * 1024 * 1024;
    assert!(cfg.validate_limits().is_err());
}

// ---------------------------------------------------------------------------
// Topics
// ---------------------------------------------------------------------------

#[test]
fn topic_creation_refuses_what_it_cannot_honour() {
    let tmp = TempDir::new().unwrap();
    let broker = open(tmp.path());
    let refused = |name: &str, partitions: u32, patch: Option<TopicConfigPatch>, why: &str| {
        let err = broker
            .create_topic(name, partitions, patch.as_ref())
            .err()
            .unwrap_or_else(|| panic!("{name:?} was created"));
        assert!(err.to_string().contains(why), "{name:?}: {err}");
    };
    refused("t", 0, None, "at least 1 partition");
    refused("t", MAX_PARTITIONS + 1, None, "at most");
    refused("", 1, None, "length must be");
    refused(&"t".repeat(201), 1, None, "length must be");
    refused("..", 1, None, "is reserved");
    refused("a/b", 1, None, "may only contain");
    refused(
        "t",
        1,
        Some(TopicConfigPatch {
            segment_bytes: Some(1),
            ..Default::default()
        }),
        "segment_bytes",
    );
    broker.create_topic("t", 1, None).unwrap();
    refused("t", 1, None, "already exists");
    assert_eq!(broker.list_topics(), vec!["t"]);

    // A directory the broker does not know about blocks the name too.
    let err = Topic::create(&topics_root(tmp.path()), "t", 1, &broker.config, None)
        .err()
        .expect("refused");
    assert!(err.to_string().contains("already exists"), "{err}");
}

#[test]
fn topic_config_patches_merge_and_persist() {
    let tmp = TempDir::new().unwrap();
    let broker = open(tmp.path());
    let topic = broker
        .create_topic(
            "t",
            2,
            Some(&TopicConfigPatch {
                cleanup_policy: Some(CleanupPolicyDto::CompactDelete),
                ..Default::default()
            }),
        )
        .unwrap();
    assert_eq!(
        topic.resolved_config().cleanup_policy,
        CleanupPolicy::CompactDelete
    );
    assert!(!topic.has_raft_partitions());
    assert_eq!(topic.raft_partitions().count(), 0);

    let resolved = broker
        .update_topic_config(
            "t",
            &TopicConfigPatch {
                retention_bytes: Some(4096),
                tombstone_retention_ms: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(resolved.retention_bytes, Some(4096));
    assert_eq!(resolved.tombstone_retention_ms, 10);
    let dto = resolved.to_dto();
    assert_eq!(dto.cleanup_policy, CleanupPolicyDto::CompactDelete);

    let err = broker
        .update_topic_config("missing", &TopicConfigPatch::default())
        .unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");
    drop((topic, broker));

    let broker = open(tmp.path());
    let c = broker.topic("t").unwrap().resolved_config();
    assert_eq!(c.cleanup_policy, CleanupPolicy::CompactDelete);
    assert!(c.cleanup_policy.includes_compact() && c.cleanup_policy.includes_delete());
    assert_eq!(c.retention_bytes, Some(4096));
}

#[test]
fn records_are_routed_by_hint_key_or_turn() {
    let tmp = TempDir::new().unwrap();
    let broker = open(tmp.path());
    let topic = broker.create_topic("t", 3, None).unwrap();
    let err = topic.route(None, Some(3)).unwrap_err();
    assert!(err.to_string().contains("out of range"), "{err}");
    assert_eq!(topic.route(Some(b"k"), Some(1)).unwrap(), 1);
    let by_key = topic.route(Some(b"k"), None).unwrap();
    assert_eq!(topic.route(Some(b"k"), None).unwrap(), by_key);
    let turns: Vec<u32> = (0..3).map(|_| topic.route(None, None).unwrap()).collect();
    assert_eq!(turns, vec![0, 1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_persisted_with_its_own_raft_settings_opens_replicated() -> Result<()> {
    let tmp = TempDir::new()?;
    let dir = tmp.path().join("t");
    std::fs::create_dir_all(dir.join("0"))?;
    std::fs::write(
        dir.join("topic.json"),
        br#"{"partitions":1,"config":{"raft":{"node_id":1,"peers":[],"snapshot_after_applies":0}}}"#,
    )?;
    let topic = Topic::open(tmp.path(), "t", &config(tmp.path()))?;
    assert!(topic.has_raft_partitions());
    assert_eq!(topic.raft_partitions().count(), 1);
    let p = &topic.partitions[0];
    assert!(p.is_raft());
    p.shutdown().await;
    Ok(())
}

// ---------------------------------------------------------------------------
// Consumer-group coordinator
// ---------------------------------------------------------------------------

fn coordinator_env() -> (TempDir, Arc<Broker>) {
    let tmp = TempDir::new().unwrap();
    let broker = open(tmp.path());
    broker.create_topic("t", 2, None).unwrap();
    broker.create_topic("u", 1, None).unwrap();
    (tmp, broker)
}

#[tokio::test]
async fn joins_that_cannot_be_served_are_refused() {
    let (_tmp, broker) = coordinator_env();
    let c = &broker.coordinator;
    let admin = ANONYMOUS_ADMIN.clone();
    let join = |member: Option<&str>, topics: Vec<String>| {
        c.join(&broker, "g", &admin, member.map(String::from), topics)
    };

    let too_many: Vec<String> = (0..=MAX_TOPICS_PER_MEMBER)
        .map(|i| format!("t{i}"))
        .collect();
    let err = join(None, too_many).await.unwrap_err();
    assert!(err.to_string().contains("at most"), "{err}");
    let err = join(None, vec!["nope".into()]).await.unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");
    let err = join(Some("a/b"), vec!["t".into()]).await.unwrap_err();
    assert!(err.to_string().contains("may only contain"), "{err}");
    let long = "m".repeat(201);
    let err = join(Some(&long), vec!["t".into()]).await.unwrap_err();
    assert!(err.to_string().contains("length must be"), "{err}");
    let err = join(None, vec![]).await.unwrap_err();
    assert!(err.to_string().contains("at least one topic"), "{err}");

    // Nothing above created the group.
    assert!(c.group_names().is_empty());
    assert!(c.group_topics("g").await.is_empty());
}

#[tokio::test]
async fn a_member_answers_only_to_the_key_that_joined_it() {
    let (_tmp, broker) = coordinator_env();
    let c = &broker.coordinator;
    let admin = ANONYMOUS_ADMIN.clone();
    let owner = key("k_owner", &[(AclAction::Read, "g")]);

    // The owner's key claims the group; an admin adds a member to it.
    let mine = c
        .join(&broker, "g", &owner, Some("mine".into()), vec!["t".into()])
        .await
        .unwrap();
    let theirs = c
        .join(
            &broker,
            "g",
            &admin,
            Some("theirs".into()),
            vec!["t".into()],
        )
        .await
        .unwrap();
    assert!(theirs.generation > mine.generation);

    // The group's owner still cannot act as the admin's member.
    let err = c
        .join(
            &broker,
            "g",
            &owner,
            Some("theirs".into()),
            vec!["t".into()],
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("belongs to another key"), "{err}");
    assert!(c
        .heartbeat("g", &owner, "theirs", theirs.generation)
        .await
        .is_err());
    assert!(c.assignment("g", &owner, "theirs").await.is_err());
    assert!(c.leave(&broker, "g", &owner, "theirs").await.is_err());

    // Its own member works.
    let gen = theirs.generation;
    assert!(matches!(
        c.heartbeat("g", &owner, "mine", gen).await.unwrap(),
        HeartbeatReply::Ok { generation } if generation == gen
    ));
    assert!(matches!(
        c.heartbeat("g", &owner, "mine", gen - 1).await.unwrap(),
        HeartbeatReply::RebalanceRequired { .. }
    ));
    assert!(matches!(
        c.assignment("g", &owner, "mine").await.unwrap(),
        AssignmentReply::Ok { assignment, .. } if assignment.len() == 1
    ));

    // Unknown groups and members are answered, not created.
    assert!(matches!(
        c.heartbeat("other", &owner, "mine", 1).await.unwrap(),
        HeartbeatReply::UnknownMember {
            current_generation: 0
        }
    ));
    assert!(matches!(
        c.assignment("other", &owner, "mine").await.unwrap(),
        AssignmentReply::UnknownMember {
            current_generation: 0
        }
    ));
    assert!(matches!(
        c.assignment("g", &owner, "ghost").await.unwrap(),
        AssignmentReply::UnknownMember { current_generation } if current_generation == gen
    ));
    c.leave(&broker, "other", &owner, "mine").await.unwrap();
    assert_eq!(c.group_names(), vec!["g"]);

    let snapshot = c.debug_snapshot().await;
    assert_eq!(snapshot["g"].members.len(), 2);
}

#[tokio::test]
async fn assignments_follow_subscriptions_and_deleted_topics() {
    let (_tmp, broker) = coordinator_env();
    let c = &broker.coordinator;
    let admin = ANONYMOUS_ADMIN.clone();
    let join = |member: &str, topics: &[&str]| {
        c.join(
            &broker,
            "g",
            &admin,
            Some(member.to_string()),
            topics.iter().map(|t| t.to_string()).collect(),
        )
    };

    // a takes both partitions of t; b only wants u.
    let a = join("a", &["t"]).await.unwrap();
    assert_eq!(a.assignment.len(), 2);
    let b = join("b", &["u"]).await.unwrap();
    assert_eq!(b.assignment, vec![("u".to_string(), 0)]);

    // Re-joining with a changed subscription is a rebalance; the same one is not.
    let a2 = join("a", &["t", "u"]).await.unwrap();
    assert!(a2.generation > b.generation);
    let a3 = join("a", &["u", "t"]).await.unwrap();
    assert_eq!(a3.generation, a2.generation);
    // a dropping t gives its partitions up to b, the one member still on t.
    join("b", &["t", "u"]).await.unwrap();
    let a4 = join("a", &["u"]).await.unwrap();
    assert!(a4.assignment.iter().all(|(t, _)| t == "u"), "{a4:?}");
    match c.assignment("g", &admin, "b").await.unwrap() {
        AssignmentReply::Ok { assignment, .. } => {
            assert!(assignment.contains(&("t".to_string(), 0)), "{assignment:?}")
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(c.group_topics("g").await, vec!["t", "u"]);
    join("b", &["u"]).await.unwrap();
    assert_eq!(c.group_topics("g").await, vec!["u"]);

    // A deleted topic's partitions leave the assignment at the next rebalance.
    join("a", &["t", "u"]).await.unwrap();
    broker.delete_topic("t").await.unwrap();
    c.leave(&broker, "g", &admin, "b").await.unwrap();
    match c.assignment("g", &admin, "a").await.unwrap() {
        AssignmentReply::Ok { assignment, .. } => {
            assert_eq!(assignment, vec![("u".to_string(), 0)])
        }
        other => panic!("{other:?}"),
    }

    // The last member leaving empties the assignment.
    c.leave(&broker, "g", &admin, "a").await.unwrap();
    assert!(c.debug_snapshot().await["g"].assignment.is_empty());
}

#[tokio::test]
async fn silent_members_are_evicted_and_a_full_group_refuses_newcomers() {
    let (_tmp, broker) = coordinator_env();
    let admin = ANONYMOUS_ADMIN.clone();

    // A coordinator with no patience: every member is stale at once.
    let impatient = GroupCoordinator::new(Duration::ZERO);
    impatient
        .join(&broker, "g", &admin, Some("m".into()), vec!["t".into()])
        .await
        .unwrap();
    std::thread::sleep(Duration::from_millis(2));
    impatient.expire_stale(&broker).await;
    assert!(impatient.debug_snapshot().await["g"].members.is_empty());

    let c = &broker.coordinator;
    let mut joined = 0;
    let err = loop {
        match c
            .join(
                &broker,
                "big",
                &admin,
                Some(format!("m{joined}")),
                vec!["u".into()],
            )
            .await
        {
            Ok(_) => joined += 1,
            Err(e) => break e,
        }
    };
    assert!(err.to_string().contains("member limit reached"), "{err}");
    assert!(joined >= 2, "{joined}");
    // A member already in the group may still re-join.
    c.join(&broker, "big", &admin, Some("m0".into()), vec!["u".into()])
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------
// Produce and consume
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn produce_refuses_malformed_requests_before_writing_anything() {
    let tmp = TempDir::new().unwrap();
    let broker = open(tmp.path());
    broker.create_topic("t", 2, None).unwrap();
    let admin = ANONYMOUS_ADMIN.clone();
    let produce = |records: Vec<IncomingRecord>, pid: Option<&'static str>| {
        let broker = broker.clone();
        let admin = admin.clone();
        async move { dataplane::produce(&broker, &admin, "t", records, pid).await }
    };

    assert!(produce(vec![], None).await.unwrap().is_empty());
    let too_many = vec![record("", Some(0), None); MAX_RECORDS_PER_REQUEST + 1];
    bad_request(produce(too_many, None).await, "the limit is");
    bad_request(
        produce(vec![record("v", Some(0), None)], Some("p")).await,
        "missing sequence",
    );
    bad_request(
        produce(vec![record("v", Some(0), Some(-1))], Some("p")).await,
        "negative sequence",
    );
    bad_request(
        produce(vec![record("v", Some(0), Some(0))], Some("bad/id")).await,
        "may only contain",
    );
    bad_request(
        produce(
            vec![record("a", Some(0), Some(1)), record("b", Some(0), Some(3))],
            Some("p"),
        )
        .await,
        "must be consecutive",
    );
    bad_request(
        produce(vec![record("v", Some(9), None)], None).await,
        "out of range",
    );
    assert_eq!(broker.topic("t").unwrap().partitions[0].end_offset(), 0);

    // A sequence that fell out of the remembered window cannot be judged.
    let window: Vec<IncomingRecord> = (0..200).map(|s| record("w", Some(1), Some(s))).collect();
    assert_eq!(produce(window, Some("p")).await.unwrap().len(), 200);
    bad_request(
        produce(vec![record("old", Some(1), Some(5))], Some("p")).await,
        "below last_seen",
    );
    bad_request(
        produce(vec![record("ahead", Some(1), Some(500))], Some("p")).await,
        "sequence gap",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_and_writes_need_a_grant_on_the_topic() {
    let tmp = TempDir::new().unwrap();
    let broker = open(tmp.path());
    broker.create_topic("t", 1, None).unwrap();
    let writer = key("k_writer", &[(AclAction::Write, "t")]);
    let reader = key("k_reader", &[(AclAction::Read, "t")]);
    let outsider = key("k_outsider", &[(AclAction::Write, "u")]);

    let r = dataplane::produce(&broker, &reader, "t", vec![record("v", None, None)], None).await;
    assert!(matches!(r, Err(DataError::Forbidden(_))), "{r:?}");
    dataplane::produce(&broker, &writer, "t", vec![record("v", None, None)], None)
        .await
        .unwrap();
    let r = dataplane::consume(&broker, &outsider, "t", 0, 0, 10, 1 << 20).await;
    assert!(matches!(r, Err(DataError::Forbidden(_))));
    let admin = ANONYMOUS_ADMIN.clone();
    let r = dataplane::consume(&broker, &admin, "missing", 0, 0, 10, 1 << 20).await;
    assert!(matches!(r, Err(DataError::NotFound(_))));
    let r = dataplane::consume(&broker, &reader, "t", 4, 0, 10, 1 << 20).await;
    assert!(matches!(r, Err(DataError::BadRequest(_))));
    let fetched = dataplane::consume(&broker, &reader, "t", 0, 0, 10, 1 << 20)
        .await
        .unwrap();
    assert_eq!(fetched.records.len(), 1);
}

#[test]
fn data_errors_say_what_kind_they_are() {
    for (e, starts) in [
        (DataError::Forbidden("x".into()), "forbidden: x"),
        (DataError::NotFound("x".into()), "not found: x"),
        (DataError::BadRequest("x".into()), "bad request: x"),
        (DataError::RateLimited(1.25), "rate limited: retry in 1.2"),
        (
            DataError::Internal(anyhow::anyhow!("disk")),
            "internal error: disk",
        ),
    ] {
        assert!(e.to_string().starts_with(starts), "{e}");
    }
}
