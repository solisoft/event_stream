//! Brokers running as Raft cluster members, end to end over HTTP: what `GET
//! /raft` reports, and that the data path (produce, consume, retention,
//! compaction, config changes, topic deletion, restart) works on replicated
//! partitions as it does on plain ones.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::Result;
use es_broker::auth::AuthMode;
use es_broker::http::raft_status::RaftStatus;
use es_broker::{spawn, BrokerHandle, Config};
use es_protocol::{
    AclActionDto, AclRuleDto, CleanupPolicyDto, ConsumeResponse, CreateKeyRequest,
    CreateKeyResponse, CreateTopicRequest, DescribeTopicResponse, ProduceRecord, ProduceRequest,
    TopicConfigPatch,
};
use reqwest::{Client, StatusCode};
use tempfile::TempDir;

const DEADLINE: Duration = Duration::from_secs(10);

fn ephemeral() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn member_config(
    dir: &Path,
    node_id: u32,
    raft_bind: SocketAddr,
    peers: BTreeMap<u32, SocketAddr>,
) -> Config {
    let mut cfg = Config::new(dir.to_path_buf(), ephemeral(), 256);
    cfg.segment_delete_grace = Duration::from_millis(10);
    cfg.raft_node_id = Some(node_id);
    cfg.raft_bind = Some(raft_bind);
    cfg.raft_peer_addrs = peers;
    cfg
}

async fn create_topic(
    http: &Client,
    base: &str,
    name: &str,
    partitions: u32,
    config: Option<TopicConfigPatch>,
) -> Result<()> {
    http.post(format!("{base}/topics"))
        .json(&CreateTopicRequest {
            name: name.into(),
            partitions,
            config,
        })
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn raft_status(http: &Client, base: &str) -> Result<RaftStatus> {
    Ok(http
        .get(format!("{base}/raft"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

/// Poll `/raft` until `done` holds.
async fn wait_for_status(
    http: &Client,
    base: &str,
    what: &str,
    done: impl Fn(&RaftStatus) -> bool,
) -> Result<RaftStatus> {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let status = raft_status(http, base).await?;
        if done(&status) {
            return Ok(status);
        }
        if Instant::now() > deadline {
            anyhow::bail!("{what}: never happened; last status {status:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn all_leading(s: &RaftStatus, partitions: usize) -> bool {
    s.partitions.len() == partitions && s.partitions.iter().all(|p| p.role == "leader")
}

fn keyed(key: &str, value: &str, partition: u32) -> ProduceRecord {
    ProduceRecord {
        key: Some(key.into()),
        value: value.into(),
        partition: Some(partition),
        sequence: None,
    }
}

async fn produce(
    http: &Client,
    base: &str,
    topic: &str,
    records: Vec<ProduceRecord>,
) -> Result<reqwest::Response> {
    Ok(http
        .post(format!("{base}/topics/{topic}/produce"))
        .json(&ProduceRequest {
            records,
            producer_id: None,
        })
        .send()
        .await?)
}

async fn consume_all(
    http: &Client,
    base: &str,
    topic: &str,
    partition: u32,
) -> Result<Vec<String>> {
    let mut values = Vec::new();
    let mut offset = 0;
    loop {
        let r: ConsumeResponse = http
            .get(format!(
                "{base}/topics/{topic}/consume?partition={partition}&offset={offset}&max_records=100"
            ))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if r.records.is_empty() {
            return Ok(values);
        }
        offset = r.next_offset;
        values.extend(r.records.into_iter().map(|r| r.value));
    }
}

async fn describe(http: &Client, base: &str, topic: &str) -> Result<DescribeTopicResponse> {
    Ok(http
        .get(format!("{base}/topics/{topic}"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_member_leads_every_partition_and_serves_the_data_path() -> Result<()> {
    let tmp = TempDir::new()?;
    let http = Client::new();
    let handle = spawn(member_config(tmp.path(), 1, ephemeral(), BTreeMap::new())).await?;
    let base = handle.base_url();

    create_topic(&http, &base, "events", 2, None).await?;
    let status = wait_for_status(&http, &base, "self-election", |s| all_leading(s, 2)).await?;
    assert_eq!(status.node_id, Some(1));
    assert_eq!(status.members, vec![1]);
    assert!(status.replicating);
    for (i, p) in status.partitions.iter().enumerate() {
        assert_eq!(p.topic, "events");
        assert_eq!(p.partition, i as u32);
        assert_eq!(p.leader, Some(1));
        assert_eq!(p.caught_up, vec![1]);
        assert_eq!(p.has_quorum, Some(true));
        assert!(p.term >= 1);
    }

    // Enough small records to roll the 256-byte segments several times, on
    // three keys so compaction has something to collapse.
    let records: Vec<ProduceRecord> = (0..30)
        .map(|i| keyed(&format!("k{}", i % 3), &format!("v{i}"), 0))
        .collect();
    let r = produce(&http, &base, "events", records).await?;
    assert_eq!(r.status(), StatusCode::OK, "{}", r.text().await?);
    assert_eq!(consume_all(&http, &base, "events", 0).await?.len(), 30);
    let before = describe(&http, &base, "events").await?;
    assert!(before.partitions[0].segment_count >= 2, "{before:?}");
    assert_eq!(before.partitions[0].end_offset, 30);

    // Compaction keeps the last value of each key.
    http.put(format!("{base}/topics/events/config"))
        .json(&TopicConfigPatch {
            cleanup_policy: Some(CleanupPolicyDto::Compact),
            segment_bytes: Some(512),
            ..Default::default()
        })
        .send()
        .await?
        .error_for_status()?;
    let r = http
        .post(format!("{base}/admin/run-compaction"))
        .send()
        .await?;
    assert!(r.status().is_success(), "{}", r.status());
    let compacted = consume_all(&http, &base, "events", 0).await?;
    for last in ["v27", "v28", "v29"] {
        assert!(compacted.contains(&last.to_string()), "{compacted:?}");
    }

    // Retention removes sealed segments.
    http.put(format!("{base}/topics/events/config"))
        .json(&TopicConfigPatch {
            cleanup_policy: Some(CleanupPolicyDto::Delete),
            retention_ms: Some(1),
            ..Default::default()
        })
        .send()
        .await?
        .error_for_status()?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let r = http
        .post(format!("{base}/admin/run-retention"))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    let after = describe(&http, &base, "events").await?;
    assert!(after.partitions[0].start_offset > 0, "{after:?}");
    let metrics = http
        .get(format!("{base}/metrics"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert!(
        metrics.contains(r#"es_retention_segments_deleted_total{topic="events",partition="0"}"#),
        "{metrics}"
    );

    // A deleted topic leaves the hub, so the name can be used again.
    http.delete(format!("{base}/topics/events"))
        .send()
        .await?
        .error_for_status()?;
    wait_for_status(&http, &base, "deleted topic gone", |s| {
        s.partitions.is_empty()
    })
    .await?;
    create_topic(&http, &base, "events", 1, None).await?;
    wait_for_status(&http, &base, "recreated topic elected", |s| {
        all_leading(s, 1)
    })
    .await?;
    let r = produce(&http, &base, "events", vec![keyed("k", "fresh", 0)]).await?;
    assert_eq!(r.status(), StatusCode::OK);
    handle.shutdown().await?;

    // A restart reopens the topic as a replicated one and attaches it again.
    let handle = spawn(member_config(tmp.path(), 1, ephemeral(), BTreeMap::new())).await?;
    let base = handle.base_url();
    wait_for_status(&http, &base, "reopened topic elected", |s| {
        all_leading(s, 1)
    })
    .await?;
    assert_eq!(consume_all(&http, &base, "events", 0).await?, vec!["fresh"]);
    let r = produce(&http, &base, "events", vec![keyed("k", "after", 0)]).await?;
    assert_eq!(r.status(), StatusCode::OK);
    handle.shutdown().await?;
    Ok(())
}

/// Ports for `n` Raft listeners, bound and released so the brokers can take
/// them. The window between release and rebind is the same one the transport
/// tests in `raft.rs` accept.
fn free_ports(n: usize) -> Vec<SocketAddr> {
    let listeners: Vec<std::net::TcpListener> = (0..n)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners.iter().map(|l| l.local_addr().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_three_member_cluster_reports_one_leader_and_two_followers() -> Result<()> {
    let http = Client::new();
    let addrs = free_ports(3);
    let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new()).collect::<Result<_, _>>()?;
    // Started together, so that no member's first dial finds a peer not yet
    // listening and waits out the reconnect backoff.
    let handles = futures::future::try_join_all(addrs.iter().enumerate().map(|(i, addr)| {
        let peers: BTreeMap<u32, SocketAddr> = addrs
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(j, a)| (j as u32 + 1, *a))
            .collect();
        spawn(member_config(dirs[i].path(), i as u32 + 1, *addr, peers))
    }))
    .await?;
    for h in &handles {
        create_topic(&http, &h.base_url(), "orders", 1, None).await?;
    }
    let members: Vec<(TempDir, BrokerHandle)> = dirs.into_iter().zip(handles).collect();

    // One leader, with a quorum of live caught-up members, and two followers
    // that know who it is.
    let deadline = Instant::now() + DEADLINE;
    let (leader, statuses) = loop {
        let mut statuses = Vec::new();
        for (_, h) in &members {
            statuses.push(raft_status(&http, &h.base_url()).await?);
        }
        let leaders: Vec<usize> = statuses
            .iter()
            .enumerate()
            .filter(|(_, s)| s.partitions[0].role == "leader")
            .map(|(i, _)| i)
            .collect();
        if let [l] = leaders[..] {
            let id = l as u32 + 1;
            let settled = statuses.iter().all(|s| s.replicating)
                && statuses.iter().all(|s| s.partitions[0].leader == Some(id))
                && statuses[l].partitions[0].caught_up.len() >= 2;
            if settled {
                break (l, statuses);
            }
        }
        if Instant::now() > deadline {
            anyhow::bail!("cluster never settled: {statuses:#?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    for (i, s) in statuses.iter().enumerate() {
        assert_eq!(s.members, vec![1, 2, 3]);
        assert_eq!(s.node_id, Some(i as u32 + 1));
        let p = &s.partitions[0];
        if i == leader {
            assert_eq!(p.has_quorum, Some(true));
            assert!(p.caught_up.contains(&(i as u32 + 1)), "{p:?}");
        } else {
            assert_eq!(p.role, "follower");
            assert_eq!(p.has_quorum, None, "a follower cannot know");
            assert_eq!(p.caught_up, vec![i as u32 + 1]);
        }
    }

    // Writes go to the leader; a follower refuses them as a client error and
    // serves what the leader replicated.
    let leader_base = members[leader].1.base_url();
    let follower_base = members[(leader + 1) % 3].1.base_url();
    let r = produce(&http, &leader_base, "orders", vec![keyed("a", "one", 0)]).await?;
    assert_eq!(r.status(), StatusCode::OK, "{}", r.text().await?);
    let r = produce(&http, &follower_base, "orders", vec![keyed("a", "two", 0)]).await?;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert!(r.text().await?.contains("not leader"));
    let deadline = Instant::now() + DEADLINE;
    while consume_all(&http, &follower_base, "orders", 0).await? != vec!["one"] {
        assert!(Instant::now() < deadline, "follower never caught up");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for (_, h) in members {
        h.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_status_is_for_admins_and_empty_on_a_plain_broker() -> Result<()> {
    let tmp = TempDir::new()?;
    let mut cfg = Config::new(tmp.path().to_path_buf(), ephemeral(), 1 << 20);
    cfg.auth_mode = AuthMode::Required;
    let handle = spawn(cfg).await?;
    let base = handle.base_url();
    let secret = std::fs::read_to_string(tmp.path().join("bootstrap.key"))?;
    let admin = Client::new();
    let auth = |req: reqwest::RequestBuilder, s: &str| req.bearer_auth(s.trim());

    let key: CreateKeyResponse = auth(admin.post(format!("{base}/admin/keys")), &secret)
        .json(&CreateKeyRequest {
            name: "reader".into(),
            acls: vec![AclRuleDto {
                action: AclActionDto::Read,
                topic_prefix: "events".into(),
            }],
            produce_bytes_per_sec: None,
            consume_bytes_per_sec: None,
        })
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let r = auth(admin.get(format!("{base}/raft")), &key.secret)
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // Only the Bearer scheme, or the key in its own header.
    let r = admin
        .get(format!("{base}/raft"))
        .basic_auth("admin", Some(secret.trim()))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    let status: RaftStatus = admin
        .get(format!("{base}/raft"))
        .header("x-es-key", secret.trim())
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert!(status.partitions.is_empty());

    let status: RaftStatus = auth(admin.get(format!("{base}/raft")), &secret)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(status.node_id, None);
    assert!(status.members.is_empty());
    assert!(status.partitions.is_empty());
    handle.shutdown().await?;
    Ok(())
}

/// Member `id` (1-based) of a cluster whose Raft listeners are `addrs`.
fn cluster_member(dir: &Path, addrs: &[SocketAddr], id: u32) -> Config {
    let peers: BTreeMap<u32, SocketAddr> = addrs
        .iter()
        .enumerate()
        .map(|(j, a)| (j as u32 + 1, *a))
        .filter(|(j, _)| *j != id)
        .collect();
    let mut cfg = member_config(dir, id, addrs[id as usize - 1], peers);
    cfg.catalog_interval = Duration::from_millis(200);
    cfg
}

/// The topics `/raft` lists on a member, with whether this member knows who
/// leads each partition.
fn raft_topics(s: &RaftStatus) -> Vec<(String, bool)> {
    let mut t: Vec<(String, bool)> = s
        .partitions
        .iter()
        .map(|p| (p.topic.clone(), p.leader.is_some()))
        .collect();
    t.dedup();
    t
}

fn led(topic: &str) -> Vec<(String, bool)> {
    vec![(topic.to_string(), true)]
}

/// The lab failure: with member 1 off, a topic created on member 2 answered
/// 201 but stayed on member 2 alone — a candidate whose term climbed forever,
/// unknown to member 3 and, once member 1 was back, to member 1 as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_topic_created_with_a_member_down_reaches_every_member() -> Result<()> {
    let http = Client::new();
    let addrs = free_ports(3);
    let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new()).collect::<Result<_, _>>()?;
    let two = spawn(cluster_member(dirs[1].path(), &addrs, 2)).await?;
    let three = spawn(cluster_member(dirs[2].path(), &addrs, 3)).await?;

    let r = http
        .post(format!("{}/topics", two.base_url()))
        .json(&CreateTopicRequest {
            name: "resync-test".into(),
            partitions: 1,
            config: Some(TopicConfigPatch {
                retention_ms: Some(60_000),
                ..Default::default()
            }),
        })
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::CREATED, "{}", r.text().await?);
    // 201 means a majority has it: both live members know the leader already.
    for h in [&two, &three] {
        assert_eq!(
            raft_topics(&raft_status(&http, &h.base_url()).await?),
            led("resync-test")
        );
    }
    let config: es_protocol::TopicConfigDto = http
        .get(format!("{}/topics/resync-test/config", three.base_url()))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(config.retention_ms, Some(60_000), "learned with its config");

    // Member 1 comes back and learns the topic it missed.
    let one = spawn(cluster_member(dirs[0].path(), &addrs, 1)).await?;
    let slow = Duration::from_secs(20);
    let deadline = Instant::now() + slow;
    loop {
        let s = raft_status(&http, &one.base_url()).await?;
        if raft_topics(&s) == led("resync-test") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "member 1 never learned the topic: {s:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Creating it again elsewhere, as the old instructions said to, is not an
    // error; another partition count is.
    let r = http
        .post(format!("{}/topics", one.base_url()))
        .json(&CreateTopicRequest {
            name: "resync-test".into(),
            partitions: 1,
            config: None,
        })
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    let r = http
        .post(format!("{}/topics", one.base_url()))
        .json(&CreateTopicRequest {
            name: "resync-test".into(),
            partitions: 2,
            config: None,
        })
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::CONFLICT);

    // A delete reaches every member too, and does not come back from a
    // member that still held the topic.
    http.delete(format!("{}/topics/resync-test", three.base_url()))
        .send()
        .await?
        .error_for_status()?;
    for h in [&one, &two, &three] {
        wait_for_status(&http, &h.base_url(), "deleted everywhere", |s| {
            s.partitions.is_empty()
        })
        .await?;
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    for h in [&one, &two, &three] {
        assert!(raft_status(&http, &h.base_url())
            .await?
            .partitions
            .is_empty());
    }

    // The same name created again is a new topic, not the deleted one.
    create_topic(&http, &one.base_url(), "resync-test", 1, None).await?;
    for h in [&one, &two, &three] {
        wait_for_status(&http, &h.base_url(), "recreated everywhere", |s| {
            raft_topics(s) == led("resync-test")
        })
        .await?;
    }

    for h in [one, two, three] {
        h.shutdown().await?;
    }
    Ok(())
}

/// A topic only a minority can host would never elect a leader: the create
/// fails, and leaves nothing behind for the majority to learn later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creating_a_topic_without_a_majority_fails_and_leaves_nothing() -> Result<()> {
    let http = Client::new();
    let addrs = free_ports(3);
    let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new()).collect::<Result<_, _>>()?;
    let mut cfg = cluster_member(dirs[0].path(), &addrs, 1);
    cfg.topic_create_timeout = Duration::from_secs(1);
    let one = spawn(cfg).await?;

    let r = http
        .post(format!("{}/topics", one.base_url()))
        .json(&CreateTopicRequest {
            name: "orphan".into(),
            partitions: 1,
            config: None,
        })
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(r.text().await?.contains("majority"));
    let r = http
        .get(format!("{}/topics/orphan", one.base_url()))
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    // A second member arrives: there is a majority now, and the failed topic
    // is not resurrected on it.
    let two = spawn(cluster_member(dirs[1].path(), &addrs, 2)).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let r = http
            .post(format!("{}/topics", two.base_url()))
            .json(&CreateTopicRequest {
                name: "probe".into(),
                partitions: 1,
                config: None,
            })
            .send()
            .await?;
        if r.status().is_success() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "members never met: {}",
            r.status()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    for h in [&one, &two] {
        let s = raft_status(&http, &h.base_url()).await?;
        assert_eq!(raft_topics(&s), led("probe"), "{s:?}");
    }
    create_topic(&http, &one.base_url(), "orphan", 1, None).await?;

    for h in [one, two] {
        h.shutdown().await?;
    }
    Ok(())
}
