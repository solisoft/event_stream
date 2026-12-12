# Changelog

What changed in each release of `es`, newest first. The same notes are on the docs site at
`/docs/changelog`.

## 0.3.1 — 2026-12-12

- Recovery preserves records larger than the read window. Reads now report corruption instead of
  skipping ahead to another segment.
- Retention counts expired segments before applying the size limit. Concurrent compaction requests
  on a partition run one at a time.
- Producer deduplication survives a torn journal tail and repeated snapshot failures. Replaying the
  maximum sequence returns the original offset.
- Backups list topics in a stable order across filesystems. The workspace now requires serde_json
  1.0.157 or newer.
- The demo uses a temporary directory, checks the latest value of each key and leaves ./data intact.
  The clean target also preserves ./data.

## 0.3.0 — 2026-12-11

- **A topic created on one cluster member reaches every member.** Topics used to be local to the
  broker that created them: created with a member down, a topic stayed on that broker alone, its
  partitions campaigning forever, and the member that came back never learned of it. Members now
  exchange their topic lists over the Raft transport, after every create and delete and every two
  seconds; a member creates what it lacks and deletes what a peer has deleted. `POST /topics` on a
  cluster member answers 201 once every partition has a leader, and 503 — undoing the creation —
  when no majority can be reached within 10 seconds. Creating an existing topic with the same
  partition count on a cluster member answers 200, so scripts that create each topic on every
  member keep working. Upgrade every member together: older brokers do not know the new message.

## 0.2.3 — 2026-12-04

Dependency fixes and tests; no change in behaviour, except for a graceful shutdown on an early signal.

- `rustix` moves to 1.1.6 (1.1.4 was unsound, RUSTSEC-2026-0486) and `pin-project-lite` to 0.2.19
  (0.2.17 was yanked). The daily `cargo audit --deny warnings` passes again.
- The broker installs its SIGINT/SIGTERM handlers before it logs that it is listening: a signal sent
  right after that line shuts it down gracefully instead of killing it.
- Test coverage rises from 80% to 93% of lines: every `es` subcommand, `es-tools dump`/`restore`
  and the broker binary are exercised end to end. CI fails when line coverage drops under 90%
  (`make coverage` runs the same check).

## 0.2.2 — 2026-11-28

Dependency security fixes; no change in behaviour.

- `quinn-udp` and `url` move to the releases that fix their RustSec advisories (semver-compatible
  lockfile updates).
- `humantime`, unmaintained (RUSTSEC-2025-0014), is gone: the broker's duration flags
  (`--heartbeat-timeout 30s`, `10m`, `1h30m`, `250ms`…) are read by a small parser of its own, with
  the same units (`ms`, `s`, `m`, `h`, `d`). CI's cargo-deny audit, red on it, passes again.
- A daily GitHub Action (`.github/workflows/audit.yml`) runs `cargo audit --deny warnings` on the
  lockfile and opens an issue when it fails.
- Also since 0.2.1: the docs site has a 404 page and a roadmap.

## 0.2.1 — 2026-11-08

A security release: it fixes every finding of a second audit, and is the first release to ship
everything merged since 0.2.0.

### Upgrading: what can break

- **Group names and producer ids must sit under the key's own ACL prefixes.** A key granted
  `orders` can claim `orders.billing` but no longer `billing`. Admin keys and `--auth disabled`
  are unrestricted, and a key keeps the names it already owns.
- **ACL prefixes match at `.` only.** A grant on `acme` no longer covers `acme-corp` or `acme_eu`.
  Grant `acme-` (or `acme_`) explicitly if that was intended. Schema subjects `<topic>-value` and
  `<topic>-key` are still authorized against `<topic>`.
- **A Raft shared secret must be at least 32 bytes**, or the broker refuses to start. Generate one
  with `openssl rand -hex 32`, and prefer the new `--raft-shared-secret-file` (mode 0600) to the
  command line.
- **`es-tools restore` restores API keys only with `--with-keys`**, whatever the archive's
  manifest says.
- **Consume quotas are enforced strictly.** A rate-limited consumer that used to overdraw now gets
  `429` with `Retry-After`.
- **The Docker image runs as an unprivileged user** (`es`, uid 10001, home `/var/lib/es`). Mount
  data volumes writable by that user.
- **`es-client`:** encoding a request whose topic or key is too long for its length field returns
  the new `Error::Invalid` (the connection stays usable) instead of truncating the field.

### Security

High:
- The DNS-rebinding guard accepted any `Host` starting with `127.`, so with auth disabled (the
  default) a web page could act as admin. The host must now be a loopback address, the bind
  address, `localhost` or an `--allowed-host`, exactly. A request with no host is refused.
- Binary protocol: gzip frames could deadlock the global memory budget, and a frame's length
  prefix alone reserved budget until its body arrived. One reservation now covers a frame and
  what it can inflate to, slow bodies draw on a per-source share, and they must keep up a
  minimum rate.
- Binary protocol: consume responses now count against the memory budget until written, so
  unread responses can no longer exhaust memory.
- Binary protocol: a per-connection table of produce topics grew without limit. It is now pruned.

Medium:
- `rustls` 0.23.46, `rustls-webpki` 0.103.16, `webpki-roots` 1.0.11, `tokio` 1.54.1
  (RUSTSEC-2026-0346 to 0349, 0381, 0382, 0386). CI now checks advisories.
- Retention could delete a segment that compaction had just rebuilt, losing data. It now drops
  only the exact segments it planned.
- Consume quotas are reserved before the read instead of charged after, so concurrent reads can
  no longer overdraw them.
- Consumer group names and idempotent producer ids can no longer be squatted by another tenant,
  and a refusal no longer reveals whether the name exists.
- `es-tools restore` no longer trusts the archive for its size limits (new `--max-bytes`,
  `--max-entries`), for restoring keys, or for `topic.json` contents.
- Raft: weak shared secrets are refused, and the secret no longer appears in `--help` or debug
  output. Inbound connections are accepted only from configured peers, with per-IP handshake
  limits and one connection per peer. Leader messages and snapshot chunks are validated before
  they take effect, and offsets use checked arithmetic.
- Binary listener: the per-IP connection cap treats an IPv6 /64 as one source. TLS and the
  protocol handshake share one deadline, and unauthenticated connections have their own cap.
- The docs now state exactly what the Raft shared secret guarantees: outsiders cannot join or
  forge frames, but any node holding the secret can act as any member.

Low:
- Group names that differ only in case are refused.
- API key changes are persisted before they take effect.
- Deleting a topic purges its group offsets, producer windows and cold-tier data.
- Produce requests with too many records are refused before decoding.
- `es-tools dump` always writes a fresh 0600 file. The restore staging directory can no longer be
  redirected through a symlink.
- Wire encoders refuse over-long fields instead of truncating them. The pipelined client no
  longer hangs after its connection fails.
- The `es` CLI warns when a token would be sent over plain `http://` or read from a file other
  users can read.
- CI workflows are read-only by default. The Docker image runs as a non-root user.

### Also since 0.2.0

- Fixes from the first security and performance audit:
  - With auth disabled, the broker binds loopback only and checks `Host`. There are no CORS
    headers unless `--cors-origin` is set.
  - TLS covers the binary listener as well.
  - Tenants are isolated by ACL prefix.
  - Group commit gives one fsync per request.
  - Snapshots are streamed.
  - Compaction is crash-safe.
- Raft clustering is configurable from the command line, and `GET /raft` reports replication
  status.
- `es-client`: a blocking Rust client for the binary protocol, without tokio or the broker.
- Release binaries for Linux (amd64, arm64) and macOS (arm64, amd64), each with a `.sha256`, and a
  multi-arch Docker image on GHCR.
- A redesigned documentation site at es.solisoft.net.

## 0.2.0 — 2026-07-05

Security hardening and backup/restore.

- Raft transport authenticated with a pre-shared secret; state machine hardened against
  crafted messages.
- `es-tools` backup and restore, with path-traversal-safe extraction.
- Bounded allocations on the wire and in Raft, capped gzip decompression, validated identifiers.
- Authorization on schema reads, group offsets and coordinator calls.
- Connection limits and timeouts on the binary listener; `--auth-file` for the CLI.

## 0.1.x

The first releases: a single-node broker with segments, retention, compaction, metrics, TLS,
token auth with ACLs, quotas, idempotent producers and the binary protocol.
