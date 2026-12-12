use std::collections::BTreeSet;
use std::fs::{self, File};
#[cfg(test)]
use std::io::Write;
use std::io::{self, BufWriter, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use flate2::write::GzEncoder;
use flate2::Compression;
use serde::Serialize;

#[derive(Debug, Serialize)]
struct Manifest {
    version: u32,
    created_at_ms: u64,
    broker_version: String,
    topics: Vec<String>,
    includes_keys: bool,
    file_count: usize,
    total_bytes: u64,
}

/// Segment log file name for a given base offset.
#[allow(dead_code)]
fn segment_log_name(base_offset: u64) -> String {
    format!("{:020}.log", base_offset)
}

/// Segment index file name for a given base offset.
fn segment_index_name(base_offset: u64) -> String {
    format!("{:020}.index", base_offset)
}

pub fn dump(
    data_dir: &str,
    output: &str,
    topic_filter: Option<&[&str]>,
    include_keys: bool,
    verify: bool,
) -> Result<()> {
    let data_dir = PathBuf::from(data_dir);
    if !data_dir.is_dir() {
        return Err(anyhow::anyhow!(
            "data-dir '{}' does not exist or is not a directory",
            data_dir.display()
        ));
    }

    let filter_set: Option<BTreeSet<&str>> = topic_filter.map(|v| v.iter().copied().collect());
    let entries = discover_files(&data_dir, filter_set.as_ref(), include_keys)?;

    if entries.log_files.is_empty() && entries.metadata_files.is_empty() {
        eprintln!(
            "warning: data-dir '{}' contains no backup-eligible files",
            data_dir.display()
        );
    }

    // Calculate total size
    let mut total_bytes: u64 = 0;
    for log in &entries.log_files {
        if let Ok(meta) = fs::metadata(&log.path) {
            total_bytes += meta.len();
        }
        if let Ok(meta) = fs::metadata(&log.index_path) {
            total_bytes += meta.len();
        }
    }
    for meta_file in &entries.metadata_files {
        if let Ok(meta) = fs::metadata(meta_file) {
            total_bytes += meta.len();
        }
    }

    let manifest = Manifest {
        version: 1,
        created_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        broker_version: env!("CARGO_PKG_VERSION").to_string(),
        topics: entries.topics.iter().cloned().collect(),
        includes_keys: include_keys,
        file_count: entries.log_files.len() * 2 + entries.metadata_files.len() + 1, // +1 for manifest
        total_bytes,
    };

    // The archive holds every tenant's data (and with --include-keys, key
    // hashes). It is written to a fresh 0600 file beside `output` and renamed
    // over it once complete: opening `output` itself kept the mode of a file
    // already there and followed a symlink planted at that name (Bonfire
    // #719). A rename replaces the link, never its target.
    let (tmp_path, out_file) = create_temp_beside(Path::new(output))?;
    let written = write_archive(out_file, &manifest, &entries, &data_dir, verify).and_then(|()| {
        fs::rename(&tmp_path, output)
            .with_context(|| format!("move archive into place at '{}'", output))
    });
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    let output_size = fs::metadata(output).map(|m| m.len()).unwrap_or(0);
    eprintln!(
        "backup created: {} ({:.1} MiB, {} segment(s) across {} topic(s))",
        output,
        output_size as f64 / (1024.0 * 1024.0),
        entries.log_files.len(),
        entries.topics.len(),
    );

    Ok(())
}

/// Create `.<name>.tmp-<random>` next to `output`: `create_new`, mode 0600, so
/// neither an existing file nor a symlink is ever opened.
fn create_temp_beside(output: &Path) -> Result<(PathBuf, File)> {
    let dir = match output.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    let name = output
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| anyhow::anyhow!("output '{}' has no file name", output.display()))?;
    let mut last_err = None;
    for _ in 0..8 {
        let tmp = dir.join(format!(".{}.tmp-{:016x}", name, random_u64()));
        let mut o = fs::OpenOptions::new();
        o.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            o.mode(0o600);
        }
        match o.open(&tmp) {
            Ok(f) => return Ok((tmp, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => last_err = Some(e),
            Err(e) => {
                return Err(e).with_context(|| format!("create output file '{}'", output.display()))
            }
        }
    }
    Err(anyhow::anyhow!(
        "create output file '{}': {}",
        output.display(),
        last_err.map(|e| e.to_string()).unwrap_or_default()
    ))
}

/// 64 unpredictable bits without a `rand` dependency: std seeds every
/// `RandomState` from the OS generator.
fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u32(std::process::id());
    h.finish()
}

fn write_archive(
    out_file: File,
    manifest: &Manifest,
    entries: &DiscoveredFiles,
    data_dir: &Path,
    verify: bool,
) -> Result<()> {
    let encoder = GzEncoder::new(BufWriter::new(out_file), Compression::default());
    let mut tar = tar::Builder::new(encoder);

    // Write manifest
    {
        let manifest_json = serde_json::to_vec_pretty(manifest)?;
        let mut header = tar::Header::new_gnu();
        header.set_path("manifest.json")?;
        header.set_size(manifest_json.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, "manifest.json", &manifest_json[..])?;
    }

    // Write metadata files
    for meta_path in &entries.metadata_files {
        let rel = meta_path
            .strip_prefix(data_dir)
            .unwrap_or(meta_path)
            .to_string_lossy()
            .replace('\\', "/");
        add_file_to_tar(&mut tar, meta_path, &rel)?;
    }
    eprintln!(
        "note: segments of a running broker are copied up to the length each had when it was \
         opened; files are not captured at one instant. Stop the broker for a point-in-time backup."
    );

    // Write segment log + index files
    for log_entry in &entries.log_files {
        let rel_log = log_entry
            .path
            .strip_prefix(data_dir)
            .unwrap_or(&log_entry.path)
            .to_string_lossy()
            .replace('\\', "/");
        let rel_index = log_entry
            .index_path
            .strip_prefix(data_dir)
            .unwrap_or(&log_entry.index_path)
            .to_string_lossy()
            .replace('\\', "/");

        if verify {
            verify_segment(&log_entry.path)?;
        }

        if !add_file_to_tar(&mut tar, &log_entry.path, &rel_log)? {
            continue;
        }
        if log_entry.index_path.exists() {
            add_file_to_tar(&mut tar, &log_entry.index_path, &rel_index)?;
        }
    }

    let encoder = tar.into_inner()?;
    let file = encoder
        .finish()?
        .into_inner()
        .map_err(|e| anyhow::anyhow!("flush archive: {}", e.error()))?;
    file.sync_all()?;
    Ok(())
}

#[derive(Debug)]
struct LogEntry {
    path: PathBuf,
    index_path: PathBuf,
}

#[derive(Debug)]
struct DiscoveredFiles {
    topics: BTreeSet<String>,
    log_files: Vec<LogEntry>,
    metadata_files: Vec<PathBuf>,
}

fn discover_files(
    data_dir: &Path,
    topic_filter: Option<&BTreeSet<&str>>,
    include_keys: bool,
) -> Result<DiscoveredFiles> {
    let topics_root = data_dir.join("topics");
    let groups_root = data_dir.join("groups");

    let mut topics_set = BTreeSet::new();
    let mut log_files = Vec::new();
    let mut metadata_files = Vec::new();

    // Discover topics and segments
    if topics_root.is_dir() {
        // Sorted: `read_dir` answers in the filesystem's order (alphabetical
        // on btrfs, a hash on ext4), and an archive should not depend on it.
        for topic_path in sorted_entries(&topics_root)
            .with_context(|| format!("read topics dir {:?}", topics_root))?
        {
            if !topic_path.is_dir() {
                continue;
            }
            let topic_name = topic_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_string();

            if let Some(filter) = topic_filter {
                if !filter.contains(topic_name.as_str()) {
                    continue;
                }
            }
            topics_set.insert(topic_name);

            // topic.json
            let topic_json = topic_path.join("topic.json");
            if topic_json.exists() {
                metadata_files.push(topic_json);
            }

            // Partition directories
            for part_path in sorted_entries(&topic_path)? {
                if !part_path.is_dir() {
                    continue;
                }
                let part_name = part_path.file_name().and_then(|s| s.to_str()).unwrap_or("");
                // Skip non-numeric directory names (not a partition)
                if part_name.parse::<u32>().is_err() {
                    continue;
                }

                // Find .log files
                let mut log_offsets = Vec::new();
                for file_entry in fs::read_dir(&part_path)? {
                    let file_entry = file_entry?;
                    let file_name = file_entry.file_name().to_string_lossy().into_owned();
                    if file_name.ends_with(".log") && !file_name.contains(".compact.tmp.") {
                        let stem = file_name.trim_end_matches(".log");
                        if let Ok(off) = stem.parse::<u64>() {
                            log_offsets.push((off, file_entry.path()));
                        }
                    }
                }
                log_offsets.sort_by_key(|(o, _)| *o);

                for (off, log_path) in log_offsets {
                    let index_path = part_path.join(segment_index_name(off));
                    log_files.push(LogEntry {
                        path: log_path,
                        index_path,
                    });
                }
            }
        }
    }

    // Group offsets
    if groups_root.is_dir() {
        for path in sorted_entries(&groups_root)
            .with_context(|| format!("read groups dir {:?}", groups_root))?
        {
            if path.extension().and_then(|s| s.to_str()) == Some("json") {
                metadata_files.push(path);
            }
        }
    }

    // Schema store
    let schemas_path = data_dir.join("schemas.json");
    if schemas_path.exists() {
        metadata_files.push(schemas_path);
    }

    // Producer registry: the compacted state and the journal of what was
    // accepted since (both are needed to restore it exactly).
    for name in [
        "producers.json",
        "producers.journal.old",
        "producers.journal",
    ] {
        let p = data_dir.join(name);
        if p.exists() {
            metadata_files.push(p);
        }
    }

    // Auth keys (only if --include-keys). The broker's file is
    // `api_keys.json`; the tool looked for `keys.json`, found nothing, and
    // still wrote `includes_keys: true` into the manifest. `bootstrap.key`
    // (a plaintext secret) is never included.
    if include_keys {
        let keys_path = data_dir.join("api_keys.json");
        if keys_path.exists() {
            metadata_files.push(keys_path);
        } else {
            eprintln!("warning: --include-keys given but no api_keys.json in the data dir");
        }
    }

    Ok(DiscoveredFiles {
        topics: topics_set,
        log_files,
        metadata_files,
    })
}

/// A reader that yields exactly `len` bytes: the file's bytes up to `len`,
/// zero-padded if the file turned out shorter.
///
/// The tar header carries a size; tar copies whatever the reader yields. A
/// segment that grew between `metadata()` and the copy (the broker is
/// appending) wrote more bytes than its header declared and every following
/// entry became unreadable.
struct Exactly<R> {
    inner: io::Take<R>,
    pad: u64,
}

impl<R: Read> Read for Exactly<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0 || buf.is_empty() {
            return Ok(n);
        }
        let remaining = self.inner.limit() + self.pad;
        if remaining == 0 {
            return Ok(0);
        }
        // The file ended early: account for what is missing, then pad.
        if self.inner.limit() > 0 {
            self.pad += self.inner.limit();
            self.inner.set_limit(0);
        }
        let k = (self.pad as usize).min(buf.len());
        buf[..k].fill(0);
        self.pad -= k as u64;
        Ok(k)
    }
}

/// Add one file. Returns `false` (and warns) if it vanished before it could
/// be opened — retention or compaction removed it mid-dump.
fn add_file_to_tar<W: io::Write>(
    tar: &mut tar::Builder<W>,
    src_path: &Path,
    archive_path: &str,
) -> Result<bool> {
    let file = match File::open(src_path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            eprintln!(
                "warning: {:?} disappeared during the dump; skipped",
                src_path
            );
            return Ok(false);
        }
        Err(e) => return Err(e).with_context(|| format!("open {:?}", src_path)),
    };
    let meta = file
        .metadata()
        .with_context(|| format!("metadata {:?}", src_path))?;
    let len = meta.len();

    let mut header = tar::Header::new_gnu();
    header.set_path(archive_path)?;
    header.set_size(len);
    header.set_mode(0o600);
    header.set_mtime(
        meta.modified()
            .ok()
            .and_then(timestamp_from_systime)
            .unwrap_or(0),
    );
    header.set_cksum();
    let reader = Exactly {
        inner: file.take(len),
        pad: 0,
    };
    tar.append_data(&mut header, archive_path, reader)?;

    Ok(true)
}

fn timestamp_from_systime(t: SystemTime) -> Option<u64> {
    t.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs())
}

/// Verify a segment log file by reading every record and checking CRC.
fn verify_segment(path: &Path) -> Result<()> {
    let mut file =
        File::open(path).with_context(|| format!("open segment {:?} for verification", path))?;
    let file_size = file.metadata()?.len();
    let mut records = 0u64;
    loop {
        let pos = file.stream_position()?;
        if pos >= file_size {
            break;
        }
        match read_record(&mut file) {
            Ok(_) => records += 1,
            Err(e) if e.to_string().contains("eof") || pos >= file_size => break,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "segment {:?} corrupted at byte {}: {}",
                    path,
                    pos,
                    e
                ));
            }
        }
    }
    eprintln!(
        "  verified {:?}: {} record(s) ok",
        path.file_name().unwrap_or_default(),
        records
    );
    Ok(())
}

// ——— minimal record reader (duplicated from es-broker to avoid pulling in axum/tokio) ———

const HEADER_LEN: usize = 8 + 8 + 4;
const VALUE_LEN_FIELD: usize = 4;
const CRC_LEN: usize = 4;
const RECORD_LEN_FIELD: usize = 4;
const MAX_RECORD_BODY_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone)]
#[allow(dead_code)]
struct Record {
    offset: u64,
    _timestamp_ms: i64,
    _key: Option<Vec<u8>>,
    _value: Vec<u8>,
}

#[derive(Debug)]
enum RecordErr {
    Eof,
    Truncated { at: u64 },
    CrcMismatch { at: u64, stored: u32, computed: u32 },
    Invalid { at: u64, reason: &'static str },
    Io(io::Error),
}

impl std::fmt::Display for RecordErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Eof => write!(f, "eof"),
            Self::Truncated { at } => write!(f, "truncated record at byte {}", at),
            Self::CrcMismatch {
                at,
                stored,
                computed,
            } => {
                write!(
                    f,
                    "crc mismatch at byte {}: stored={:#010x} computed={:#010x}",
                    at, stored, computed
                )
            }
            Self::Invalid { at, reason } => write!(f, "invalid record at byte {}: {}", at, reason),
            Self::Io(e) => write!(f, "io: {}", e),
        }
    }
}

impl From<io::Error> for RecordErr {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn read_record<R: Read + Seek>(reader: &mut R) -> Result<Record, RecordErr> {
    let at = reader.stream_position()?;

    let mut len_buf = [0u8; RECORD_LEN_FIELD];
    match reader.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(RecordErr::Eof);
        }
        Err(e) => return Err(e.into()),
    }
    let body_len = u32::from_be_bytes(len_buf) as usize;

    if body_len < HEADER_LEN + VALUE_LEN_FIELD + CRC_LEN {
        return Err(RecordErr::Invalid {
            at,
            reason: "body_len below minimum",
        });
    }
    // Same cap as the broker: a corrupt length must not become a 4 GiB
    // allocation.
    if body_len > MAX_RECORD_BODY_BYTES {
        return Err(RecordErr::Invalid {
            at,
            reason: "body_len exceeds maximum",
        });
    }

    let mut body = vec![0u8; body_len];
    if let Err(e) = reader.read_exact(&mut body) {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            reader.seek(SeekFrom::Start(at))?;
            return Err(RecordErr::Truncated { at });
        }
        return Err(e.into());
    }

    let mut p = 0usize;
    let offset = u64::from_be_bytes(body[p..p + 8].try_into().unwrap());
    p += 8;
    let timestamp_ms = i64::from_be_bytes(body[p..p + 8].try_into().unwrap());
    p += 8;
    let key_len = i32::from_be_bytes(body[p..p + 4].try_into().unwrap());
    p += 4;

    let key = if key_len < 0 {
        if key_len != -1 {
            return Err(RecordErr::Invalid {
                at,
                reason: "key_len negative != -1",
            });
        }
        None
    } else {
        let kl = key_len as usize;
        if p + kl > body.len() {
            return Err(RecordErr::Truncated { at });
        }
        let k = body[p..p + kl].to_vec();
        p += kl;
        Some(k)
    };

    if p + VALUE_LEN_FIELD > body.len() {
        return Err(RecordErr::Truncated { at });
    }
    let value_len = u32::from_be_bytes(body[p..p + 4].try_into().unwrap()) as usize;
    p += 4;
    if p + value_len + CRC_LEN != body.len() {
        return Err(RecordErr::Invalid {
            at,
            reason: "value_len does not match remaining body",
        });
    }
    let value = body[p..p + value_len].to_vec();
    p += value_len;

    let stored_crc = u32::from_be_bytes(body[p..p + 4].try_into().unwrap());
    let computed_crc = crc32fast::hash(&body[..p]);
    if stored_crc != computed_crc {
        return Err(RecordErr::CrcMismatch {
            at,
            stored: stored_crc,
            computed: computed_crc,
        });
    }

    Ok(Record {
        offset,
        _timestamp_ms: timestamp_ms,
        _key: key,
        _value: value,
    })
}

/// A directory's entries, by name.
fn sorted_entries(dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut paths = fs::read_dir(dir)?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    paths.sort();
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exactly_truncates_and_pads() {
        let mut long = Exactly {
            inner: (&b"abcdef"[..]).take(3),
            pad: 0,
        };
        let mut out = Vec::new();
        long.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"abc");

        let mut short = Exactly {
            inner: (&b"ab"[..]).take(5),
            pad: 0,
        };
        let mut out = Vec::new();
        short.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"ab\0\0\0");
    }

    #[test]
    fn a_growing_file_does_not_corrupt_the_archive() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("a.log");
        std::fs::write(&src, vec![1u8; 1000]).unwrap();
        let mut buf = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut buf);
            // Size captured at open...
            let file = File::open(&src).unwrap();
            let len = file.metadata().unwrap().len();
            // ...then the broker appends.
            std::fs::OpenOptions::new()
                .append(true)
                .open(&src)
                .unwrap()
                .write_all(&[2u8; 700])
                .unwrap();
            let mut header = tar::Header::new_gnu();
            header.set_path("a.log").unwrap();
            header.set_size(len);
            header.set_cksum();
            tar.append_data(
                &mut header,
                "a.log",
                Exactly {
                    inner: file.take(len),
                    pad: 0,
                },
            )
            .unwrap();
            add_file_to_tar(&mut tar, &src, "b.log").unwrap();
            tar.finish().unwrap();
        }
        let mut ar = tar::Archive::new(&buf[..]);
        let names: Vec<String> = ar
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["a.log", "b.log"]);
    }

    /// Bonfire #719: an existing file at --output kept its looser mode, and a
    /// symlink there was followed. Now the archive is a fresh 0600 file
    /// renamed into place, and a link is replaced, not written through.
    #[cfg(unix)]
    #[test]
    fn output_is_private_and_never_written_through_a_link() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        fs::create_dir_all(src.join("groups")).unwrap();
        fs::write(src.join("groups/g.json"), b"{}").unwrap();

        let out = dir.path().join("b.tar.gz");
        fs::write(&out, b"old").unwrap();
        fs::set_permissions(&out, fs::Permissions::from_mode(0o644)).unwrap();
        dump(
            src.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap();
        let meta = fs::symlink_metadata(&out).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_ne!(fs::read(&out).unwrap(), b"old");

        let victim = dir.path().join("victim");
        fs::write(&victim, b"precious").unwrap();
        let link = dir.path().join("link.tar.gz");
        std::os::unix::fs::symlink(&victim, &link).unwrap();
        dump(
            src.to_str().unwrap(),
            link.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap();
        assert_eq!(fs::read(&victim).unwrap(), b"precious");
        let meta = fs::symlink_metadata(&link).unwrap();
        assert!(meta.file_type().is_file(), "the link was replaced");
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);

        let stray: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".tmp-"))
            .collect();
        assert!(stray.is_empty(), "temp files left behind: {stray:?}");
    }

    /// One record as the broker writes it: length prefix, then offset,
    /// timestamp, key (or -1), value and a CRC of everything before it.
    fn record(offset: u64, key: Option<&[u8]>, value: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&offset.to_be_bytes());
        body.extend_from_slice(&1_700_000_000_000i64.to_be_bytes());
        match key {
            Some(k) => {
                body.extend_from_slice(&(k.len() as i32).to_be_bytes());
                body.extend_from_slice(k);
            }
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
        }
        body.extend_from_slice(&(value.len() as u32).to_be_bytes());
        body.extend_from_slice(value);
        let crc = crc32fast::hash(&body);
        body.extend_from_slice(&crc.to_be_bytes());
        let mut out = (body.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&body);
        out
    }

    /// A record body (no length prefix, no CRC check) with the given fields,
    /// for shapes `record` refuses to produce.
    fn framed(body: &[u8]) -> Vec<u8> {
        let mut out = (body.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(body);
        out
    }

    fn read_err(bytes: Vec<u8>) -> String {
        let mut c = io::Cursor::new(bytes);
        read_record(&mut c).unwrap_err().to_string()
    }

    /// Names of the entries of a .tar.gz, in order.
    fn archive_names(path: &Path) -> Vec<String> {
        let gz = flate2::read::GzDecoder::new(File::open(path).unwrap());
        tar::Archive::new(gz)
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect()
    }

    fn manifest_of(path: &Path) -> serde_json::Value {
        let gz = flate2::read::GzDecoder::new(File::open(path).unwrap());
        let mut ar = tar::Archive::new(gz);
        let mut first = ar.entries().unwrap().next().unwrap().unwrap();
        assert_eq!(first.path().unwrap().to_str(), Some("manifest.json"));
        serde_json::from_reader(&mut first).unwrap()
    }

    /// A data dir with two topics, groups, schemas, the producer registry,
    /// keys, and the clutter a broker leaves behind that is not backed up.
    fn data_dir(root: &Path) -> PathBuf {
        let d = root.join("data");
        let seg = |t: &str, p: u32, base: u64| d.join(format!("topics/{t}/{p}/{base:020}"));
        for t in ["orders", "audit"] {
            fs::create_dir_all(d.join(format!("topics/{t}/0"))).unwrap();
            fs::write(
                d.join(format!("topics/{t}/topic.json")),
                br#"{"partitions":1}"#,
            )
            .unwrap();
        }
        let mut log = record(0, Some(b"k"), b"v0");
        log.extend(record(1, None, b"v1"));
        fs::write(seg("orders", 0, 0).with_extension("log"), &log).unwrap();
        fs::write(seg("orders", 0, 0).with_extension("index"), [0u8; 12]).unwrap();
        // A later segment without its index: the log alone is archived.
        fs::write(
            d.join("topics/orders/0").join(segment_log_name(2)),
            record(2, None, b"v2"),
        )
        .unwrap();
        fs::write(seg("audit", 0, 0).with_extension("log"), b"").unwrap();
        // Not segments: a compaction leftover and a non-numeric stem.
        fs::write(
            d.join("topics/orders/0/00000000000000000000.compact.tmp.1.log"),
            b"x",
        )
        .unwrap();
        fs::write(d.join("topics/orders/0/notes.log"), b"x").unwrap();
        // Not partitions, not topics.
        fs::create_dir_all(d.join("topics/orders/lost+found")).unwrap();
        fs::write(d.join("topics/orders/README"), b"x").unwrap();
        fs::write(d.join("topics/stray-file"), b"x").unwrap();
        fs::create_dir_all(d.join("groups")).unwrap();
        fs::write(d.join("groups/g1.json"), b"{}").unwrap();
        fs::write(d.join("groups/g1.json.tmp"), b"{}").unwrap();
        fs::write(d.join("schemas.json"), b"{}").unwrap();
        fs::write(d.join("producers.json"), b"{}").unwrap();
        fs::write(d.join("producers.journal"), b"").unwrap();
        fs::write(d.join("api_keys.json"), b"{\"keys\":[]}").unwrap();
        fs::write(d.join("bootstrap.key"), b"esk_secret").unwrap();
        d
    }

    #[test]
    fn a_full_data_dir_is_archived_manifest_first_without_clutter() {
        let dir = tempfile::tempdir().unwrap();
        let d = data_dir(dir.path());
        let out = dir.path().join("b.tar.gz");
        dump(d.to_str().unwrap(), out.to_str().unwrap(), None, true, true).unwrap();

        let names = archive_names(&out);
        assert_eq!(
            names,
            vec![
                "manifest.json",
                "topics/audit/topic.json",
                "topics/orders/topic.json",
                "groups/g1.json",
                "schemas.json",
                "producers.json",
                "producers.journal",
                "api_keys.json",
                "topics/audit/0/00000000000000000000.log",
                "topics/orders/0/00000000000000000000.log",
                "topics/orders/0/00000000000000000000.index",
                "topics/orders/0/00000000000000000002.log",
            ]
        );
        let m = manifest_of(&out);
        assert_eq!(m["version"], 1);
        assert_eq!(m["topics"], serde_json::json!(["audit", "orders"]));
        assert_eq!(m["includes_keys"], true);
        // Two files per segment (an index is counted even when absent), seven
        // metadata files and the manifest itself.
        assert_eq!(m["file_count"], 3 * 2 + 7 + 1);
    }

    #[test]
    fn a_topic_filter_keeps_only_the_named_topics() {
        let dir = tempfile::tempdir().unwrap();
        let d = data_dir(dir.path());
        let out = dir.path().join("b.tar.gz");
        dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            Some(&["audit"]),
            false,
            false,
        )
        .unwrap();
        let names = archive_names(&out);
        assert!(names.contains(&"topics/audit/topic.json".to_string()));
        assert!(!names.iter().any(|n| n.contains("orders")), "{names:?}");
        assert!(!names.contains(&"api_keys.json".to_string()));
        assert_eq!(manifest_of(&out)["topics"], serde_json::json!(["audit"]));
        assert_eq!(manifest_of(&out)["includes_keys"], false);
    }

    #[test]
    fn a_missing_data_dir_is_refused_and_nothing_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("b.tar.gz");
        let missing = dir.path().join("nope");
        let err = dump(
            missing.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("does not exist"), "{err}");
        // A file is not a data dir either.
        fs::write(dir.path().join("f"), b"").unwrap();
        let f = dir.path().join("f");
        assert!(dump(
            f.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false
        )
        .is_err());
        assert!(!out.exists());
    }

    #[test]
    fn an_empty_data_dir_still_yields_a_manifest_only_archive() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().join("empty");
        fs::create_dir(&d).unwrap();
        let out = dir.path().join("b.tar.gz");
        // --include-keys with no key file only warns.
        dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            true,
            false,
        )
        .unwrap();
        assert_eq!(archive_names(&out), vec!["manifest.json"]);
        assert_eq!(manifest_of(&out)["file_count"], 1);
    }

    #[test]
    fn a_corrupt_segment_fails_verification_and_leaves_no_output() {
        let dir = tempfile::tempdir().unwrap();
        let d = data_dir(dir.path());
        let log = d.join("topics/orders/0").join(segment_log_name(0));
        let mut bytes = fs::read(&log).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&log, &bytes).unwrap();
        let out = dir.path().join("b.tar.gz");
        let err = dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            true,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("crc mismatch"), "{err:#}");
        assert!(!out.exists());
        let stray: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".tmp-"))
            .collect();
        assert!(stray.is_empty(), "temp files left behind: {stray:?}");
        // Without --verify the same data dir dumps fine.
        dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap();
    }

    #[test]
    fn an_output_that_cannot_be_written_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().join("d");
        fs::create_dir(&d).unwrap();
        // Its directory does not exist.
        let out = dir.path().join("missing/b.tar.gz");
        let err = dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("create output file"), "{err:#}");
        // It names no file.
        let out = dir.path().join("x/..");
        let err = dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("has no file name"), "{err}");
        // It is a directory: the archive is written, the rename refused, and
        // the temp file removed.
        let out = dir.path().join("taken");
        fs::create_dir_all(out.join("inside")).unwrap();
        let err = dump(
            d.to_str().unwrap(),
            out.to_str().unwrap(),
            None,
            false,
            false,
        )
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("move archive into place"),
            "{err:#}"
        );
        assert!(out.join("inside").is_dir());
        let stray: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".tmp-"))
            .collect();
        assert!(stray.is_empty(), "temp files left behind: {stray:?}");
    }

    /// Retention or compaction can delete a segment between discovery and the
    /// copy: the dump goes on without it.
    #[test]
    fn a_segment_that_vanished_mid_dump_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let gone = dir.path().join("gone.log");
        let mut buf = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut buf);
            assert!(!add_file_to_tar(&mut tar, &gone, "gone.log").unwrap());
            tar.finish().unwrap();
        }

        let entries = DiscoveredFiles {
            topics: BTreeSet::from(["t".to_string()]),
            log_files: vec![LogEntry {
                path: gone.clone(),
                index_path: dir.path().join("gone.index"),
            }],
            metadata_files: Vec::new(),
        };
        let manifest = Manifest {
            version: 1,
            created_at_ms: 0,
            broker_version: "test".into(),
            topics: vec!["t".into()],
            includes_keys: false,
            file_count: 3,
            total_bytes: 0,
        };
        let out = dir.path().join("b.tar.gz");
        let f = File::create(&out).unwrap();
        write_archive(f, &manifest, &entries, dir.path(), false).unwrap();
        assert_eq!(archive_names(&out), vec!["manifest.json"]);
    }

    #[cfg(unix)]
    #[test]
    fn an_unreadable_file_fails_the_dump() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("secret.json");
        fs::write(&src, b"{}").unwrap();
        fs::set_permissions(&src, fs::Permissions::from_mode(0o000)).unwrap();
        if File::open(&src).is_ok() {
            // Running as root: permissions do not apply.
            return;
        }
        let mut tar = tar::Builder::new(Vec::new());
        let err = add_file_to_tar(&mut tar, &src, "secret.json").unwrap_err();
        assert!(format!("{err:#}").contains("Permission denied"), "{err:#}");
    }

    #[test]
    fn verification_accepts_good_segments_and_a_torn_length_field() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join(segment_log_name(0));
        let mut log = record(0, Some(b"key"), b"value");
        log.extend(record(1, None, b""));
        fs::write(&p, &log).unwrap();
        verify_segment(&p).unwrap();
        // Two bytes of a third record's length: a write cut short.
        log.extend([0, 0]);
        fs::write(&p, &log).unwrap();
        verify_segment(&p).unwrap();
        fs::write(&p, b"").unwrap();
        verify_segment(&p).unwrap();
    }

    #[test]
    fn verification_reports_where_a_segment_is_corrupt() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join(segment_log_name(0));
        let mut log = record(0, None, b"ok");
        let at = log.len();
        let mut bad = record(1, None, b"bad");
        bad[10] ^= 1;
        log.extend(bad);
        fs::write(&p, &log).unwrap();
        let err = verify_segment(&p).unwrap_err().to_string();
        assert!(err.contains(&format!("corrupted at byte {at}")), "{err}");
        assert!(err.contains("crc mismatch"), "{err}");

        // A record whose body runs past the end of the file.
        let mut log = record(0, None, b"ok");
        log.extend(&record(1, None, b"cut")[..10]);
        fs::write(&p, &log).unwrap();
        let err = verify_segment(&p).unwrap_err().to_string();
        assert!(err.contains("truncated record"), "{err}");

        let err = verify_segment(&dir.path().join("missing.log")).unwrap_err();
        assert!(format!("{err:#}").contains("for verification"), "{err:#}");
    }

    #[test]
    fn malformed_records_are_named_precisely() {
        let r = read_record(&mut io::Cursor::new(record(7, Some(b"k"), b"v"))).unwrap();
        assert_eq!(r.offset, 7);
        assert_eq!(read_err(Vec::new()), "eof");

        // Below the smallest possible body, and above the cap.
        assert!(read_err(framed(&[0; 27])).contains("body_len below minimum"));
        let huge = ((MAX_RECORD_BODY_BYTES + 1) as u32).to_be_bytes().to_vec();
        assert!(read_err(huge).contains("body_len exceeds maximum"));

        // The body is shorter than its length says; the reader is rewound.
        let mut c = io::Cursor::new(framed(&[0; 40])[..30].to_vec());
        let e = read_record(&mut c).unwrap_err();
        assert!(matches!(e, RecordErr::Truncated { at: 0 }), "{e}");
        assert_eq!(c.position(), 0);

        let body = |key_len: i32, rest: &[u8]| {
            let mut b = vec![0u8; 16];
            b.extend_from_slice(&key_len.to_be_bytes());
            b.extend_from_slice(rest);
            framed(&b)
        };
        assert!(read_err(body(-2, &[0; 8])).contains("key_len negative != -1"));
        // A key longer than the body.
        assert!(read_err(body(100, &[0; 8])).contains("truncated record at byte 0"));
        // A key that leaves no room for the value length.
        assert!(read_err(body(6, &[0; 8])).contains("truncated record at byte 0"));
        // A value length that does not account for the rest of the body.
        let mut rest = 9u32.to_be_bytes().to_vec();
        rest.extend([0; 4]);
        assert!(read_err(body(-1, &rest)).contains("value_len does not match"));
    }

    /// A reader that serves `data`, then fails with a non-EOF error.
    struct Failing {
        data: io::Cursor<Vec<u8>>,
    }

    impl Read for Failing {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.data.read(buf)? {
                0 => Err(io::Error::other("disk on fire")),
                n => Ok(n),
            }
        }
    }

    impl Seek for Failing {
        fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
            self.data.seek(pos)
        }
    }

    #[test]
    fn io_errors_while_reading_a_record_are_reported_as_such() {
        let mut r = Failing {
            data: io::Cursor::new(Vec::new()),
        };
        let e = read_record(&mut r).unwrap_err();
        assert!(matches!(e, RecordErr::Io(_)));
        assert_eq!(e.to_string(), "io: disk on fire");

        let mut r = Failing {
            data: io::Cursor::new(framed(&[0; 40])[..10].to_vec()),
        };
        let e = read_record(&mut r).unwrap_err();
        assert_eq!(e.to_string(), "io: disk on fire");
    }

    #[test]
    fn segment_names_are_zero_padded_offsets() {
        assert_eq!(segment_log_name(42), "00000000000000000042.log");
        assert_eq!(segment_index_name(42), "00000000000000000042.index");
        assert_eq!(timestamp_from_systime(UNIX_EPOCH), Some(0));
        assert_eq!(
            timestamp_from_systime(UNIX_EPOCH - std::time::Duration::from_secs(1)),
            None
        );
    }
}
