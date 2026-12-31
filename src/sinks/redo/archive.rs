//! Native redo segments with local SQLite or conditional S3 publication.
//! Replay follows committed references. S3 becomes authoritative before the
//! writer cache commits, and native meta never advertises missing log data.
use super::codec::{self, Record};
use super::remote::{Lease, Location, Segment};
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::sorter::{stamp, timestamp};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteSynchronous},
    ConnectOptions, Connection, SqliteConnection,
};
use std::{
    collections::{HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Meta {
    pub version: u32,
    pub id: String,
    pub base: u64,
    pub checkpoint: u64,
    pub resolved: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_from: Option<u64>,
    pub capture: Value,
}
impl Meta {
    pub(super) fn valid(&self) -> bool {
        self.version == 1
            && self.id.len() == 36
            && self.id.bytes().filter(|c| *c != b'-').count() == 32
            && self.id.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
            && self.base <= self.checkpoint
            && self.checkpoint <= self.resolved
            && self.base <= self.floor()
            && self.floor() <= self.checkpoint
    }

    pub fn floor(&self) -> u64 {
        self.retained_from.unwrap_or(self.base)
    }

    pub fn new(base: u64, capture: Value) -> Result<Self> {
        Ok(Self {
            version: 1,
            id: unique_id()?,
            base,
            checkpoint: base,
            resolved: base,
            retained_from: None,
            capture,
        })
    }
}
pub fn unique_id() -> Result<String> {
    let mut random = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut random)?;
    random[6] = (random[6] & 0x0f) | 0x40;
    random[8] = (random[8] & 0x3f) | 0x80;
    let hex = random
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}
pub fn storage(uri: &str) -> Result<PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let url = crate::compat::uri::Uri::parse(&uri.replace('+', "%2B"))?;
    ensure!(
        matches!(url.scheme.as_str(), "file" | "local" | "nfs"),
        "redo storage requires a file://, local:// or nfs:// URI"
    );
    ensure!(
        !url.path.is_empty() && !url.path.contains(&0),
        "empty or NUL redo storage path"
    );
    let path = PathBuf::from(std::ffi::OsString::from_vec(url.path));
    // BR uses URL.Path, ignoring authority/query/fragment. Its file operations
    // join names with filepath.Join, which cleans dot components before I/O.
    let mut root = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                root.pop();
            }
            std::path::Component::CurDir => {}
            component => root.push(component),
        }
    }
    Ok(root)
}
async fn connection(
    root: &Path,
    read_only: bool,
    journal: Option<SqliteJournalMode>,
) -> Result<SqliteConnection> {
    let mut options = SqliteConnectOptions::new()
        .filename(root.join("archive.sqlite"))
        .create_if_missing(!read_only && journal.is_some())
        .read_only(read_only)
        .row_buffer_size(1)
        .pragma("mmap_size", "0")
        .pragma("cache_size", "-2048")
        .busy_timeout(std::time::Duration::from_secs(10))
        .disable_statement_logging();
    if !read_only {
        options = options.synchronous(SqliteSynchronous::Full);
        if let Some(journal) = journal {
            options = options.journal_mode(journal);
        }
    }
    Ok(options.connect().await?)
}
async fn schema(db: &mut SqliteConnection) -> Result<()> {
    for ddl in ["CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1),json TEXT NOT NULL)","CREATE TABLE IF NOT EXISTS segments(name TEXT PRIMARY KEY,size INTEGER NOT NULL,sha TEXT NOT NULL)","CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY,ts BLOB NOT NULL,kind INTEGER NOT NULL,name TEXT NOT NULL,offset INTEGER NOT NULL,size INTEGER NOT NULL)","CREATE INDEX IF NOT EXISTS event_order ON events(ts,seq)","CREATE INDEX IF NOT EXISTS event_segment ON events(name,ts)"] {sqlx::query(ddl).execute(&mut *db).await?;}
    sqlx::query("CREATE TABLE IF NOT EXISTS record_sequence(id INTEGER PRIMARY KEY CHECK(id=1),last_seq INTEGER NOT NULL)").execute(&mut *db).await?;
    sqlx::query("INSERT OR IGNORE INTO record_sequence SELECT 1,COALESCE(MAX(seq),0) FROM events")
        .execute(&mut *db)
        .await?;
    for column in ["min_ts", "max_ts"] {
        let exists: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM pragma_table_info('segments') WHERE name=?")
                .bind(column)
                .fetch_one(&mut *db)
                .await?;
        if exists == 0 {
            sqlx::query(&format!("ALTER TABLE segments ADD COLUMN {column} BLOB"))
                .execute(&mut *db)
                .await?;
        }
    }
    sqlx::query("UPDATE segments SET min_ts=(SELECT MIN(ts) FROM events WHERE events.name=segments.name),max_ts=(SELECT MAX(ts) FROM events WHERE events.name=segments.name) WHERE min_ts IS NULL OR max_ts IS NULL").execute(&mut *db).await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS segment_end ON segments(max_ts,name)")
        .execute(&mut *db)
        .await?;
    Ok(())
}
pub(super) fn secure_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .with_context(|| format!("create private redo file {}", path.display()))
}
fn sync_dir(root: &Path) -> Result<()> {
    File::open(root)
        .and_then(|file| file.sync_all())
        .with_context(|| format!("sync redo directory {}", root.display()))?;
    Ok(())
}
/// A stable inode shared by appliers and the collector. Capture ownership uses
/// its separate lock so capture and replay can continue concurrently.
pub fn replay_lock(root: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(root.join("replay.lock"))?)
}
#[derive(Debug, Serialize)]
pub struct Collected {
    pub retained_from: u64,
    pub segments: usize,
    pub bytes: u64,
    pub blocked_by_replay: bool,
}
pub struct Writer {
    root: PathBuf,
    db: SqliteConnection,
    pub meta: Meta,
    _lock: File,
    active: bool,
    pub quota: u64,
    pub(super) spool_quota: Option<u64>,
    pub retention_seconds: Option<u64>,
    pub(super) native_gc: bool,
    native_gc_at: Option<std::time::Instant>,
    pub compression: super::Compression,
    pub flush_concurrency: i64,
    cloud: Option<Lease>,
    last_seq: u64,
    committed_bytes: u64,
    added_bytes: u64,
    added: Vec<Segment>,
    buffered_rows: BufferedRows,
    pub(super) routing: Option<super::distributed::Routing>,
    block: Option<super::distributed::block::Barrier>,
    staged: HashSet<String>,
    retained_matches: BTreeMap<String, BTreeSet<String>>,
}

const SEGMENT_BYTES: usize = 4 << 20;

#[derive(Default)]
struct EncodedSegment {
    bytes: Vec<u8>,
    refs: Vec<(u64, i64, i64)>,
    max: u64,
}

impl EncodedSegment {
    fn push(&mut self, ts: u64, frame: Vec<u8>) {
        self.max = self.max.max(ts);
        self.refs
            .push((ts, self.bytes.len() as i64, frame.len() as i64));
        if self.bytes.is_empty() {
            self.bytes = frame;
        } else {
            self.bytes.extend_from_slice(&frame);
        }
    }
}

#[derive(Default)]
struct BufferedRows {
    segments: BTreeMap<Option<usize>, EncodedSegment>,
    bytes: usize,
    stamp: Option<u64>,
    destination: Option<usize>,
    ordered: bool,
}

impl BufferedRows {
    fn can_buffer(&mut self, ts: u64, destination: Option<usize>) -> bool {
        if self.stamp != Some(ts) {
            self.stamp = Some(ts);
            self.destination = destination;
            self.ordered = false;
        }
        // Replay orders records by (TSO, sequence). Once a transaction
        // crosses destinations, write the rest in arrival order.
        self.ordered |= destination != self.destination;
        !self.ordered
    }
}
#[derive(Clone)]
pub struct Settings {
    pub location: Location,
    pub quota: u64,
    pub owner: Option<String>,
    pub retention: Option<u64>,
    pub native_gc: bool,
    pub compression: super::Compression,
    pub flush_concurrency: i64,
}
pub async fn read_meta(location: &Location) -> Result<Meta> {
    if location.s3 {
        let client = location.client().await?;
        return match client.root().await? {
            Some(root) => root.meta.context("S3 redo archive is not initialized"),
            None => client.native_metadata().await,
        };
    }
    if !location.root.join("archive.sqlite").is_file() {
        return super::native::metadata(&location.root);
    }
    Reader::open(&location.root).await?.meta().await
}
pub async fn cached_meta(location: &Location) -> Result<Option<Meta>> {
    if !location.s3 || !location.root.join("archive.sqlite").is_file() {
        return Ok(None);
    }
    ensure!(
        location.cache_matches(&fs::read_to_string(location.root.join("remote.json"))?),
        "S3 redo cache binding changed"
    );
    let mut db = connection(&location.root, true, None).await?;
    let json: Option<String> = sqlx::query_scalar("SELECT json FROM state WHERE id=1")
        .fetch_optional(&mut db)
        .await?;
    json.map(|json| {
        let meta: Meta = serde_json::from_str(&json)?;
        ensure!(meta.valid(), "invalid cached S3 redo state");
        Ok(meta)
    })
    .transpose()
}
fn cleanup_unindexed(
    entries: impl Iterator<Item = std::io::Result<fs::DirEntry>>,
    known: &HashSet<String>,
) -> Result<()> {
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("ticdc-rs_")
            && (name.ends_with(".tmp") || name.ends_with(".log") || name.ends_with(".pending"))
            && !known.contains(name.as_ref())
        {
            let path = entry.path();
            // Independent attempt cleanup can win after directory enumeration.
            match fs::remove_file(&path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                result => result
                    .with_context(|| format!("remove unindexed redo file {}", path.display()))?,
            }
        }
    }
    Ok(())
}

impl Writer {
    pub async fn open_location(
        location: &Location,
        initial: Option<Meta>,
        quota: u64,
    ) -> Result<Self> {
        let root = &location.root;
        fs::create_dir_all(root)?;
        ensure!(
            location.s3 || root.join("archive.sqlite").is_file() || !super::native::exists(root)?,
            "legacy redo directories are read-only; choose a new capture directory"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
        }
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let lock = opts.open(root.join("capture.lock"))?;
        lock.try_lock()
            .context("another redo capture owns this archive")?;
        let mut cloud = None;
        let mut remote = None;
        let mut last_seq = 0;
        let mut files = BTreeMap::new();
        if location.s3 {
            let marker = root.join("remote.json");
            if marker.is_file() {
                ensure!(
                    location.cache_matches(&fs::read_to_string(&marker)?),
                    "redo cache belongs to another S3 archive"
                );
            } else {
                ensure!(
                    fs::read_dir(root)?.all(|e| e.is_ok_and(|e| e.file_name() == "capture.lock")),
                    "refusing to replace an unrelated redo cache"
                );
                fs::write(&marker, location.cache_identity())?;
                File::open(&marker)?.sync_all()?;
                sync_dir(root)?;
            }
            let client = location.client().await?;
            let cached = fs::read_to_string(root.join("writer.session")).ok();
            let lease = client.claim(cached.as_deref()).await?;
            fs::write(root.join("writer.session"), &lease.token)?;
            File::open(root.join("writer.session"))?.sync_all()?;
            sync_dir(root)?;
            client.finish(&lease.token).await?;
            client.collect(&lease.token).await?;
            client.sweep(&lease.token).await?;
            let state = client
                .root()
                .await?
                .context("missing S3 redo publication")?;
            files = client.catalog(&state).await?;
            last_seq = state.last_seq;
            remote = state.meta;
            for name in ["archive.sqlite", "archive.sqlite-wal", "archive.sqlite-shm"] {
                match fs::remove_file(root.join(name)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
            cloud = Some(lease);
        } else {
            ensure!(
                !root.join("remote.json").exists(),
                "this is a private S3 cache; use its s3:// archive URI"
            );
        }
        // File/local/nfs can name a shared filesystem. Rollback journals avoid
        // WAL's cross-host shared-memory requirement; disposable S3 caches
        // remain local and use WAL. Aliases always retain the same mode.
        let mut db = connection(
            root,
            false,
            Some(if location.s3 {
                SqliteJournalMode::Wal
            } else {
                SqliteJournalMode::Delete
            }),
        )
        .await?;
        schema(&mut db).await?;
        // Range writers read this archive's committed identity while capture
        // awaits their RPCs. Keep unpublished index pages in a private disk
        // table: spilling the main index would take an exclusive lock and
        // prevent those same RPCs from completing.
        sqlx::query("PRAGMA temp_store=FILE")
            .execute(&mut db)
            .await?;
        sqlx::query("PRAGMA temp.cache_size=-2048")
            .execute(&mut db)
            .await?;
        sqlx::query("CREATE TEMP TABLE publication_events(seq INTEGER PRIMARY KEY,ts BLOB NOT NULL,kind INTEGER NOT NULL,name TEXT NOT NULL,offset INTEGER NOT NULL,size INTEGER NOT NULL)").execute(&mut db).await?;
        if location.s3 {
            sqlx::query("UPDATE record_sequence SET last_seq=? WHERE id=1")
                .bind(last_seq as i64)
                .execute(&mut db)
                .await?;
        } else {
            let saved: i64 = sqlx::query_scalar("SELECT last_seq FROM record_sequence WHERE id=1")
                .fetch_one(&mut db)
                .await?;
            last_seq = u64::try_from(saved)?;
        }
        if let Some(meta) = remote {
            sqlx::query("INSERT INTO state VALUES(1,?)")
                .bind(serde_json::to_string(&meta)?)
                .execute(&mut db)
                .await?;
            for file in files.into_values() {
                sqlx::query("INSERT INTO segments(name,size,sha,min_ts,max_ts) VALUES(?,?,?,?,?)")
                    .bind(&file.name)
                    .bind(file.size as i64)
                    .bind(&file.sha)
                    .bind(stamp(file.min_ts))
                    .bind(stamp(file.max_ts))
                    .execute(&mut db)
                    .await?;
            }
        }
        let saved: Option<String> = sqlx::query_scalar("SELECT json FROM state WHERE id=1")
            .fetch_optional(&mut db)
            .await?;
        let meta = if let Some(saved) = saved {
            serde_json::from_str(&saved)?
        } else {
            // A fresh directory may contain only this writer's database/lock.
            ensure!(
                fs::read_dir(root)?.all(|e| e.is_ok_and(|e| matches!(
                    e.file_name().to_str(),
                    Some(
                        "capture.lock"
                            | "archive.sqlite"
                            | "archive.sqlite-wal"
                            | "archive.sqlite-shm"
                            | "replay.lock"
                            | "remote.json"
                            | "writer.session"
                    )
                ))),
                "refusing to initialize redo over unrelated archive files"
            );
            let meta = initial.context("redo archive is not initialized")?;
            sqlx::query("INSERT INTO state VALUES(1,?)")
                .bind(serde_json::to_string(&meta)?)
                .execute(&mut db)
                .await?;
            meta
        };
        ensure!(meta.valid(), "invalid redo publication state");
        let committed_bytes: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(size),0) FROM segments")
            .fetch_one(&mut db)
            .await?;
        let mut writer = Self {
            root: root.into(),
            db,
            meta,
            _lock: lock,
            active: false,
            quota,
            spool_quota: None,
            retention_seconds: None,
            native_gc: false,
            native_gc_at: None,
            compression: super::Compression::None,
            flush_concurrency: 1,
            cloud,
            last_seq,
            committed_bytes: u64::try_from(committed_bytes)?,
            added_bytes: 0,
            added: Vec::new(),
            buffered_rows: BufferedRows::default(),
            routing: None,
            block: None,
            staged: HashSet::new(),
            retained_matches: BTreeMap::new(),
        };
        if let Some(lease) = &writer.cloud {
            let state = lease
                .client
                .root()
                .await?
                .context("missing S3 redo state")?;
            if state.meta.is_none() {
                lease
                    .client
                    .publish(&lease.token, &writer.meta, &[], &[], false)
                    .await?;
                lease.client.finish(&lease.token).await?;
            }
        }
        // Repair native meta before deleting orphaned files. A previous GC may
        // have committed its index transaction and died before unlinking them.
        writer.publish_meta().await?;
        writer.abort().await?;
        Ok(writer)
    }
    pub(super) fn publication_bytes(&self) -> u64 {
        self.added_bytes
            .saturating_add(self.buffered_rows.bytes as u64)
    }
    pub async fn begin(&mut self) -> Result<()> {
        ensure!(!self.active, "redo publication already active");
        sqlx::query("BEGIN IMMEDIATE").execute(&mut self.db).await?;
        self.active = true;
        self.added.clear();
        self.added_bytes = 0;
        self.buffered_rows = BufferedRows::default();
        self.staged.clear();
        self.retained_matches.clear();
        Ok(())
    }
    pub async fn append(&mut self, records: Vec<Record>) -> Result<()> {
        self.append_on(records, None).await
    }
    pub(super) async fn start_ddl(
        &mut self,
        ts: u64,
        job: &Value,
        catalog: &crate::catalog::Catalog,
        blocked: &[(String, String)],
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<()> {
        ensure!(
            self.active && self.block.is_none(),
            "redo DDL already has an active action"
        );
        self.flush_capture_rows().await?;
        if let Some(routing) = &self.routing {
            self.block = Some(
                super::distributed::block::Barrier::prepare(
                    routing,
                    catalog,
                    job,
                    ts,
                    self.meta.resolved,
                    blocked,
                )
                .await
                .map_err(super::distributed::block::retry)?,
            );
            self.block
                .as_ref()
                .unwrap()
                .begin(control, pd)
                .await
                .map_err(super::distributed::block::retry)?;
        }
        Ok(())
    }
    pub(super) async fn finish_ddl(
        &mut self,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<()> {
        if let Some(block) = &mut self.block {
            block
                .finish(control, pd)
                .await
                .map_err(super::distributed::block::retry)?;
        }
        Ok(())
    }
    pub(super) fn destination(&self, table: i64, key: &[u8]) -> Option<usize> {
        self.routing
            .as_ref()
            .and_then(|r| r.destination(table, key))
    }
    pub(super) async fn append_on(
        &mut self,
        records: Vec<Record>,
        destination: Option<usize>,
    ) -> Result<()> {
        self.append_records(records, destination, None).await
    }

    pub(super) async fn append_capture_rows(
        &mut self,
        ts: u64,
        records: Vec<Record>,
        destination: Option<usize>,
    ) -> Result<()> {
        self.append_records(records, destination, Some(ts)).await
    }

    async fn append_records(
        &mut self,
        records: Vec<Record>,
        destination: Option<usize>,
        capture_stamp: Option<u64>,
    ) -> Result<()> {
        ensure!(
            self.active,
            "redo append requires a publication transaction"
        );
        if records.is_empty() {
            return Ok(());
        }
        let kind = records[0].kind()?;
        ensure!(
            records.iter().all(|r| r.kind().ok() == Some(kind)),
            "one redo segment must contain one log type"
        );
        let mut buffer = false;
        if let Some(ts) = capture_stamp {
            ensure!(
                kind == 1 && self.block.is_none(),
                "expected captured redo rows"
            );
            ensure!(
                self.buffered_rows
                    .stamp
                    .is_none_or(|previous| ts >= previous),
                "captured redo rows moved backwards"
            );
            buffer = self.buffered_rows.can_buffer(ts, destination);
        }
        if !buffer {
            self.flush_capture_rows().await?;
        }
        let mut segment = EncodedSegment::default();
        let zone = self.meta.capture["native_timezone"]
            .as_str()
            .map(crate::sql_timestamp::zone)
            .transpose()?
            .unwrap_or(chrono_tz::UTC);
        for record in records {
            let record = record.for_timezone(zone)?;
            let ts = record.ts()?;
            ensure!(
                capture_stamp.is_none_or(|expected| expected == ts),
                "captured redo rows changed commit timestamp"
            );
            if let Some(matched) = self
                .routing
                .as_ref()
                .map(|routing| routing.retained(&record))
                .transpose()?
                .flatten()
            {
                if buffer {
                    self.flush_capture_rows().await?;
                    self.buffered_rows.ordered = true;
                    buffer = false;
                }
                if !segment.refs.is_empty() {
                    self.seal(destination, kind, std::mem::take(&mut segment))
                        .await?;
                }
                self.append_retained(matched).await?;
                continue;
            }
            let mut frame = Vec::new();
            codec::write_frame(&mut frame, &record)?;
            if buffer {
                if self.buffered_rows.bytes + frame.len() > SEGMENT_BYTES {
                    self.flush_capture_rows().await?;
                }
                if frame.len() < SEGMENT_BYTES {
                    self.buffered_rows.bytes += frame.len();
                    self.buffered_rows
                        .segments
                        .entry(destination)
                        .or_default()
                        .push(ts, frame);
                    continue;
                }
            }
            if !segment.refs.is_empty() && segment.bytes.len() + frame.len() > SEGMENT_BYTES {
                self.seal(destination, kind, std::mem::take(&mut segment))
                    .await?;
            }
            segment.push(ts, frame);
            // Seal between records; a single record may exceed the 4 MiB
            // target, but is still bounded by the native codec limit.
            if segment.bytes.len() >= SEGMENT_BYTES {
                self.seal(destination, kind, std::mem::take(&mut segment))
                    .await?;
            }
        }
        if !segment.refs.is_empty() {
            self.seal(destination, kind, segment).await?;
        }
        Ok(())
    }

    async fn flush_capture_rows(&mut self) -> Result<()> {
        self.buffered_rows.bytes = 0;
        if self.buffered_rows.segments.is_empty() {
            return Ok(());
        }
        let _timer = crate::ticdc_metrics::operations::redo_io("buffer_flush");
        for (destination, segment) in std::mem::take(&mut self.buffered_rows.segments) {
            self.seal(destination, 1, segment).await?;
        }
        Ok(())
    }

    async fn seal(
        &mut self,
        destination: Option<usize>,
        kind: u64,
        EncodedSegment { bytes, refs, max }: EncodedSegment,
    ) -> Result<()> {
        let used = self.committed_bytes.saturating_add(self.added_bytes);
        let compression = self.compression;
        // Only files in the open publication consume spool space. The
        // independent archive cap also counts retained, committed segments.
        let archive_left = self.quota.saturating_sub(used);
        let spool_left = self
            .spool_quota
            .unwrap_or(u64::MAX)
            .saturating_sub(self.added_bytes);
        let name = format!(
            "ticdc-rs_default_{}_{}_{max}_{}.log",
            self.meta.id,
            if kind == 1 { "row" } else { "ddl" },
            unique_id()?
        );
        let root = self.root.clone();
        let file_name = name.clone();
        let (size, hash) = if destination.is_some() || kind == 2 && self.block.is_some() {
            ensure!(
                kind == if self.block.is_some() { 2 } else { 1 },
                "distributed redo record differs from its action"
            );
            let written = self
                .routing
                .as_ref()
                .context("redo writer routing is absent")?
                .write(
                    destination,
                    &name,
                    bytes,
                    compression,
                    archive_left.min(spool_left),
                    self.flush_concurrency,
                    self.block.as_ref(),
                )
                .await?;
            if let Some(block) = &mut self.block {
                block.segment(&written)?;
            }
            if self.cloud.is_none() {
                let pending = root.join(format!("{file_name}.pending"));
                let expected = written.clone();
                tokio::task::spawn_blocking(move || -> Result<()> {
                    let mut file = File::open(&pending).with_context(|| {
                        format!(
                            "open distributed private redo file {}; shared storage is required",
                            pending.display()
                        )
                    })?;
                    ensure!(
                        file.metadata()?.len() == expected.size
                            && format!(
                                "{:x}",
                                Sha256::digest({
                                    let mut bytes = Vec::new();
                                    file.read_to_end(&mut bytes)?;
                                    bytes
                                })
                            ) == expected.sha,
                        "distributed redo file checksum mismatch"
                    );
                    Ok(())
                })
                .await??;
            }
            self.staged.insert(name.clone());
            (i64::try_from(written.size)?, written.sha)
        } else {
            tokio::task::spawn_blocking(move || -> Result<(i64, String)> {
                let bytes = compression.encode(bytes)?;
                ensure!(
                bytes.len() as u64 <= archive_left,
                "redo archive quota exhausted; increase --disk-quota-bytes before resuming capture"
            );
                ensure!(
                    bytes.len() as u64 <= spool_left,
                    "redo spool quota exhausted within a publication"
                );
                let temporary = root.join(format!("{file_name}.tmp"));
                let mut file = secure_file(&temporary)?;
                file.write_all(&bytes)?;
                crate::ticdc_metrics::operations::redo_sync(&file, "segment_fsync")?;
                let hash = format!("{:x}", Sha256::digest(&bytes));
                fs::rename(&temporary, root.join(&file_name)).with_context(|| {
                    format!("publish redo segment from {}", temporary.display())
                })?;
                sync_dir(&root)?;
                Ok((bytes.len() as i64, hash))
            })
            .await??
        };
        let min = refs
            .iter()
            .map(|r| r.0)
            .min()
            .context("empty redo segment")?;
        let mut first_seq = None;
        for (ts, offset, size) in refs {
            let next = self
                .last_seq
                .checked_add(1)
                .context("redo record sequence exhausted")?;
            let seq = i64::try_from(next).context("redo record sequence exhausted")?;
            let result =
                sqlx::query("INSERT INTO temp.publication_events(seq,ts,kind,name,offset,size) VALUES(?,?,?,?,?,?)")
                    .bind(seq)
                    .bind(stamp(ts))
                    .bind(kind as i64)
                    .bind(&name)
                    .bind(offset)
                    .bind(size)
                    .execute(&mut self.db)
                    .await?;
            self.last_seq = u64::try_from(result.last_insert_rowid())?;
            first_seq.get_or_insert(self.last_seq);
        }
        self.added_bytes += size as u64;
        self.added.push(Segment {
            name,
            size: size as u64,
            sha: hash,
            min_ts: min,
            max_ts: max,
            first_seq: first_seq.context("empty redo segment")?,
            last_seq: self.last_seq,
        });
        Ok(())
    }
    pub(super) async fn append_retained(
        &mut self,
        matched: super::retirement::index::Matched,
    ) -> Result<()> {
        let segment = matched.segment();
        if segment.frames[0].ts <= self.meta.resolved {
            return Ok(());
        }
        let name = &segment.written.name;
        // The first match materializes and verifies the complete file. Later
        // frames share that staged copy within this publication transaction.
        if !self.retained_matches.contains_key(name) {
            self.import_retained(matched.keeper(), matched.table(), name, matched.index_sha())
                .await?;
        }
        let remaining = self
            .retained_matches
            .entry(name.clone())
            .or_insert_with(|| {
                segment
                    .frames
                    .iter()
                    .map(|frame| frame.sha.clone())
                    .collect()
            });
        ensure!(
            remaining.remove(&matched.sha),
            "canonical publication repeats a retained source frame"
        );
        Ok(())
    }
    /// Import one acknowledged source transaction after its retirement
    /// coverage has been authorized by the caller. This preserves the regular
    /// publication transaction and does not advance its global watermark.
    pub(super) async fn import_retained(
        &mut self,
        keeper: &super::retirement::Keeper,
        table: &crate::codec::Table,
        name: &str,
        index_sha: &str,
    ) -> Result<bool> {
        ensure!(
            self.active && self.cloud.is_none(),
            "retained import requires an active file publication"
        );
        let (inspection, root, meta, table, name, index_sha) = (
            keeper.clone(),
            self.root.clone(),
            self.meta.clone(),
            table.clone(),
            name.to_owned(),
            index_sha.to_owned(),
        );
        let Some(segment) = tokio::task::spawn_blocking(move || {
            inspection.inspect(&root, &meta, &table, &name, &index_sha)
        })
        .await??
        else {
            return Ok(false);
        };
        let name = &segment.written.name;
        let ts = segment.frames[0].ts;
        if let Some(existing) = self.added.iter().find(|existing| existing.name == *name) {
            ensure!(
                existing.size == segment.written.size
                    && existing.sha == segment.written.sha
                    && existing.min_ts == ts
                    && existing.max_ts == ts,
                "retained import conflicts with current publication"
            );
            return Ok(false);
        }
        let existing: Option<i64> = sqlx::query_scalar("SELECT size FROM segments WHERE name=?")
            .bind(name)
            .fetch_optional(&mut self.db)
            .await?;
        ensure!(
            existing.is_none(),
            "retained transaction is already indexed beyond the published prefix"
        );
        let used = self.committed_bytes.saturating_add(self.added_bytes);
        ensure!(
            used.saturating_add(segment.written.size) <= self.quota,
            "retained import exceeds archive quota"
        );
        ensure!(
            self.added_bytes.saturating_add(segment.written.size)
                <= self.spool_quota.unwrap_or(u64::MAX),
            "retained import exceeds redo spool quota"
        );
        let (keep, root, retained) = (keeper.clone(), self.root.clone(), segment.clone());
        tokio::task::spawn_blocking(move || keep.restore(&root, &retained)).await??;
        let first = self
            .last_seq
            .checked_add(1)
            .context("redo record sequence exhausted")?;
        for frame in &segment.frames {
            let next = self
                .last_seq
                .checked_add(1)
                .context("redo record sequence exhausted")?;
            let seq = i64::try_from(next).context("redo record sequence exhausted")?;
            sqlx::query("INSERT INTO temp.publication_events(seq,ts,kind,name,offset,size) VALUES(?,?,?,?,?,?)")
                .bind(seq).bind(stamp(frame.ts)).bind(1_i64).bind(name)
                .bind(i64::try_from(frame.offset)?).bind(i64::try_from(frame.size)?)
                .execute(&mut self.db).await?;
            self.last_seq = next;
        }
        self.added_bytes += segment.written.size;
        self.added.push(Segment {
            name: name.clone(),
            size: segment.written.size,
            sha: segment.written.sha,
            min_ts: ts,
            max_ts: ts,
            first_seq: first,
            last_seq: self.last_seq,
        });
        self.staged.insert(name.clone());
        Ok(true)
    }
    pub async fn commit(&mut self, capture: Value, resolved: u64, checkpoint: u64) -> Result<()> {
        ensure!(
            self.retained_matches.values().all(BTreeSet::is_empty),
            "canonical publication has unmatched retained source frames"
        );
        ensure!(
            self.active
                && resolved >= self.meta.resolved
                && checkpoint >= self.meta.checkpoint
                && checkpoint <= resolved,
            "invalid redo watermarks"
        );
        crate::server::write_lease::writable().await?;
        let _timer = crate::ticdc_metrics::operations::redo_io("publish");
        self.flush_capture_rows().await?;
        let mut next = self.meta.clone();
        next.capture = capture;
        next.resolved = resolved;
        next.checkpoint = checkpoint;
        if let Some(routing) = &self.routing {
            routing.check().await?;
        }
        if let Some(block) = &self.block {
            block
                .verify()
                .await
                .map_err(super::distributed::block::retry)?;
        }
        for segment in &self.added {
            sqlx::query("INSERT INTO segments(name,size,sha,min_ts,max_ts) VALUES(?,?,?,?,?)")
                .bind(&segment.name)
                .bind(i64::try_from(segment.size)?)
                .bind(&segment.sha)
                .bind(stamp(segment.min_ts))
                .bind(stamp(segment.max_ts))
                .execute(&mut self.db)
                .await?;
        }
        sqlx::query("INSERT INTO events(seq,ts,kind,name,offset,size) SELECT seq,ts,kind,name,offset,size FROM temp.publication_events").execute(&mut self.db).await?;
        sqlx::query("UPDATE record_sequence SET last_seq=? WHERE id=1")
            .bind(self.last_seq as i64)
            .execute(&mut self.db)
            .await?;
        sqlx::query("DELETE FROM temp.publication_events")
            .execute(&mut self.db)
            .await?;
        sqlx::query("UPDATE state SET json=? WHERE id=1")
            .bind(serde_json::to_string(&next)?)
            .execute(&mut self.db)
            .await?;
        if let Some(lease) = &self.cloud {
            lease.check()?;
            for segment in &self.added {
                lease.check()?;
                if self.staged.contains(&segment.name) {
                    continue;
                }
                lease
                    .client
                    .stage(&self.root, segment, self.flush_concurrency)
                    .await?;
            }
            lease
                .client
                .publish(&lease.token, &next, &self.added, &[], false)
                .await?;
            lease.client.finish(&lease.token).await?;
        } else if !self.staged.is_empty() {
            for name in &self.staged {
                let pending = self.root.join(format!("{name}.pending"));
                fs::rename(&pending, self.root.join(name)).with_context(|| {
                    format!("publish staged redo segment {}", pending.display())
                })?;
            }
            sync_dir(&self.root)?;
        }
        sqlx::query("COMMIT").execute(&mut self.db).await?;
        self.active = false;
        crate::ticdc_metrics::operations::redo_committed_bytes(
            if self.cloud.is_some() { "s3" } else { "local" },
            self.added_bytes,
        );
        self.committed_bytes += std::mem::take(&mut self.added_bytes);
        self.block = None;
        self.meta = next;
        if self.cloud.is_some() {
            for segment in self.added.drain(..) {
                let path = self.root.join(segment.name);
                if !self
                    .staged
                    .contains(path.file_name().unwrap().to_str().unwrap())
                {
                    fs::remove_file(path)?;
                }
            }
            sync_dir(&self.root)?;
        }
        self.publish_meta().await?;
        self.auto_collect().await
    }
    pub async fn abort(&mut self) -> Result<()> {
        self.block = None;
        if self.active {
            sqlx::query("ROLLBACK").execute(&mut self.db).await?;
            self.active = false;
        }
        self.added.clear();
        self.added_bytes = 0;
        self.buffered_rows = BufferedRows::default();
        self.staged.clear();
        self.retained_matches.clear();
        let known: Vec<String> = sqlx::query_scalar("SELECT name FROM segments")
            .fetch_all(&mut self.db)
            .await?;
        let known = known.into_iter().collect::<HashSet<_>>();
        let entries = fs::read_dir(&self.root)
            .with_context(|| format!("scan unindexed redo files {}", self.root.display()))?;
        cleanup_unindexed(entries, &known)?;
        sync_dir(&self.root)?;
        Ok(())
    }
    pub async fn checkpoint(&mut self, checkpoint: u64) -> Result<()> {
        if checkpoint <= self.meta.checkpoint {
            return self.auto_collect().await;
        }
        self.begin().await?;
        self.commit(self.meta.capture.clone(), self.meta.resolved, checkpoint)
            .await
    }
    async fn auto_collect(&mut self) -> Result<()> {
        if let Some(seconds) = self.retention_seconds {
            let delta = seconds.saturating_mul(1000).saturating_mul(1 << 18);
            let until = self
                .meta
                .checkpoint
                .saturating_sub(delta)
                .max(self.meta.floor());
            self.collect(until).await?;
        } else if self.native_gc && self.meta.checkpoint > self.meta.floor() {
            // TiCDC retains equality: a DDL at checkpoint may have been
            // executed by the owner. Keep standalone retention semantics separate.
            if self
                .native_gc_at
                .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(5))
            {
                return Ok(());
            }
            self.native_gc_at = Some(std::time::Instant::now());
            let collected = self.collect(self.meta.checkpoint - 1).await?;
            if collected.segments > 0 {
                log::info!(
                    "native redo GC: checkpoint={} retained_from={} segments={} bytes={}",
                    self.meta.checkpoint,
                    collected.retained_from,
                    collected.segments,
                    collected.bytes
                );
            }
        }
        Ok(())
    }
    /// Retire at most 256 complete segments. The native checkpoint is durable
    /// before the index changes; the retained floor and removal of references
    /// then commit together, before any log file is unlinked.
    pub async fn collect(&mut self, until: u64) -> Result<Collected> {
        ensure!(!self.active, "cannot collect during redo publication");
        ensure!(
            until >= self.meta.floor() && until <= self.meta.checkpoint,
            "redo GC boundary must be within retained floor and durable delivery checkpoint"
        );
        let mut result = Collected {
            retained_from: self.meta.floor(),
            segments: 0,
            bytes: 0,
            blocked_by_replay: false,
        };
        let lock = replay_lock(&self.root)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                result.blocked_by_replay = true;
                return Ok(result);
            }
            Err(error) => return Err(error.into()),
        }
        let files: Vec<(String, i64)> = sqlx::query_as(
            "SELECT name,size FROM segments WHERE max_ts<=? ORDER BY max_ts,name LIMIT 256",
        )
        .bind(stamp(until))
        .fetch_all(&mut self.db)
        .await?;
        if until == self.meta.floor() && files.is_empty() {
            return Ok(result);
        }
        let remaining_bytes =
            files
                .iter()
                .try_fold(self.committed_bytes, |remaining, (_, size)| {
                    remaining
                        .checked_sub(u64::try_from(*size)?)
                        .context("retired redo segment exceeds committed disk usage")
                })?;
        self.publish_meta().await?;
        self.begin().await?;
        let mut next = self.meta.clone();
        next.retained_from = Some(until);
        for (name, _) in &files {
            sqlx::query("DELETE FROM events WHERE name=?")
                .bind(name)
                .execute(&mut self.db)
                .await?;
            sqlx::query("DELETE FROM segments WHERE name=?")
                .bind(name)
                .execute(&mut self.db)
                .await?;
        }
        sqlx::query("UPDATE state SET json=? WHERE id=1")
            .bind(serde_json::to_string(&next)?)
            .execute(&mut self.db)
            .await?;
        if let Some(lease) = &self.cloud {
            lease.check()?;
            let removed = files
                .iter()
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>();
            if !lease
                .client
                .publish(&lease.token, &next, &[], &removed, true)
                .await?
            {
                self.abort().await?;
                result.blocked_by_replay = true;
                return Ok(result);
            }
            lease.client.finish(&lease.token).await?;
        }
        sqlx::query("COMMIT").execute(&mut self.db).await?;
        self.active = false;
        self.committed_bytes = remaining_bytes;
        self.meta = next;
        if let Some(lease) = &self.cloud {
            lease.client.collect(&lease.token).await?;
        }
        // Missing files are safe after references have been retired. A crash or
        // unlink error leaves only unreferenced files, cleaned on writer open.
        for (name, size) in &files {
            ensure!(
                Path::new(name).file_name().and_then(|n| n.to_str()) == Some(name.as_str()),
                "invalid redo segment path"
            );
            match fs::remove_file(self.root.join(name)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            result.bytes += *size as u64;
        }
        sync_dir(&self.root)?;
        result.retained_from = until;
        result.segments = files.len();
        Ok(result)
    }
    pub fn delivery_location(&self, location: &Location) -> Location {
        self.cloud.as_ref().map_or_else(
            || location.clone(),
            |lease| location.for_delivery(&lease.token),
        )
    }
    pub async fn close(&mut self) -> Result<()> {
        if let Some(lease) = self.cloud.take() {
            lease.close().await?;
        }
        Ok(())
    }
    async fn publish_meta(&self) -> Result<()> {
        let root = self.root.clone();
        let name = format!(
            "ticdc-rs_default_{}_meta_{}.meta",
            self.meta.id, self.meta.id
        );
        let obsolete = format!("ticdc-rs_{}_meta_{}.meta", self.meta.id, self.meta.id);
        let bytes = codec::meta(self.meta.checkpoint, self.meta.resolved)?;
        tokio::task::spawn_blocking(move || -> Result<()> {
            let tmp = root.join(format!("{name}.tmp"));
            let _ = fs::remove_file(&tmp);
            let mut file = secure_file(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&tmp, root.join(name))
                .with_context(|| format!("publish native redo metadata from {}", tmp.display()))?;
            if root.join(&obsolete).is_file() {
                let obsolete = root.join(obsolete);
                fs::remove_file(&obsolete).with_context(|| {
                    format!("remove obsolete redo metadata {}", obsolete.display())
                })?;
            }
            sync_dir(&root)
        })
        .await??;
        Ok(())
    }
}

#[cfg(test)]
impl Writer {
    pub async fn open(root: &Path, initial: Option<Meta>, quota: u64) -> Result<Self> {
        Self::open_location(&Location::file(root)?, initial, quota).await
    }
}

type RecordRef = (i64, String, i64, i64);

pub struct Reader {
    root: PathBuf,
    pub db: SqliteConnection,
    verified: HashSet<String>,
    decoded: HashSet<String>,
    pending: VecDeque<Segment>,
    cloud: Option<Lease>,
    scratch: Option<Scratch>,
}
struct Scratch {
    path: PathBuf,
    _lock: File,
}
impl Scratch {
    fn create(root: &Path) -> Result<Self> {
        let directory = root.join("readers");
        fs::create_dir_all(&directory)?;
        let allocation = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("allocation.lock"))?;
        allocation.lock()?;
        // Serialize allocation with reaping: a new reader.lock must be held
        // before another reader may decide that its directory is abandoned.
        // Reclaim only scratch directories whose process lock is no longer held.
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            if let Ok(lock) = OpenOptions::new()
                .read(true)
                .write(true)
                .open(entry.path().join("reader.lock"))
            {
                if lock.try_lock().is_ok() {
                    let _ = fs::remove_dir_all(entry.path());
                }
            }
        }
        let path = directory.join(unique_id()?);
        fs::create_dir(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path.join("reader.lock"))?;
        lock.try_lock()?;
        Ok(Self { path, _lock: lock })
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}
async fn read_connection(root: &Path) -> Result<SqliteConnection> {
    async fn open(root: &Path) -> Result<SqliteConnection> {
        let mut db = connection(root, true, None).await?;
        // Force a pager read here: after a killed writer, SQLite must recover
        // a hot rollback journal before even a metadata query can succeed.
        sqlx::query("PRAGMA schema_version")
            .execute(&mut db)
            .await?;
        Ok(db)
    }
    match open(root).await {
        Ok(db) => Ok(db),
        Err(error)
            if root.join("archive.sqlite-journal").is_file()
                && error
                    .downcast_ref::<sqlx::Error>()
                    .and_then(sqlx::Error::as_database_error)
                    .is_some_and(|e| {
                        e.code()
                            .is_some_and(|c| c.parse::<i32>().is_ok_and(|c| c & 255 == 8))
                    }) =>
        {
            // SQLite itself takes the recovery locks and rolls back only a
            // hot journal. This connection cannot create a missing database.
            let mut recover = connection(root, false, None).await?;
            sqlx::query("PRAGMA schema_version")
                .execute(&mut recover)
                .await?;
            recover.close().await?;
            open(root).await
        }
        Err(error) => Err(error),
    }
}
impl Reader {
    async fn open_native(root: &Path) -> Result<Self> {
        let meta = super::native::metadata(root)?;
        let logs = super::native::logs(root, &meta)?;
        let scratch = Scratch::create(&std::env::temp_dir().join("ticdc-rs-native-redo"))?;
        let reader = Self::index_native(meta.clone(), logs, scratch).await?;
        super::native::check_snapshot(&meta, &super::native::metadata(root)?)?;
        Ok(reader)
    }
    async fn index_native(
        meta: Meta,
        logs: Vec<super::native::Log>,
        scratch: Scratch,
    ) -> Result<Self> {
        let mut db = connection(&scratch.path, false, Some(SqliteJournalMode::Delete)).await?;
        schema(&mut db).await?;
        // Keep the source table ID only in the disposable native index. It
        // allows bounded recovery lookups before either phase of an UPDATE.
        sqlx::query("ALTER TABLE events ADD COLUMN physical_id INTEGER")
            .execute(&mut db)
            .await?;
        sqlx::query("INSERT INTO state VALUES(1,?)")
            .bind(serde_json::to_string(&meta)?)
            .execute(&mut db)
            .await?;
        let mut reader = Self {
            root: scratch.path.clone(),
            db,
            verified: HashSet::new(),
            decoded: HashSet::new(),
            pending: VecDeque::new(),
            cloud: None,
            scratch: Some(scratch),
        };
        let recover = meta.capture["native_recovery"] == true;
        let mut sequence = 0_i64;
        for (index, log) in logs.into_iter().enumerate() {
            let name = format!("native-{index}.log");
            let target = reader.root.join(&name);
            // Copy into private reader storage before indexing. TiCDC does not
            // participate in Rust replay/GC locks and may rotate its own files.
            let (size, hash) = tokio::task::spawn_blocking(move || -> Result<_> {
                let mut out = if log.path == target {
                    None
                } else {
                    Some(secure_file(&target)?)
                };
                let mut source = File::open(log.path)?;
                let mut hash = Sha256::new();
                let mut size = 0_u64;
                let mut buffer = [0; 65536];
                loop {
                    let n = source.read(&mut buffer)?;
                    if n == 0 {
                        break;
                    }
                    if let Some(out) = &mut out {
                        out.write_all(&buffer[..n])?;
                    }
                    hash.update(&buffer[..n]);
                    size += n as u64;
                }
                Ok((size, format!("{:x}", hash.finalize())))
            })
            .await??;
            sqlx::query("INSERT INTO segments(name,size,sha) VALUES(?,?,?)")
                .bind(&name)
                .bind(i64::try_from(size)?)
                .bind(hash)
                .execute(&mut reader.db)
                .await?;
            if super::compression::native_is_lz4(&reader.root.join(&name))? {
                let source = reader.root.join(&name);
                let target = reader.decoded_path(&name);
                tokio::task::spawn_blocking(move || {
                    super::compression::decode_native(&source, &target)
                })
                .await??;
                reader.decoded.insert(name.clone());
            }
            let mut file = File::open(reader.record_path(&name))?;
            loop {
                // Keep at most 256 index entries and one decoded record in
                // memory, even when an original segment is very large.
                let (next, rows, done) = tokio::task::spawn_blocking(move || -> Result<_> {
                    let mut rows = Vec::new();
                    let mut done = false;
                    for _ in 0..256 {
                        let offset = file.stream_position()?;
                        let record = match codec::read_frame(&mut file) {
                            Ok(Some(record)) => record,
                            Ok(None) => {
                                done = true;
                                break;
                            }
                            Err(error)
                                if log.temporary
                                    && error.chain().any(|e| {
                                        e.downcast_ref::<std::io::Error>().is_some_and(|e| {
                                            e.kind() == std::io::ErrorKind::UnexpectedEof
                                        })
                                    }) =>
                            {
                                done = true;
                                break;
                            }
                            Err(error) => return Err(error),
                        };
                        let ts = record.ts()?;
                        ensure!(
                            record.kind()? == log.kind,
                            "native redo file contains the wrong event type"
                        );
                        let size = file.stream_position()? - offset;
                        if ts <= meta.resolved
                            && (ts > meta.checkpoint || log.kind == 2 && ts == meta.checkpoint)
                        {
                            let physical = if log.kind == 1 && recover {
                                let table = record.value.get("row").get("row").get("table");
                                Some(table.get("tbl-id").int()?)
                            } else {
                                None
                            };
                            rows.push((ts, log.kind, offset, size, physical));
                        }
                    }
                    Ok((file, rows, done))
                })
                .await??;
                file = next;
                sqlx::query("BEGIN").execute(&mut reader.db).await?;
                for (ts, kind, offset, size, physical) in rows {
                    sequence = sequence
                        .checked_add(1)
                        .context("native redo index overflow")?;
                    sqlx::query("INSERT INTO events VALUES(?,?,?,?,?,?,?)")
                        .bind(sequence)
                        .bind(stamp(ts))
                        .bind(kind as i64)
                        .bind(&name)
                        .bind(i64::try_from(offset)?)
                        .bind(i64::try_from(size)?)
                        .bind(physical)
                        .execute(&mut reader.db)
                        .await?;
                }
                sqlx::query("COMMIT").execute(&mut reader.db).await?;
                if done {
                    break;
                }
            }
            // These files are private copies/downloads: their hash and full
            // framing have already been checked during indexing, as in load().
            reader.verified.insert(name);
        }
        // Native writers split rows and DDL into separate files. Reconstruct
        // their timestamp order, with old-schema rows before DDL at one TSO.
        sqlx::query("UPDATE events SET seq=-seq")
            .execute(&mut reader.db)
            .await?;
        sqlx::query("INSERT INTO events SELECT ROW_NUMBER() OVER(ORDER BY ts,kind,-seq),ts,kind,name,offset,size,physical_id FROM events")
            .execute(&mut reader.db).await?;
        sqlx::query("DELETE FROM events WHERE seq<0")
            .execute(&mut reader.db)
            .await?;
        Ok(reader)
    }
    pub(super) async fn filter_native_recovery(
        &mut self,
        meta: &Meta,
        down: &mut sqlx::MySqlConnection,
    ) -> Result<()> {
        if meta.capture["native_recovery"] == true {
            ensure!(
                self.scratch.as_ref().is_some_and(|s| s.path == self.root),
                "native redo recovery requires a private index"
            );
            let group = meta.capture["native_group"]
                .as_str()
                .context("missing native redo identity")?;
            super::native::filter_recovered_rows(&mut self.db, down, group).await?;
        }
        Ok(())
    }
    pub fn check(&self) -> Result<()> {
        if let Some(lease) = &self.cloud {
            lease.check()?;
        }
        Ok(())
    }
    pub async fn open(root: &Path) -> Result<Self> {
        ensure!(
            !root.join("remote.json").exists(),
            "this is a private S3 cache; use its s3:// archive URI"
        );
        ensure!(
            root.join("archive.sqlite").is_file(),
            "missing redo archive index"
        );
        Ok(Self {
            root: root.into(),
            db: read_connection(root).await?,
            verified: HashSet::new(),
            decoded: HashSet::new(),
            pending: VecDeque::new(),
            cloud: None,
            scratch: None,
        })
    }
    pub async fn open_location(location: &Location) -> Result<Self> {
        if !location.s3 {
            if !location.root.join("archive.sqlite").is_file() {
                return Self::open_native(&location.root).await;
            }
            return Self::open(&location.root).await;
        }
        let client = location.client().await?;
        if client.root().await?.is_none() {
            let meta = client.native_metadata().await?;
            let scratch = Scratch::create(&location.root)?;
            let logs = client.native_logs(&meta, &scratch.path).await?;
            super::native::check_snapshot(&meta, &client.native_metadata().await?)?;
            return Self::index_native(meta, logs, scratch).await;
        }
        let (root, lease) = client.pin(location.reader_owner()).await?;
        let result: Result<Self> = async {
            let meta = root.meta.clone().context("missing S3 redo metadata")?;
            let files = client.catalog(&root).await?;
            fs::create_dir_all(&location.root)?;
            let marker = location.root.join("remote.json");
            if marker.exists() {
                ensure!(
                    location.cache_matches(&fs::read_to_string(&marker)?),
                    "redo cache belongs to another S3 archive"
                );
            } else {
                fs::write(marker, location.cache_identity())?;
            }
            let scratch = Scratch::create(&location.root)?;
            let path = scratch.path.clone();
            let mut db = connection(&path, false, Some(SqliteJournalMode::Wal)).await?;
            schema(&mut db).await?;
            sqlx::query("INSERT INTO state VALUES(1,?)")
                .bind(serde_json::to_string(&meta)?)
                .execute(&mut db)
                .await?;
            let mut pending = files.into_values().collect::<Vec<_>>();
            pending.sort_by_key(|file| (file.min_ts, file.first_seq));
            Ok(Self {
                root: path,
                db,
                verified: HashSet::new(),
                decoded: HashSet::new(),
                pending: pending.into(),
                cloud: None,
                scratch: Some(scratch),
            })
        }
        .await;
        match result {
            Ok(mut reader) => {
                reader.cloud = Some(lease);
                Ok(reader)
            }
            Err(error) => {
                let _ = lease.close().await;
                Err(error)
            }
        }
    }

    fn decoded_path(&self, name: &str) -> PathBuf {
        self.scratch
            .as_ref()
            .unwrap()
            .path
            .join(format!("{name}.decoded"))
    }
    fn record_path(&self, name: &str) -> PathBuf {
        if self.decoded.contains(name) {
            self.decoded_path(name)
        } else {
            self.root.join(name)
        }
    }
    async fn decode(&mut self, name: &str) -> Result<bool> {
        let source = self.root.join(name);
        if !super::compression::is_lz4(&source)? {
            return Ok(false);
        }
        if self.scratch.is_none() {
            self.scratch = Some(Scratch::create(&self.root)?);
        }
        let target = self.decoded_path(name);
        tokio::task::spawn_blocking(move || super::compression::decode(&source, &target)).await??;
        self.decoded.insert(name.into());
        Ok(true)
    }
    async fn load(&mut self, segment: Segment) -> Result<()> {
        let lease = self.cloud.as_ref().context("missing S3 redo reader")?;
        lease.check()?;
        lease.client.download(&segment, &self.root).await?;
        self.decode(&segment.name).await?;
        let path = self.record_path(&segment.name);
        let expected = segment.clone();
        let rows = tokio::task::spawn_blocking(move || -> Result<Vec<(u64, u64, u64, u64)>> {
            let mut file = File::open(path)?;
            let mut rows = Vec::new();
            let mut min = u64::MAX;
            let mut max = 0;
            loop {
                let offset = file.stream_position()?;
                let Some(row) = codec::read_frame(&mut file)? else {
                    break;
                };
                let size = file.stream_position()? - offset;
                let ts = row.ts()?;
                min = min.min(ts);
                max = max.max(ts);
                rows.push((ts, row.kind()?, offset, size));
            }
            ensure!(
                !rows.is_empty()
                    && min == expected.min_ts
                    && max == expected.max_ts
                    && expected.first_seq.checked_add(rows.len() as u64 - 1)
                        == Some(expected.last_seq),
                "S3 redo segment timestamp range mismatch"
            );
            Ok(rows)
        })
        .await??;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut self.db).await?;
        sqlx::query("INSERT INTO segments(name,size,sha,min_ts,max_ts) VALUES(?,?,?,?,?)")
            .bind(&segment.name)
            .bind(segment.size as i64)
            .bind(&segment.sha)
            .bind(stamp(segment.min_ts))
            .bind(stamp(segment.max_ts))
            .execute(&mut self.db)
            .await?;
        for (index, (ts, kind, offset, size)) in rows.into_iter().enumerate() {
            sqlx::query("INSERT INTO events(seq,ts,kind,name,offset,size) VALUES(?,?,?,?,?,?)")
                .bind((segment.first_seq + index as u64) as i64)
                .bind(stamp(ts))
                .bind(kind as i64)
                .bind(&segment.name)
                .bind(offset as i64)
                .bind(size as i64)
                .execute(&mut self.db)
                .await?;
        }
        sqlx::query("COMMIT").execute(&mut self.db).await?;
        self.verified.insert(segment.name);
        Ok(())
    }
    pub async fn acknowledge(&mut self, ts: u64) -> Result<()> {
        // Plain local readers have no scratch files or cloud cache to retire.
        // Re-scanning their retained completed segments at every TSO makes a
        // replay with one segment per transaction quadratic in archive size.
        if self.cloud.is_none() && self.decoded.is_empty() {
            return Ok(());
        }
        let completed: Vec<String> =
            sqlx::query_scalar("SELECT name FROM segments WHERE max_ts<=?")
                .bind(stamp(ts))
                .fetch_all(&mut self.db)
                .await?;
        for name in completed {
            if self.decoded.remove(&name) {
                fs::remove_file(self.decoded_path(&name))?;
                self.verified.remove(&name);
            }
        }
        if self.cloud.is_none() {
            return Ok(());
        }
        sqlx::query("DELETE FROM events WHERE ts<=?")
            .bind(stamp(ts))
            .execute(&mut self.db)
            .await?;
        let names: Vec<String> = sqlx::query_scalar("SELECT name FROM segments WHERE max_ts<=?")
            .bind(stamp(ts))
            .fetch_all(&mut self.db)
            .await?;
        for name in names {
            sqlx::query("DELETE FROM segments WHERE name=?")
                .bind(&name)
                .execute(&mut self.db)
                .await?;
            fs::remove_file(self.root.join(&name))?;
            self.verified.remove(&name);
        }
        Ok(())
    }
    pub async fn close(&mut self) -> Result<()> {
        if let Some(lease) = self.cloud.take() {
            lease.close().await?;
        }
        for name in self.decoded.drain() {
            self.verified.remove(&name);
        }
        self.scratch.take();
        Ok(())
    }
    pub async fn meta(&mut self) -> Result<Meta> {
        let value: String = sqlx::query_scalar("SELECT json FROM state WHERE id=1")
            .fetch_one(&mut self.db)
            .await?;
        let meta: Meta = serde_json::from_str(&value)?;
        ensure!(meta.valid(), "invalid redo state");
        Ok(meta)
    }
    pub async fn first(&mut self, after: u64, until: u64) -> Result<Option<u64>> {
        loop {
            if let Some(lease) = &self.cloud {
                lease.check()?;
            }
            let ts: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT ts FROM events WHERE ts>? AND ts<=? ORDER BY ts,seq LIMIT 1",
            )
            .bind(stamp(after))
            .bind(stamp(until))
            .fetch_optional(&mut self.db)
            .await?;
            let first = ts.map(|s| timestamp(&s)).transpose()?;
            while self
                .pending
                .front()
                .is_some_and(|file| file.max_ts <= after)
            {
                self.pending.pop_front();
            }
            if self
                .pending
                .front()
                .is_some_and(|file| file.min_ts <= first.unwrap_or(until))
            {
                let segment = self.pending.pop_front().unwrap();
                self.load(segment).await?;
            } else {
                return Ok(first);
            }
        }
    }
    async fn verify(&mut self, name: &str) -> Result<()> {
        ensure!(
            Path::new(name).file_name().and_then(|n| n.to_str()) == Some(name),
            "invalid redo segment path"
        );
        if self.verified.contains(name) {
            return Ok(());
        }
        let (size, hash): (i64, String) =
            sqlx::query_as("SELECT size,sha FROM segments WHERE name=?")
                .bind(name)
                .fetch_one(&mut self.db)
                .await?;
        let path = self.root.join(name);
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut file = File::open(path).context("redo segment is missing")?;
            ensure!(
                file.metadata()?.len() == size as u64,
                "redo segment size mismatch"
            );
            let mut digest = Sha256::new();
            let mut buf = [0; 65536];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                digest.update(&buf[..n]);
            }
            ensure!(
                format!("{:x}", digest.finalize()) == hash,
                "redo segment checksum mismatch"
            );
            Ok(())
        })
        .await??;
        self.decode(name).await?;
        self.verified.insert(name.into());
        Ok(())
    }
    /// first() loads every segment overlapping this timestamp before replay.
    /// Mixed publications must keep the complete old-schema row prefix first.
    pub async fn mixed_boundary(&mut self, ts: u64) -> Result<Option<i64>> {
        self.check()?;
        let (last_row,first_ddl):(Option<i64>,Option<i64>)=sqlx::query_as("SELECT MAX(CASE WHEN kind=1 THEN seq END),MIN(CASE WHEN kind=2 THEN seq END) FROM events WHERE ts=?")
            .bind(stamp(ts)).fetch_one(&mut self.db).await?;
        if let (Some(row), Some(ddl)) = (last_row, first_ddl) {
            ensure!(row < ddl, "redo DML must precede DDL at a shared timestamp");
            Ok(Some(row))
        } else {
            Ok(None)
        }
    }
    pub async fn batch(
        &mut self,
        ts: u64,
        after: i64,
        max_bytes: usize,
    ) -> Result<Vec<(i64, Record)>> {
        self.check()?;
        use tokio_stream::StreamExt;
        let mut scan = sqlx::query_as::<_, (i64, String, i64, i64)>(
            "SELECT seq,name,offset,size FROM events WHERE ts=? AND seq>? ORDER BY seq LIMIT 256",
        )
        .bind(stamp(ts))
        .bind(after)
        .fetch(&mut self.db);
        let mut refs = Vec::new();
        let mut bytes = 0;
        while let Some(row) = scan.next().await {
            let row = row?;
            ensure!(
                row.2 >= 0 && row.3 > 0 && row.3 <= codec::MAX_RECORD as i64 + 15,
                "invalid redo record reference"
            );
            if !refs.is_empty() && bytes + row.3 as usize > max_bytes {
                break;
            }
            bytes += row.3 as usize;
            refs.push(row);
            if bytes >= max_bytes {
                break;
            }
        }
        drop(scan);
        self.read_records(ts, refs).await
    }
    /// Exact, ordered range members. A missing or moved record is an error,
    /// including references outside the first byte-limited decoded batch.
    pub(super) async fn selected(
        &mut self,
        ts: u64,
        sequences: &[i64],
        max_bytes: usize,
    ) -> Result<Vec<(i64, Record)>> {
        self.check()?;
        ensure!(
            !sequences.is_empty()
                && sequences.len() <= 256
                && sequences[0] > 0
                && sequences.windows(2).all(|pair| pair[0] < pair[1]),
            "invalid redo range sequence membership"
        );
        let mut query =
            sqlx::QueryBuilder::new("SELECT seq,name,offset,size FROM events WHERE ts=");
        query.push_bind(stamp(ts)).push(" AND seq IN (");
        let mut separated = query.separated(",");
        for seq in sequences {
            separated.push_bind(*seq);
        }
        separated.push_unseparated(") ORDER BY seq");
        let references: Vec<RecordRef> = query.build_query_as().fetch_all(&mut self.db).await?;
        ensure!(
            references
                .iter()
                .map(|row| row.0)
                .eq(sequences.iter().copied()),
            "missing redo range sequence membership"
        );
        let mut refs = Vec::new();
        let mut bytes = 0;
        for row in references {
            ensure!(
                row.2 >= 0 && row.3 > 0 && row.3 <= codec::MAX_RECORD as i64 + 15,
                "invalid redo record reference"
            );
            if !refs.is_empty() && bytes + row.3 as usize > max_bytes {
                break;
            }
            bytes += row.3 as usize;
            refs.push(row);
            if bytes >= max_bytes {
                break;
            }
        }
        self.read_records(ts, refs).await
    }
    async fn read_records(&mut self, ts: u64, refs: Vec<RecordRef>) -> Result<Vec<(i64, Record)>> {
        for (_, name, _, _) in &refs {
            self.verify(name).await?;
        }
        let refs = refs
            .into_iter()
            .map(|(seq, name, offset, size)| (seq, self.record_path(&name), offset, size))
            .collect::<Vec<_>>();
        tokio::task::spawn_blocking(move || -> Result<Vec<(i64, Record)>> {
            let mut rows = Vec::new();
            for (seq, path, offset, size) in refs {
                let mut file = File::open(path)?;
                file.seek(SeekFrom::Start(offset as u64))?;
                let mut record = file.take(size as u64);
                let row = codec::read_frame(&mut record)?.context("missing indexed redo record")?;
                ensure!(
                    record.limit() == 0 && row.ts()? == ts,
                    "redo record index mismatch"
                );
                rows.push((seq, row));
            }
            Ok(rows)
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capturing_a_transaction_across_destinations_disables_regrouping_until_the_next_stamp() {
        let mut rows = BufferedRows::default();
        assert!(rows.can_buffer(20, Some(1)));
        assert!(rows.can_buffer(21, Some(2)));
        assert!(rows.can_buffer(21, Some(2)));
        assert!(!rows.can_buffer(21, Some(1)));
        assert!(!rows.can_buffer(21, Some(2)));
        assert!(rows.can_buffer(22, Some(1)));
    }

    #[tokio::test]
    async fn capture_coalesces_rows_until_ddl_and_discards_unpublished_rows_on_abort() {
        fn row(ts: u64, id: u64) -> Record {
            use super::super::msgpack::Value as M;
            Record {
                value: M::map([
                    ("type", M::UInt(1)),
                    (
                        "row",
                        M::map([("row", M::map([("commit-ts", M::UInt(ts))]))]),
                    ),
                    ("id", M::UInt(id)),
                ]),
            }
        }

        let root =
            std::env::temp_dir().join(format!("ticdc-rs-redo-batch-{}", unique_id().unwrap()));
        let initial = Meta::new(10, serde_json::json!({})).unwrap();
        let mut writer = Writer::open(&root, Some(initial), 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer
            .append_capture_rows(15, vec![row(15, 99)], None)
            .await
            .unwrap();
        assert!(writer.publication_bytes() > 0 && writer.added.is_empty());
        writer.abort().await.unwrap();
        assert_eq!(writer.publication_bytes(), 0);

        writer.begin().await.unwrap();
        for (ts, id) in [(20, 1), (21, 2), (21, 3)] {
            writer
                .append_capture_rows(ts, vec![row(ts, id)], None)
                .await
                .unwrap();
        }
        assert!(writer.added.is_empty());
        writer.append(vec![ddl_at(21)]).await.unwrap();
        assert_eq!(writer.added.len(), 2);
        assert_eq!((writer.added[0].min_ts, writer.added[0].max_ts), (20, 21));
        writer.commit(serde_json::json!({}), 21, 10).await.unwrap();
        writer.close().await.unwrap();

        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(10, 21).await.unwrap(), Some(20));
        assert_eq!(
            reader.batch(20, 0, 1024).await.unwrap()[0]
                .1
                .value
                .get("id")
                .uint()
                .unwrap(),
            1
        );
        let at_ddl = reader.batch(21, 0, 1024).await.unwrap();
        assert_eq!(at_ddl.len(), 3);
        assert_eq!(at_ddl[0].1.value.get("id").uint().unwrap(), 2);
        assert_eq!(at_ddl[1].1.value.get("id").uint().unwrap(), 3);
        assert_eq!(at_ddl[2].1.kind().unwrap(), 2);
        reader.close().await.unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn publication_spill_keeps_committed_metadata_readable_until_commit() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-publication-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            8 << 20,
        )
        .await
        .unwrap();
        sqlx::query("PRAGMA cache_size=-32")
            .execute(&mut writer.db)
            .await
            .unwrap();
        sqlx::query("PRAGMA temp.cache_size=-32")
            .execute(&mut writer.db)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        writer
            .append((0..512).map(|_| ddl_at(20)).collect())
            .await
            .unwrap();
        // A range writer reads the committed archive while its publisher is
        // awaiting the next private segment. It must not wait for that same
        // publication to commit, even after the writer's index cache spills.
        let committed = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let mut reader = Reader::open(&root).await?;
            let meta = reader.meta().await?;
            let first = reader.first(10, 20).await?;
            reader.close().await?;
            Ok::<_, anyhow::Error>((meta.resolved, first))
        })
        .await;
        // Release the publication lock before asserting, including on the
        // regression path, so a timed-out SQLite reader can finish closing.
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 20);
        let (mut after, mut count) = (0, 0);
        loop {
            let batch = reader.batch(20, after, 1 << 20).await.unwrap();
            if batch.is_empty() {
                break;
            }
            after = batch.last().unwrap().0;
            count += batch.len();
        }
        assert_eq!(count, 512);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
        assert_eq!(committed.unwrap().unwrap(), (10, None));
    }

    #[tokio::test]
    async fn spool_quota_excludes_committed_history_and_resets_on_abort() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-spool-{}", unique_id().unwrap()));
        let mut frame = Vec::new();
        codec::write_frame(&mut frame, &ddl_at(20)).unwrap();
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 30,
        )
        .await
        .unwrap();
        writer.spool_quota = Some(frame.len() as u64);
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(21)]).await.unwrap();
        let error = writer.append(vec![ddl_at(22)]).await.unwrap_err();
        assert!(format!("{error:#}").contains("spool quota"));
        writer.abort().await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(21)]).await.unwrap();
        writer.commit(serde_json::json!({}), 21, 10).await.unwrap();
        writer.close().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn unpublished_segment_quota_and_abort_preserve_the_committed_prefix() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-staging-{}", unique_id().unwrap()));
        let mut frame = Vec::new();
        codec::write_frame(&mut frame, &ddl_at(20)).unwrap();
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            2 * frame.len() as u64,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.append(vec![ddl_at(21)]).await.unwrap();
        let error = writer.append(vec![ddl_at(22)]).await.unwrap_err();
        assert!(format!("{error:#}").contains("quota exhausted"));
        writer.abort().await.unwrap();
        assert_eq!(writer.publication_bytes(), 0);
        assert_eq!(writer.committed_bytes, 0);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 10);
        assert_eq!(reader.first(10, 30).await.unwrap(), None);
        reader.close().await.unwrap();
        drop(reader);
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
        assert_eq!(writer.committed_bytes, frame.len() as u64);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 30);
        assert_eq!(reader.batch(30, 0, 1 << 20).await.unwrap().len(), 1);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(reader);
        drop(writer);

        let mut writer = Writer::open(&root, None, frame.len() as u64).await.unwrap();
        assert_eq!(writer.committed_bytes, frame.len() as u64);
        writer.begin().await.unwrap();
        assert!(writer.append(vec![ddl_at(31)]).await.is_err());
        writer.abort().await.unwrap();
        writer.checkpoint(30).await.unwrap();
        let collected = writer.collect(30).await.unwrap();
        assert_eq!(collected.bytes, frame.len() as u64);
        assert_eq!(writer.committed_bytes, 0);
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(31)]).await.unwrap();
        writer.abort().await.unwrap();
        writer.close().await.unwrap();
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn late_unacknowledged_range_writes_never_enter_native_replay() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-redo-private-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        writer.abort().await.unwrap();
        // A timed-out range RPC may finish after abort. Its timestamp can now
        // be within the published prefix, so a native .log would duplicate it.
        let name = format!(
            "ticdc-rs_default_{}_ddl_20_{}.log.pending",
            writer.meta.id,
            unique_id().unwrap()
        );
        let mut file = secure_file(&root.join(&name)).unwrap();
        codec::write_frame(&mut file, &ddl_at(20)).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let mut native = Reader::open_native(&root).await.unwrap();
        assert_eq!(native.first(10, 20).await.unwrap(), Some(20));
        assert_eq!(native.batch(20, 0, 1 << 20).await.unwrap().len(), 1);
        native.close().await.unwrap();
        writer.abort().await.unwrap();
        assert!(!root.join(name).exists());
        writer.close().await.unwrap();
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn plain_local_ack_skips_index_scans_and_preserves_replay_history() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-ack-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        for ts in [20, 30] {
            writer.begin().await.unwrap();
            writer.append(vec![ddl_at(ts)]).await.unwrap();
            writer.commit(serde_json::json!({}), ts, 10).await.unwrap();
        }
        writer.close().await.unwrap();
        drop(writer);
        let before = Sha256::digest(fs::read(root.join("archive.sqlite")).unwrap());
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(10, 30).await.unwrap(), Some(20));
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap().len(), 1);
        assert!(reader.cloud.is_none() && reader.decoded.is_empty());
        // An unrelated empty database makes any accidental history query
        // fail. A plain reader's acknowledgement needs no index access.
        let db = std::mem::replace(
            &mut reader.db,
            SqliteConnection::connect("sqlite::memory:").await.unwrap(),
        );
        db.close().await.unwrap();
        reader.acknowledge(20).await.unwrap();
        reader.acknowledge(20).await.unwrap();
        reader.acknowledge(30).await.unwrap();
        reader.close().await.unwrap();
        drop(reader);
        assert_eq!(
            before,
            Sha256::digest(fs::read(root.join("archive.sqlite")).unwrap())
        );
        let mut reader = Reader::open(&root).await.unwrap();
        let meta = reader.meta().await.unwrap();
        assert_eq!((meta.base, meta.checkpoint, meta.resolved), (10, 10, 30));
        for (after, ts) in [(10, 20), (20, 30)] {
            assert_eq!(reader.first(after, 30).await.unwrap(), Some(ts));
            assert_eq!(reader.batch(ts, 0, 1024).await.unwrap().len(), 1);
        }
        reader.close().await.unwrap();
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn legacy_wal_archives_migrate_without_losing_committed_records() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-journal-{}", unique_id().unwrap()));
        {
            let mut writer = Writer::open(
                &root,
                Some(Meta::new(10, serde_json::json!({})).unwrap()),
                1 << 20,
            )
            .await
            .unwrap();
            sqlx::query("PRAGMA journal_mode=WAL")
                .execute(&mut writer.db)
                .await
                .unwrap();
            writer.begin().await.unwrap();
            writer
                .append(vec![Record::ddl(
                    "db",
                    "t",
                    1,
                    20,
                    3,
                    "CREATE TABLE db.t(id INT PRIMARY KEY)",
                    Default::default(),
                )
                .unwrap()])
                .await
                .unwrap();
            writer
                .commit(serde_json::json!({"legacy":true}), 20, 10)
                .await
                .unwrap();
            writer.close().await.unwrap();
            // Finish SQLx's asynchronous close before simulating a new process
            // changing the persisted WAL journal mode. Dropping alone can race it.
            writer.db.close().await.unwrap();
        }
        let mut writer = Writer::open(&root, None, 1 << 20).await.unwrap();
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(mode, "delete");
        assert_eq!(writer.meta.resolved, 20);
        assert_eq!(writer.meta.capture["legacy"], true);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(10, 20).await.unwrap(), Some(20));
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap().len(), 1);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }
    use std::time::{SystemTime, UNIX_EPOCH};
    #[test]
    fn malformed_archive_identity_and_regressed_watermarks_are_rejected() {
        let mut meta = Meta::new(10, serde_json::json!({})).unwrap();
        assert!(meta.valid());
        meta.id = "-".repeat(36);
        assert!(!meta.valid());
        meta.id = unique_id().unwrap();
        meta.checkpoint = 9;
        assert!(!meta.valid());
        meta.checkpoint = 11;
        assert!(!meta.valid());
        meta.checkpoint = 10;
        meta.retained_from = Some(11);
        assert!(!meta.valid());
        meta.retained_from = Some(9);
        assert!(!meta.valid());
    }
    fn ddl_at(ts: u64) -> Record {
        Record::ddl(
            "db",
            "t",
            1,
            ts,
            18,
            "ALTER TABLE t COMMENT='gc'",
            Default::default(),
        )
        .unwrap()
    }
    #[tokio::test]
    async fn compressed_indexes_keep_logical_offsets_quota_gc_and_mixed_history() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-lz4-archive-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.compression = super::super::Compression::Lz4;
        let query = "x".repeat(2 << 20);
        let record = Record::ddl("db", "t", 1, 20, 18, &query, Default::default()).unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![record]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 20).await.unwrap();
        let (name, size, hash): (String, i64, String) =
            sqlx::query_as("SELECT name,size,sha FROM segments")
                .fetch_one(&mut writer.db)
                .await
                .unwrap();
        let logical: i64 = sqlx::query_scalar("SELECT SUM(size) FROM events")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert!(logical > 2 << 20 && size < 1 << 20);
        assert!(super::super::compression::is_lz4(&root.join(&name)).unwrap());
        drop(writer);
        let mut writer = Writer::open(&root, None, 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 30).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        let first = reader.batch(20, 0, 1024).await.unwrap()[0].0;
        assert_eq!(
            reader.batch(20, 0, 1024).await.unwrap()[0]
                .1
                .value
                .get("ddl")
                .get("ddl")
                .get("query")
                .text()
                .unwrap(),
            query
        );
        assert!(reader.scratch.is_some());
        reader.acknowledge(20).await.unwrap();
        assert!(reader.decoded.is_empty());
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap()[0].0, first);
        assert!(reader.batch(30, 0, 1024).await.unwrap()[0].0 > first);
        drop(reader);
        assert!(!fs::read_dir(root.join("readers")).unwrap().any(|p| p
            .unwrap()
            .file_type()
            .unwrap()
            .is_dir()));
        // Recompute the outer digest to exercise LZ4 checksum failure itself.
        let original = fs::read(root.join(&name)).unwrap();
        let mut damaged = original.clone();
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(root.join(&name), &damaged).unwrap();
        sqlx::query("UPDATE segments SET sha=? WHERE name=?")
            .bind(format!("{:x}", Sha256::digest(&damaged)))
            .bind(&name)
            .execute(&mut writer.db)
            .await
            .unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert!(reader.batch(20, 0, 1024).await.is_err());
        drop(reader);
        fs::write(root.join(&name), original).unwrap();
        sqlx::query("UPDATE segments SET sha=? WHERE name=?")
            .bind(hash)
            .bind(&name)
            .execute(&mut writer.db)
            .await
            .unwrap();
        let collected = writer.collect(20).await.unwrap();
        assert_eq!(collected.bytes, size as u64);
        assert_eq!(collected.segments, 1);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn record_identity_is_not_reused_after_complete_gc_and_writer_restart() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-sequence-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 20).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        let first = reader.batch(20, 0, 1024).await.unwrap()[0].0;
        assert_eq!(writer.collect(20).await.unwrap().segments, 1);
        drop(reader);
        drop(writer);
        let mut writer = Writer::open(&root, None, 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 30).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert!(reader.batch(30, 0, 1024).await.unwrap()[0].0 > first);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn gc_honors_replay_pins_and_never_removes_part_of_a_mixed_segment() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-gc-pins-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.append(vec![ddl_at(25), ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 25).await.unwrap();
        assert!(writer.collect(26).await.is_err());
        let pin = replay_lock(&root).unwrap();
        pin.try_lock_shared().unwrap();
        let blocked = writer.collect(25).await.unwrap();
        assert!(blocked.blocked_by_replay);
        assert_eq!(writer.meta.floor(), 10);
        drop(pin);
        let collected = writer.collect(25).await.unwrap();
        assert_eq!(collected.segments, 1);
        assert!(collected.bytes > 0);
        assert_eq!(writer.meta.floor(), 25);
        let mut reader = Reader::open(&root).await.unwrap();
        // The segment's older record stays physical, while the logical replay
        // floor rejects consumers that would need the now missing timestamp 20.
        assert_eq!(reader.first(25, 30).await.unwrap(), Some(30));
        assert_eq!(reader.batch(30, 0, 1024).await.unwrap().len(), 1);
        assert_eq!(reader.batch(25, 0, 1024).await.unwrap().len(), 1);
        assert!(writer.collect(24).await.is_err());
        writer.checkpoint(30).await.unwrap();
        assert_eq!(writer.collect(30).await.unwrap().segments, 1);
        assert_eq!(reader.first(10, 30).await.unwrap(), None);
        // Reusing SQLite row IDs after all events were removed cannot skip a
        // future timestamp: replay seeks by both timestamp and sequence.
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(40)]).await.unwrap();
        writer.commit(serde_json::json!({}), 40, 30).await.unwrap();
        assert_eq!(reader.batch(40, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn gc_commits_the_retained_floor_before_unlink_and_recovers_orphans_after_failure() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-gc-crash-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        for ts in [20, 30] {
            writer.begin().await.unwrap();
            writer.append(vec![ddl_at(ts)]).await.unwrap();
            writer.commit(serde_json::json!({}), ts, 20).await.unwrap();
        }
        let name: String = sqlx::query_scalar("SELECT name FROM events WHERE ts=?")
            .bind(stamp(20))
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        let path = root.join(&name);
        let saved = root.join("saved-segment");
        fs::rename(&path, &saved).unwrap();
        fs::create_dir(&path).unwrap();
        // A real unlink failure occurs after the FULL-synchronous index commit.
        assert!(writer.collect(20).await.is_err());
        assert_eq!(writer.meta.floor(), 20);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().floor(), 20);
        assert_eq!(reader.first(10, 30).await.unwrap(), Some(30));
        let native = root.join(format!(
            "ticdc-rs_default_{}_meta_{}.meta",
            writer.meta.id, writer.meta.id
        ));
        assert_eq!(fs::read(native).unwrap(), codec::meta(20, 30).unwrap());
        // Restoring the already retired file models a crash before unlink.
        fs::remove_dir(&path).unwrap();
        fs::rename(&saved, &path).unwrap();
        drop(reader);
        drop(writer);
        let writer = Writer::open(&root, None, 10 << 20).await.unwrap();
        assert_eq!(writer.meta.floor(), 20);
        assert!(!path.exists());
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.batch(30, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn retention_is_measured_from_delivery_tso_and_retries_after_a_reader_leaves() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-gc-retention-{}", unique_id().unwrap()));
        let base = 1_000_000u64 << 18;
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(base, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        for ts in [base + (100 << 18), base + (2000 << 18), base + (3000 << 18)] {
            writer.begin().await.unwrap();
            writer.append(vec![ddl_at(ts)]).await.unwrap();
            writer
                .commit(serde_json::json!({}), ts, base)
                .await
                .unwrap();
        }
        writer.retention_seconds = Some(1);
        let pin = replay_lock(&root).unwrap();
        pin.try_lock_shared().unwrap();
        writer.checkpoint(base + (2000 << 18)).await.unwrap();
        assert_eq!(writer.meta.floor(), base);
        drop(pin);
        // No new checkpoint is needed to retry a previously pinned pass.
        writer.checkpoint(writer.meta.checkpoint).await.unwrap();
        assert_eq!(writer.meta.floor(), base + (1000 << 18));
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM segments")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(count, 2);
        writer.retention_seconds = Some(0);
        writer.checkpoint(writer.meta.checkpoint).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM segments")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(writer.meta.floor(), base + (2000 << 18));
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn replay_batches_bound_bytes_and_rows_without_skipping_lookahead() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-redo-batches-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        let mut records = Vec::new();
        for i in 0..300 {
            let query = if i == 150 {
                "x".repeat(4096)
            } else {
                format!("ALTER TABLE t COMMENT='row{i}'")
            };
            records.push(Record::ddl("db", "t", 1, 20, 18, &query, Default::default()).unwrap());
        }
        writer.begin().await.unwrap();
        writer.append(records).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.batch(20, 0, 1 << 20).await.unwrap().len(), 256);
        let mut after = 0;
        let mut seen = 0;
        let mut oversized = 0;
        loop {
            let batch = reader.batch(20, after, 1000).await.unwrap();
            if batch.is_empty() {
                break;
            }
            let bytes = batch
                .iter()
                .map(|(_, record)| {
                    let mut data = Vec::new();
                    codec::write_frame(&mut data, record).unwrap()
                })
                .sum::<usize>();
            if bytes > 1000 {
                assert_eq!(batch.len(), 1);
                oversized += 1;
            }
            assert!(batch.len() <= 256);
            for (seq, _) in &batch {
                assert_eq!(*seq, after + 1);
                after = *seq;
                seen += 1;
            }
        }
        assert_eq!(seen, 300);
        assert_eq!(oversized, 1);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn oversized_native_frames_never_share_a_segment_with_preceding_records() {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-redo-large-segment-{}",
            unique_id().unwrap()
        ));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            16 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        let small = Record::ddl(
            "db",
            "t",
            1,
            20,
            18,
            &"x".repeat(1 << 20),
            Default::default(),
        )
        .unwrap();
        let large = Record::ddl(
            "db",
            "t",
            1,
            30,
            18,
            &"x".repeat(4 << 20),
            Default::default(),
        )
        .unwrap();
        writer.append(vec![small, large]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
        let sizes: Vec<i64> = sqlx::query_scalar("SELECT size FROM segments ORDER BY max_ts")
            .fetch_all(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(sizes.len(), 2);
        assert!(sizes[0] < 2 << 20);
        assert!(sizes[1] > 4 << 20 && sizes[1] < 5 << 20);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn only_fsynced_published_records_are_visible_and_corruption_is_fatal() {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-redo-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer
            .append(vec![Record::ddl(
                "db",
                "t",
                1,
                20,
                3,
                "CREATE TABLE t(id INT)",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 10);
        assert_eq!(reader.first(10, 20).await.unwrap(), None);
        writer
            .commit(serde_json::json!({"capture":20}), 20, 10)
            .await
            .unwrap();
        assert_eq!(reader.first(10, 20).await.unwrap(), Some(20));
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        let file = fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|s| s == "log"))
            .unwrap();
        let mut bytes = fs::read(&file).unwrap();
        bytes[20] ^= 1;
        fs::write(&file, bytes).unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert!(reader.batch(20, 0, 1024).await.is_err());
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod large_budget_test {
    use super::*;

    fn ddl(ts: u64) -> Record {
        Record::ddl(
            "db",
            "t",
            1,
            ts,
            18,
            "ALTER TABLE t COMMENT='gc'",
            Default::default(),
        )
        .unwrap()
    }
    async fn archive(stamps: &[u64]) -> (PathBuf, Writer) {
        let root = std::env::temp_dir().join(format!("native-gc-budget-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            16 << 20,
        )
        .await
        .unwrap();
        for &ts in stamps {
            writer.begin().await.unwrap();
            writer.append(vec![ddl(ts)]).await.unwrap();
            writer.commit(serde_json::json!({}), ts, 10).await.unwrap();
        }
        (root, writer)
    }
    async fn count(writer: &mut Writer) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM segments")
            .fetch_one(&mut writer.db)
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn native_gc_keeps_checkpoint_equality_and_mixed_segments_after_restart() {
        let (root, mut writer) = archive(&[20]).await;
        writer.begin().await.unwrap();
        writer.append(vec![ddl(25), ddl(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl(40)]).await.unwrap();
        writer.commit(serde_json::json!({}), 40, 10).await.unwrap();
        let retired: String = sqlx::query_scalar("SELECT name FROM segments WHERE max_ts=?")
            .bind(stamp(20))
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        writer.native_gc = true;
        writer.checkpoint(30).await.unwrap();
        println!(
            "NATIVE_GC_BOUNDARY {}",
            serde_json::json!({"checkpoint":writer.meta.checkpoint,"floor":writer.meta.floor(),"segments":count(&mut writer).await})
        );
        assert_eq!(
            writer.meta.floor(),
            29,
            "native GC must retire the delivered strict prefix"
        );
        assert!(!root.join(retired).exists());
        assert_eq!(count(&mut writer).await, 2);
        let native = root.join(format!(
            "ticdc-rs_default_{}_meta_{}.meta",
            writer.meta.id, writer.meta.id
        ));
        assert_eq!(fs::read(&native).unwrap(), codec::meta(30, 40).unwrap());
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(29, 40).await.unwrap(), Some(30));
        assert_eq!(reader.batch(25, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        let mut writer = Writer::open(&root, None, 16 << 20).await.unwrap();
        assert_eq!(writer.meta.floor(), 29);
        writer.native_gc = true;
        writer.checkpoint(40).await.unwrap();
        assert_eq!(writer.meta.floor(), 39);
        assert_eq!(count(&mut writer).await, 1);
        assert_eq!(fs::read(native).unwrap(), codec::meta(40, 40).unwrap());
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn native_gc_retries_replay_pins_and_bounded_batches_without_new_checkpoint() {
        let stamps: Vec<_> = (11..=270).collect();
        let (root, mut writer) = archive(&stamps).await;
        writer.native_gc = true;
        let pin = replay_lock(&root).unwrap();
        pin.try_lock_shared().unwrap();
        writer.checkpoint(270).await.unwrap();
        assert_eq!(writer.meta.floor(), 10);
        assert_eq!(count(&mut writer).await, 260);
        drop(pin);
        writer.native_gc_at = None;
        writer.checkpoint(270).await.unwrap();
        assert_eq!(writer.meta.floor(), 269);
        assert_eq!(
            count(&mut writer).await,
            4,
            "native GC should retire at most 256 segments per pass"
        );
        // Repeat immediately: unchanged delivery must not cause a tight GC loop.
        writer.checkpoint(270).await.unwrap();
        assert_eq!(count(&mut writer).await, 4);
        writer.native_gc_at = None;
        writer.checkpoint(270).await.unwrap();
        assert_eq!(
            count(&mut writer).await,
            1,
            "retry must finish an interrupted bounded pass"
        );
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(269, 270).await.unwrap(), Some(270));
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn standalone_default_retention_stays_independent_of_native_gc() {
        let (root, mut writer) = archive(&[20, 30, 40]).await;
        writer.checkpoint(30).await.unwrap();
        assert_eq!(writer.meta.floor(), 10);
        assert_eq!(count(&mut writer).await, 3);
        writer.retention_seconds = Some(0);
        writer.checkpoint(30).await.unwrap();
        assert_eq!(writer.meta.floor(), 30);
        assert_eq!(count(&mut writer).await, 1);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod io_context_test {
    use super::*;
    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("redo-io-context-{}", unique_id().unwrap())))
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn redo_io_context_private_creation_names_the_missing_parent() {
        let root = Directory::new();
        let path = root.0.join("segment.tmp");
        let error = secure_file(&path).unwrap_err();
        assert!(error.is::<std::io::Error>());
        let text = format!("{error:#}");
        assert!(
            text.contains("create private redo file") && text.contains(&path.display().to_string()),
            "{text}"
        );
    }
    #[test]
    fn redo_io_context_directory_sync_names_the_missing_directory() {
        let root = Directory::new();
        let error = sync_dir(&root.0).unwrap_err();
        assert!(error.is::<std::io::Error>());
        let text = format!("{error:#}");
        assert!(
            text.contains("sync redo directory") && text.contains(&root.0.display().to_string()),
            "{text}"
        );
    }
    #[tokio::test]
    async fn redo_io_context_staged_rename_names_the_unpublished_segment() {
        let root = Directory::new();
        let mut writer = Writer::open(
            &root.0,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer
            .append(vec![codec::Record::ddl(
                "db",
                "t",
                1,
                20,
                18,
                "ALTER TABLE t COMMENT='context'",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        let name = writer.added[0].name.clone();
        fs::remove_file(root.0.join(&name)).unwrap();
        writer.staged.insert(name.clone());
        let error = writer
            .commit(serde_json::json!({}), 20, 10)
            .await
            .unwrap_err();
        assert!(error.is::<std::io::Error>());
        let text = format!("{error:#}");
        assert!(
            text.contains("publish staged redo segment")
                && text.contains(&format!("{name}.pending")),
            "{text}"
        );
        writer.abort().await.unwrap();
        assert_eq!(writer.meta.resolved, 10);
    }
    #[tokio::test]
    async fn redo_io_context_abort_names_the_unremovable_private_entry() {
        let root = Directory::new();
        let mut writer = Writer::open(
            &root.0,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        let path = root.0.join("ticdc-rs_unindexed.log.pending");
        fs::create_dir(&path).unwrap();
        let error = writer.abort().await.unwrap_err();
        assert!(error.is::<std::io::Error>());
        let text = format!("{error:#}");
        assert!(
            text.contains("remove unindexed redo file")
                && text.contains(&path.display().to_string()),
            "{text}"
        );
        fs::remove_dir(path).unwrap();
        writer.abort().await.unwrap();
        assert_eq!(writer.meta.resolved, 10);
    }
    #[tokio::test]
    async fn redo_io_context_metadata_failure_names_its_private_file() {
        let root = Directory::new();
        let writer = Writer::open(
            &root.0,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        let path = root.0.join(format!(
            "ticdc-rs_default_{}_meta_{}.meta.tmp",
            writer.meta.id, writer.meta.id
        ));
        fs::create_dir(&path).unwrap();
        let error = writer.publish_meta().await.unwrap_err();
        let text = format!("{error:#}");
        assert!(
            text.contains("create private redo file") && text.contains(&path.display().to_string()),
            "{text}"
        );
        assert_eq!(writer.meta.resolved, 10);
    }
}

#[cfg(test)]
mod private_cleanup_test {
    use super::*;
    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            Self(
                std::env::temp_dir().join(format!("redo-private-cleanup-{}", unique_id().unwrap())),
            )
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
            let _ = fs::remove_dir_all(self.0.with_extension("saved"));
        }
    }
    async fn committed(root: &Path) -> Writer {
        let mut writer = Writer::open(
            root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer
            .append(vec![codec::Record::ddl(
                "db",
                "items",
                1,
                20,
                18,
                "ALTER TABLE items COMMENT='committed'",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        writer
    }
    async fn prefix(root: &Path) {
        let mut reader = Reader::open(root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 20);
        assert_eq!(reader.first(10, 30).await.unwrap(), Some(20));
        let records = reader.batch(20, 0, 1 << 20).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1.ts().unwrap(), 20);
        assert!(reader.batch(30, 0, 1 << 20).await.unwrap().is_empty());
        reader.close().await.unwrap();
    }
    #[tokio::test]
    async fn private_cleanup_disappearing_orphan_does_not_interrupt_abort_or_retire_committed_data()
    {
        let root = Directory::new();
        let mut writer = committed(&root.0).await;
        let public = fs::read_dir(&root.0)
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|e| e.file_name().to_string_lossy().ends_with(".meta"))
            .unwrap()
            .path();
        let before = fs::read(&public).unwrap();
        writer.begin().await.unwrap();
        writer
            .append(vec![codec::Record::ddl(
                "db",
                "items",
                1,
                30,
                18,
                "ALTER TABLE items COMMENT='unpublished'",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        let disappeared = root.0.join(format!(
            "ticdc-rs_default_{}_row_30_{}.log.pending",
            writer.meta.id,
            unique_id().unwrap()
        ));
        fs::write(&disappeared, b"unpublished range attempt").unwrap();
        let remaining = root.0.join("ticdc-rs_live_orphan.tmp");
        fs::write(&remaining, b"unpublished local write").unwrap();
        let foreign = root.0.join("foreign.pending");
        fs::write(&foreign, b"unrelated bytes").unwrap();
        let known = sqlx::query_scalar::<_, String>("SELECT name FROM segments")
            .fetch_all(&mut writer.db)
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let entries = fs::read_dir(&root.0).unwrap().collect::<Vec<_>>();
        assert!(entries
            .iter()
            .any(|e| e.as_ref().unwrap().path() == disappeared));
        // A second cleanup wins after enumeration. No sleeps or repeated racing
        // attempts are needed to exercise the exact stale directory entry.
        let erased = disappeared.clone();
        std::thread::spawn(move || fs::remove_file(erased).unwrap())
            .join()
            .unwrap();
        let result = cleanup_unindexed(entries.into_iter(), &known);
        writer.abort().await.unwrap();
        writer.abort().await.unwrap();
        assert!(!disappeared.exists() && !remaining.exists());
        assert_eq!(fs::read(foreign).unwrap(), b"unrelated bytes");
        assert_eq!(fs::read(public).unwrap(), before);
        prefix(&root.0).await;
        assert!(
            result.is_ok(),
            "already-absent unindexed cleanup must be idempotent: {:#}",
            result.unwrap_err()
        );
    }
    #[tokio::test]
    async fn private_cleanup_does_not_hide_a_missing_indexed_segment() {
        let root = Directory::new();
        let mut writer = committed(&root.0).await;
        let name = sqlx::query_scalar::<_, String>("SELECT name FROM segments")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        let path = root.0.join(name);
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        writer.abort().await.unwrap();
        let mut reader = Reader::open(&root.0).await.unwrap();
        let error = reader.batch(20, 0, 1 << 20).await.unwrap_err();
        assert!(error.is::<std::io::Error>(), "{error:#}");
        reader.close().await.unwrap();
        fs::write(path, bytes).unwrap();
        prefix(&root.0).await;
    }
    #[tokio::test]
    async fn private_cleanup_does_not_hide_a_missing_archive_directory() {
        let root = Directory::new();
        let mut writer = committed(&root.0).await;
        let saved = root.0.with_extension("saved");
        fs::rename(&root.0, &saved).unwrap();
        let result = writer.abort().await;
        fs::rename(saved, &root.0).unwrap();
        assert!(
            result.is_err(),
            "a missing archive directory must not become a successful cleanup"
        );
        prefix(&root.0).await;
    }
}
