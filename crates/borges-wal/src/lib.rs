//! Minimal, crash-safe Group-Commit WAL backend for `--ack wal` mode.
//!
//! - Main runtime stays pure Tokio (zero dual-runtime bridge).
//! - Each shard runs a single dedicated OS thread doing depth-1 adaptive group commit
//!   via explicit-offset `pwrite` (`write_all_at`) + `O_DIRECT | O_DSYNC` (falling back
//!   to `fdatasync` on filesystems like `tmpfs` that reject `O_DIRECT`).
//! - Pre-zeros 64 MiB ring segments once on creation to avoid ext4 unwritten-extent
//!   metadata journal flushes, then recycles them in-place with monotonically increasing
//!   `generation` tags and CRC32C frame verification.
//! - `NullWal` provides a zero-disk backend (also used when `--ack s3` bypasses local WAL).

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use anyhow::{Context, Result};
use bytes::Bytes;
use crossbeam_channel::{Receiver, Sender};
use tokio::sync::oneshot;
use tracing::{info, warn};

/// Result of a durable WAL append, including breakdown timings.
#[derive(Debug, Clone, Copy)]
pub struct WalAppendResult {
    /// Logical byte offset within the shard's current run.
    pub wal_offset: u64,
    /// Time spent handing off from the Tokio task to the dedicated WAL OS thread (ns).
    pub handoff_ns: u64,
    /// Time spent inside the WAL OS thread performing write + sync (ns).
    pub io_ns: u64,
    /// Number of requests coalesced into this group-commit batch.
    pub group_batch_size: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalMode {
    /// Unified single-backend `pwrite` (`write_all_at`) + `O_DIRECT|O_DSYNC` / `fdatasync`.
    Auto,
    /// Explicit `pwrite` (`write_all_at`) + `fdatasync` / `O_DIRECT|O_DSYNC`.
    Pwritev,
    /// Zero-disk null backend (used by `--ack s3` and pure protocol benchmarks).
    Null,
}

/// Controls how the WAL worker guarantees durability on flushed group-commit batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    /// Strict durability: `fdatasync` every group-commit batch before returning ACK.
    #[default]
    EveryBatch,
    /// Strict durability via `O_DIRECT | O_DSYNC` with 4 KiB aligned writes
    /// (bypasses Linux Page Cache & ext4 metadata journal barriers on pre-zeroed files).
    DirectSync,
    /// OS-buffered: write to kernel page cache without per-batch `fdatasync`
    /// (matches Apache Kafka's default broker durability setting for fair comparison).
    OsBuffered,
}

/// 4 KiB page-aligned reusable buffer for `O_DIRECT` writes.
struct AlignedBuf {
    ptr: *mut u8,
    cap: usize,
    len: usize,
}

// SAFETY: `AlignedBuf` uniquely owns its heap allocation and is only moved into a single WAL thread.
unsafe impl Send for AlignedBuf {}

impl AlignedBuf {
    const ALIGN: usize = 4096;

    fn with_capacity(min_cap: usize) -> Self {
        let cap = min_cap.max(Self::ALIGN).div_ceil(Self::ALIGN) * Self::ALIGN;
        let layout = std::alloc::Layout::from_size_align(cap, Self::ALIGN).expect("valid layout");
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        assert!(!ptr.is_null(), "AlignedBuf allocation failed");
        Self { ptr, cap, len: 0 }
    }

    fn clear(&mut self) {
        self.len = 0;
    }

    fn ensure_cap(&mut self, needed: usize) {
        if needed <= self.cap {
            return;
        }
        let new_cap = needed.max(self.cap * 2).div_ceil(Self::ALIGN) * Self::ALIGN;
        let old_layout =
            std::alloc::Layout::from_size_align(self.cap, Self::ALIGN).expect("valid layout");
        let new_layout =
            std::alloc::Layout::from_size_align(new_cap, Self::ALIGN).expect("valid layout");
        let new_ptr = unsafe { std::alloc::alloc_zeroed(new_layout) };
        assert!(!new_ptr.is_null(), "AlignedBuf grow failed");
        unsafe {
            std::ptr::copy_nonoverlapping(self.ptr, new_ptr, self.len);
            std::alloc::dealloc(self.ptr, old_layout);
        }
        self.ptr = new_ptr;
        self.cap = new_cap;
    }

    fn extend_from_slice(&mut self, src: &[u8]) {
        self.ensure_cap(self.len + src.len());
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(self.len), src.len());
        }
        self.len += src.len();
    }

    /// Zero-pads the tail up to the next 4 KiB alignment boundary for `O_DIRECT`.
    fn pad_to_sector(&mut self) -> usize {
        let aligned = self.len.max(1).div_ceil(Self::ALIGN) * Self::ALIGN;
        self.ensure_cap(aligned);
        if aligned > self.len {
            unsafe {
                std::ptr::write_bytes(self.ptr.add(self.len), 0, aligned - self.len);
            }
            self.len = aligned;
        }
        aligned
    }

    fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    fn len(&self) -> usize {
        self.len
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout =
            std::alloc::Layout::from_size_align(self.cap, Self::ALIGN).expect("valid layout");
        unsafe { std::alloc::dealloc(self.ptr, layout) };
    }
}

struct WriteReq {
    data: Bytes,
    submitted_at: Instant,
    ack: oneshot::Sender<Result<WalAppendResult>>,
}

/// Handle to the pluggable WAL backend (cheaply cloneable, `Send + Sync`).
#[derive(Clone)]
pub struct WalBackend {
    inner: WalInner,
}

/// Maximum number of requests coalesced into a single WAL group-commit flush.
const MAX_GROUP_COMMIT_REQS: usize = 512;
/// Soft byte threshold coalesced into a single WAL group-commit flush.
const MAX_GROUP_COMMIT_BYTES: usize = 2 * 1024 * 1024;
/// Fixed size of each preallocated / pre-zeroed WAL segment file (64 MiB).
const WAL_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// Lazy on-demand ring of 64 MiB WAL segment files (zero upfront disk pre-zeroing
/// on broker startup, zero permanent background threads). Once the active segment
/// crosses 50% capacity, spawns a one-shot prefetch thread to pre-zero the next
/// segment before rotation so the hot WAL writer thread never stalls on `sync_data`;
/// once `max_segments` exist, rotated handles are recycled in-place in O(1).
struct SegmentRing {
    base_path: PathBuf,
    sync_policy: SyncPolicy,
    direct_enabled: bool,
    max_segments: u64,
    next_seg_idx: u64,
    prefetch: Option<std::thread::JoinHandle<Result<File>>>,
    recycled: std::collections::VecDeque<File>,
}

impl SegmentRing {
    fn new(
        base_path: PathBuf,
        sync_policy: SyncPolicy,
        direct_enabled: bool,
        ring_segments: u64,
    ) -> Self {
        Self {
            base_path,
            sync_policy,
            direct_enabled,
            max_segments: ring_segments.max(2),
            next_seg_idx: 1,
            prefetch: None,
            recycled: std::collections::VecDeque::new(),
        }
    }

    fn segment_path(&self, seg_idx: u64) -> PathBuf {
        let mut p = self.base_path.as_os_str().to_os_string();
        p.push(format!(".seg{seg_idx:06}"));
        PathBuf::from(p)
    }

    /// Triggers one-shot background pre-zeroing of the next segment file when
    /// the ring has not yet reached `max_segments`. No-op once all segments exist.
    fn maybe_prefetch(&mut self) {
        if self.prefetch.is_some() || self.next_seg_idx >= self.max_segments {
            return;
        }
        let seg_idx = self.next_seg_idx;
        self.next_seg_idx += 1;
        let seg_path = self.segment_path(seg_idx);
        let sync_policy = self.sync_policy;
        let direct_enabled = self.direct_enabled;
        if let Ok(handle) = std::thread::Builder::new()
            .name(format!("borges-wal-prezero-{seg_idx}"))
            .spawn(move || {
                WalBackend::open_wal_file_with_direct(&seg_path, sync_policy, direct_enabled)
            })
        {
            self.prefetch = Some(handle);
        } else {
            // Roll back index so `next_segment()` falls back to synchronous open.
            self.next_seg_idx = seg_idx;
        }
    }

    fn next_segment(&mut self) -> Result<File> {
        if let Some(handle) = self.prefetch.take() {
            return handle
                .join()
                .map_err(|_| anyhow::anyhow!("WAL segment prefetch thread panicked"))?;
        }
        if self.next_seg_idx < self.max_segments {
            let seg_idx = self.next_seg_idx;
            self.next_seg_idx += 1;
            let seg_path = self.segment_path(seg_idx);
            return WalBackend::open_wal_file_with_direct(
                &seg_path,
                self.sync_policy,
                self.direct_enabled,
            );
        }
        self.recycled
            .pop_front()
            .ok_or_else(|| anyhow::anyhow!("WAL segment ring exhausted"))
    }

    fn recycle(&mut self, old_file: File) {
        self.recycled.push_back(old_file);
    }
}

impl Drop for SegmentRing {
    fn drop(&mut self) {
        if let Some(handle) = self.prefetch.take() {
            let _ = handle.join();
        }
    }
}

#[derive(Clone)]
enum WalInner {
    Null(Arc<AtomicU64>),
    /// Single-lane-per-shard group-commit WAL: every partition always stays on one
    /// shard file & OS thread (no `.jumbo` split, no cross-file partition reordering).
    Threaded {
        shards: Arc<Vec<Sender<WriteReq>>>,
        rr_counter: Arc<AtomicU64>,
    },
}

impl WalBackend {
    /// Opens a `WalBackend` at `path` with default `SyncPolicy::EveryBatch` and 1 shard.
    pub fn open(path: impl AsRef<Path>, mode: WalMode) -> Result<Self> {
        Self::open_with_options(path, mode, SyncPolicy::EveryBatch, 1)
    }

    /// Opens a `WalBackend` with configurable `sync_policy` and `shards` count.
    /// Every shard has its own dedicated OS thread and its own WAL file (single-writer-per-file).
    pub fn open_with_options(
        path: impl AsRef<Path>,
        mode: WalMode,
        sync_policy: SyncPolicy,
        shards: usize,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let shards = shards.max(1);
        match mode {
            WalMode::Null => {
                info!("WAL backend: null (zero local disk I/O)");
                Ok(Self {
                    inner: WalInner::Null(Arc::new(AtomicU64::new(0))),
                })
            }
            WalMode::Auto | WalMode::Pwritev => Self::spawn_pwrite(path, sync_policy, shards),
        }
    }

    pub fn backend_name(&self) -> &'static str {
        match &self.inner {
            WalInner::Null(_) => "null",
            WalInner::Threaded { .. } => "pwrite",
        }
    }

    /// Appends `data` to the WAL and awaits durability completion.
    pub async fn append(&self, data: Bytes) -> Result<WalAppendResult> {
        self.append_sharded(None, data).await
    }

    /// Appends `data` to a specific WAL shard (`shard_hint % num_shards`), keeping
    /// ALL writes for the same partition (small and large) on the same WAL file & thread.
    pub async fn append_sharded(
        &self,
        shard_hint: Option<usize>,
        data: Bytes,
    ) -> Result<WalAppendResult> {
        match &self.inner {
            WalInner::Null(pos) => {
                let offset = pos.fetch_add(data.len() as u64, Ordering::Relaxed);
                Ok(WalAppendResult {
                    wal_offset: offset,
                    handoff_ns: 0,
                    io_ns: 0,
                    group_batch_size: 1,
                })
            }
            WalInner::Threaded { shards, rr_counter } => {
                let (ack_tx, ack_rx) = oneshot::channel();
                let req = WriteReq {
                    data,
                    submitted_at: Instant::now(),
                    ack: ack_tx,
                };
                let idx = match shard_hint {
                    Some(h) => h % shards.len(),
                    None => (rr_counter.fetch_add(1, Ordering::Relaxed) as usize) % shards.len(),
                };
                shards[idx]
                    .send(req)
                    .map_err(|_| anyhow::anyhow!("WAL worker thread stopped"))?;
                ack_rx
                    .await
                    .map_err(|_| anyhow::anyhow!("WAL worker dropped ack channel"))?
            }
        }
    }

    fn open_wal_file_with_direct(
        path: &Path,
        sync_policy: SyncPolicy,
        want_direct: bool,
    ) -> Result<File> {
        let (file, _, actual_direct) = Self::open_wal_file_inner(path, sync_policy, want_direct)?;
        if want_direct && !actual_direct {
            anyhow::bail!(
                "WAL segment {} downgraded from O_DIRECT|O_DSYNC; refusing unsynced segment",
                path.display()
            );
        }
        Ok(file)
    }

    fn open_wal_file(path: &Path, sync_policy: SyncPolicy) -> Result<(File, u64, bool)> {
        Self::open_wal_file_inner(path, sync_policy, sync_policy == SyncPolicy::DirectSync)
    }

    fn open_wal_file_inner(
        path: &Path,
        _sync_policy: SyncPolicy,
        want_direct: bool,
    ) -> Result<(File, u64, bool)> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut opts = OpenOptions::new();
        opts.create(true).truncate(false).read(true).write(true);
        let mut direct_enabled = false;
        #[cfg(target_os = "linux")]
        if want_direct {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_DIRECT | libc::O_DSYNC);
            direct_enabled = true;
        }
        let file = match opts.open(path) {
            Ok(f) => f,
            Err(e)
                if direct_enabled
                    && matches!(
                        e.raw_os_error(),
                        Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)
                    ) =>
            {
                warn!(
                    path = %path.display(),
                    error = %e,
                    "O_DIRECT unsupported on filesystem; falling back to buffered fdatasync"
                );
                direct_enabled = false;
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(path)
                    .with_context(|| format!("opening WAL file {}", path.display()))?
            }
            Err(e) => {
                return Err(e).with_context(|| format!("opening WAL file {}", path.display()));
            }
        };
        let existing_len = file.metadata()?.len();
        // Pre-zero fresh 64 MiB DirectSync files once so ext4 converts unwritten extents
        // to written extents up front (eliminating metadata journal flushes on steady-state
        // O_DIRECT|O_DSYNC writes, ~3.2x faster on ext4).
        if existing_len == 0 {
            const PREALLOC_BYTES: usize = WAL_SEGMENT_BYTES as usize;
            if direct_enabled {
                let mut zero_writer = OpenOptions::new().write(true).open(path)?;
                let zeros = vec![0u8; 1024 * 1024];
                for _ in 0..(PREALLOC_BYTES / zeros.len()) {
                    zero_writer.write_all(&zeros)?;
                }
                zero_writer.sync_data()?;
            } else {
                #[cfg(target_os = "linux")]
                unsafe {
                    use std::os::fd::AsRawFd;
                    let _ = libc::fallocate(file.as_raw_fd(), 0, 0, PREALLOC_BYTES as i64);
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let _ = file.set_len(PREALLOC_BYTES as u64);
                }
            }
        }
        Ok((file, 0, direct_enabled))
    }

    fn shard_path(path: &Path, shard: usize) -> PathBuf {
        if shard == 0 {
            return path.to_path_buf();
        }
        let mut p = path.as_os_str().to_os_string();
        p.push(format!(".s{shard}"));
        PathBuf::from(p)
    }

    fn spawn_pwrite(path: PathBuf, sync_policy: SyncPolicy, shards: usize) -> Result<Self> {
        let ring_per_shard = (8 / shards.max(1) as u64).clamp(2, 4);
        let mut shard_txs = Vec::with_capacity(shards);
        for s in 0..shards {
            let spath = Self::shard_path(&path, s);
            let initial_gen = next_generation_for_lane(&spath);
            let (file, off, direct) = Self::open_wal_file(&spath, sync_policy)?;
            let ring = SegmentRing::new(spath, sync_policy, direct, ring_per_shard);
            let (tx, rx) = crossbeam_channel::bounded::<WriteReq>(4096);
            std::thread::Builder::new()
                .name(format!("borges-wal-s{s}"))
                .spawn(move || {
                    pwrite_worker_loop(file, off, initial_gen, sync_policy, direct, ring, rx)
                })?;
            shard_txs.push(tx);
        }
        info!(
            path = %path.display(),
            shards,
            ?sync_policy,
            "WAL backend: depth-1 group-commit pwrite"
        );
        Ok(Self {
            inner: WalInner::Threaded {
                shards: Arc::new(shard_txs),
                rr_counter: Arc::new(AtomicU64::new(0)),
            },
        })
    }
}

/// Magic prefix for every CRC32C-protected WAL frame
/// (`[magic:4][len:4][crc32c:4][generation:4][payload]`).
pub const WAL_FRAME_MAGIC: u32 = 0xB06E_5A01;
/// Byte length of the WAL frame header (`magic` + `payload_len` + `crc32c` + `generation`).
pub const WAL_FRAME_HEADER_LEN: usize = 16;

/// Appends a single generation-tagged, CRC32C-protected WAL frame into `buf`.
fn append_wal_frame(buf: &mut AlignedBuf, generation: u32, payload: &[u8]) -> usize {
    let gen_bytes = generation.to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&gen_bytes), payload);
    let mut hdr = [0u8; WAL_FRAME_HEADER_LEN];
    hdr[0..4].copy_from_slice(&WAL_FRAME_MAGIC.to_le_bytes());
    hdr[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    hdr[8..12].copy_from_slice(&crc.to_le_bytes());
    hdr[12..16].copy_from_slice(&gen_bytes);
    buf.extend_from_slice(&hdr);
    buf.extend_from_slice(payload);
    WAL_FRAME_HEADER_LEN + payload.len()
}

/// Scans a WAL file from offset 0, verifying frame magic, generation continuity, and
/// CRC32C on every record, stopping cleanly at the first zeroed region, stale ring-wrap
/// generation, or torn/corrupt tail write.
pub fn recover_wal_frames(path: impl AsRef<Path>) -> Result<Vec<Bytes>> {
    Ok(recover_wal_frames_with_gen(path)?.1)
}

fn recover_wal_frames_with_gen(path: impl AsRef<Path>) -> Result<(Option<u32>, Vec<Bytes>)> {
    let data = std::fs::read(path.as_ref())
        .with_context(|| format!("reading WAL file {}", path.as_ref().display()))?;
    let mut frames = Vec::new();
    let mut expected_gen: Option<u32> = None;
    let mut pos = 0usize;
    while pos < data.len() {
        // In `O_DIRECT` mode, each flushed batch is zero-padded to the next 4 KiB boundary.
        // Only skip when strictly inside a 4 KiB unit (`rem < ALIGN`) and every remaining
        // padding byte up to the next boundary is zero — handles 1–3 byte tail padding
        // without ever skipping over an entire empty/unflushed 4 KiB sector.
        let rem = AlignedBuf::ALIGN - (pos % AlignedBuf::ALIGN);
        if rem < AlignedBuf::ALIGN
            && pos + rem <= data.len()
            && data[pos..pos + rem].iter().all(|&b| b == 0)
        {
            let next_sector = pos + rem;
            if next_sector + WAL_FRAME_HEADER_LEN <= data.len()
                && u32::from_le_bytes(data[next_sector..next_sector + 4].try_into().unwrap())
                    == WAL_FRAME_MAGIC
            {
                pos = next_sector;
                continue;
            }
            break;
        }
        if pos + WAL_FRAME_HEADER_LEN > data.len() {
            break;
        }
        let magic = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
        if magic != WAL_FRAME_MAGIC {
            break;
        }
        let len = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(data[pos + 8..pos + 12].try_into().unwrap());
        let gen_bytes: [u8; 4] = data[pos + 12..pos + 16].try_into().unwrap();
        let frame_gen = u32::from_le_bytes(gen_bytes);
        match expected_gen {
            None => expected_gen = Some(frame_gen),
            Some(g) if frame_gen != g => break,
            _ => {}
        }
        let Some(end) = pos
            .checked_add(WAL_FRAME_HEADER_LEN)
            .and_then(|x| x.checked_add(len))
        else {
            break;
        };
        if end > data.len() {
            break;
        }
        let payload = &data[pos + WAL_FRAME_HEADER_LEN..end];
        let computed = crc32c::crc32c_append(crc32c::crc32c(&gen_bytes), payload);
        if computed != expected_crc {
            break;
        }
        frames.push(Bytes::copy_from_slice(payload));
        pos = end;
    }
    Ok((expected_gen, frames))
}

/// Enumerates a WAL lane's base file plus any rotated sibling `{lane}.seg*` files.
fn lane_segment_paths(lane_base: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if lane_base.exists() {
        paths.push(lane_base.to_path_buf());
    }
    let Some(parent) = lane_base.parent() else {
        return paths;
    };
    let Some(base_name) = lane_base.file_name().and_then(|n| n.to_str()) else {
        return paths;
    };
    let seg_prefix = format!("{base_name}.seg");
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Some(name) = p.file_name().and_then(|n| n.to_str())
                && name.starts_with(&seg_prefix)
            {
                paths.push(p);
            }
        }
    }
    paths.sort();
    paths
}

/// Reads only the first 16-byte frame header of each existing segment in a lane to
/// compute `max_existing_generation + 1`, preventing stale frames from a prior process
/// incarnation from colliding with `generation = 1` after restart.
fn next_generation_for_lane(lane_base: &Path) -> u32 {
    use std::io::Read;
    let mut max_gen = 0u32;
    for path in lane_segment_paths(lane_base) {
        if let Ok(mut f) = File::open(&path) {
            let mut hdr = [0u8; WAL_FRAME_HEADER_LEN];
            if f.read_exact(&mut hdr).is_ok() {
                let magic = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
                if magic == WAL_FRAME_MAGIC {
                    let g = u32::from_le_bytes(hdr[12..16].try_into().unwrap());
                    max_gen = max_gen.max(g);
                }
            }
        }
    }
    max_gen.wrapping_add(1).max(1)
}

/// Recovers all valid CRC32C-protected WAL frames across the primary WAL file,
/// all shard files (`.s1`..`.s{N-1}`), and all rotated `.seg*` segment files
/// (sorted by generation per shard). Missing files are skipped cleanly.
pub fn recover_all_shard_frames(base_path: impl AsRef<Path>, shards: usize) -> Result<Vec<Bytes>> {
    let base = base_path.as_ref();
    let mut all = Vec::new();
    for s in 0..shards.max(1) {
        let lane = WalBackend::shard_path(base, s);
        let mut seg_results: Vec<(u32, Vec<Bytes>)> = Vec::new();
        for seg_path in lane_segment_paths(&lane) {
            match recover_wal_frames_with_gen(&seg_path) {
                Ok((Some(g), frames)) if !frames.is_empty() => seg_results.push((g, frames)),
                Ok(_) => {}
                Err(e)
                    if e.downcast_ref::<std::io::Error>()
                        .is_some_and(|ioe| ioe.kind() == std::io::ErrorKind::NotFound) => {}
                Err(e) => return Err(e),
            }
        }
        seg_results.sort_by_key(|(g, _)| *g);
        for (_, frames) in seg_results {
            all.extend(frames);
        }
    }
    Ok(all)
}

/// Depth-1 adaptive group-commit worker using explicit-offset `write_all_at` + optional
/// `sync_data` (`fdatasync`), rotating across pre-zeroed 64 MiB ring segments.
fn pwrite_worker_loop(
    mut file: File,
    mut offset: u64,
    initial_generation: u32,
    sync_policy: SyncPolicy,
    direct: bool,
    mut ring: SegmentRing,
    rx: Receiver<WriteReq>,
) {
    #[cfg(not(unix))]
    use std::io::{Seek, SeekFrom};
    #[cfg(unix)]
    use std::os::unix::fs::FileExt;

    let mut segment_base_offset: u64 = 0;
    let mut generation: u32 = initial_generation;
    let mut poisoned_err: Option<String> = None;
    let mut batch: Vec<WriteReq> = Vec::with_capacity(MAX_GROUP_COMMIT_REQS);
    let mut rel_offsets: Vec<u64> = Vec::with_capacity(MAX_GROUP_COMMIT_REQS);
    let mut write_buf = AlignedBuf::with_capacity(256 * 1024);

    while let Ok(first) = rx.recv() {
        let received_at = Instant::now();
        batch.clear();
        let mut drained_bytes = first.data.len();
        batch.push(first);
        while batch.len() < MAX_GROUP_COMMIT_REQS && drained_bytes < MAX_GROUP_COMMIT_BYTES {
            match rx.try_recv() {
                Ok(req) => {
                    drained_bytes += req.data.len();
                    batch.push(req);
                }
                Err(_) => break,
            }
        }
        if let Some(ref msg) = poisoned_err {
            for req in batch.drain(..) {
                let _ = req.ack.send(Err(anyhow::anyhow!("{msg}")));
            }
            continue;
        }
        let batch_size = batch.len();
        let io_start = Instant::now();
        let est_len: u64 = batch
            .iter()
            .map(|r| (WAL_FRAME_HEADER_LEN + r.data.len()) as u64)
            .sum::<u64>()
            .div_ceil(AlignedBuf::ALIGN as u64)
            * AlignedBuf::ALIGN as u64;
        if offset > 0
            && offset + est_len > WAL_SEGMENT_BYTES
            && let Ok(next_file) = ring.next_segment()
        {
            let old_file = std::mem::replace(&mut file, next_file);
            ring.recycle(old_file);
            segment_base_offset += offset;
            offset = 0;
            generation = generation.wrapping_add(1).max(1);
        }
        rel_offsets.clear();
        write_buf.clear();
        let mut rel = 0u64;
        for req in &batch {
            rel_offsets.push(rel);
            let frame_len = append_wal_frame(&mut write_buf, generation, &req.data);
            rel += frame_len as u64;
        }
        if direct {
            write_buf.pad_to_sector();
        }
        let write_len = write_buf.len() as u64;
        let write_start = offset;
        #[cfg(unix)]
        let write_res = file.write_all_at(write_buf.as_slice(), write_start);
        #[cfg(not(unix))]
        let write_res = file
            .seek(SeekFrom::Start(write_start))
            .and_then(|_| file.write_all(write_buf.as_slice()));
        let io_err = write_res
            .and_then(|()| match sync_policy {
                SyncPolicy::EveryBatch => file.sync_data(),
                SyncPolicy::DirectSync if !direct => file.sync_data(),
                SyncPolicy::DirectSync | SyncPolicy::OsBuffered => Ok(()),
            })
            .err()
            .map(|e| format!("WAL write error: {e}"));
        if io_err.is_none() {
            offset += write_len;
            if offset >= WAL_SEGMENT_BYTES / 2 {
                ring.maybe_prefetch();
            }
        } else {
            poisoned_err = io_err.clone();
        }
        let io_ns = io_start.elapsed().as_nanos() as u64;

        for (req, rel_off) in batch.drain(..).zip(rel_offsets.iter().copied()) {
            let entry_offset = segment_base_offset + write_start + rel_off;
            let handoff_ns = received_at
                .saturating_duration_since(req.submitted_at)
                .as_nanos() as u64;
            let res = match &io_err {
                None => Ok(WalAppendResult {
                    wal_offset: entry_offset,
                    handoff_ns,
                    io_ns,
                    group_batch_size: batch_size,
                }),
                Some(msg) => Err(anyhow::anyhow!("{msg}")),
            };
            let _ = req.ack.send(res);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wal_append_works_across_modes() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-wal-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        for (name, mode) in [
            ("null", WalMode::Null),
            ("pwritev", WalMode::Pwritev),
            ("auto", WalMode::Auto),
        ] {
            let wal = WalBackend::open(dir.join(format!("{name}.wal")), mode)?;
            let r1 = wal.append(Bytes::from_static(b"hello-borges")).await?;
            let r2 = wal.append(Bytes::from_static(b"second-batch")).await?;
            assert_eq!(r1.wal_offset, 0);
            if mode == WalMode::Null {
                assert_eq!(r2.wal_offset, 12);
            } else {
                assert_eq!(r2.wal_offset, (WAL_FRAME_HEADER_LEN + 12) as u64);
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn wal_recovery_stops_cleanly_at_torn_write() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-wal-rec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("rec.wal");
        {
            let wal = WalBackend::open(&path, WalMode::Pwritev)?;
            wal.append(Bytes::from_static(b"batch-one")).await?;
            wal.append(Bytes::from_static(b"batch-two")).await?;
            wal.append(Bytes::from_static(b"batch-three")).await?;
        }
        let mut raw = std::fs::read(&path)?;
        let third_frame_payload_byte = (WAL_FRAME_HEADER_LEN + 9) * 2 + WAL_FRAME_HEADER_LEN + 2;
        raw[third_frame_payload_byte] ^= 0xFF;
        std::fs::write(&path, raw)?;

        let recovered = recover_wal_frames(&path)?;
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0], Bytes::from_static(b"batch-one"));
        assert_eq!(recovered[1], Bytes::from_static(b"batch-two"));

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn wal_exhaustive_byte_prefix_truncation_and_single_byte_corruption() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-wal-trunc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let orig_path = dir.join("orig.wal");
        let payloads: Vec<Bytes> = (0..6)
            .map(|i| Bytes::from(format!("borges-wal-record-{i:02}-payload-data")))
            .collect();
        {
            let wal = WalBackend::open(&orig_path, WalMode::Pwritev)?;
            for p in &payloads {
                wal.append(p.clone()).await?;
            }
        }
        let full_bytes = std::fs::read(&orig_path)?;
        assert_eq!(recover_wal_frames(&orig_path)?, payloads);

        let active_end = full_bytes
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |i| (i + 1 + WAL_FRAME_HEADER_LEN).min(full_bytes.len()));

        let trunc_path = dir.join("trunc.wal");
        let mut max_prefix_seen = 0usize;
        for cut in 0..=active_end {
            std::fs::write(&trunc_path, &full_bytes[..cut])?;
            let rec = recover_wal_frames(&trunc_path)?;
            assert!(rec.len() <= payloads.len());
            assert_eq!(rec.as_slice(), &payloads[..rec.len()]);
            max_prefix_seen = max_prefix_seen.max(rec.len());
        }
        assert_eq!(max_prefix_seen, payloads.len());

        let magic_le = WAL_FRAME_MAGIC.to_le_bytes();
        let frame_starts: Vec<usize> = full_bytes[..active_end]
            .windows(4)
            .enumerate()
            .filter_map(|(i, w)| (w == magic_le).then_some(i))
            .collect();
        assert_eq!(frame_starts.len(), payloads.len());
        let frame3_start = frame_starts[3];
        let frame3_end = frame3_start + WAL_FRAME_HEADER_LEN + payloads[3].len();
        let corrupt_path = dir.join("corrupt.wal");
        for pos in frame3_start..frame3_end {
            let mut mutated = full_bytes[..active_end].to_vec();
            mutated[pos] ^= 0x5A;
            std::fs::write(&corrupt_path, &mutated)?;
            let rec = recover_wal_frames(&corrupt_path)?;
            assert_eq!(rec.as_slice(), &payloads[..3]);
        }

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn wal_recovery_handles_sector_padding_generation_wrap_and_exact_eof() -> Result<()> {
        let dir =
            std::env::temp_dir().join(format!("borges-wal-mutant-kill-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;

        let p1 = b"first-sector-frame";
        let p2 = b"second-sector-frame";
        let p3 = b"stale-old-generation";

        let mut buf = AlignedBuf::with_capacity(AlignedBuf::ALIGN * 2);
        append_wal_frame(&mut buf, 2, p1);
        buf.pad_to_sector();
        assert_eq!(buf.len(), AlignedBuf::ALIGN);
        append_wal_frame(&mut buf, 2, p2);
        let exact_eof_len = buf.len();
        append_wal_frame(&mut buf, 1, p3);

        let path = dir.join("sector_and_gen.wal");
        std::fs::write(&path, buf.as_slice())?;
        assert_eq!(
            recover_wal_frames(&path)?,
            vec![Bytes::from_static(p1), Bytes::from_static(p2)]
        );

        let exact_path = dir.join("exact_eof.wal");
        std::fs::write(&exact_path, &buf.as_slice()[..exact_eof_len])?;
        assert_eq!(
            recover_wal_frames(&exact_path)?,
            vec![Bytes::from_static(p1), Bytes::from_static(p2)]
        );
        std::fs::write(&exact_path, &buf.as_slice()[..exact_eof_len - 1])?;
        assert_eq!(
            recover_wal_frames(&exact_path)?,
            vec![Bytes::from_static(p1)]
        );

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn wal_recovery_handles_1_to_3_byte_padding_and_never_skips_empty_sector() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-wal-pad13-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;

        for pad in [1usize, 2, 3, 4, 15, 16, 4079, 4095] {
            let total_before_pad = if pad + WAL_FRAME_HEADER_LEN <= AlignedBuf::ALIGN {
                AlignedBuf::ALIGN - pad
            } else {
                AlignedBuf::ALIGN * 2 - pad
            };
            let payload_len = total_before_pad - WAL_FRAME_HEADER_LEN;
            let p1 = vec![0xABu8; payload_len];
            let p2 = b"after-tight-padding".to_vec();
            let mut buf = AlignedBuf::with_capacity(AlignedBuf::ALIGN * 2);
            append_wal_frame(&mut buf, 5, &p1);
            assert_eq!(buf.len() % AlignedBuf::ALIGN, AlignedBuf::ALIGN - pad);
            buf.pad_to_sector();
            append_wal_frame(&mut buf, 5, &p2);

            let path = dir.join(format!("pad_{pad}.wal"));
            std::fs::write(&path, buf.as_slice())?;
            assert_eq!(
                recover_wal_frames(&path)?,
                vec![Bytes::from(p1), Bytes::from(p2)]
            );
        }

        let p_exact = vec![0xCDu8; AlignedBuf::ALIGN - WAL_FRAME_HEADER_LEN];
        let p_after_hole = b"must-not-resurrect-across-hole".to_vec();
        let mut hole_buf = AlignedBuf::with_capacity(AlignedBuf::ALIGN * 3);
        append_wal_frame(&mut hole_buf, 5, &p_exact);
        assert_eq!(hole_buf.len(), AlignedBuf::ALIGN);
        hole_buf.extend_from_slice(&[0u8; AlignedBuf::ALIGN]);
        append_wal_frame(&mut hole_buf, 5, &p_after_hole);

        let hole_path = dir.join("empty_sector_hole.wal");
        std::fs::write(&hole_path, hole_buf.as_slice())?;
        assert_eq!(recover_wal_frames(&hole_path)?, vec![Bytes::from(p_exact)]);

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn wal_recovery_reads_rotated_segments_in_gen_order_and_bumps_gen_on_restart()
    -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-wal-segrec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let base = dir.join("broker.wal");

        let mut b_base = AlignedBuf::with_capacity(4096);
        append_wal_frame(&mut b_base, 3, b"gen3-newer");
        std::fs::write(&base, b_base.as_slice())?;

        let seg1 = dir.join("broker.wal.seg000001");
        let mut b_seg1 = AlignedBuf::with_capacity(4096);
        append_wal_frame(&mut b_seg1, 2, b"gen2-older");
        std::fs::write(&seg1, b_seg1.as_slice())?;

        assert_eq!(
            recover_all_shard_frames(&base, 1)?,
            vec![
                Bytes::from_static(b"gen2-older"),
                Bytes::from_static(b"gen3-newer"),
            ]
        );

        let mut old_two = AlignedBuf::with_capacity(4096);
        append_wal_frame(&mut old_two, 3, b"old-frame-A");
        append_wal_frame(&mut old_two, 3, b"old-frame-B");
        std::fs::write(&base, old_two.as_slice())?;
        let _ = std::fs::remove_file(&seg1);

        {
            let wal = WalBackend::open(&base, WalMode::Pwritev)?;
            wal.append(Bytes::from_static(b"new-frame-A")).await?;
        }
        assert_eq!(
            recover_wal_frames(&base)?,
            vec![Bytes::from_static(b"new-frame-A")]
        );

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn segment_ring_prefetches_and_recycles_cleanly() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("borges-wal-prefetch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let base = dir.join("broker.wal");
        let (f0, _, direct) = WalBackend::open_wal_file(&base, SyncPolicy::OsBuffered)?;
        let mut ring = SegmentRing::new(base.clone(), SyncPolicy::OsBuffered, direct, 2);

        ring.maybe_prefetch();
        assert!(ring.prefetch.is_some());
        // Second call while prefetch is in-flight is a no-op.
        ring.maybe_prefetch();
        let f1 = ring.next_segment()?;
        assert!(ring.prefetch.is_none());
        assert!(dir.join("broker.wal.seg000001").exists());

        // Once max_segments is reached, maybe_prefetch is a no-op and recycle works in O(1).
        ring.maybe_prefetch();
        assert!(ring.prefetch.is_none());
        ring.recycle(f0);
        let recycled = ring.next_segment()?;
        ring.recycle(f1);
        drop(recycled);

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
