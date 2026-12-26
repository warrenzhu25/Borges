//! Pluggable `WalBackend` implementing Option A:
//! - Main runtime stays pure Tokio (zero dual-runtime bridge).
//! - Local WAL runs on a dedicated OS thread using `io-uring` directly (group commit),
//!   automatically probing kernel/seccomp support and falling back to `pwritev` + `fdatasync`.
//! - `NullWal` provides a zero-disk baseline for measuring pure protocol/broker overhead.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use anyhow::{Context, Result};
use bytes::Bytes;
use crossbeam_channel::{Receiver, Sender};
use tokio::sync::oneshot;
use tracing::{info, warn};

/// Result of a durable WAL append, including breakdown timings to validate Option A.
#[derive(Debug, Clone, Copy)]
pub struct WalAppendResult {
    /// Byte offset where this entry was written in the WAL file.
    pub wal_offset: u64,
    /// Time spent handing off from the Tokio task to the dedicated WAL OS thread (ns).
    pub handoff_ns: u64,
    /// Time spent inside the WAL OS thread performing write + fdatasync (ns).
    pub io_ns: u64,
    /// Number of requests coalesced into this group-commit batch.
    pub group_batch_size: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalMode {
    /// Auto-probe `io_uring` on Linux, gracefully fall back to `pwritev` if unavailable.
    Auto,
    /// Force `io_uring` (Linux only; fails if unavailable).
    IoUring,
    /// Force `pwritev` + `fdatasync` on a dedicated OS thread.
    Pwritev,
    /// Zero-disk null backend for pure protocol/broker benchmarking.
    Null,
}

/// Controls when the WAL worker issues `fdatasync` on flushed group-commit batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    /// Strict durability: `fdatasync` every group-commit batch before returning ACK.
    #[default]
    EveryBatch,
    /// Strict durability via `O_DIRECT | O_DSYNC` with 4 KiB sector-aligned writes
    /// (bypasses Linux Page Cache & buffered writeback barriers, matching Redpanda's NVMe path).
    DirectSync,
    /// OS-buffered: write to kernel page cache without per-batch `fdatasync`
    /// (matches Apache Kafka's default broker durability setting for fair comparison).
    OsBuffered,
}

/// 4 KiB page-aligned reusable buffer for `O_DIRECT` DMA writes.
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

    /// Zero-pads the tail up to the next 4 KiB sector boundary for `O_DIRECT`.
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

    fn as_ptr(&self) -> *const u8 {
        self.ptr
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

/// Threshold separating the low-latency small-batch WAL lanes from the jumbo WAL lane.
const JUMBO_LANE_THRESHOLD_BYTES: usize = 64 * 1024;
/// Maximum number of requests coalesced into a single WAL group-commit flush.
const MAX_GROUP_COMMIT_REQS: usize = 512;
/// Maximum byte payload coalesced into a single WAL group-commit flush.
const MAX_GROUP_COMMIT_BYTES: usize = 2 * 1024 * 1024;
/// Fixed size of each preallocated / pre-zeroed WAL segment file (64 MiB).
/// Rotating across a fixed ring of pre-zeroed segments eliminates both ext4
/// file-growth stalls and steady-state background zeroing write amplification.
const WAL_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// Background pre-allocator and ring recycler for 64 MiB WAL segments.
/// Pre-zeros up to `ring_segments` segments once, then recycles rotated files
/// in-place with zero additional zeroing (crash-safe via per-frame `generation` tags).
struct RollingSegmentPool {
    ready_rx: Receiver<File>,
    recycle_tx: Sender<File>,
}

impl RollingSegmentPool {
    fn spawn(
        base_path: PathBuf,
        sync_policy: SyncPolicy,
        direct_enabled: bool,
        ring_segments: u64,
    ) -> Self {
        let cap = ring_segments.max(2) as usize;
        let (ready_tx, ready_rx) = crossbeam_channel::bounded::<File>(cap);
        let (recycle_tx, recycle_rx) = crossbeam_channel::bounded::<File>(cap);
        let _ = std::thread::Builder::new()
            .name("borges-wal-segpool".into())
            .spawn(move || {
                // Phase 1: pre-zero remaining ring segments (1..ring_segments).
                for seg_idx in 1..ring_segments.max(2) {
                    let mut p = base_path.as_os_str().to_os_string();
                    p.push(format!(".seg{seg_idx:06}"));
                    let seg_path = PathBuf::from(p);
                    let existed_before = seg_path.exists();
                    match WalBackend::open_wal_file_with_direct(
                        &seg_path,
                        sync_policy,
                        direct_enabled,
                    ) {
                        Ok(file) => {
                            if ready_tx.send(file).is_err() {
                                if !existed_before {
                                    let _ = std::fs::remove_file(&seg_path);
                                }
                                return;
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, path = %seg_path.display(), "WAL segment pre-allocation failed");
                            return;
                        }
                    }
                }
                // Phase 2: recycle already-written segments in a zero-WAF ring!
                while let Ok(old_file) = recycle_rx.recv() {
                    if ready_tx.send(old_file).is_err() {
                        break;
                    }
                }
            });
        Self {
            ready_rx,
            recycle_tx,
        }
    }

    fn next_segment(&self) -> Result<File> {
        self.ready_rx
            .recv()
            .map_err(|_| anyhow::anyhow!("WAL rolling segment pool stopped"))
    }

    fn recycle(&self, old_file: File) {
        let _ = self.recycle_tx.try_send(old_file);
    }
}

#[derive(Clone)]
enum WalInner {
    Null(Arc<AtomicU64>),
    /// Sharded dual-lane threaded WAL: `N` independent small-batch OS threads (each owning
    /// its own WAL file) + 1 isolated jumbo-batch OS thread (`> 64 KiB`).
    Threaded {
        name: &'static str,
        small_shards: Arc<Vec<Sender<WriteReq>>>,
        jumbo_tx: Sender<WriteReq>,
        rr_counter: Arc<AtomicU64>,
    },
}

impl WalBackend {
    /// Opens a `WalBackend` at `path` with default `SyncPolicy::EveryBatch` and 1 small shard.
    pub fn open(path: impl AsRef<Path>, mode: WalMode) -> Result<Self> {
        Self::open_with_options(path, mode, SyncPolicy::EveryBatch, 1)
    }

    /// Opens a `WalBackend` with configurable `sync_policy` and `small_shards` count.
    /// Every shard has its own dedicated OS thread and its own WAL file (single-writer-per-file).
    pub fn open_with_options(
        path: impl AsRef<Path>,
        mode: WalMode,
        sync_policy: SyncPolicy,
        small_shards: usize,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let shards = small_shards.max(1);
        match mode {
            WalMode::Null => {
                info!("WAL backend: null (in-memory baseline)");
                Ok(Self {
                    inner: WalInner::Null(Arc::new(AtomicU64::new(0))),
                })
            }
            WalMode::Pwritev => Self::spawn_pwritev(path, sync_policy, shards),
            WalMode::IoUring => Self::spawn_io_uring(path, sync_policy, shards),
            WalMode::Auto => {
                #[cfg(target_os = "linux")]
                {
                    match Self::spawn_io_uring(path.clone(), sync_policy, shards) {
                        Ok(wal) => Ok(wal),
                        Err(err) => {
                            warn!("io_uring unavailable ({err:#}); falling back to pwritev WAL");
                            Self::spawn_pwritev(path, sync_policy, shards)
                        }
                    }
                }
                #[cfg(not(target_os = "linux"))]
                {
                    Self::spawn_pwritev(path, sync_policy, shards)
                }
            }
        }
    }

    pub fn backend_name(&self) -> &'static str {
        match &self.inner {
            WalInner::Null(_) => "null",
            WalInner::Threaded { name, .. } => name,
        }
    }

    /// Appends `data` to the WAL (routed by optional `shard_hint`) and awaits completion.
    pub async fn append(&self, data: Bytes) -> Result<WalAppendResult> {
        self.append_sharded(None, data).await
    }

    /// Appends `data` to a specific WAL shard (`shard_hint % num_shards`), keeping
    /// all writes for the same partition on the same WAL file & OS thread.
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
            WalInner::Threaded {
                small_shards,
                jumbo_tx,
                rr_counter,
                ..
            } => {
                let (ack_tx, ack_rx) = oneshot::channel();
                let is_jumbo = data.len() > JUMBO_LANE_THRESHOLD_BYTES;
                let req = WriteReq {
                    data,
                    submitted_at: Instant::now(),
                    ack: ack_tx,
                };
                let tx = if is_jumbo {
                    jumbo_tx
                } else {
                    let idx = match shard_hint {
                        Some(h) => h % small_shards.len(),
                        None => {
                            (rr_counter.fetch_add(1, Ordering::Relaxed) as usize)
                                % small_shards.len()
                        }
                    };
                    &small_shards[idx]
                };
                tx.send(req)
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
        if let Some(parent) = path.parent() {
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
                // Fallback if filesystem (e.g. tmpfs) rejects O_DIRECT.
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
        // Preallocate 64 MiB on fresh WAL files so `fdatasync` / `O_DIRECT` avoids ext4
        // extent/size metadata journal flushes on every append.
        // For `DirectSync`, pre-zeroing converts ext4 unwritten extents into written extents
        // up-front, giving ~3.2x higher durable O_DIRECT|O_DSYNC throughput (11 -> 36+ MiB/s).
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
                    // Best-effort fallocate; ignore if filesystem doesn't support it.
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

    fn jumbo_path(path: &Path) -> PathBuf {
        let mut p = path.as_os_str().to_os_string();
        p.push(".jumbo");
        PathBuf::from(p)
    }

    fn spawn_pwritev(path: PathBuf, sync_policy: SyncPolicy, shards: usize) -> Result<Self> {
        let ring_per_shard = (8 / shards.max(1) as u64).clamp(2, 4);
        let mut small_shards = Vec::with_capacity(shards);
        for s in 0..shards {
            let spath = Self::shard_path(&path, s);
            let initial_gen = next_generation_for_lane(&spath);
            let (file, off, direct) = Self::open_wal_file(&spath, sync_policy)?;
            let pool = RollingSegmentPool::spawn(spath, sync_policy, direct, ring_per_shard);
            let (tx, rx) = crossbeam_channel::bounded::<WriteReq>(4096);
            std::thread::Builder::new()
                .name(format!("borges-wal-pwritev-s{s}"))
                .spawn(move || {
                    pwritev_worker_loop(file, off, initial_gen, sync_policy, direct, pool, rx)
                })?;
            small_shards.push(tx);
        }
        let jpath = Self::jumbo_path(&path);
        let jumbo_gen = next_generation_for_lane(&jpath);
        let (jumbo_file, jumbo_off, jumbo_direct) = Self::open_wal_file(&jpath, sync_policy)?;
        let jumbo_pool = RollingSegmentPool::spawn(jpath, sync_policy, jumbo_direct, 2);
        let (jumbo_tx, jumbo_rx) = crossbeam_channel::bounded::<WriteReq>(1024);
        std::thread::Builder::new()
            .name("borges-wal-pwritev-jumbo".into())
            .spawn(move || {
                pwritev_worker_loop(
                    jumbo_file,
                    jumbo_off,
                    jumbo_gen,
                    sync_policy,
                    jumbo_direct,
                    jumbo_pool,
                    jumbo_rx,
                )
            })?;
        info!(
            path = %path.display(),
            shards,
            ?sync_policy,
            "WAL backend: sharded dual-lane pwritev"
        );
        Ok(Self {
            inner: WalInner::Threaded {
                name: "pwritev",
                small_shards: Arc::new(small_shards),
                jumbo_tx,
                rr_counter: Arc::new(AtomicU64::new(0)),
            },
        })
    }

    #[cfg(target_os = "linux")]
    fn spawn_io_uring(path: PathBuf, sync_policy: SyncPolicy, shards: usize) -> Result<Self> {
        let mut rings = Vec::with_capacity(shards);
        for _ in 0..shards {
            rings.push(
                io_uring::IoUring::new(256)
                    .context("io_uring_setup failed (kernel/seccomp restriction)")?,
            );
        }
        let jumbo_ring =
            io_uring::IoUring::new(64).context("io_uring_setup failed for jumbo WAL lane")?;

        let ring_per_shard = (8 / shards.max(1) as u64).clamp(2, 4);
        let mut small_shards = Vec::with_capacity(shards);
        for (s, ring) in rings.into_iter().enumerate() {
            let spath = Self::shard_path(&path, s);
            let initial_gen = next_generation_for_lane(&spath);
            let (file, off, direct) = Self::open_wal_file(&spath, sync_policy)?;
            let pool = RollingSegmentPool::spawn(spath, sync_policy, direct, ring_per_shard);
            let (tx, rx) = crossbeam_channel::bounded::<WriteReq>(4096);
            std::thread::Builder::new()
                .name(format!("borges-wal-iouring-s{s}"))
                .spawn(move || {
                    io_uring_worker_loop(
                        ring,
                        file,
                        off,
                        initial_gen,
                        sync_policy,
                        direct,
                        pool,
                        rx,
                    )
                })?;
            small_shards.push(tx);
        }
        let jpath = Self::jumbo_path(&path);
        let jumbo_gen = next_generation_for_lane(&jpath);
        let (jumbo_file, jumbo_off, jumbo_direct) = Self::open_wal_file(&jpath, sync_policy)?;
        let jumbo_pool = RollingSegmentPool::spawn(jpath, sync_policy, jumbo_direct, 2);
        let (jumbo_tx, jumbo_rx) = crossbeam_channel::bounded::<WriteReq>(1024);
        std::thread::Builder::new()
            .name("borges-wal-iouring-jumbo".into())
            .spawn(move || {
                io_uring_worker_loop(
                    jumbo_ring,
                    jumbo_file,
                    jumbo_off,
                    jumbo_gen,
                    sync_policy,
                    jumbo_direct,
                    jumbo_pool,
                    jumbo_rx,
                )
            })?;
        info!(
            path = %path.display(),
            shards,
            ?sync_policy,
            "WAL backend: sharded dual-lane io_uring"
        );
        Ok(Self {
            inner: WalInner::Threaded {
                name: "io_uring",
                small_shards: Arc::new(small_shards),
                jumbo_tx,
                rr_counter: Arc::new(AtomicU64::new(0)),
            },
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn spawn_io_uring(_path: PathBuf, _sync_policy: SyncPolicy, _shards: usize) -> Result<Self> {
        anyhow::bail!("io_uring is only supported on Linux")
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

/// Same as [`recover_wal_frames`], also returning the segment's generation tag (if any valid
/// frame was found) so multi-segment recovery can replay rotated `.seg*` files in order.
fn recover_wal_frames_with_gen(path: impl AsRef<Path>) -> Result<(Option<u32>, Vec<Bytes>)> {
    let data = std::fs::read(path.as_ref())
        .with_context(|| format!("reading WAL file {}", path.as_ref().display()))?;
    let mut frames = Vec::new();
    let mut expected_gen: Option<u32> = None;
    let mut pos = 0usize;
    while pos < data.len() {
        // In `O_DIRECT` mode, each flushed batch is zero-padded to the next 4 KiB boundary.
        // Only skip when strictly inside a 4 KiB unit (`rem < ALIGN`) and every remaining
        // padding byte up to the next boundary is zero — this correctly handles 1–3 byte
        // tail padding without ever skipping over an entire empty/unflushed 4 KiB sector.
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
            Some(g) if frame_gen != g => {
                // Encountered older data from a previous ring-buffer wraparound: stop cleanly.
                break;
            }
            _ => {}
        }
        let Some(end) = pos
            .checked_add(WAL_FRAME_HEADER_LEN)
            .and_then(|x| x.checked_add(len))
        else {
            break;
        };
        if end > data.len() {
            // Torn write at tail: stop cleanly.
            break;
        }
        let payload = &data[pos + WAL_FRAME_HEADER_LEN..end];
        let computed = crc32c::crc32c_append(crc32c::crc32c(&gen_bytes), payload);
        if computed != expected_crc {
            // Corrupt/torn payload: stop cleanly.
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
/// all shard files (`.s1`..`.s{N-1}`), the jumbo lane (`.jumbo`), and all rotated
/// `.seg*` segment files (sorted by generation per lane). Missing files are skipped cleanly.
pub fn recover_all_shard_frames(base_path: impl AsRef<Path>, shards: usize) -> Result<Vec<Bytes>> {
    let base = base_path.as_ref();
    let mut lanes = Vec::with_capacity(shards.max(1) + 1);
    for s in 0..shards.max(1) {
        lanes.push(WalBackend::shard_path(base, s));
    }
    lanes.push(WalBackend::jumbo_path(base));

    let mut all = Vec::new();
    for lane in lanes {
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

/// Group-commit worker using a single coalesced `write_all` + optional `sync_data` (`fdatasync`).
fn pwritev_worker_loop(
    mut file: File,
    mut offset: u64,
    initial_generation: u32,
    sync_policy: SyncPolicy,
    direct: bool,
    pool: RollingSegmentPool,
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
            && let Ok(next_file) = pool.next_segment()
        {
            let old_file = std::mem::replace(&mut file, next_file);
            pool.recycle(old_file);
            segment_base_offset += offset;
            offset = 0;
            generation = generation.wrapping_add(1).max(1);
        }
        let mut rel_offsets = Vec::with_capacity(batch_size);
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
            .map(|e| format!("WAL pwritev error: {e}"));
        if io_err.is_none() {
            offset += write_len;
        } else {
            poisoned_err = io_err.clone();
        }
        let io_ns = io_start.elapsed().as_nanos() as u64;

        for (req, rel_off) in batch.drain(..).zip(rel_offsets) {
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

/// Group-commit worker using `io-uring` directly on a dedicated OS thread.
/// Supports up to `MAX_IN_FLIGHT_IOS` pipelined group-commit writes in flight
/// simultaneously (for `DirectSync` / `OsBuffered`) and rotates across a
/// background-preallocated 64 MiB `RollingSegmentPool` to prevent ext4 grow stalls.
#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn io_uring_worker_loop(
    mut ring: io_uring::IoUring,
    mut file: File,
    mut offset: u64,
    initial_generation: u32,
    sync_policy: SyncPolicy,
    direct: bool,
    pool: RollingSegmentPool,
    rx: Receiver<WriteReq>,
) {
    use io_uring::{opcode, squeue, types};

    struct IoSlot {
        buf: AlignedBuf,
        reqs: Vec<(WriteReq, u64)>,
        received_at: Instant,
        io_start: Instant,
        seq: u64,
        expected_write_len: u32,
        in_flight: bool,
        completed: bool,
        pending_cqes: usize,
        err: Option<String>,
    }

    fn reap_ready_cqes(
        ring: &mut io_uring::IoUring,
        slots: &mut [IoSlot],
        in_flight_count: &mut usize,
        next_ack_seq: &mut u64,
        poisoned_err: &mut Option<String>,
    ) {
        for cqe in ring.completion() {
            let raw_ud = cqe.user_data();
            let slot_idx = (raw_ud >> 1) as usize;
            let is_fsync = (raw_ud & 1) == 1;
            if slot_idx >= slots.len() {
                continue;
            }
            let slot = &mut slots[slot_idx];
            if slot.err.is_none() {
                let res = cqe.result();
                if res < 0 {
                    slot.err = Some(format!(
                        "io_uring {} error (slot={slot_idx}): errno {}",
                        if is_fsync { "fsync" } else { "write" },
                        -res
                    ));
                } else if !is_fsync && (res as u32) != slot.expected_write_len {
                    slot.err = Some(format!(
                        "io_uring short write (slot={slot_idx}): wrote {} of {} bytes",
                        res, slot.expected_write_len
                    ));
                } else if is_fsync && res != 0 {
                    slot.err = Some(format!(
                        "io_uring unexpected fsync result (slot={slot_idx}): {res}"
                    ));
                }
            }
            slot.pending_cqes = slot.pending_cqes.saturating_sub(1);
            if slot.pending_cqes == 0 && slot.in_flight {
                slot.completed = true;
            }
        }
        // Strictly acknowledge completed slots in submission order (`next_ack_seq`)
        // so a later write is NEVER acknowledged before an earlier write is durable.
        while let Some(idx) = slots
            .iter()
            .position(|s| s.in_flight && s.completed && s.seq == *next_ack_seq)
        {
            let slot = &mut slots[idx];
            slot.in_flight = false;
            slot.completed = false;
            *in_flight_count -= 1;
            *next_ack_seq += 1;
            let io_ns = slot.io_start.elapsed().as_nanos() as u64;
            let batch_size = slot.reqs.len();
            let received_at = slot.received_at;
            let err = match (slot.err.take(), poisoned_err.as_ref()) {
                (Some(e), _) => {
                    *poisoned_err = Some(e.clone());
                    Some(e)
                }
                (None, Some(pe)) => Some(pe.clone()),
                (None, None) => None,
            };
            for (req, entry_offset) in slot.reqs.drain(..) {
                let handoff_ns = received_at
                    .saturating_duration_since(req.submitted_at)
                    .as_nanos() as u64;
                let res = match &err {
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

    const MAX_IN_FLIGHT_IOS: usize = 4;
    let mut fd = types::Fd(file.as_raw_fd());
    let mut segment_base_offset: u64 = 0;
    let mut generation: u32 = initial_generation;
    let mut next_submit_seq: u64 = 0;
    let mut next_ack_seq: u64 = 0;
    let mut poisoned_err: Option<String> = None;
    let want_sync =
        sync_policy == SyncPolicy::EveryBatch || (sync_policy == SyncPolicy::DirectSync && !direct);
    // For linked Write+Fsync (`EveryBatch`), keep QD=1 so fsync ordering is trivial;
    // for `DirectSync` (`O_DIRECT|O_DSYNC`) and `OsBuffered`, pipeline up to 4 writes.
    let max_qd = if want_sync { 1 } else { MAX_IN_FLIGHT_IOS };

    let mut slots: Vec<IoSlot> = (0..max_qd)
        .map(|_| IoSlot {
            buf: AlignedBuf::with_capacity(256 * 1024),
            reqs: Vec::with_capacity(MAX_GROUP_COMMIT_REQS),
            received_at: Instant::now(),
            io_start: Instant::now(),
            seq: 0,
            expected_write_len: 0,
            in_flight: false,
            completed: false,
            pending_cqes: 0,
            err: None,
        })
        .collect();
    let mut in_flight_count = 0usize;
    let mut channel_closed = false;

    loop {
        // 1. Fill free I/O slots from channel (block only when nothing is in flight).
        while in_flight_count < max_qd && !channel_closed {
            let first = if in_flight_count == 0 {
                match rx.recv() {
                    Ok(r) => r,
                    Err(_) => {
                        channel_closed = true;
                        break;
                    }
                }
            } else {
                match rx.try_recv() {
                    Ok(r) => r,
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        channel_closed = true;
                        break;
                    }
                }
            };
            let batch_received_at = Instant::now();

            let mut raw_reqs: Vec<WriteReq> = Vec::with_capacity(64);
            let mut drained_bytes = first.data.len();
            raw_reqs.push(first);
            while raw_reqs.len() < MAX_GROUP_COMMIT_REQS && drained_bytes < MAX_GROUP_COMMIT_BYTES {
                match rx.try_recv() {
                    Ok(req) => {
                        drained_bytes += req.data.len();
                        raw_reqs.push(req);
                    }
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        channel_closed = true;
                        break;
                    }
                }
            }
            if let Some(ref msg) = poisoned_err {
                for req in raw_reqs {
                    let _ = req.ack.send(Err(anyhow::anyhow!("{msg}")));
                }
                continue;
            }
            let slot_idx = slots.iter().position(|s| !s.in_flight).unwrap();
            let est_write_len = raw_reqs
                .iter()
                .map(|r| (WAL_FRAME_HEADER_LEN + r.data.len()) as u64)
                .sum::<u64>()
                .div_ceil(AlignedBuf::ALIGN as u64)
                * AlignedBuf::ALIGN as u64;

            // Rotate to next recycled/pre-zeroed 64 MiB segment BEFORE exceeding WAL_SEGMENT_BYTES.
            // Drain all in-flight I/Os on the current `fd` first so the kernel never sees a closed fd.
            if offset > 0 && offset + est_write_len > WAL_SEGMENT_BYTES {
                let mut drain_ok = true;
                while in_flight_count > 0 {
                    match ring.submit_and_wait(1) {
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            let msg = format!("io_uring drain before rotation failed: {e}");
                            poisoned_err = Some(msg);
                            drain_ok = false;
                            break;
                        }
                    }
                    reap_ready_cqes(
                        &mut ring,
                        &mut slots,
                        &mut in_flight_count,
                        &mut next_ack_seq,
                        &mut poisoned_err,
                    );
                }
                if !drain_ok || poisoned_err.is_some() {
                    let msg = poisoned_err
                        .clone()
                        .unwrap_or_else(|| "WAL lane poisoned during rotation".into());
                    for req in raw_reqs {
                        let _ = req.ack.send(Err(anyhow::anyhow!("{msg}")));
                    }
                    continue;
                }
                if let Ok(next_file) = pool.next_segment() {
                    let old_file = std::mem::replace(&mut file, next_file);
                    pool.recycle(old_file);
                    segment_base_offset += offset;
                    offset = 0;
                    generation = generation.wrapping_add(1).max(1);
                    fd = types::Fd(file.as_raw_fd());
                }
            }

            let write_len = {
                let slot = &mut slots[slot_idx];
                slot.received_at = batch_received_at;
                slot.reqs.clear();
                slot.buf.clear();
                slot.err = None;

                let mut rel_off = 0u64;
                for req in raw_reqs {
                    let flen = append_wal_frame(&mut slot.buf, generation, &req.data);
                    slot.reqs.push((req, rel_off));
                    rel_off += flen as u64;
                }
                if direct {
                    slot.buf.pad_to_sector();
                }
                slot.buf.len() as u64
            };

            let write_start_offset = offset;
            let slot = &mut slots[slot_idx];
            for (_, off) in &mut slot.reqs {
                *off += segment_base_offset + write_start_offset;
            }
            slot.io_start = Instant::now();
            slot.expected_write_len = write_len as u32;
            let expected_cqes = if want_sync { 2 } else { 1 };
            let mut push_err: Option<String> = None;
            {
                let mut sq = ring.submission();
                if sq.capacity() - sq.len() < expected_cqes {
                    push_err = Some("io_uring submission queue full".into());
                } else {
                    let mut write_e =
                        opcode::Write::new(fd, slot.buf.as_ptr(), slot.expected_write_len)
                            .offset(write_start_offset)
                            .build()
                            .user_data((slot_idx as u64) << 1);
                    if want_sync {
                        write_e = write_e.flags(squeue::Flags::IO_LINK);
                    }
                    // SAFETY: `slot.buf` stays pinned inside `slots[slot_idx]` until all CQEs complete.
                    if unsafe { sq.push(&write_e) }.is_err() {
                        push_err = Some("io_uring submission queue full".into());
                    } else if want_sync {
                        let fsync_e = opcode::Fsync::new(fd)
                            .flags(types::FsyncFlags::DATASYNC)
                            .build()
                            .user_data(((slot_idx as u64) << 1) | 1);
                        if unsafe { sq.push(&fsync_e) }.is_err() {
                            push_err = Some("io_uring submission queue full on fsync".into());
                        }
                    }
                }
            }

            if let Some(msg) = push_err {
                for (req, _) in slot.reqs.drain(..) {
                    let _ = req.ack.send(Err(anyhow::anyhow!("{msg}")));
                }
            } else {
                offset += write_len;
                slot.seq = next_submit_seq;
                next_submit_seq += 1;
                slot.in_flight = true;
                slot.completed = false;
                slot.pending_cqes = expected_cqes;
                in_flight_count += 1;
                if let Err(e) = ring.submit() {
                    let msg = format!("io_uring submit failed: {e}");
                    poisoned_err = Some(msg.clone());
                    slot.err = Some(msg);
                }
            }
        }

        if in_flight_count == 0 {
            if channel_closed {
                break;
            }
            continue;
        }

        // 2. Wait for at least 1 CQE completion and reap all ready completions in strict FIFO order.
        if let Err(e) = ring.submit_and_wait(1) {
            if e.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            let msg = format!("io_uring submit_and_wait failed: {e}");
            poisoned_err = Some(msg.clone());
            for slot in &mut slots {
                if slot.in_flight {
                    slot.in_flight = false;
                    slot.completed = false;
                    slot.pending_cqes = 0;
                    for (req, _) in slot.reqs.drain(..) {
                        let _ = req.ack.send(Err(anyhow::anyhow!("{msg}")));
                    }
                }
            }
            in_flight_count = 0;
            next_ack_seq = next_submit_seq;
            continue;
        }

        reap_ready_cqes(
            &mut ring,
            &mut slots,
            &mut in_flight_count,
            &mut next_ack_seq,
            &mut poisoned_err,
        );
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
        // Corrupt the 3rd frame's payload to simulate a power-loss torn write.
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

    /// Exhaustive Mode B WAL byte-prefix truncation & single-byte corruption sweep:
    ///   1. Truncates a 6-record WAL at EVERY byte offset `0..file_len`, asserting recovery
    ///      never panics and always yields an exact, uncorrupted prefix `0..k`.
    ///   2. Flips a byte at every header/CRC/payload position in frame 3, asserting recovery
    ///      stops cleanly at frames `0..3` without returning corrupted bytes.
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

        // Trim pre-allocated trailing zero-padding so we test EVERY byte boundary across
        // all 6 written frames (headers, CRCs, payloads, and sector boundaries).
        let active_end = full_bytes
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |i| (i + 1 + WAL_FRAME_HEADER_LEN).min(full_bytes.len()));

        // 1. Every single byte-prefix truncation `0..=active_end`.
        let trunc_path = dir.join("trunc.wal");
        let mut max_prefix_seen = 0usize;
        for cut in 0..=active_end {
            std::fs::write(&trunc_path, &full_bytes[..cut])?;
            let rec = recover_wal_frames(&trunc_path)?;
            assert!(
                rec.len() <= payloads.len(),
                "cut={cut}: recovered more records than written"
            );
            assert_eq!(
                rec.as_slice(),
                &payloads[..rec.len()],
                "cut={cut}: recovered frames must be an exact uncorrupted prefix"
            );
            max_prefix_seen = max_prefix_seen.max(rec.len());
        }
        assert_eq!(max_prefix_seen, payloads.len());

        // 2. Single-byte bitflip across every byte of frame index 3 (header, CRC, and payload).
        // Locate frame 3's start by scanning for the 4th WAL_FRAME_MAGIC occurrence.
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
            assert_eq!(
                rec.as_slice(),
                &payloads[..3],
                "corrupt byte at pos={pos} (frame 3) must stop cleanly at prefix 0..3"
            );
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

        // 1. O_DIRECT sector-padded layout: frame 1 at offset 0 (gen=2), zero-padded to 4096,
        //    frame 2 at offset 4096 (gen=2), followed immediately by stale frame 3 (gen=1).
        let mut buf = AlignedBuf::with_capacity(AlignedBuf::ALIGN * 2);
        append_wal_frame(&mut buf, 2, p1);
        buf.pad_to_sector();
        assert_eq!(buf.len(), AlignedBuf::ALIGN);
        append_wal_frame(&mut buf, 2, p2);
        let exact_eof_len = buf.len();
        append_wal_frame(&mut buf, 1, p3);

        let path = dir.join("sector_and_gen.wal");
        std::fs::write(&path, buf.as_slice())?;
        let recovered = recover_wal_frames(&path)?;
        assert_eq!(
            recovered,
            vec![Bytes::from_static(p1), Bytes::from_static(p2)],
            "must skip 4KiB zero-pad to frame 2 and stop cleanly at stale generation=1"
        );

        // 2. Exact EOF boundary: `end == data.len()` MUST recover both frames;
        //    1 byte shorter (`end > data.len()`) MUST drop frame 2 cleanly.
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

        // 1. Test tail padding of 1, 2, 3, 4, 15, 16, 4079 (1B payload), and 4095 (2-sector) bytes.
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
            let rec = recover_wal_frames(&path)?;
            assert_eq!(
                rec,
                vec![Bytes::from(p1), Bytes::from(p2)],
                "failed to recover across {pad}-byte DirectSync tail padding"
            );
        }

        // 2. Empty 4 KiB sector hole at exact alignment boundary MUST stop recovery (no hole-skip!).
        let p_exact = vec![0xCDu8; AlignedBuf::ALIGN - WAL_FRAME_HEADER_LEN];
        let p_after_hole = b"must-not-resurrect-across-hole".to_vec();
        let mut hole_buf = AlignedBuf::with_capacity(AlignedBuf::ALIGN * 3);
        append_wal_frame(&mut hole_buf, 5, &p_exact);
        assert_eq!(hole_buf.len(), AlignedBuf::ALIGN);
        // Leave sector 1 (4096..8192) all zeros (simulating an unflushed/lost batch).
        hole_buf.extend_from_slice(&[0u8; AlignedBuf::ALIGN]);
        append_wal_frame(&mut hole_buf, 5, &p_after_hole);

        let hole_path = dir.join("empty_sector_hole.wal");
        std::fs::write(&hole_path, hole_buf.as_slice())?;
        let rec = recover_wal_frames(&hole_path)?;
        assert_eq!(
            rec,
            vec![Bytes::from(p_exact)],
            "recovery must stop at an empty 4 KiB sector boundary instead of skipping over a hole"
        );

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

        // 1. Simulate ring-rotated segments where base has gen=3 (wrapped) and .seg000001 has gen=2.
        let mut b_base = AlignedBuf::with_capacity(4096);
        append_wal_frame(&mut b_base, 3, b"gen3-newer");
        std::fs::write(&base, b_base.as_slice())?;

        let seg1 = dir.join("broker.wal.seg000001");
        let mut b_seg1 = AlignedBuf::with_capacity(4096);
        append_wal_frame(&mut b_seg1, 2, b"gen2-older");
        std::fs::write(&seg1, b_seg1.as_slice())?;

        let recovered = recover_all_shard_frames(&base, 1)?;
        assert_eq!(
            recovered,
            vec![
                Bytes::from_static(b"gen2-older"),
                Bytes::from_static(b"gen3-newer"),
            ],
            "rotated .seg* segments must be recovered and ordered by generation"
        );

        // 2. Reopen WAL over existing base file (gen=3) and write a single equal-length frame:
        //    next_generation_for_lane must bump to gen=4 so stale gen=3 frames behind it cannot resurrect.
        let mut old_two = AlignedBuf::with_capacity(4096);
        append_wal_frame(&mut old_two, 3, b"old-frame-A");
        append_wal_frame(&mut old_two, 3, b"old-frame-B");
        std::fs::write(&base, old_two.as_slice())?;
        let _ = std::fs::remove_file(&seg1);

        {
            let wal = WalBackend::open(&base, WalMode::Pwritev)?;
            wal.append(Bytes::from_static(b"new-frame-A")).await?;
        }
        let after_restart = recover_wal_frames(&base)?;
        assert_eq!(
            after_restart,
            vec![Bytes::from_static(b"new-frame-A")],
            "stale frame from prior incarnation must never resurrect after restart"
        );

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
