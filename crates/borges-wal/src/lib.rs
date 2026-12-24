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

#[derive(Clone)]
enum WalInner {
    Null(Arc<AtomicU64>),
    Threaded {
        name: &'static str,
        tx: Sender<WriteReq>,
    },
}

impl WalBackend {
    /// Opens a `WalBackend` at `path` according to `mode`.
    pub fn open(path: impl AsRef<Path>, mode: WalMode) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        match mode {
            WalMode::Null => {
                info!("WAL backend: null (in-memory baseline)");
                Ok(Self {
                    inner: WalInner::Null(Arc::new(AtomicU64::new(0))),
                })
            }
            WalMode::Pwritev => Self::spawn_pwritev(path),
            WalMode::IoUring => Self::spawn_io_uring(path),
            WalMode::Auto => {
                #[cfg(target_os = "linux")]
                {
                    match Self::spawn_io_uring(path.clone()) {
                        Ok(wal) => Ok(wal),
                        Err(err) => {
                            warn!("io_uring unavailable ({err:#}); falling back to pwritev WAL");
                            Self::spawn_pwritev(path)
                        }
                    }
                }
                #[cfg(not(target_os = "linux"))]
                {
                    Self::spawn_pwritev(path)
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

    /// Appends `data` durably to the WAL and awaits completion.
    pub async fn append(&self, data: Bytes) -> Result<WalAppendResult> {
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
            WalInner::Threaded { tx, .. } => {
                let (ack_tx, ack_rx) = oneshot::channel();
                let req = WriteReq {
                    data,
                    submitted_at: Instant::now(),
                    ack: ack_tx,
                };
                tx.send(req)
                    .map_err(|_| anyhow::anyhow!("WAL worker thread stopped"))?;
                ack_rx
                    .await
                    .map_err(|_| anyhow::anyhow!("WAL worker dropped ack channel"))?
            }
        }
    }

    fn open_wal_file(path: &Path) -> Result<(File, u64)> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .with_context(|| format!("opening WAL file {}", path.display()))?;
        let len = file.metadata()?.len();
        Ok((file, len))
    }

    fn spawn_pwritev(path: PathBuf) -> Result<Self> {
        let (file, initial_offset) = Self::open_wal_file(&path)?;
        let (tx, rx) = crossbeam_channel::bounded::<WriteReq>(4096);
        std::thread::Builder::new()
            .name("borges-wal-pwritev".into())
            .spawn(move || pwritev_worker_loop(file, initial_offset, rx))?;
        info!(path = %path.display(), "WAL backend: pwritev + fdatasync");
        Ok(Self {
            inner: WalInner::Threaded {
                name: "pwritev",
                tx,
            },
        })
    }

    #[cfg(target_os = "linux")]
    fn spawn_io_uring(path: PathBuf) -> Result<Self> {
        // Probe io_uring availability synchronously before spawning the worker
        // so `WalMode::Auto` can gracefully fall back to `pwritev`.
        let ring = io_uring::IoUring::new(256)
            .context("io_uring_setup failed (kernel/seccomp restriction)")?;
        let (file, initial_offset) = Self::open_wal_file(&path)?;
        let (tx, rx) = crossbeam_channel::bounded::<WriteReq>(4096);
        std::thread::Builder::new()
            .name("borges-wal-iouring".into())
            .spawn(move || io_uring_worker_loop(ring, file, initial_offset, rx))?;
        info!(path = %path.display(), "WAL backend: io_uring + fdatasync");
        Ok(Self {
            inner: WalInner::Threaded {
                name: "io_uring",
                tx,
            },
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn spawn_io_uring(_path: PathBuf) -> Result<Self> {
        anyhow::bail!("io_uring is only supported on Linux")
    }
}

/// Group-commit worker using standard `write_all` + `sync_data` (`fdatasync`).
fn pwritev_worker_loop(mut file: File, mut offset: u64, rx: Receiver<WriteReq>) {
    use std::io::{Seek, SeekFrom};
    if let Err(e) = file.seek(SeekFrom::Start(offset)) {
        warn!("WAL seek failed: {e}");
    }
    let mut batch: Vec<WriteReq> = Vec::with_capacity(64);
    while let Ok(first) = rx.recv() {
        let received_at = Instant::now();
        batch.clear();
        batch.push(first);
        while batch.len() < 64 {
            match rx.try_recv() {
                Ok(req) => batch.push(req),
                Err(_) => break,
            }
        }
        let batch_size = batch.len();
        let io_start = Instant::now();
        let mut offsets = Vec::with_capacity(batch_size);
        let mut io_err: Option<String> = None;

        for req in &batch {
            offsets.push(offset);
            if io_err.is_none() {
                if let Err(e) = file.write_all(&req.data) {
                    io_err = Some(e.to_string());
                } else {
                    offset += req.data.len() as u64;
                }
            }
        }
        if io_err.is_none()
            && let Err(e) = file.sync_data()
        {
            io_err = Some(e.to_string());
        }
        let io_ns = io_start.elapsed().as_nanos() as u64;

        for (req, entry_offset) in batch.drain(..).zip(offsets) {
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
                Some(msg) => Err(anyhow::anyhow!("WAL pwritev error: {msg}")),
            };
            let _ = req.ack.send(res);
        }
    }
}

/// Group-commit worker using `io-uring` directly on a dedicated OS thread.
/// Submits all coalesced writes + a linked `FSYNC_DATASYNC` in a single `submit_and_wait`.
#[cfg(target_os = "linux")]
fn io_uring_worker_loop(
    mut ring: io_uring::IoUring,
    file: File,
    mut offset: u64,
    rx: Receiver<WriteReq>,
) {
    use io_uring::{opcode, squeue, types};

    let fd = types::Fd(file.as_raw_fd());
    let mut batch: Vec<WriteReq> = Vec::with_capacity(64);

    while let Ok(first) = rx.recv() {
        let received_at = Instant::now();
        batch.clear();
        batch.push(first);
        // Drain up to 64 requests into one group-commit submission.
        while batch.len() < 64 {
            match rx.try_recv() {
                Ok(req) => batch.push(req),
                Err(_) => break,
            }
        }
        let batch_size = batch.len();
        let io_start = Instant::now();
        let mut offsets = Vec::with_capacity(batch_size);
        let mut io_err: Option<String> = None;

        // Keep `batch` alive across `submit_and_wait` so every `req.data.as_ptr()`
        // remains pinned and valid until all CQEs are reaped.
        let mut expected_cqes = 0usize;
        {
            let mut sq = ring.submission();
            for (idx, req) in batch.iter().enumerate() {
                offsets.push(offset);
                let len = req.data.len();
                let write_e = opcode::Write::new(fd, req.data.as_ptr(), len as u32)
                    .offset(offset)
                    .build()
                    .flags(squeue::Flags::IO_LINK)
                    .user_data(idx as u64);
                // SAFETY: `req.data` is owned by `batch` which outlives `submit_and_wait`.
                if unsafe { sq.push(&write_e) }.is_err() {
                    io_err = Some("io_uring submission queue full".into());
                    break;
                }
                offset += len as u64;
                expected_cqes += 1;
            }
            if io_err.is_none() {
                let fsync_e = opcode::Fsync::new(fd)
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(u64::MAX);
                // SAFETY: `fd` stays open for the lifetime of `io_uring_worker_loop`.
                if unsafe { sq.push(&fsync_e) }.is_err() {
                    io_err = Some("io_uring submission queue full on fsync".into());
                } else {
                    expected_cqes += 1;
                }
            }
        }

        if io_err.is_none() {
            if let Err(e) = ring.submit_and_wait(expected_cqes) {
                io_err = Some(format!("io_uring submit_and_wait failed: {e}"));
            } else {
                let mut reaped = 0usize;
                while reaped < expected_cqes {
                    for cqe in ring.completion() {
                        reaped += 1;
                        let res = cqe.result();
                        if res < 0 && io_err.is_none() {
                            io_err = Some(format!(
                                "io_uring cqe error (user_data={}): errno {}",
                                cqe.user_data(),
                                -res
                            ));
                        }
                    }
                    if reaped < expected_cqes
                        && let Err(e) = ring.submit_and_wait(expected_cqes - reaped)
                    {
                        io_err = Some(format!("io_uring wait failed: {e}"));
                        break;
                    }
                }
            }
        }

        let io_ns = io_start.elapsed().as_nanos() as u64;
        for (req, entry_offset) in batch.drain(..).zip(offsets) {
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
            assert_eq!(r2.wal_offset, 12);
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
