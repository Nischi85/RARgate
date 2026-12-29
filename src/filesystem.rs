//! `RarGateFs` — the FUSE filesystem that fronts the rar2fs backend.
//!
//! Each FUSE op (`lookup`, `getattr`, `readdir`, `read`, …) is implemented on the
//! `Filesystem` trait. The filesystem holds two roots: the **backend** (where rar2fs
//! mounts extracted archive contents) and the **source** (the raw overlay layer where
//! `.sfv` files live). Reads are gated through `FilterEngine` so that incomplete or
//! corrupt archives are hidden until validation passes.
//!
//! Caches: inode-to-path map, validated-directory LRU. Hot-reload is supported via the
//! handle returned by `RarGateFs::new` (driven by SIGHUP in `main.rs`).

use anyhow::Result;
use fuser::{
    BsdFileFlags, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    LockOwner, OpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, Request, WriteFlags,
};
use lru::LruCache;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH, Instant};
use tracing::{debug, info, warn};

use std::sync::{Arc, Mutex, MutexGuard};

use crate::backend::RarFsLimiter;
use crate::config::Config;
use crate::filtering::{FilterEngine, FilterReloadHandle};
use crate::metrics::MetricsCollector;
use crate::recent_changes::{Change, RecentChanges, RECENT_CHANGE_TTL};

/// How long a release's multi-CD layout (cd_stack.rs) is trusted before re-reading.
const CD_STACK_TTL: Duration = Duration::from_secs(30);

/// Default maximum number of entries in the inode LRU cache
const DEFAULT_INODE_CACHE_SIZE: usize = 100_000;

/// Default UID/GID for files/directories (nobody:users on unRAID)
const DEFAULT_UID: u32 = 99;
const DEFAULT_GID: u32 = 100;

/// Crash-guard: a source directory untouched for at least this long is assumed a
/// settled (complete) download and skips the `.sfv` completeness scan. An in-flight
/// download keeps bumping its dir mtime, so the active set always falls inside this
/// window; everything older is fast-pathed.
const GUARD_STABLE_SECS: u64 = 120;

/// Return the first `.sfv` file directly inside `dir` (source side), if any.
fn find_sfv_in(dir: &Path) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let p = entry.path();
        if crate::sfv::is_sfv_file(&p) {
            return Some(p);
        }
    }
    None
}

/// POSIX `struct stat::st_blocks` unit — file size is reported in 512-byte chunks
/// regardless of the actual filesystem block size.
const STAT_BLOCK_SIZE: u64 = 512;

/// Preferred I/O block size reported to FUSE callers. 4 KiB matches the default Linux
/// page size and is what userspace tooling (`stat`, `ls -s`) generally expects.
const FS_BLOCK_SIZE: u32 = 4096;

pub struct RarGateFs {
    backend_path: PathBuf,
    source_path: PathBuf,  // Original source path to detect RAR content
    filter_engine: FilterEngine,
    /// Inode <-> path tables. fuser 0.20 calls every op through `&self`, so the
    /// mutable state lives behind its own lock.
    inodes: Mutex<InodeTable>,
    default_permissions: u16,  // Default permissions for files/dirs (e.g., 0o777)
    attr_timeout: Duration,     // FUSE attribute cache timeout
    entry_timeout: Duration,    // FUSE entry cache timeout
    /// Open file handles. Holding `std::fs::File` here keeps rar2fs's underlying fd
    /// alive across many `read()` calls — without this, every FUSE read would
    /// re-open the backend file, which destabilises rar2fs under burst load.
    handles: Mutex<HandleTable>,
    /// Caps concurrent rar2fs directory walks shared with the FilterEngine.
    rar2fs_limiter: Arc<RarFsLimiter>,
    /// Paths rargate itself created/deleted in the last minute; the source tree is
    /// authoritative for them while rar2fs catches up (see recent_changes.rs).
    recent: Mutex<RecentChanges>,
    /// `filters.flatten_multi_cd`: per-release flattened layout, `None` = not a
    /// multi-CD release. The outer `None` means the feature is off.
    cd_stacks: Option<Mutex<CdStackCache>>,
    /// `merge` mode: merged layouts per release, reused while the part files' sizes
    /// and mtimes are unchanged (parsing re-reads each part's index from rar2fs).
    merges: Option<Mutex<MergeCache>>,
    /// `filters.disc_images: dvd`: DVD images shown as titles and subtitles.
    discs: Option<Arc<crate::disc_view::DiscViews>>,
}

/// Release path -> (part files' identity, merged stack or `None` when refused).
type MergeCache = HashMap<PathBuf, (Vec<(String, u64, i64)>, Option<Arc<crate::cd_stack::CdStack>>)>;

/// An open FUSE handle: a real file, or a virtual merged file with its parts open.
enum OpenFile {
    Plain(std::fs::File),
    Virtual(Arc<crate::cd_stack::VirtualFile>, Vec<std::fs::File>),
}

/// Fill `buf` from `file` at `offset`, failing on a short read.
fn read_exact_at(file: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

/// Release path -> (when read, flattened layout or `None` for not multi-CD).
type CdStackCache = HashMap<PathBuf, (Instant, Option<Arc<crate::cd_stack::CdStack>>)>;

struct InodeTable {
    map: LruCache<u64, PathBuf>,
    path_to_inode: HashMap<PathBuf, u64>,  // Reverse map for O(1) lookups
    next_inode: u64,
    /// Counter for LRU evictions (for monitoring)
    eviction_count: u64,
}

struct HandleTable {
    /// `Arc` so a read can clone the handle and drop the lock before the
    /// (possibly slow) rar2fs read.
    open_files: HashMap<u64, Arc<OpenFile>>,
    next_fh: u64,
}

/// Lock a table, recovering it if a previous holder panicked: the tables stay
/// consistent between statements, so a poisoned lock is safe to reuse, and one
/// panicking FUSE op must not take every later op down with it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl RarGateFs {
    pub fn new(backend_path: PathBuf, source_path: PathBuf, config: Config, rar2fs_limiter: Arc<RarFsLimiter>) -> Result<(Self, FilterReloadHandle)> {
        let (filter_engine, reload_handle) = FilterEngine::new(backend_path.clone(), config.clone(), Arc::clone(&rar2fs_limiter))?;

        // Create LRU cache for inode mappings with configurable size
        let cache_size = NonZeroUsize::new(DEFAULT_INODE_CACHE_SIZE)
            .expect("DEFAULT_INODE_CACHE_SIZE must be non-zero");
        let mut inode_map = LruCache::new(cache_size);
        let mut path_to_inode = HashMap::new();

        // Insert root inode
        inode_map.put(1, PathBuf::from("/"));
        path_to_inode.insert(PathBuf::from("/"), 1);

        info!("Inode LRU cache initialized with capacity: {}", DEFAULT_INODE_CACHE_SIZE);

        // Get permissions from config, default to 0o777 for full access
        let default_permissions = config.fuse_options
            .as_ref()
            .and_then(|opts| opts.permissions)
            .unwrap_or(0o777);

        // Get FUSE cache timeouts from config (default: 60 seconds)
        let attr_timeout = Duration::from_secs_f64(
            config.fuse_options
                .as_ref()
                .and_then(|opts| opts.attr_timeout)
                .unwrap_or(60.0)
        );

        let entry_timeout = Duration::from_secs_f64(
            config.fuse_options
                .as_ref()
                .and_then(|opts| opts.entry_timeout)
                .unwrap_or(60.0)
        );

        use crate::config::FlattenMultiCd;
        let flatten_mode = config.filters.as_ref().and_then(|f| f.flatten_multi_cd).unwrap_or_default();
        if flatten_mode != FlattenMultiCd::Off {
            info!("Multi-CD flattening enabled (filters.flatten_multi_cd: {:?})", flatten_mode);
        }

        use crate::config::{DiscImages, DiscSubtitles};
        let disc_mode = config.filters.as_ref().and_then(|f| f.disc_images).unwrap_or_default();
        let disc_subs = config.filters.as_ref().and_then(|f| f.disc_subtitles).unwrap_or_default();
        let disc_cache = config
            .filters
            .as_ref()
            .and_then(|f| f.disc_images_cache.clone())
            .unwrap_or_else(|| PathBuf::from(crate::disc_view::DEFAULT_CACHE_DIR));
        if disc_mode != DiscImages::Off {
            info!(
                "DVD disc images shown as titles (filters.disc_images: {:?}, subtitles {:?}, cache {})",
                disc_mode,
                disc_subs,
                disc_cache.display()
            );
        }

        Ok((Self {
            backend_path,
            source_path,
            filter_engine,
            inodes: Mutex::new(InodeTable { map: inode_map, path_to_inode, next_inode: 2, eviction_count: 0 }),
            default_permissions,
            attr_timeout,
            entry_timeout,
            handles: Mutex::new(HandleTable { open_files: HashMap::new(), next_fh: 1 }),
            rar2fs_limiter,
            recent: Mutex::new(RecentChanges::new(RECENT_CHANGE_TTL)),
            cd_stacks: (flatten_mode != FlattenMultiCd::Off).then(|| Mutex::new(HashMap::new())),
            merges: (flatten_mode == FlattenMultiCd::Merge).then(|| Mutex::new(HashMap::new())),
            discs: (disc_mode == DiscImages::Dvd).then(|| crate::disc_view::DiscViews::new(disc_cache, disc_subs == DiscSubtitles::External)),
        }, reload_handle))
    }

    /// Get cache handle for invalidation (called before moving into FUSE mount)
    pub fn get_cache_handle(&self) -> std::sync::Arc<dashmap::DashMap<PathBuf, crate::filtering::DirectoryInfo>> {
        self.filter_engine.get_cache_handle()
    }

    /// Attach a metrics collector (call before mounting).
    pub fn set_metrics(&mut self, metrics: std::sync::Arc<MetricsCollector>) {
        self.filter_engine.set_metrics(metrics);
    }

    /// Where a mount-relative path lives in the rar2fs backend. A virtual multi-CD
    /// file name maps to the real part file (see cd_stack.rs).
    fn backend_path(&self, path: &Path) -> PathBuf {
        let real = self.real_rel_path(path);
        let real = real.strip_prefix("/").unwrap_or(&real);
        self.backend_path.join(real)
    }

    /// Where a mount-relative path lives in the source (overlay) tree.
    fn source_path(&self, path: &Path) -> PathBuf {
        let real = self.real_rel_path(path);
        let real = real.strip_prefix("/").unwrap_or(&real);
        self.source_path.join(real)
    }

    fn raw_backend_path(&self, path: &Path) -> PathBuf {
        self.backend_path.join(path.strip_prefix("/").unwrap_or(path))
    }

    fn raw_source_path(&self, path: &Path) -> PathBuf {
        self.source_path.join(path.strip_prefix("/").unwrap_or(path))
    }

    /// The real mount-relative path behind `path`: itself, unless it is a flattened
    /// multi-CD file, which becomes `<release>/<part folder>/<real name>`.
    fn real_rel_path<'a>(&self, path: &'a Path) -> std::borrow::Cow<'a, Path> {
        match self.cd_entry(path) {
            Some(crate::cd_stack::Entry::Real { dir, name }) => {
                path.parent().unwrap_or(Path::new("/")).join(dir).join(name).into()
            }
            _ => path.into(),
        }
    }

    /// What a mount-relative path stands for in a flattened multi-CD release, if anything.
    fn cd_entry(&self, path: &Path) -> Option<crate::cd_stack::Entry> {
        self.cd_stacks.as_ref()?;
        let (parent, name) = (path.parent()?, path.file_name()?.to_str()?);
        let release = parent.file_name()?.to_str()?;
        if !crate::cd_stack::could_be_virtual(release, name) {
            return None;
        }
        self.cd_stack(parent)?.resolve(name).cloned()
    }

    /// The virtual file behind `path`, if it is one: a merged multi-CD file
    /// (`merge` mode) or a DVD title or subtitle (`disc_images: dvd`).
    fn virtual_file(&self, path: &Path) -> Option<Arc<crate::cd_stack::VirtualFile>> {
        if let Some(crate::cd_stack::Entry::Virtual(vf)) = self.cd_entry(path) {
            return Some(vf);
        }
        let name = path.file_name()?.to_str()?;
        if self.discs.is_none() || !crate::disc_view::could_be_virtual(name) {
            return None;
        }
        self.disc_folder(path.parent()?)?.file(name)
    }

    /// Is `path` a DVD image hidden behind its virtual titles? It stays readable by
    /// name, but can't be deleted or changed through the mount.
    fn is_hidden_disc_image(&self, path: &Path) -> bool {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else { return false };
        self.discs.is_some()
            && crate::disc_view::is_image(name)
            && self.disc_folder(parent).is_some_and(|f| f.hides(name))
    }

    /// The converted DVD images of folder `dir` (see disc_view.rs).
    fn disc_folder(&self, dir: &Path) -> Option<Arc<crate::disc_view::Folder>> {
        let discs = self.discs.as_ref()?;
        discs.folder(dir, || {
            if self.source_set_incomplete(dir) {
                return (Vec::new(), Vec::new());
            }
            let backend_dir = self.raw_backend_path(dir);
            let mut names: Vec<String> = {
                let _permit = self.rar2fs_limiter.acquire();
                match std::fs::read_dir(&backend_dir) {
                    Ok(rd) => rd.flatten().filter_map(|e| e.file_name().into_string().ok()).collect(),
                    Err(_) => return (Vec::new(), Vec::new()),
                }
            };
            if let Some(stack) = self.cd_stacks.as_ref().and_then(|_| self.cd_stack(dir)) {
                names.extend(stack.files.iter().map(|(n, _)| n.clone()));
            }
            let images = names
                .iter()
                .filter(|n| crate::disc_view::is_image(n) && self.filter_engine.should_show_file(&backend_dir, n))
                .map(|n| {
                    let real = self.real_rel_path(&dir.join(n)).into_owned();
                    let source_dir = self.raw_source_path(real.parent().unwrap_or(Path::new("/")));
                    crate::disc_view::Candidate { name: n.clone(), backend: self.raw_backend_path(&real), real, source_dir }
                })
                .collect();
            (images, names)
        })
    }

    /// Is `path` a hidden part folder of a flattened release, or inside one? Such
    /// paths are not deletable or renamable through the mount: the part files behind
    /// the flattened view would vanish, and tools still holding an old part path
    /// (Radarr dropping its stale part records deletes their subtitles) would destroy
    /// files the merged view is built from.
    fn in_hidden_part_dir(&self, path: &Path) -> bool {
        if self.cd_stacks.is_none() {
            return false;
        }
        path.ancestors().take(2).any(|p| {
            let (Some(parent), Some(name)) = (p.parent(), p.file_name().and_then(|n| n.to_str())) else { return false };
            crate::cd_stack::part_number(name).is_some()
                && self.cd_stack(parent).is_some_and(|s| s.is_part_dir(name))
        })
    }

    /// Attributes of a merged file: its own size, the first part's timestamps.
    fn virtual_attr(&self, ino: u64, vf: &crate::cd_stack::VirtualFile) -> FileAttr {
        let md = std::fs::metadata(self.raw_backend_path(&vf.stat_path)).ok();
        let time = |f: fn(&std::fs::Metadata) -> std::io::Result<std::time::SystemTime>| {
            md.as_ref().and_then(|m| f(m).ok()).unwrap_or(UNIX_EPOCH)
        };
        let mtime = time(std::fs::Metadata::modified);
        FileAttr {
            ino: INodeNo(ino),
            size: vf.size,
            blocks: vf.size.div_ceil(STAT_BLOCK_SIZE),
            atime: time(std::fs::Metadata::accessed),
            mtime,
            ctime: mtime,
            crtime: mtime,
            kind: FileType::RegularFile,
            perm: self.default_permissions,
            nlink: 1,
            uid: DEFAULT_UID,
            gid: DEFAULT_GID,
            rdev: 0,
            flags: 0,
            blksize: FS_BLOCK_SIZE,
        }
    }

    /// Open a merged file's parts in the backend.
    fn open_virtual(&self, vf: &Arc<crate::cd_stack::VirtualFile>) -> std::io::Result<OpenFile> {
        let files = vf.parts.iter().map(|p| std::fs::File::open(self.raw_backend_path(p))).collect::<std::io::Result<Vec<_>>>()?;
        Ok(OpenFile::Virtual(Arc::clone(vf), files))
    }

    /// The flattened layout of the folder at `release` (mount-relative), cached for
    /// CD_STACK_TTL. `None` when the feature is off or the folder isn't a complete,
    /// unambiguous multi-CD release. Reads the backend only after the source-side
    /// crash guard has cleared every folder involved.
    fn cd_stack(&self, release: &Path) -> Option<Arc<crate::cd_stack::CdStack>> {
        let cache = self.cd_stacks.as_ref()?;
        if let Some((at, stack)) = lock(cache).get(release) {
            if at.elapsed() < CD_STACK_TTL {
                return stack.clone();
            }
        }
        let stack = self.build_cd_stack(release).map(Arc::new);
        let mut c = lock(cache);
        if c.len() > 10_000 {
            c.retain(|_, (at, _)| at.elapsed() < CD_STACK_TTL);
        }
        c.insert(release.to_path_buf(), (Instant::now(), stack.clone()));
        stack
    }

    fn build_cd_stack(&self, release: &Path) -> Option<crate::cd_stack::CdStack> {
        let release_name = release.file_name()?.to_str()?;
        if self.source_set_incomplete(release) {
            return None;
        }
        // Candidate part folders, from the source tree: no backend access needed yet.
        let part_dirs: Vec<String> = std::fs::read_dir(self.raw_source_path(release))
            .ok()?
            .flatten()
            .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| crate::cd_stack::part_number(n).is_some())
            .collect();
        if part_dirs.len() < 2 {
            return None;
        }
        if part_dirs.iter().any(|d| self.source_set_incomplete(&release.join(d))) {
            return None;
        }
        // Every part must pass the same SFV validation a listing would apply.
        let valid = self.filter_engine.should_show_directories_parallel(&self.raw_backend_path(release), &part_dirs);
        if part_dirs.iter().any(|d| !valid.get(d).copied().unwrap_or(true)) {
            return None;
        }
        let mut parts = Vec::with_capacity(part_dirs.len());
        for dir in part_dirs {
            let backend_dir = self.raw_backend_path(&release.join(&dir));
            let files: Vec<String> = {
                let _permit = self.rar2fs_limiter.acquire();
                std::fs::read_dir(&backend_dir)
                    .ok()?
                    .flatten()
                    .filter(|e| e.file_type().map(|t| t.is_file()).unwrap_or(false))
                    .filter_map(|e| e.file_name().into_string().ok())
                    .filter(|n| self.filter_engine.should_show_file(&backend_dir, n))
                    .collect()
            };
            parts.push((dir, files));
        }
        let layout = crate::cd_stack::layout(&parts, |n| self.filter_engine.is_media_file(n))?;
        if self.merges.is_some() {
            if let Some(stack) = self.merged_stack(release, release_name, &layout) {
                return Some((*stack).clone());
            }
        }
        let stack = crate::cd_stack::build_parts(release_name, &layout);
        debug!("Multi-CD release flattened: {} ({} files)", release.display(), stack.files.len());
        Some(stack)
    }

    /// `merge` mode: one `<release>.avi` plus merged `.srt` files, or `None` to fall
    /// back to the parts view. Cached per release until a part file changes.
    fn merged_stack(&self, release: &Path, release_name: &str, layout: &[crate::cd_stack::Part]) -> Option<Arc<crate::cd_stack::CdStack>> {
        use crate::cd_stack::{CdStack, Entry, VirtualFile};
        use std::os::unix::fs::MetadataExt;
        let cache = self.merges.as_ref()?;

        // Identity of every file involved: a change (e.g. a new subtitle) rebuilds. The
        // release folder's own mtime catches a real file added next to the merged ones.
        let mut key = Vec::new();
        if let Ok(md) = std::fs::metadata(self.raw_source_path(release)) {
            key.push((String::new(), 0, md.mtime()));
        }
        for p in layout {
            for (_, name) in &p.files {
                let rel = release.join(&p.dir).join(name);
                let md = std::fs::metadata(self.raw_backend_path(&rel)).ok()?;
                key.push((format!("{}/{}", p.dir, name), md.len(), md.mtime()));
            }
        }
        if let Some((k, stack)) = lock(cache).get(release) {
            if *k == key {
                return stack.clone();
            }
        }

        let built = (|| -> Result<CdStack, String> {
            let ext = |n: &str| n.rfind('.').map(|i| n[i..].to_string()).unwrap_or_default();
            let media_ext = ext(&layout[0].media);
            if layout.iter().any(|p| !ext(&p.media).eq_ignore_ascii_case(".avi")) {
                return Err("parts are not all AVI".into());
            }
            let media: Vec<PathBuf> = layout.iter().map(|p| release.join(&p.dir).join(&p.media)).collect();
            let mut infos = Vec::with_capacity(media.len());
            for m in &media {
                let mut f = std::fs::File::open(self.raw_backend_path(m)).map_err(|e| format!("{}: {e}", m.display()))?;
                let len = f.metadata().map_err(|e| e.to_string())?.len();
                infos.push(crate::avi_merge::parse(&mut f, len).map_err(|e| format!("{}: {e}", m.display()))?);
            }
            let pieces = crate::avi_merge::merge(&infos)?;
            let mut offsets = vec![0u64];
            for i in &infos[..infos.len() - 1] {
                offsets.push(offsets.last().unwrap() + i.video_ms().ok_or("no video stream length")?);
            }

            // A real file already in the release folder wins over a virtual one.
            let existing: std::collections::HashSet<String> = std::fs::read_dir(self.raw_source_path(release))
                .map(|rd| rd.flatten().filter_map(|e| e.file_name().into_string().ok()).collect())
                .unwrap_or_default();
            let mut stack = CdStack { part_dirs: layout.iter().map(|p| p.dir.clone()).collect(), files: Vec::new() };
            let name = format!("{release_name}{media_ext}");
            if existing.contains(&name) {
                return Err(format!("{name} already exists"));
            }
            stack.files.push((name, Entry::Virtual(Arc::new(VirtualFile::new(pieces, media.clone(), media[0].clone())))));

            let mut srt_suffixes: Vec<&String> = layout
                .iter()
                .flat_map(|p| p.files.iter().map(|(suffix, _)| suffix))
                .filter(|s| s.to_ascii_lowercase().ends_with(".srt"))
                .collect();
            srt_suffixes.sort();
            srt_suffixes.dedup();
            for suffix in srt_suffixes {
                let name = format!("{release_name}{suffix}");
                if existing.contains(&name) {
                    continue;
                }
                let contents: Vec<Option<Vec<u8>>> = layout
                    .iter()
                    .map(|p| {
                        let real = p.files.iter().find(|(s, _)| s == suffix)?;
                        std::fs::read(self.raw_backend_path(&release.join(&p.dir).join(&real.1))).ok()
                    })
                    .collect();
                let merged = crate::avi_merge::merge_srt(&contents, &offsets);
                let vf = VirtualFile::new(vec![crate::avi_merge::Piece::Mem(merged)], Vec::new(), media[0].clone());
                stack.files.push((name, Entry::Virtual(Arc::new(vf))));
            }
            Ok(stack)
        })();

        let stack = match built {
            Ok(s) => {
                info!("Multi-CD release merged: {} ({} files)", release.display(), s.files.len());
                Some(Arc::new(s))
            }
            Err(reason) => {
                info!("Multi-CD release not merged, showing parts: {}: {}", release.display(), reason);
                None
            }
        };
        let mut c = lock(cache);
        if c.len() > 256 {
            c.clear();
        }
        c.insert(release.to_path_buf(), (key, stack.clone()));
        stack
    }

    /// Crash guard: is the directory at `relative_path` a still-downloading RAR set?
    /// Decided purely from the SOURCE overlay (`.sfv` presence + completeness) — it
    /// NEVER touches the rar2fs backend, so calling it can't make rar2fs parse a
    /// partial archive. Callers use it to avoid issuing any backend stat/readdir for
    /// an incomplete set (rar2fs SIGSEGVs computing a bogus buffer from partial volume
    /// headers). Settled directories are fast-pathed by mtime so the stable library
    /// pays only a single `stat` per entry.
    fn source_set_incomplete(&self, relative_path: &Path) -> bool {
        let source_dir = self.source_path(relative_path);
        if let Ok(md) = std::fs::metadata(&source_dir) {
            if let Ok(modified) = md.modified() {
                if let Ok(elapsed) = modified.elapsed() {
                    if elapsed >= Duration::from_secs(GUARD_STABLE_SECS) {
                        return false;
                    }
                }
            }
        }
        match find_sfv_in(&source_dir) {
            Some(sfv) => !crate::sfv::validate_sfv_with_completeness(&sfv),
            None => false,
        }
    }

    /// Build FileAttr from metadata - reduces code duplication
    /// Use `perm_override` to set specific permissions (e.g., from mkdir mode), or None for defaults.
    fn build_file_attr(&self, ino: u64, metadata: &std::fs::Metadata, kind: FileType, perm_override: Option<u16>) -> FileAttr {
        FileAttr {
            ino: INodeNo(ino),
            size: metadata.len(),
            blocks: metadata.len().div_ceil(STAT_BLOCK_SIZE),
            atime: metadata.accessed().unwrap_or(UNIX_EPOCH),
            mtime: metadata.modified().unwrap_or(UNIX_EPOCH),
            ctime: metadata.modified().unwrap_or(UNIX_EPOCH),
            crtime: metadata.modified().unwrap_or(UNIX_EPOCH),
            kind,
            perm: perm_override.unwrap_or(self.default_permissions),
            nlink: if kind == FileType::Directory { 2 } else { 1 },
            uid: DEFAULT_UID,
            gid: DEFAULT_GID,
            rdev: 0,
            flags: 0,
            blksize: FS_BLOCK_SIZE,
        }
    }

    fn get_path_from_inode(&self, ino: u64) -> Option<PathBuf> {
        // peek() leaves the LRU order alone: a lookup by inode isn't a "use".
        lock(&self.inodes).map.peek(&ino).cloned()
    }

    fn get_or_create_inode(&self, path: PathBuf) -> u64 {
        let mut t = lock(&self.inodes);
        // O(1) lookup using reverse map instead of O(n) linear search
        if let Some(&ino) = t.path_to_inode.get(&path) {
            // Touch the entry in LRU to mark it as recently used
            let _ = t.map.get(&ino);
            return ino;
        }

        let ino = t.next_inode;
        t.next_inode += 1;

        // Insert into LRU cache and handle potential eviction
        if let Some((evicted_ino, evicted_path)) = t.map.push(ino, path.clone()) {
            // Clean up the reverse map entry for the evicted item
            t.path_to_inode.remove(&evicted_path);
            t.eviction_count += 1;

            // Log eviction periodically (every 1000 evictions)
            if t.eviction_count.is_multiple_of(1000) {
                debug!("Inode LRU cache eviction: {} evictions so far (latest: ino={} path={})",
                       t.eviction_count, evicted_ino, evicted_path.display());
            }
        }

        t.path_to_inode.insert(path, ino);
        ino
    }

    /// Drop a deleted path's inode. A re-created file must get a fresh number:
    /// handing the kernel the old one revives its cached inode, stale size and all.
    fn forget_inode(&self, path: &Path) {
        let mut t = lock(&self.inodes);
        if let Some(ino) = t.path_to_inode.remove(path) {
            t.map.pop(&ino);
        }
    }

    /// After renaming `from` to `to`: drop the inode of an overwritten target and
    /// re-key the renamed entry plus, for a directory, everything cached under it
    /// (otherwise the kernel's cached children resolve to the old, gone paths).
    fn rename_inodes(&self, from: &Path, to: &Path, is_dir: bool) {
        let mut t = lock(&self.inodes);
        if let Some(overwritten) = t.path_to_inode.remove(to) {
            t.map.pop(&overwritten);
        }
        let moved: Vec<(u64, PathBuf)> = if is_dir {
            t.map.iter().filter(|(_, p)| p.starts_with(from)).map(|(i, p)| (*i, p.clone())).collect()
        } else {
            t.path_to_inode.get(from).map(|&i| (i, from.to_path_buf())).into_iter().collect()
        };
        for (ino, old) in moved {
            let Ok(rest) = old.strip_prefix(from) else { continue };
            let new = if rest.as_os_str().is_empty() { to.to_path_buf() } else { to.join(rest) };
            t.path_to_inode.remove(&old);
            // put() on an existing key updates it in place, no eviction.
            t.map.put(ino, new.clone());
            t.path_to_inode.insert(new, ino);
        }
    }

    fn note_change(&self, path: &Path, change: Change) {
        lock(&self.recent).note(path.to_path_buf(), change);
        // A file appearing in a release folder or one of its part folders can change
        // the flattened view (a real subtitle replaces a merged one, a new part
        // subtitle joins the merge): drop the cached layouts so the next access rebuilds.
        for dir in path.ancestors().skip(1).take(2) {
            if let Some(c) = &self.cd_stacks {
                lock(c).remove(dir);
            }
            if let Some(m) = &self.merges {
                lock(m).remove(dir);
            }
            if let Some(d) = &self.discs {
                d.forget(dir);
            }
        }
    }

    /// A write to a merged subtitle (e.g. Bazarr saving a new `<release>.en.srt` over
    /// the one rargate merged from the parts) turns it into a real file in the release
    /// folder, which from then on replaces the merged one. `truncate` starts it empty,
    /// otherwise it starts with the merged content. Returns false if `path` is not a
    /// merged subtitle; merged video stays read-only.
    fn materialize_virtual_sub(&self, path: &Path, truncate: bool) -> std::io::Result<bool> {
        let Some(vf) = self.virtual_file(path) else { return Ok(false) };
        if !vf.parts.is_empty() {
            return Ok(false);
        }
        let content = if truncate {
            Vec::new()
        } else {
            vf.read(0, vf.size as usize, |_, _, _| Err(std::io::Error::other("subtitle has no parts")))?
        };
        std::fs::write(self.raw_source_path(path), content)?;
        self.note_change(path, Change::Created);
        info!("Merged subtitle replaced by a real file: {}", path.display());
        Ok(true)
    }

    /// Metadata a lookup/getattr answers with: rar2fs's view, except for a path
    /// rargate changed itself within RECENT_CHANGE_TTL, where the source decides —
    /// rar2fs can still show a just-deleted file or a just-written file's old size,
    /// and the kernel would pin that for attr/entry_timeout. `None` means ENOENT.
    fn current_metadata(&self, path: &Path) -> Option<std::fs::Metadata> {
        let recent = lock(&self.recent).lookup(path);
        match recent {
            Some(Change::Deleted) => std::fs::metadata(self.source_path(path)).ok(),
            // Source first; fall back to the backend for archive-extracted content
            // under a just-renamed directory, which exists only there.
            Some(Change::Created) => std::fs::metadata(self.source_path(path))
                .or_else(|_| std::fs::metadata(self.backend_path(path)))
                .ok(),
            None => std::fs::metadata(self.backend_path(path)).ok(),
        }
    }

    /// Check if deletion is allowed for a file/directory.
    /// Returns Ok(mount-relative path) if allowed, Err(errno) if blocked.
    fn check_delete_allowed(&self, parent: u64, name: &OsStr) -> Result<PathBuf, Errno> {
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked deletion (read_only enabled): {:?}", name);
            return Err(Errno::EROFS);
        }

        if self.filter_engine.no_delete_enabled() {
            warn!("Blocked deletion (no_delete enabled): {:?}", name);
            return Err(Errno::EPERM);
        }

        let parent_path = match self.get_path_from_inode(parent) {
            Some(path) => path.clone(),
            None => return Err(Errno::ENOENT),
        };

        let child_path = parent_path.join(name);

        if self.virtual_file(&child_path).is_some() {
            warn!("Blocked deletion of a virtual file (merged multi-CD or DVD title): {:?}", child_path);
            return Err(Errno::EROFS);
        }

        if self.is_hidden_disc_image(&child_path) {
            warn!("Blocked deletion of a DVD image shown as titles: {:?}", child_path);
            return Err(Errno::EROFS);
        }

        if self.in_hidden_part_dir(&child_path) {
            warn!("Blocked deletion inside a flattened multi-CD part folder: {:?}", child_path);
            return Err(Errno::EROFS);
        }

        if self.is_extracted_media(&child_path) {
            warn!("Blocked deletion of RAR-extracted media: {:?}", child_path);
            return Err(Errno::EROFS);
        }

        Ok(child_path)
    }

    /// Check if a path contains RAR-extracted content (read-only protection)
    /// Returns true if the directory contains .rar files (indicating rar2fs extraction)
    fn is_rar_extracted_content(&self, path: &Path) -> bool {
        // IMPORTANT: This function determines if a file/directory is RAR-extracted content
        // that should be protected from modification.
        //
        // Strategy:
        // 1. Check if the file exists in the rar2fs backend BUT NOT in source
        // 2. If yes, it's RAR-extracted content (read-only)
        // 3. If it exists in both or only in source, it's a regular file (writable)
        //
        // This allows:
        // - Adding subtitles to movie directories containing RARs ✅
        // - Creating new folders in RAR directories ✅
        // - Modifying regular files alongside RAR content ✅
        //
        // While protecting:
        // - Files extracted from RAR archives (e.g., .mkv from .rar) ❌

        let backend_path = self.backend_path(path);
        let source_path = self.source_path(path);

        // Optimization: Check source first. If it exists, we know it's NOT RAR-extracted.
        // Only check backend if source doesn't exist (saves 1 stat call in common case).
        let source_exists = source_path.exists();
        if source_exists {
            debug!("RAR check for {}: source exists, not RAR-extracted", path.display());
            return false;
        }

        // Source doesn't exist - check if it exists in backend (RAR-extracted)
        let backend_exists = backend_path.exists();
        let is_rar_extracted = backend_exists;

        debug!(
            "RAR check for {}: backend={}, source=false, is_rar_extracted={}",
            path.display(), backend_exists, is_rar_extracted
        );
        debug!("  backend_path: {:?}", backend_path);
        debug!("  source_path: {:?}", source_path);

        // If the file exists in backend but NOT in source, it's RAR-extracted
        // (rar2fs extracts .mkv from .rar files - the .mkv only exists in backend)
        // If it exists in both, it's a regular file that rar2fs is passing through
        is_rar_extracted
    }

    /// True if `path` is media extracted from a RAR: backend-only content with a media
    /// extension (the .mkv rar2fs produces). The SFV never lists the extracted media by
    /// name, so this is what protects it.
    fn is_extracted_media(&self, path: &Path) -> bool {
        if !self.is_rar_extracted_content(path) {
            return false;
        }
        let basename = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        self.filter_engine.is_media_file(&basename)
    }

    /// True if the file's basename is listed in a `.sfv` in its own directory (source side).
    /// Release files the SFV names (the .rar/.r00 parts, plus any supplied file it lists)
    /// are protected; files NOT listed — e.g. a subtitle bazarr just added — are not.
    fn is_listed_in_sfv(&self, path: &Path) -> bool {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else { return false };
        let name = name.to_string_lossy().to_lowercase();
        let Some(sfv_path) = find_sfv_in(&self.source_path(parent)) else { return false };
        let Ok(content) = crate::sfv::read_sfv(&sfv_path) else { return false };
        let listed = crate::sfv::listed_files(&content).any(|(_, basename)| basename.to_lowercase() == name);
        listed
    }

    /// Write-class protection (write / setattr / rename source). Blocks modifying or
    /// renaming RAR-extracted media and any file the accompanying `.sfv` lists as release
    /// content. New companion files not named in the SFV (subtitles, nfo, artwork) stay
    /// writable. Deletion is governed separately by `is_extracted_media` only.
    fn is_write_protected(&self, path: &Path) -> bool {
        self.virtual_file(path).is_some()
            || self.is_hidden_disc_image(path)
            || self.in_hidden_part_dir(path)
            || self.is_extracted_media(path)
            || self.is_listed_in_sfv(path)
    }
}

impl Filesystem for RarGateFs {
    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let parent = parent.0;
        debug!("lookup: parent={}, name={:?}", parent, name);
        
        let parent_path = match self.get_path_from_inode(parent) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        
        let child_path = parent_path.join(name);
        let name_str = name.to_string_lossy();

        // Compute backend path for parent directory (for SFV validation)
        let parent_backend_path = self.backend_path(&parent_path);

        // Check if file should be shown based on filters
        if !self.filter_engine.should_show_file(&parent_backend_path, &name_str) {
            reply.error(Errno::ENOENT);
            return;
        }

        // CRASH GUARD: hide still-downloading RAR sets so the kernel never descends
        // into them (a readdir/stat inside would make rar2fs parse partial volumes and
        // SIGSEGV). Decided from the source `.sfv`, never the backend.
        if self.source_set_incomplete(&child_path) {
            reply.error(Errno::ENOENT);
            return;
        }

        if let Some(vf) = self.virtual_file(&child_path) {
            let ino = self.get_or_create_inode(child_path);
            reply.entry(&self.entry_timeout, &self.virtual_attr(ino, &vf), Generation(0));
            return;
        }

        match self.current_metadata(&child_path) {
            Some(metadata) => {
                let ino = self.get_or_create_inode(child_path);
                let file_type = if metadata.is_dir() {
                    FileType::Directory
                } else if metadata.is_symlink() {
                    FileType::Symlink
                } else {
                    FileType::RegularFile
                };
                let attr = self.build_file_attr(ino, &metadata, file_type, None);
                reply.entry(&self.entry_timeout, &attr, Generation(0));
            }
            None => reply.error(Errno::ENOENT),
        }
    }
    
    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let ino = ino.0;
        debug!("getattr: ino={}", ino);
        
        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        
        if let Some(vf) = self.virtual_file(&path) {
            reply.attr(&self.attr_timeout, &self.virtual_attr(ino, &vf));
            return;
        }

        // CRASH GUARD: for a still-downloading set, stat the SOURCE rather than the
        // backend so rar2fs isn't asked to parse partial volumes. readdir/lookup
        // already hide these; this covers a cached inode being re-stat'd.
        if self.source_set_incomplete(&path) {
            let source_path = self.source_path(&path);
            match std::fs::metadata(&source_path) {
                Ok(metadata) => {
                    let file_type = if metadata.is_dir() {
                        FileType::Directory
                    } else if metadata.is_symlink() {
                        FileType::Symlink
                    } else {
                        FileType::RegularFile
                    };
                    let attr = self.build_file_attr(ino, &metadata, file_type, None);
                    reply.attr(&self.attr_timeout, &attr);
                }
                Err(_) => reply.error(Errno::ENOENT),
            }
            return;
        }

        match self.current_metadata(&path) {
            Some(metadata) => {
                let file_type = if metadata.is_dir() {
                    FileType::Directory
                } else if metadata.is_symlink() {
                    FileType::Symlink
                } else {
                    FileType::RegularFile
                };
                let attr = self.build_file_attr(ino, &metadata, file_type, None);
                reply.attr(&self.attr_timeout, &attr);
            }
            None => reply.error(Errno::ENOENT),
        }
    }

    // readdir runs in three phases:
    //   1. Collect — `std::fs::read_dir` on the backend (rar2fs) path; entries are
    //      gathered into Vecs of (name, kind) tuples.
    //   2. Validate — `FilterEngine::should_show_directories_parallel` checks each
    //      candidate directory against its `.sfv` (read from the source overlay layer
    //      since SFV files don't appear in the backend).
    //   3. Reply — push every visible entry into the FUSE `ReplyDirectory`, allocating
    //      inodes for paths we haven't seen before.
    // Each phase records an `Instant`; the trailing `if total_time > 1s` block emits
    // a per-phase timing breakdown so slow listings can be triaged from logs alone.
    fn readdir(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, offset: u64, mut reply: ReplyDirectory) {
        let ino = ino.0;
        let start_time = Instant::now();
        debug!("readdir: ino={}, offset={}", ino, offset);

        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let backend_path = self.backend_path(&path);

        let after_path_resolve = Instant::now();

        let mut dir_entries = Vec::new();

        // BUG FIX: Always add . and .. entries to keep indices consistent across readdir() calls
        // If we only add them when offset==0, subsequent calls have different indices!
        // Example: Entry "The.Woman..." is at index 99 in first call (with . and ..)
        //          but at index 97 in second call (without . and ..)
        dir_entries.push((1, FileType::Directory, ".".to_string()));
        dir_entries.push((1, FileType::Directory, "..".to_string()));

        // **TIER 1: Parallel Validation**
        // Collect all directory names first, then validate in parallel
        // OPTIMIZATION: Pre-allocate capacity to avoid reallocations
        let mut all_entries = Vec::with_capacity(128); // Reasonable default for most directories
        let mut dir_names = Vec::with_capacity(32);    // Typically fewer subdirectories

        // Hold the rar2fs limiter permit across the full read+iterate window — the
        // iterator pulls entries lazily, each call costs a backend round-trip.
        let after_read_dir;
        {
            let _permit = self.rar2fs_limiter.acquire();
            let entries = match std::fs::read_dir(&backend_path) {
                Ok(entries) => entries,
                Err(_) => {
                    reply.error(Errno::ENOENT);
                    return;
                }
            };
            after_read_dir = Instant::now();

            for entry in entries.flatten() {
                // OPTIMIZATION: Use Cow<str> to avoid allocation for valid UTF-8 filenames
                let name_osstr = entry.file_name();
                let name_cow = name_osstr.to_string_lossy();

                // CRASH GUARD: skip still-downloading RAR sets BEFORE touching the
                // backend. rar2fs gives no d_type, so `entry.file_type()` below
                // `stat`s each child against the backend; stat'ing an incomplete set
                // makes rar2fs parse partial volume headers and SIGSEGV. The check
                // reads only the source `.sfv`, never the backend.
                if self.source_set_incomplete(&path.join(&*name_cow)) {
                    continue;
                }

                // OPTIMIZATION: Use file_type() from DirEntry instead of is_dir()/is_symlink()
                // This avoids additional stat() syscalls - file_type() uses data from readdir()
                let file_type = match entry.file_type() {
                    Ok(ft) => ft,
                    Err(_) => continue, // Skip entries we can't stat
                };
                let is_dir = file_type.is_dir();
                let is_symlink = file_type.is_symlink();

                // Convert to owned String only once at the end
                let name_owned = name_cow.into_owned();
                all_entries.push((name_owned.clone(), is_dir, is_symlink));

                if is_dir {
                    dir_names.push(name_owned);
                }
            }
        }

        // rar2fs may still list a name rargate just deleted, or miss one it just
        // created: for those, the source decides (see recent_changes.rs).
        let patches = lock(&self.recent).children_of(&path);
        for (name, _) in patches {
            all_entries.retain(|(n, _, _)| *n != name);
            dir_names.retain(|n| *n != name);
            let child = path.join(&name);
            if self.source_set_incomplete(&child) {
                continue;
            }
            if let Ok(md) = std::fs::metadata(self.source_path(&child)) {
                if md.is_dir() {
                    dir_names.push(name.clone());
                }
                all_entries.push((name, md.is_dir(), false));
            }
        }

        let after_collect = Instant::now();

        // Validate all directories in parallel (or instantly with lazy mode)
        let dir_validation_results = self.filter_engine.should_show_directories_parallel(&backend_path, &dir_names);

        // Multi-CD release: list the parts' files flattened instead of the part folders.
        if self.cd_stacks.is_some() && dir_names.iter().filter(|d| crate::cd_stack::part_number(d).is_some()).count() >= 2 {
            if let Some(stack) = self.cd_stack(&path) {
                all_entries.retain(|(n, _, _)| !stack.is_part_dir(n));
                for (virtual_name, _) in &stack.files {
                    if !all_entries.iter().any(|(n, _, _)| n == virtual_name) {
                        all_entries.push((virtual_name.clone(), false, false));
                    }
                }
            }
        }

        // DVD images: list their titles and subtitles instead.
        if self.discs.is_some() && all_entries.iter().any(|(n, d, _)| !d && crate::disc_view::is_image(n)) {
            if let Some(folder) = self.disc_folder(&path) {
                all_entries.retain(|(n, _, _)| !folder.hides(n));
                for (virtual_name, _) in &folder.files {
                    if !all_entries.iter().any(|(n, _, _)| n == virtual_name) {
                        all_entries.push((virtual_name.clone(), false, false));
                    }
                }
            }
        }

        let after_validation = Instant::now();
        let total_entries = all_entries.len();

        // Add filtered entries
        for (name, is_dir, is_symlink) in &all_entries {
            // Apply filtering
            let should_show = if *is_dir {
                *dir_validation_results.get(name).unwrap_or(&true)
            } else {
                self.filter_engine.should_show_file(&backend_path, name)
            };

            if should_show {
                let child_path = path.join(name);

                let child_ino = self.get_or_create_inode(child_path);
                let file_type = if *is_dir {
                    FileType::Directory
                } else if *is_symlink {
                    FileType::Symlink
                } else {
                    FileType::RegularFile
                };

                dir_entries.push((child_ino, file_type, name.clone()));
            }
        }

        let after_filtering = Instant::now();

        // Return entries starting from offset
        // BUG FIX: FUSE readdir offset handling with consistent indices
        // Now that we always include "." and ".." in dir_entries, indices are stable across calls
        // Skip entries up to and including the offset (already returned)
        for (i, (ino, file_type, name)) in dir_entries.iter().enumerate().skip(offset as usize) {
            // Use i+1 as the next offset (standard FUSE pattern)
            if reply.add(INodeNo(*ino), (i + 1) as u64, *file_type, name) {
                // Buffer full, entry was NOT added
                break;
            }
        }

        reply.ok();

        let total_time = start_time.elapsed();

        // PERFORMANCE: Only log slow operations (>1s) to reduce hot path overhead
        // Changed from logging all Movies directory reads to only logging slow operations
        if total_time.as_millis() > 1000 {
            info!(
                "SLOW readdir '{}' total={:.3}s (path_resolve={:.3}ms, read_dir={:.3}ms, collect={:.3}ms, validation={:.3}ms, filtering={:.3}ms) entries={}/{}",
                path.display(),
                total_time.as_secs_f64(),
                after_path_resolve.duration_since(start_time).as_secs_f64() * 1000.0,
                after_read_dir.duration_since(after_path_resolve).as_secs_f64() * 1000.0,
                after_collect.duration_since(after_read_dir).as_secs_f64() * 1000.0,
                after_validation.duration_since(after_collect).as_secs_f64() * 1000.0,
                after_filtering.duration_since(after_validation).as_secs_f64() * 1000.0,
                dir_entries.len(),
                total_entries
            );
        } else {
            debug!(
                "readdir '{}' total={:.3}ms entries={}/{}",
                path.display(),
                total_time.as_secs_f64() * 1000.0,
                dir_entries.len(),
                total_entries
            );
        }
    }
    
    fn open(&self, _req: &Request, ino: INodeNo, flags: OpenFlags, _kill_suid_gid: bool, reply: ReplyOpen) {
        let ino = ino.0;
        debug!("open: ino={}", ino);

        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        // Opening a merged subtitle for writing makes it a real file first.
        if flags.0 & libc::O_ACCMODE != libc::O_RDONLY && !self.filter_engine.read_only_enabled() {
            if let Err(e) = self.materialize_virtual_sub(&path, flags.0 & libc::O_TRUNC != 0) {
                reply.error(Errno::from(e));
                return;
            }
        }

        // A file rargate just wrote is opened from the source: rar2fs may not have
        // caught up with it yet (or with its deletion).
        let recent = lock(&self.recent).lookup(&path);
        let opened = match (recent, self.virtual_file(&path)) {
            (None, Some(vf)) => self.open_virtual(&vf),
            (Some(Change::Deleted), _) => std::fs::File::open(self.source_path(&path)).map(OpenFile::Plain),
            (Some(Change::Created), _) => std::fs::File::open(self.source_path(&path))
                .or_else(|_| std::fs::File::open(self.backend_path(&path)))
                .map(OpenFile::Plain),
            (None, None) => std::fs::File::open(self.backend_path(&path)).map(OpenFile::Plain),
        };

        match opened {
            Ok(file) => {
                let fh = {
                    let mut h = lock(&self.handles);
                    let fh = h.next_fh;
                    h.next_fh = h.next_fh.wrapping_add(1);
                    if h.next_fh == 0 { h.next_fh = 1; }  // skip 0 — reserved/sentinel
                    h.open_files.insert(fh, Arc::new(file));
                    fh
                };
                reply.opened(FileHandle(fh), FopenFlags::empty());
            }
            Err(e) => reply.error(Errno::from(e)),
        }
    }

    fn read(&self, _req: &Request, ino: INodeNo, fh: FileHandle, offset: u64, size: u32, _flags: OpenFlags, _lock: Option<LockOwner>, reply: ReplyData) {
        let (ino, fh) = (ino.0, fh.0);
        debug!("read: ino={}, fh={}, offset={}, size={}", ino, fh, offset, size);

        use std::io::{Read, Seek, SeekFrom};
        use std::os::unix::fs::FileExt;

        // Clone the handle out so the table lock isn't held across the rar2fs read.
        let cached = lock(&self.handles).open_files.get(&fh).cloned();
        let file = match cached {
            Some(f) => f,
            None => {
                // Fallback: kernel cached read after our restart, or a caller that
                // skipped open(). Re-open on the fly so we don't return EBADF —
                // but log it because the open/release path is the supported one.
                warn!("read fallback: no cached handle for fh={} ino={} offset={} — re-opening backend file. \
                       If this fires repeatedly, the FUSE handle table has regressed and rar2fs will be under \
                       open/close pressure again.", fh, ino, offset);
                let path = match self.get_path_from_inode(ino) {
                    Some(path) => path.clone(),
                    None => { reply.error(Errno::ENOENT); return; }
                };
                if let Some(vf) = self.virtual_file(&path) {
                    let data = self.open_virtual(&vf).and_then(|h| match &h {
                        OpenFile::Virtual(vf, files) => vf.read(offset, size as usize, |p, o, b| read_exact_at(&files[p], o, b)),
                        OpenFile::Plain(_) => unreachable!(),
                    });
                    match data {
                        Ok(d) => reply.data(&d),
                        Err(_) => reply.error(Errno::EIO),
                    }
                    return;
                }
                let backend_path = self.backend_path(&path);
                match std::fs::File::open(&backend_path) {
                    Ok(mut f) => {
                        if f.seek(SeekFrom::Start(offset)).is_err() {
                            reply.error(Errno::EIO);
                            return;
                        }
                        let mut buffer = vec![0u8; size as usize];
                        match f.read(&mut buffer) {
                            Ok(n) => { buffer.truncate(n); reply.data(&buffer); }
                            Err(_) => reply.error(Errno::EIO),
                        }
                    }
                    Err(_) => reply.error(Errno::ENOENT),
                }
                return;
            }
        };

        // Use read_at (pread) to avoid clobbering the file's seek position —
        // FUSE reads can arrive out of order from multiple concurrent readers
        // sharing one file handle.
        match &*file {
            OpenFile::Plain(file) => {
                let mut buffer = vec![0u8; size as usize];
                match file.read_at(&mut buffer, offset) {
                    Ok(bytes_read) => {
                        buffer.truncate(bytes_read);
                        reply.data(&buffer);
                    }
                    Err(_) => reply.error(Errno::EIO),
                }
            }
            OpenFile::Virtual(vf, files) => {
                match vf.read(offset, size as usize, |p, o, b| read_exact_at(&files[p], o, b)) {
                    Ok(data) => reply.data(&data),
                    Err(e) => {
                        warn!("read of merged multi-CD file failed at offset {}: {}", offset, e);
                        reply.error(Errno::EIO)
                    }
                }
            }
        }
    }

    fn release(&self, _req: &Request, _ino: INodeNo, fh: FileHandle, _flags: OpenFlags, _lock_owner: Option<LockOwner>, _flush: bool, reply: ReplyEmpty) {
        let fh = fh.0;
        debug!("release: fh={}", fh);
        let mut h = lock(&self.handles);
        h.open_files.remove(&fh);
        // HashMap retains its bucket allocation across removals — peak open-file count
        // sticks as the steady-state memory until we explicitly shrink. When the map
        // fully drains, reclaim the buckets so a one-time burst (e.g. a scanner that
        // briefly opened thousands of files) doesn't leave permanent overhead.
        if h.open_files.is_empty() && h.open_files.capacity() > 64 {
            h.open_files.shrink_to_fit();
        }
        drop(h);
        reply.ok();
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: fuser::ReplyEmpty) {
        let parent = parent.0;
        match self.check_delete_allowed(parent, name) {
            Ok(child_path) => {
                let result = std::fs::remove_file(self.source_path(&child_path));
                // Already gone counts too: it clears a stale entry rar2fs still shows.
                if result.as_ref().map_or_else(|e| e.kind() == std::io::ErrorKind::NotFound, |_| true) {
                    self.forget_inode(&child_path);
                    self.note_change(&child_path, Change::Deleted);
                }
                match result {
                    Ok(_) => reply.ok(),
                    Err(e) => reply.error(Errno::from(e)),
                }
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: fuser::ReplyEmpty) {
        let parent = parent.0;
        match self.check_delete_allowed(parent, name) {
            Ok(child_path) => {
                let result = std::fs::remove_dir(self.source_path(&child_path));
                // Already gone counts too: it clears a stale entry rar2fs still shows.
                if result.as_ref().map_or_else(|e| e.kind() == std::io::ErrorKind::NotFound, |_| true) {
                    self.forget_inode(&child_path);
                    self.note_change(&child_path, Change::Deleted);
                }
                match result {
                    Ok(_) => reply.ok(),
                    Err(e) => reply.error(Errno::from(e)),
                }
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: fuser::ReplyData) {
        let ino = ino.0;
        debug!("readlink: ino={}", ino);

        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let backend_path = self.backend_path(&path);

        match std::fs::read_link(&backend_path) {
            Ok(target) => {
                reply.data(target.to_string_lossy().as_bytes());
            }
            Err(_) => reply.error(Errno::ENOENT),
        }
    }

    fn statfs(&self, _req: &Request, ino: INodeNo, reply: fuser::ReplyStatfs) {
        let ino = ino.0;
        debug!("statfs: ino={}", ino);

        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let backend_path = self.backend_path(&path);

        match nix::sys::statvfs::statvfs(&backend_path) {
            Ok(stat) => {
                reply.statfs(
                    stat.blocks(),
                    stat.blocks_free(),
                    stat.blocks_available(),
                    stat.files(),
                    stat.files_free(),
                    stat.block_size() as u32,
                    stat.name_max() as u32,
                    stat.fragment_size() as u32,
                );
            }
            Err(_) => reply.error(Errno::EIO),
        }
    }

    fn mkdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, mode: u32, _umask: u32, _owner: Owner, reply: fuser::ReplyEntry) {
        let parent = parent.0;
        debug!("mkdir: parent={}, name={:?}, mode={:o}", parent, name, mode);

        // Check global read_only mode
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked mkdir (read_only enabled): {:?}", name);
            reply.error(Errno::EROFS);
            return;
        }

        let parent_path = match self.get_path_from_inode(parent) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let dir_path = parent_path.join(name);

        // Note: We allow creating directories even in RAR-containing directories
        // This allows users to create subtitle folders, etc.
        // Only actual RAR-extracted content is protected (checked in setattr/write)

        // Write to source path (not backend which is read-only rar2fs)
        let source_path = self.source_path(&dir_path);

        match std::fs::create_dir(&source_path) {
            Ok(_) => {
                // Set permissions
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&source_path, std::fs::Permissions::from_mode(mode));
                }

                // Return the new directory's attributes
                match std::fs::metadata(&source_path) {
                    Ok(metadata) => {
                        self.note_change(&dir_path, Change::Created);
                        let ino = self.get_or_create_inode(dir_path);
                        let attr = self.build_file_attr(ino, &metadata, FileType::Directory, Some((mode & 0o7777) as u16));
                        reply.entry(&self.entry_timeout, &attr, Generation(0));
                    }
                    Err(_) => reply.error(Errno::EIO),
                }
            }
            Err(e) => {
                warn!("mkdir failed: {:?}", e);
                reply.error(Errno::from(e));
            }
        }
    }

    fn mknod(&self, _req: &Request, parent: INodeNo, name: &OsStr, mode: u32, _umask: u32, _rdev: u32, _owner: Owner, reply: fuser::ReplyEntry) {
        let parent = parent.0;
        debug!("mknod: parent={}, name={:?}, mode={:o}", parent, name, mode);

        // Check global read_only mode
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked mknod (read_only enabled): {:?}", name);
            reply.error(Errno::EROFS);
            return;
        }

        let parent_path = match self.get_path_from_inode(parent) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let file_path = parent_path.join(name);

        // Note: We allow creating files even in RAR-containing directories
        // This allows users to add subtitles, NFO files, etc.
        // Only actual RAR-extracted content is protected (checked in setattr/write)

        let source_path = self.source_path(&file_path);

        // Create empty file
        match std::fs::File::create(&source_path) {
            Ok(_) => {
                // Set permissions
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&source_path, std::fs::Permissions::from_mode(mode));
                }

                // Return the new file's attributes
                match std::fs::metadata(&source_path) {
                    Ok(metadata) => {
                        self.note_change(&file_path, Change::Created);
                        let ino = self.get_or_create_inode(file_path);
                        let attr = self.build_file_attr(ino, &metadata, FileType::RegularFile, Some((mode & 0o7777) as u16));
                        reply.entry(&self.entry_timeout, &attr, Generation(0));
                    }
                    Err(_) => reply.error(Errno::EIO),
                }
            }
            Err(e) => {
                warn!("mknod failed: {:?}", e);
                reply.error(Errno::from(e));
            }
        }
    }

    fn create(&self, _req: &Request, parent: INodeNo, name: &OsStr, mode: u32, _umask: u32, _flags: i32, _kill_suid_gid: bool, _owner: Owner, reply: ReplyCreate) {
        let parent = parent.0;
        debug!("create: parent={}, name={:?}, mode={:o}", parent, name, mode);

        // Check global read_only mode
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked create (read_only enabled): {:?}", name);
            reply.error(Errno::EROFS);
            return;
        }

        let parent_path = match self.get_path_from_inode(parent) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let file_path = parent_path.join(name);

        // Note: We allow creating files even in RAR-containing directories
        // This allows users to add subtitles, NFO files, etc.
        // Only actual RAR-extracted content is protected (checked in setattr/write)

        let source_path = self.source_path(&file_path);

        // Create empty file
        match std::fs::File::create(&source_path) {
            Ok(_) => {
                // Set permissions
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&source_path, std::fs::Permissions::from_mode(mode));
                }

                // Return the new file's attributes
                match std::fs::metadata(&source_path) {
                    Ok(metadata) => {
                        self.note_change(&file_path, Change::Created);
                        let ino = self.get_or_create_inode(file_path);
                        let attr = self.build_file_attr(ino, &metadata, FileType::RegularFile, Some((mode & 0o7777) as u16));
                        reply.created(&self.entry_timeout, &attr, Generation(0), FileHandle(0), FopenFlags::empty());
                    }
                    Err(_) => reply.error(Errno::EIO),
                }
            }
            Err(e) => {
                warn!("create failed: {:?}", e);
                reply.error(Errno::from(e));
            }
        }
    }

    fn write(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, offset: u64, data: &[u8], _write_flags: WriteFlags, _flags: OpenFlags, _lock: Option<LockOwner>, reply: ReplyWrite) {
        let ino = ino.0;
        debug!("write: ino={}, offset={}, size={}", ino, offset, data.len());

        // Check global read_only mode
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked write (read_only enabled): ino={}", ino);
            reply.error(Errno::EROFS);
            return;
        }

        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        // Check if this is protected content (extracted media or SFV-listed release file)
        if self.is_write_protected(&path) {
            warn!("Blocked write to protected file: {:?}", path);
            reply.error(Errno::EROFS);
            return;
        }

        let source_path = self.source_path(&path);

        match std::fs::OpenOptions::new().write(true).open(&source_path) {
            Ok(mut file) => {
                use std::io::{Seek, SeekFrom, Write};

                if file.seek(SeekFrom::Start(offset)).is_err() {
                    reply.error(Errno::EIO);
                    return;
                }

                match file.write(data) {
                    Ok(bytes_written) => {
                        // rar2fs keeps the old size for a while; serve this file
                        // from the source until it catches up.
                        self.note_change(&path, Change::Created);
                        reply.written(bytes_written as u32);
                    }
                    Err(_) => reply.error(Errno::EIO),
                }
            }
            Err(_) => reply.error(Errno::ENOENT),
        }
    }

    fn setattr(&self, _req: &Request, ino: INodeNo, mode: Option<u32>, uid: Option<u32>, gid: Option<u32>, size: Option<u64>, atime: Option<fuser::TimeOrNow>, mtime: Option<fuser::TimeOrNow>, _ctime: Option<std::time::SystemTime>, _fh: Option<FileHandle>, _crtime: Option<std::time::SystemTime>, _chgtime: Option<std::time::SystemTime>, _bkuptime: Option<std::time::SystemTime>, flags: Option<BsdFileFlags>, _kill_suid_gid: bool, reply: ReplyAttr) {
        let ino = ino.0;
        debug!("setattr: ino={}, mode={:?}, uid={:?}, gid={:?}, size={:?}", ino, mode, uid, gid, size);

        // Check global read_only mode
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked setattr (read_only enabled): ino={}", ino);
            reply.error(Errno::EROFS);
            return;
        }

        let path = match self.get_path_from_inode(ino) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        // Truncating or changing a merged subtitle makes it a real file first.
        if let Err(e) = self.materialize_virtual_sub(&path, size == Some(0)) {
            reply.error(Errno::from(e));
            return;
        }

        // Check if this is protected content (extracted media or SFV-listed release file)
        if self.is_write_protected(&path) {
            warn!("Blocked setattr on protected file: {:?}", path);
            reply.error(Errno::EROFS);
            return;
        }

        let source_path = self.source_path(&path);

        // Apply mode
        #[cfg(unix)]
        if let Some(mode) = mode {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&source_path, std::fs::Permissions::from_mode(mode));
        }

        // Apply uid/gid
        #[cfg(unix)]
        if uid.is_some() || gid.is_some() {
            use nix::unistd::{Uid, Gid};
            let uid = uid.map(Uid::from_raw);
            let gid = gid.map(Gid::from_raw);
            let _ = nix::unistd::chown(&source_path, uid, gid);
        }

        // Apply size (truncate)
        // Must open for writing: ftruncate on a read-only fd fails (EINVAL), which
        // used to be ignored, so `> file` over a longer file left its old tail.
        // The kernel sends truncation here (no FUSE_ATOMIC_O_TRUNC), O_TRUNC included.
        if let Some(size) = size {
            let truncated = std::fs::OpenOptions::new()
                .write(true)
                .open(&source_path)
                .and_then(|file| file.set_len(size));
            if let Err(e) = truncated {
                warn!("truncate {:?} to {} failed: {}", path, size, e);
                reply.error(Errno::from(e));
                return;
            }
        }

        // Apply timestamps
        if atime.is_some() || mtime.is_some() {
            use filetime::{FileTime, set_file_times};

            let metadata = match std::fs::metadata(&source_path) {
                Ok(m) => m,
                Err(_) => {
                    reply.error(Errno::EIO);
                    return;
                }
            };

            let atime = match atime {
                Some(fuser::TimeOrNow::SpecificTime(t)) => FileTime::from_system_time(t),
                Some(fuser::TimeOrNow::Now) => FileTime::now(),
                None => FileTime::from_system_time(metadata.accessed().unwrap_or(UNIX_EPOCH)),
            };

            let mtime = match mtime {
                Some(fuser::TimeOrNow::SpecificTime(t)) => FileTime::from_system_time(t),
                Some(fuser::TimeOrNow::Now) => FileTime::now(),
                None => FileTime::from_system_time(metadata.modified().unwrap_or(UNIX_EPOCH)),
            };

            let _ = set_file_times(&source_path, atime, mtime);
        }

        // Suppress unused variable warnings
        let _ = flags;

        // Return updated attributes
        match std::fs::metadata(&source_path) {
            Ok(metadata) => {
                let file_type = if metadata.is_dir() {
                    FileType::Directory
                } else if metadata.is_symlink() {
                    FileType::Symlink
                } else {
                    FileType::RegularFile
                };
                self.note_change(&path, Change::Created);
                let attr = self.build_file_attr(ino, &metadata, file_type, None);
                reply.attr(&self.attr_timeout, &attr);
            }
            Err(_) => reply.error(Errno::EIO),
        }
    }

    fn rename(&self, _req: &Request, parent: INodeNo, name: &OsStr, newparent: INodeNo, newname: &OsStr, _flags: RenameFlags, _owner: Option<Owner>, reply: fuser::ReplyEmpty) {
        let (parent, newparent) = (parent.0, newparent.0);
        debug!("rename: parent={}, name={:?}, newparent={}, newname={:?}", parent, name, newparent, newname);

        // Check global read_only mode
        if self.filter_engine.read_only_enabled() {
            warn!("Blocked rename (read_only enabled): {:?}", name);
            reply.error(Errno::EROFS);
            return;
        }

        let parent_path = match self.get_path_from_inode(parent) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let newparent_path = match self.get_path_from_inode(newparent) {
            Some(path) => path.clone(),
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let old_path = parent_path.join(name);
        let new_path = newparent_path.join(newname);

        // Protect extracted media and SFV-listed release files from being renamed.
        // New companion files (subtitles, nfo) not named in the SFV are allowed.
        if self.is_write_protected(&old_path) {
            warn!("Blocked rename of protected content: {:?}", old_path);
            reply.error(Errno::EROFS);
            return;
        }

        // Don't check destination - it doesn't exist yet during rename!
        // Only the source file matters for RAR protection.
        // New files (including renamed destinations) are always writable.

        let old_source = self.source_path(&old_path);
        let new_source = self.source_path(&new_path);

        match std::fs::rename(&old_source, &new_source) {
            Ok(_) => {
                let is_dir = std::fs::metadata(&new_source).map(|m| m.is_dir()).unwrap_or(false);
                self.rename_inodes(&old_path, &new_path, is_dir);
                {
                    let mut r = lock(&self.recent);
                    r.rename_tree(&old_path, &new_path);
                    r.note(old_path, Change::Deleted);
                    r.note(new_path, Change::Created);
                }
                reply.ok();
            }
            Err(e) => reply.error(Errno::from(e)),
        }
    }
}
