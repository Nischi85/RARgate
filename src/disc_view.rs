//! Cache and background scans behind `filters.disc_images: dvd` (see dvd.rs).
//!
//! A folder's disc images are judged once per image identity (size + mtime):
//!
//! - inside a compressed RAR, or not a DVD-Video image (e.g. Blu-ray): shown as is;
//! - otherwise its titles are read once, front to back, to find the subtitle packs
//!   and any timestamp restarts. That takes a minute for a full disc and runs in the
//!   background, one image at a time; until it is done the image is shown as is.
//!   The result is saved in the cache folder (`filters.disc_images_cache`), so a
//!   restart or reboot doesn't read the disc again.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tracing::{info, warn};

use crate::avi_merge::Piece;
use crate::cd_stack::VirtualFile;
use crate::dvd::{self, Scan, Title};

/// How long a folder's layout is trusted before its listing is read again.
const FOLDER_TTL: Duration = Duration::from_secs(30);
/// Where scans are saved when `filters.disc_images_cache` is not set. On unRAID this
/// is RAM: kept across rargate restarts, lost on reboot.
pub const DEFAULT_CACHE_DIR: &str = "/var/cache/rargate/dvd";

/// Is `name` a disc image rargate may convert?
pub fn is_image(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".iso") || lower.ends_with(".img")
}

/// Cheap pre-check before any I/O: can `name` be one of the virtual files?
pub fn could_be_virtual(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".vob") || lower.ends_with(".idx") || lower.ends_with(".sub")
}

/// A disc image in a folder, as `filesystem.rs` finds it.
pub struct Candidate {
    /// File name in the folder (a flattened multi-CD name is fine).
    pub name: String,
    /// Mount-relative real path of the image, what virtual files read from.
    pub real: PathBuf,
    /// The image in the rar2fs backend.
    pub backend: PathBuf,
    /// The folder holding the image's RAR set on the source side, if any.
    pub source_dir: PathBuf,
}

/// A folder's converted images: their names (hidden from listings) and the files
/// shown instead.
#[derive(Debug, Default)]
pub struct Folder {
    pub hidden: Vec<String>,
    pub files: Vec<(String, Arc<VirtualFile>)>,
}

impl Folder {
    pub fn file(&self, name: &str) -> Option<Arc<VirtualFile>> {
        self.files.iter().find(|(n, _)| n == name).map(|(_, f)| Arc::clone(f))
    }

    pub fn hides(&self, name: &str) -> bool {
        self.hidden.iter().any(|n| n == name)
    }
}

/// An image's virtual files: (name, file).
type Files = Arc<Vec<(String, Arc<VirtualFile>)>>;

enum State {
    Scanning,
    Refused,
    Ready(Files),
}

type Identity = (u64, i64);
/// Folder -> (when read, its converted images or `None`).
type FolderCache = HashMap<PathBuf, (Instant, Option<Arc<Folder>>)>;

pub struct DiscViews {
    /// Mount-relative real image path -> (identity, state).
    images: Mutex<HashMap<PathBuf, (Identity, State)>>,
    folders: Mutex<FolderCache>,
    /// Held by the scan in progress: one image at a time.
    scan_lock: Mutex<()>,
    cache_dir: PathBuf,
    /// `filters.disc_subtitles: external`.
    external_subs: bool,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// FNV-1a: a hash that stays the same across builds, for cache file names.
/// Make the scan cache writable by its owner only: the folder 0755, its files
/// 0644 (v1.7.0 left them open to everyone). Only rargate writes there.
fn lock_down(dir: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let set = |p: &Path, mode: u32| {
        if let Ok(m) = std::fs::symlink_metadata(p) {
            if !m.file_type().is_symlink() && m.permissions().mode() & 0o7777 != mode {
                if let Err(e) = std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)) {
                    warn!("Could not restrict {}: {e}", p.display());
                }
            }
        }
    };
    set(dir, 0o755);
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            if e.file_type().is_ok_and(|t| t.is_file()) {
                set(&e.path(), 0o644);
            }
        }
    }
}

/// Write a scan file whole (temporary file, then rename), owner-writable only.
fn save(dir: &Path, file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    std::fs::DirBuilder::new().recursive(true).mode(0o755).create(dir)?;
    let tmp = file.with_extension("tmp");
    let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o644).open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, file)
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3))
}

fn stem(name: &str) -> &str {
    name.rfind('.').map_or(name, |i| &name[..i])
}

/// The virtual files for one image's titles. With `external_subs`, subtitles move
/// out of the `.vob` into VobSub pairs; otherwise they stay in it.
fn files_for(
    name: &str,
    real: &Path,
    titles: &[Title],
    scans: &HashMap<String, Scan>,
    external_subs: bool,
) -> Vec<(String, Arc<VirtualFile>)> {
    let empty = Scan::default();
    let vf = |pieces| Arc::new(VirtualFile::new(pieces, vec![real.to_path_buf()], real.to_path_buf()));
    let mut out = Vec::new();
    for (n, t) in titles.iter().enumerate() {
        let scan = scans.get(&t.key()).unwrap_or(&empty);
        let base = dvd::title_stem(stem(name), n);
        if !external_subs {
            let keep_subs = Scan { packs: Vec::new(), jumps: scan.jumps.clone(), origin: scan.origin };
            let mut pieces = dvd::vob_pieces(t, &keep_subs, 0);
            let heads = dvd::subtitle_announcements(scan);
            if !heads.is_empty() {
                pieces.insert(0, Piece::Mem(heads));
            }
            out.push((format!("{base}.vob"), vf(pieces)));
            continue;
        }
        out.push((format!("{base}.vob"), vf(dvd::vob_pieces(t, scan, 0))));
        for s in dvd::sub_files(t, scan, 0) {
            out.push((format!("{base}{}.idx", s.suffix), vf(vec![Piece::Mem(s.idx)])));
            out.push((format!("{base}{}.sub", s.suffix), vf(s.sub)));
        }
    }
    out
}

impl DiscViews {
    pub fn new(cache_dir: PathBuf, external_subs: bool) -> Arc<Self> {
        lock_down(&cache_dir);
        Arc::new(Self {
            images: Mutex::new(HashMap::new()),
            folders: Mutex::new(HashMap::new()),
            scan_lock: Mutex::new(()),
            cache_dir,
            external_subs,
        })
    }

    /// Drop the cached layout of `dir`, e.g. after a file in it changed.
    pub fn forget(&self, dir: &Path) {
        lock(&self.folders).remove(dir);
    }

    /// The converted images of folder `dir` (mount-relative), cached for FOLDER_TTL.
    /// `list` is called when the cache has to be rebuilt: the folder's disc images,
    /// and the names of every file already in it.
    pub fn folder(
        self: &Arc<Self>,
        dir: &Path,
        list: impl FnOnce() -> (Vec<Candidate>, Vec<String>),
    ) -> Option<Arc<Folder>> {
        if let Some((at, f)) = lock(&self.folders).get(dir) {
            if at.elapsed() < FOLDER_TTL {
                return f.clone();
            }
        }
        let mut folder = Folder::default();
        let (candidates, existing) = list();
        for c in candidates {
            let Some(files) = self.image(dir, &c) else { continue };
            // A real file with a virtual name wins; the image then stays visible.
            if files.iter().any(|(n, _)| existing.contains(n)) {
                continue;
            }
            folder.hidden.push(c.name);
            folder.files.extend(files.iter().cloned());
        }
        let folder = (!folder.hidden.is_empty()).then(|| Arc::new(folder));
        let mut f = lock(&self.folders);
        if f.len() > 10_000 {
            f.retain(|_, (at, _)| at.elapsed() < FOLDER_TTL);
        }
        f.insert(dir.to_path_buf(), (Instant::now(), folder.clone()));
        folder
    }

    /// The virtual files of one image, or `None` while it is shown as is.
    fn image(self: &Arc<Self>, dir: &Path, c: &Candidate) -> Option<Files> {
        use std::os::unix::fs::MetadataExt;
        let md = std::fs::metadata(&c.backend).ok()?;
        let id = (md.len(), md.mtime());
        if let Some((known, state)) = lock(&self.images).get(&c.real) {
            if *known == id {
                return match state {
                    State::Ready(files) => Some(Arc::clone(files)),
                    State::Scanning | State::Refused => None,
                };
            }
        }
        let state = self.judge(dir, c, id);
        let files = match &state {
            State::Ready(files) => Some(Arc::clone(files)),
            _ => None,
        };
        lock(&self.images).insert(c.real.clone(), (id, state));
        files
    }

    fn judge(self: &Arc<Self>, dir: &Path, c: &Candidate, id: Identity) -> State {
        let real_name = c.real.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if crate::rar_volumes::stored_in_rar(&c.source_dir, real_name) == Some(false) {
            info!("Disc image shown as is: {}: compressed inside its RAR set, which can't be read out of order", c.real.display());
            return State::Refused;
        }
        let titles = match std::fs::File::open(&c.backend).map_err(|e| e.to_string()).and_then(|mut f| dvd::read_disc(&mut f)) {
            Ok(t) if !t.is_empty() => t,
            Ok(_) => {
                info!("Disc image shown as is: {}: no playable title", c.real.display());
                return State::Refused;
            }
            Err(e) => {
                info!("Disc image shown as is: {}: {e}", c.real.display());
                return State::Refused;
            }
        };
        let cache_file = self.cache_dir.join(format!("{:016x}.json", fnv(format!("{}\0{}\0{}", c.real.display(), id.0, id.1).as_bytes())));
        let saved = std::fs::read(&cache_file)
            .ok()
            .and_then(|b| serde_json::from_slice::<HashMap<String, Scan>>(&b).ok())
            .filter(|s| titles.iter().all(|t| s.get(&t.key()).is_some_and(|x| x.fits(t))));
        if let Some(scans) = saved {
            let files = files_for(&c.name, &c.real, &titles, &scans, self.external_subs);
            info!("Disc image converted: {} ({} titles, {} files)", c.real.display(), titles.len(), files.len());
            return State::Ready(Arc::new(files));
        }

        info!("Disc image queued for a scan: {}", c.real.display());
        let me = Arc::clone(self);
        let (dir, name, real, backend) = (dir.to_path_buf(), c.name.clone(), c.real.clone(), c.backend.clone());
        std::thread::spawn(move || {
            let _one_at_a_time = lock(&me.scan_lock);
            let started = Instant::now();
            let scanned = (|| -> Result<HashMap<String, Scan>, String> {
                let mut f = std::fs::File::open(&backend).map_err(|e| e.to_string())?;
                let mut scans = HashMap::new();
                for t in &titles {
                    scans.insert(t.key(), dvd::scan_title(&mut f, t)?);
                }
                Ok(scans)
            })();
            let state = match scanned {
                Ok(scans) => {
                    if let Err(e) = save(&me.cache_dir, &cache_file, &serde_json::to_vec(&scans).unwrap_or_default()) {
                        warn!("Could not save the scan of {}: {e}", real.display());
                    }
                    let files = files_for(&name, &real, &titles, &scans, me.external_subs);
                    info!(
                        "Disc image converted: {} ({} titles, {} files; scanned in {:.0?})",
                        real.display(),
                        titles.len(),
                        files.len(),
                        started.elapsed()
                    );
                    State::Ready(Arc::new(files))
                }
                Err(e) => {
                    warn!("Disc image shown as is: {}: scan failed: {e}", real.display());
                    State::Refused
                }
            };
            lock(&me.images).insert(real, (id, state));
            me.forget(&dir);
        });
        State::Scanning
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_is_owner_writable_only() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let root = std::env::temp_dir().join(format!("rargate-dvd-perm-{}", std::process::id()));
        let dir = root.join("dvd");
        let file = dir.join("a.json");
        save(&dir, &file, b"{}").unwrap();
        assert_eq!((mode(&dir), mode(&file)), (0o755, 0o644));
        assert_eq!(std::fs::read(&file).unwrap(), b"{}");
        assert!(!dir.join("a.tmp").exists());
        // Left open by v1.7.0: closed again at start.
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o666)).unwrap();
        lock_down(&dir);
        assert_eq!((mode(&dir), mode(&file)), (0o755, 0o644));
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// Convert a real image and write its virtual files out:
    /// `DVD_IMAGE=/path/x.img DVD_OUT=/dir cargo test --release dump_image -- --ignored`
    #[test]
    #[ignore]
    fn dump_image() {
        use std::os::unix::fs::FileExt;
        let image = PathBuf::from(std::env::var("DVD_IMAGE").unwrap());
        let out = PathBuf::from(std::env::var("DVD_OUT").unwrap());
        let mut f = std::fs::File::open(&image).unwrap();
        let titles = dvd::read_disc(&mut f).unwrap();
        let mut scans = HashMap::new();
        for t in &titles {
            let scan = dvd::scan_title(&mut f, t).unwrap();
            eprintln!("title {}: {} ms, {} cells, subs {:?}, jumps {:?}", t.key(), t.duration_ms, t.cells.len(), t.subs, scan.jumps);
            scans.insert(t.key(), scan);
        }
        let name = image.file_name().unwrap().to_str().unwrap();
        std::fs::create_dir_all(&out).unwrap();
        let external = std::env::var("DVD_SUBS").is_ok_and(|v| v == "external");
        for (n, vf) in files_for(name, &image, &titles, &scans, external) {
            let mut w = std::io::BufWriter::new(std::fs::File::create(out.join(&n)).unwrap());
            let mut off = 0;
            while off < vf.size {
                let chunk = vf.read(off, 8 << 20, |_, o, buf| f.read_exact_at(buf, o)).unwrap();
                std::io::Write::write_all(&mut w, &chunk).unwrap();
                off += chunk.len() as u64;
            }
            eprintln!("{n}: {} bytes, {} pieces", vf.size, vf.pieces.len());
        }
    }

    #[test]
    fn names() {
        assert!(is_image("x.ISO") && is_image("a-cd1.img") && !is_image("x.mkv"));
        assert!(could_be_virtual("x.vob") && could_be_virtual("x.swe.IDX") && could_be_virtual("x.sub"));
        assert!(!could_be_virtual("x.srt"));
        assert_eq!(stem("movie-cd1.img"), "movie-cd1");
        assert_eq!(fnv(b"a"), 0xaf63_dc4c_8601_ec8c);
    }
}
