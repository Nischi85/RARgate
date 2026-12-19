//! Short-lived record of namespace changes rargate made itself.
//!
//! rargate writes to the SOURCE tree but answers lookups from the rar2fs BACKEND,
//! and rar2fs (plus the kernel's own cache of the rar2fs mount) can lag the source
//! by a few seconds. Without this record a delete followed by a quick re-create of
//! the same name went wrong: the lookup in between still saw the deleted file in
//! rar2fs, rargate handed the kernel a positive entry, the kernel pinned it for
//! `entry_timeout` (600 s), and the re-create's open then failed with ENOENT.
//!
//! For a path changed through rargate within the last `ttl`, the source tree is
//! authoritative: a `Deleted` path exists only if the source has it again, and a
//! `Created` path (or anything under a just-created/renamed directory) is read from
//! the source first, so rar2fs's stale size/existence never reaches the kernel.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How long rargate trusts its own record over rar2fs. rar2fs was measured
/// catching up within ~3 s; this leaves a wide margin and is still far below the
/// 600 s the kernel would otherwise pin a wrong answer for.
pub const RECENT_CHANGE_TTL: Duration = Duration::from_secs(60);

/// Prune expired entries once the table grows past this many.
const PRUNE_THRESHOLD: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Change {
    /// Created, written or renamed-to through rargate.
    Created,
    /// Unlinked, rmdir'd or renamed-away through rargate.
    Deleted,
}

pub struct RecentChanges {
    ttl: Duration,
    map: HashMap<PathBuf, (Change, Instant)>,
}

impl RecentChanges {
    pub fn new(ttl: Duration) -> Self {
        Self { ttl, map: HashMap::new() }
    }

    pub fn note(&mut self, path: PathBuf, change: Change) {
        if self.map.len() >= PRUNE_THRESHOLD {
            let ttl = self.ttl;
            self.map.retain(|_, (_, at)| at.elapsed() < ttl);
        }
        self.map.insert(path, (change, Instant::now()));
    }

    fn live(&self, path: &Path) -> Option<Change> {
        match self.map.get(path) {
            Some((change, at)) if at.elapsed() < self.ttl => Some(*change),
            _ => None,
        }
    }

    /// The change that governs `path`: its own record if it has one, otherwise
    /// `Created` when an ancestor was just created or renamed into place (rar2fs
    /// may not list the moved directory's contents yet). A deleted ancestor
    /// doesn't propagate: the kernel can't reach a child through a gone parent.
    pub fn lookup(&self, path: &Path) -> Option<Change> {
        if let Some(change) = self.live(path) {
            return Some(change);
        }
        path.ancestors()
            .skip(1)
            .any(|a| self.live(a) == Some(Change::Created))
            .then_some(Change::Created)
    }

    /// Live records directly inside `dir`, for patching a rar2fs listing.
    pub fn children_of(&self, dir: &Path) -> Vec<(String, Change)> {
        self.map
            .iter()
            .filter(|(p, (_, at))| at.elapsed() < self.ttl && p.parent() == Some(dir))
            .filter_map(|(p, (c, _))| Some((p.file_name()?.to_string_lossy().into_owned(), *c)))
            .collect()
    }

    /// Re-key everything at or under `from` to `to` after a directory rename, so
    /// records made inside the old tree keep applying under its new name.
    pub fn rename_tree(&mut self, from: &Path, to: &Path) {
        let moved: Vec<PathBuf> = self
            .map
            .keys()
            .filter(|p| p.starts_with(from) && p.as_path() != from)
            .cloned()
            .collect();
        for old in moved {
            if let (Some(v), Ok(rest)) = (self.map.remove(&old), old.strip_prefix(from)) {
                self.map.insert(to.join(rest), v);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> PathBuf {
        PathBuf::from(s)
    }

    #[test]
    fn exact_records_win() {
        let mut r = RecentChanges::new(RECENT_CHANGE_TTL);
        r.note(p("/Movies/a.srt"), Change::Created);
        r.note(p("/Movies/a.srt"), Change::Deleted);
        assert_eq!(r.lookup(&p("/Movies/a.srt")), Some(Change::Deleted));
        assert_eq!(r.lookup(&p("/Movies/b.srt")), None);
    }

    #[test]
    fn created_directory_covers_its_contents() {
        let mut r = RecentChanges::new(RECENT_CHANGE_TTL);
        r.note(p("/Movies/New.Dir"), Change::Created);
        assert_eq!(r.lookup(&p("/Movies/New.Dir/sub/x.mkv")), Some(Change::Created));
        r.note(p("/Movies/Gone.Dir"), Change::Deleted);
        assert_eq!(r.lookup(&p("/Movies/Gone.Dir/x.mkv")), None);
    }

    #[test]
    fn records_expire() {
        let mut r = RecentChanges::new(Duration::ZERO);
        r.note(p("/a"), Change::Deleted);
        assert_eq!(r.lookup(&p("/a")), None);
        assert!(r.children_of(&p("/")).is_empty());
    }

    #[test]
    fn children_are_direct_only() {
        let mut r = RecentChanges::new(RECENT_CHANGE_TTL);
        r.note(p("/M/a"), Change::Created);
        r.note(p("/M/b"), Change::Deleted);
        r.note(p("/M/d/c"), Change::Created);
        let mut kids = r.children_of(&p("/M"));
        kids.sort();
        assert_eq!(kids, vec![("a".into(), Change::Created), ("b".into(), Change::Deleted)]);
    }

    #[test]
    fn rename_moves_records_under_the_tree() {
        let mut r = RecentChanges::new(RECENT_CHANGE_TTL);
        r.note(p("/M/old/sub.srt"), Change::Created);
        r.note(p("/M/older"), Change::Created);
        r.rename_tree(&p("/M/old"), &p("/M/new"));
        assert_eq!(r.lookup(&p("/M/new/sub.srt")), Some(Change::Created));
        assert_eq!(r.live(&p("/M/old/sub.srt")), None);
        assert_eq!(r.live(&p("/M/older")), Some(Change::Created), "prefix match must be by component");
    }
}
