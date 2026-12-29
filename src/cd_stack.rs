//! Multi-CD flattening (`filters.flatten_multi_cd`).
//!
//! Old DVDRip releases ship split across part folders:
//!
//! ```text
//! Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF/CD1/dvf-rba-xvid.avi
//! Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF/CD2/dvf-rbb-xvid.avi
//! ```
//!
//! Media servers stack parts only when they sit in ONE folder with names that differ
//! by a `cdN` marker, so each part becomes its own movie, identified from a file name
//! that often carries no title. When enabled, rargate shows such a release flattened:
//!
//! ```text
//! Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF/Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF-cd1.avi
//! Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF/Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF-cd2.avi
//! ```
//!
//! Companion files that share the part's media stem (`dvf-rba-xvid.en.srt`) follow
//! with the same rename. Nothing on disk changes: the virtual names map back to the
//! real part files, and the part folders stay reachable by name (only hidden from
//! listings), so a path recorded before the switch keeps resolving.
//!
//! With `merge`, AVI parts are instead shown as ONE file, `<release>.avi`, built on
//! the fly (see avi_merge.rs), with per-language `.srt` files merged to match.
//!
//! This module holds the pure naming logic; `filesystem.rs` owns the I/O and cache.

use std::path::PathBuf;
use std::sync::Arc;

use crate::avi_merge::Piece;

/// A file that exists only in rargate's view: pieces of memory and of real files.
#[derive(Debug)]
pub struct VirtualFile {
    pub pieces: Vec<Piece>,
    /// Where each piece starts in the file (same order as `pieces`).
    starts: Vec<u64>,
    pub size: u64,
    /// Mount-relative real paths that `Piece::Part` indexes into.
    pub parts: Vec<PathBuf>,
    /// Mount-relative real path whose timestamps the virtual file reports.
    pub stat_path: PathBuf,
}

impl VirtualFile {
    pub fn new(pieces: Vec<Piece>, parts: Vec<PathBuf>, stat_path: PathBuf) -> Self {
        let mut starts = Vec::with_capacity(pieces.len());
        let mut size = 0u64;
        for p in &pieces {
            starts.push(size);
            size += p.len();
        }
        Self { pieces, starts, size, parts, stat_path }
    }

    /// Read up to `size` bytes at `offset`. `read_part(part, offset, buf)` must fill
    /// `buf` completely from that part file.
    pub fn read(
        &self,
        offset: u64,
        size: usize,
        mut read_part: impl FnMut(usize, u64, &mut [u8]) -> std::io::Result<()>,
    ) -> std::io::Result<Vec<u8>> {
        let end = self.size.min(offset.saturating_add(size as u64));
        let mut out = Vec::with_capacity(end.saturating_sub(offset) as usize);
        // A DVD title has tens of thousands of pieces: find the first one by search.
        let first = self.starts.partition_point(|&s| s <= offset).saturating_sub(1);
        for (piece, &start) in self.pieces[first..].iter().zip(&self.starts[first..]) {
            if start >= end {
                break;
            }
            let len = piece.len();
            let (lo, hi) = (offset.max(start), end.min(start + len));
            if lo < hi {
                let (from, n) = (lo - start, (hi - lo) as usize);
                match piece {
                    Piece::Mem(m) => out.extend_from_slice(&m[from as usize..from as usize + n]),
                    Piece::Part { part, offset: base, .. } => {
                        let at = out.len();
                        out.resize(at + n, 0);
                        read_part(*part, base + from, &mut out[at..])?;
                    }
                    Piece::Packs { part, offset: base, edit, .. } => {
                        // Whole packs only: an edit needs the pack's header.
                        const P: u64 = crate::dvd::PACK as u64;
                        let (first, last) = (from / P, (from + n as u64 - 1) / P);
                        let mut buf = vec![0u8; ((last - first + 1) * P) as usize];
                        read_part(*part, base + first * P, &mut buf)?;
                        for pack in buf.chunks_exact_mut(crate::dvd::PACK) {
                            edit.apply(pack.try_into().expect("whole pack"));
                        }
                        let skip = (from - first * P) as usize;
                        out.extend_from_slice(&buf[skip..skip + n]);
                    }
                }
            }
        }
        Ok(out)
    }
}

/// What a virtual name stands for.
#[derive(Debug, Clone)]
pub enum Entry {
    /// A real file inside a part folder.
    Real { dir: String, name: String },
    /// A merged file (`merge` mode).
    Virtual(Arc<VirtualFile>),
}

/// A flattened release: every virtual file name and what is behind it.
#[derive(Debug, Clone)]
pub struct CdStack {
    /// Part folder names as they appear on disk (hidden from the release listing).
    pub part_dirs: Vec<String>,
    /// `(virtual name, entry)`, in part order.
    pub files: Vec<(String, Entry)>,
}

/// One part folder's media file and the companions sharing its stem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    pub number: u32,
    pub dir: String,
    pub media: String,
    /// `(suffix after the media stem, real name)`, e.g. `(".en.srt", "x.en.srt")`;
    /// includes the media file itself with its extension as suffix.
    pub files: Vec<(String, String)>,
}

impl CdStack {
    pub fn resolve(&self, virtual_name: &str) -> Option<&Entry> {
        self.files.iter().find(|(v, _)| v == virtual_name).map(|(_, e)| e)
    }

    pub fn is_part_dir(&self, name: &str) -> bool {
        self.part_dirs.iter().any(|d| d == name)
    }
}

/// Part number of a part folder: `CD1`, `cd 2`, `Disc.1`, `disk_02` → 1, 2, 1, 2.
pub fn part_number(dir_name: &str) -> Option<u32> {
    let lower = dir_name.to_ascii_lowercase();
    let rest = ["disc", "disk", "cd"].iter().find_map(|p| lower.strip_prefix(p))?;
    let digits = rest.trim_start_matches([' ', '.', '_', '-']);
    if digits.is_empty() || digits.len() > 2 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u32 = digits.parse().ok()?;
    (n > 0).then_some(n)
}

/// Cheap pre-check before any I/O: can `name` inside folder `release` be a virtual
/// file? Virtual names always start with the folder's own name, then `-cd` (parts)
/// or `.` (merged).
pub fn could_be_virtual(release: &str, name: &str) -> bool {
    name.len() > release.len() + 1
        && name.starts_with(release)
        && (name[release.len()..].to_ascii_lowercase().starts_with("-cd") || name[release.len()..].starts_with('.'))
}

/// Sort and check part folders. `parts` holds `(part folder name, file names inside
/// it)` for every subfolder that `part_number` recognises. Returns `None` (leave the
/// release as it is) unless there are at least two parts with distinct numbers and
/// each holds exactly one media file.
pub fn layout(parts: &[(String, Vec<String>)], is_media: impl Fn(&str) -> bool) -> Option<Vec<Part>> {
    let mut numbered: Vec<(u32, &String, &Vec<String>)> = parts
        .iter()
        .filter_map(|(dir, files)| part_number(dir).map(|n| (n, dir, files)))
        .collect();
    if numbered.len() < 2 {
        return None;
    }
    numbered.sort_by_key(|(n, _, _)| *n);
    if numbered.windows(2).any(|w| w[0].0 == w[1].0) {
        return None;
    }

    let mut out = Vec::new();
    for (n, dir, files) in numbered {
        let mut media = files.iter().filter(|f| is_media(f));
        let (Some(video), None) = (media.next(), media.next()) else { return None };
        let stem = match video.rfind('.') {
            Some(dot) if dot > 0 => &video[..dot],
            _ => return None,
        };
        let mut companions: Vec<&String> = files
            .iter()
            .filter(|f| f.len() > stem.len() && f.starts_with(stem) && f.as_bytes()[stem.len()] == b'.')
            .collect();
        companions.sort();
        out.push(Part {
            number: n,
            dir: dir.clone(),
            media: video.clone(),
            files: companions.into_iter().map(|real| (real[stem.len()..].to_string(), real.clone())).collect(),
        });
    }
    Some(out)
}

/// The `parts` view: `<release>-cdN<suffix>` for every part file.
pub fn build_parts(release: &str, parts: &[Part]) -> CdStack {
    let mut stack = CdStack { part_dirs: Vec::new(), files: Vec::new() };
    for p in parts {
        for (suffix, real) in &p.files {
            let entry = Entry::Real { dir: p.dir.clone(), name: real.clone() };
            stack.files.push((format!("{release}-cd{}{suffix}", p.number), entry));
        }
        stack.part_dirs.push(p.dir.clone());
    }
    stack
}

/// `layout` + `build_parts` in one step (tests).
#[cfg(test)]
pub fn build(release: &str, parts: &[(String, Vec<String>)], is_media: impl Fn(&str) -> bool) -> Option<CdStack> {
    layout(parts, is_media).map(|l| build_parts(release, &l))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn media(name: &str) -> bool {
        let l = name.to_ascii_lowercase();
        l.ends_with(".avi") || l.ends_with(".mkv")
    }

    fn part(dir: &str, files: &[&str]) -> (String, Vec<String>) {
        (dir.to_string(), files.iter().map(|f| f.to_string()).collect())
    }

    #[test]
    fn part_numbers() {
        assert_eq!(part_number("CD1"), Some(1));
        assert_eq!(part_number("cd2"), Some(2));
        assert_eq!(part_number("CD 3"), Some(3));
        assert_eq!(part_number("Disc.1"), Some(1));
        assert_eq!(part_number("disk_02"), Some(2));
        assert_eq!(part_number("CD"), None);
        assert_eq!(part_number("CD0"), None);
        assert_eq!(part_number("CD123"), None);
        assert_eq!(part_number("CDx"), None);
        assert_eq!(part_number("Subs"), None);
        assert_eq!(part_number("Season.1"), None);
    }

    #[test]
    fn flattens_titleless_parts_with_subtitles() {
        let rel = "Runaway.Bride.1999.iNTERNAL.DVDRiP.XViD-DvF";
        let s = build(rel, &[
            part("CD2", &["dvf-rbb-xvid.avi", "dvf-rbb-xvid.en.srt", "notes.txt"]),
            part("CD1", &["dvf-rba-xvid.avi"]),
        ], media).unwrap();
        assert_eq!(s.part_dirs, vec!["CD1", "CD2"]);
        let real = |name: &str| match s.resolve(name) {
            Some(Entry::Real { dir, name }) => Some((dir.clone(), name.clone())),
            _ => None,
        };
        let pair = |d: &str, n: &str| Some((d.to_string(), n.to_string()));
        assert_eq!(real(&format!("{rel}-cd1.avi")), pair("CD1", "dvf-rba-xvid.avi"));
        assert_eq!(real(&format!("{rel}-cd2.avi")), pair("CD2", "dvf-rbb-xvid.avi"));
        assert_eq!(real(&format!("{rel}-cd2.en.srt")), pair("CD2", "dvf-rbb-xvid.en.srt"));
        assert_eq!(s.files.len(), 3, "unrelated files are not carried over");
        assert!(s.is_part_dir("CD1") && !s.is_part_dir("Subs"));
    }

    #[test]
    fn leaves_ambiguous_releases_alone() {
        let rel = "X.1999-G";
        assert!(build(rel, &[part("CD1", &["a.avi"])], media).is_none(), "one part");
        assert!(build(rel, &[part("CD1", &["a.avi"]), part("Disc1", &["b.avi"])], media).is_none(), "duplicate number");
        assert!(build(rel, &[part("CD1", &["a.avi", "b.avi"]), part("CD2", &["c.avi"])], media).is_none(), "two videos in a part");
        assert!(build(rel, &[part("CD1", &["a.avi"]), part("CD2", &["c.srt"])], media).is_none(), "part without video");
    }

    #[test]
    fn virtual_file_reads_across_pieces() {
        let vf = VirtualFile::new(
            vec![
                Piece::Mem(b"HEAD".to_vec()),
                Piece::Part { part: 0, offset: 2, len: 3 },
                Piece::Mem(vec![0]),
                Piece::Part { part: 1, offset: 0, len: 2 },
            ],
            vec![],
            PathBuf::new(),
        );
        let files: [&[u8]; 2] = [b"abcdef", b"XY"];
        let read = |off, n| vf.read(off, n, |p, o, buf: &mut [u8]| {
            buf.copy_from_slice(&files[p][o as usize..o as usize + buf.len()]);
            Ok(())
        }).unwrap();
        assert_eq!(vf.size, 10);
        assert_eq!(read(0, 100), b"HEADcde\0XY");
        assert_eq!(read(3, 3), b"Dcd");
        assert_eq!(read(6, 3), b"e\0X");
        assert_eq!(read(10, 5), b"");
    }

    #[test]
    fn virtual_name_precheck() {
        let rel = "Runaway.Bride.1999-DvF";
        assert!(could_be_virtual(rel, "Runaway.Bride.1999-DvF-cd1.avi"));
        assert!(could_be_virtual(rel, "Runaway.Bride.1999-DvF-CD2.en.srt"));
        assert!(!could_be_virtual(rel, "CD1"));
        assert!(could_be_virtual(rel, "Runaway.Bride.1999-DvF.avi"));
        assert!(!could_be_virtual(rel, "Runaway.Bride.1999-DvF"));
        assert!(!could_be_virtual(rel, "dvf-rb-xvid.nfo"));
        assert!(!could_be_virtual("Movies", "Runaway.Bride.1999-DvF"));
    }
}
