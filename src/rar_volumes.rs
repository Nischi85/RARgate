//! RAR volume-set completeness without an `.sfv`.
//!
//! Strict SFV mode hides a release that has no `.sfv`, forever. For a RAR set the
//! archive can vouch for itself instead: its volumes are numbered, and the last
//! one says so in its own headers (RAR4 and RAR5 both mark an end-of-archive block
//! "more volumes follow" or not). A set is complete when the numbering has no gaps
//! and the highest-numbered volume is marked as the last.
//!
//! That is the same guarantee the strict SFV check gives (every listed file is
//! present); neither verifies CRCs. Only headers are read, never packed data, so a
//! check costs a few small reads of the last volume.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

const RAR4_SIG: &[u8; 7] = b"Rar!\x1a\x07\x00";
const RAR5_SIG: &[u8; 8] = b"Rar!\x1a\x07\x01\x00";

/// Volume sets found in one directory, keyed by base name; values are volume
/// paths ordered by volume number (`None` = a gap or an unreadable numbering).
type VolumeSets = BTreeMap<String, BTreeMap<u32, PathBuf>>;

/// The position of a RAR volume within its set, from the file name alone:
/// `name.partN.rar` → N-1, old style `name.rar` → 0, `name.r00` → 1 … `name.r99`
/// → 100, `name.s00` → 101 … Returns the set's base name and the index.
fn volume_index(file_name: &str) -> Option<(String, u32)> {
    let lower = file_name.to_ascii_lowercase();
    if let Some(stem) = lower.strip_suffix(".rar") {
        if let Some(pos) = stem.rfind(".part") {
            let digits = &stem[pos + 5..];
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                let n: u32 = digits.parse().ok()?;
                return Some((stem[..pos].to_string(), n.checked_sub(1)?));
            }
        }
        return Some((stem.to_string(), 0));
    }
    // Old style continuation volumes: .r00-.r99, then .s00-.s99, and so on.
    let (stem, ext) = lower.rsplit_once('.')?;
    let b = ext.as_bytes();
    if b.len() == 3 && (b'r'..=b'z').contains(&b[0]) && b[1].is_ascii_digit() && b[2].is_ascii_digit() {
        let letter = u32::from(b[0] - b'r');
        let num = u32::from(b[1] - b'0') * 10 + u32::from(b[2] - b'0');
        return Some((stem.to_string(), 1 + letter * 100 + num));
    }
    None
}

fn volume_sets(dir: &Path) -> io::Result<VolumeSets> {
    let mut sets: VolumeSets = BTreeMap::new();
    for entry in std::fs::read_dir(dir)?.flatten() {
        if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some((base, idx)) = volume_index(&name) {
            sets.entry(base).or_default().insert(idx, entry.path());
        }
    }
    // A lone ".rNN" set without its ".rar" first volume is not a RAR set we can
    // judge; keep only sets that have volume 0.
    sets.retain(|_, vols| vols.contains_key(&0));
    Ok(sets)
}

/// True if `dir` holds at least one RAR volume set and every set is complete:
/// volumes numbered without gaps, the last one marked as the final volume.
pub fn sets_complete(dir: &Path) -> bool {
    let Ok(sets) = volume_sets(dir) else { return false };
    if sets.is_empty() {
        return false;
    }
    sets.values().all(|vols| {
        let contiguous = vols.keys().enumerate().all(|(i, &k)| k == i as u32);
        let last = vols.values().next_back().expect("set has volume 0");
        contiguous && matches!(is_last_volume(last), Ok(Some(true)))
    })
}

/// Read the headers of one RAR file. `Some(true)` if it is the final volume of its
/// set (or not part of a multi-volume set at all), `Some(false)` if more volumes
/// follow, `None` if the headers don't say (encrypted headers, unknown format).
pub fn is_last_volume(path: &Path) -> io::Result<Option<bool>> {
    let mut f = BufReader::new(File::open(path)?);
    let mut sig = [0u8; 8];
    f.read_exact(&mut sig[..7])?;
    if &sig[..7] == RAR4_SIG {
        return rar4_last_volume(&mut f);
    }
    f.read_exact(&mut sig[7..])?;
    if &sig == RAR5_SIG {
        return rar5_last_volume(&mut f);
    }
    Ok(None)
}

fn u16_le(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

fn u32_le(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

/// RAR 1.5–4.x: a chain of blocks `crc:2 type:1 flags:2 size:2 [add_size:4]`.
fn rar4_last_volume<R: Read + Seek>(f: &mut R) -> io::Result<Option<bool>> {
    const MAIN: u8 = 0x73;
    const FILE: u8 = 0x74;
    const ENDARC: u8 = 0x7b;
    const MHD_VOLUME: u16 = 0x0001;
    const MHD_PASSWORD: u16 = 0x0080;
    const LHD_SPLIT_AFTER: u16 = 0x0002;
    const LHD_LARGE: u16 = 0x0100;
    const LONG_BLOCK: u16 = 0x8000;
    const EARC_NEXT_VOLUME: u16 = 0x0001;

    let mut is_volume = false;
    let mut last_file_split_after: Option<bool> = None;
    loop {
        let mut head = [0u8; 7];
        match f.read_exact(&mut head) {
            Ok(()) => {}
            // No end-of-archive block (older writers): the last file header says
            // whether its data continues in another volume.
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Ok(match last_file_split_after {
                    Some(split) => Some(!split),
                    None if !is_volume => Some(true),
                    None => None,
                });
            }
            Err(e) => return Err(e),
        }
        let (kind, flags, size) = (head[2], u16_le(&head, 3), usize::from(u16_le(&head, 5)));
        if size < 7 {
            return Ok(None);
        }
        let mut rest = vec![0u8; size - 7];
        f.read_exact(&mut rest)?;
        let block = [&head[..], &rest[..]].concat();
        let mut data_size: u64 = 0;
        match kind {
            MAIN => {
                is_volume = flags & MHD_VOLUME != 0;
                if flags & MHD_PASSWORD != 0 {
                    return Ok(None); // encrypted headers: nothing more to read
                }
            }
            ENDARC => return Ok(Some(flags & EARC_NEXT_VOLUME == 0)),
            _ => {}
        }
        if kind == FILE {
            if block.len() < 32 {
                return Ok(None);
            }
            last_file_split_after = Some(flags & LHD_SPLIT_AFTER != 0);
            data_size = u64::from(u32_le(&block, 7));
            if flags & LHD_LARGE != 0 {
                if block.len() < 36 {
                    return Ok(None);
                }
                data_size |= u64::from(u32_le(&block, 32)) << 32;
            }
        } else if flags & LONG_BLOCK != 0 {
            if block.len() < 11 {
                return Ok(None);
            }
            data_size = u64::from(u32_le(&block, 7));
        }
        f.seek(SeekFrom::Current(i64::try_from(data_size).map_err(io::Error::other)?))?;
    }
}

/// RAR5 variable-length integer: 7 bits per byte, high bit = more bytes follow.
fn vint(b: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v: u64 = 0;
    for shift in (0..64).step_by(7) {
        let byte = *b.get(*pos)?;
        *pos += 1;
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(v);
        }
    }
    None
}

fn read_vint<R: Read>(f: &mut R, raw: &mut Vec<u8>) -> io::Result<u64> {
    let mut v: u64 = 0;
    for shift in (0..64).step_by(7) {
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte)?;
        raw.push(byte[0]);
        v |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err(io::Error::new(io::ErrorKind::InvalidData, "vint too long"))
}

/// RAR 5.0: blocks `crc:4 size:vint type:vint flags:vint [extra:vint] [data:vint] …`.
fn rar5_last_volume<R: Read + Seek>(f: &mut R) -> io::Result<Option<bool>> {
    const MAIN: u64 = 1;
    const FILE: u64 = 2;
    const ENCRYPTION: u64 = 4;
    const END: u64 = 5;
    const HFL_EXTRA: u64 = 0x0001;
    const HFL_DATA: u64 = 0x0002;
    const HFL_SPLIT_AFTER: u64 = 0x0010;
    const MHFL_VOLUME: u64 = 0x0001;
    const EHFL_NEXT_VOLUME: u64 = 0x0001;
    const MAX_HEADER: u64 = 2 * 1024 * 1024; // the format caps headers at 2 MiB

    let mut is_volume = false;
    let mut last_file_split_after: Option<bool> = None;
    loop {
        let mut crc = [0u8; 4];
        match f.read_exact(&mut crc) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Ok(match last_file_split_after {
                    Some(split) => Some(!split),
                    None if !is_volume => Some(true),
                    None => None,
                });
            }
            Err(e) => return Err(e),
        }
        let size = read_vint(f, &mut Vec::new())?;
        if size == 0 || size > MAX_HEADER {
            return Ok(None);
        }
        let mut h = vec![0u8; size as usize];
        f.read_exact(&mut h)?;
        let mut pos = 0;
        let (Some(kind), Some(flags)) = (vint(&h, &mut pos), vint(&h, &mut pos)) else {
            return Ok(None);
        };
        if flags & HFL_EXTRA != 0 && vint(&h, &mut pos).is_none() {
            return Ok(None);
        }
        let data_size = if flags & HFL_DATA != 0 {
            match vint(&h, &mut pos) {
                Some(d) => d,
                None => return Ok(None),
            }
        } else {
            0
        };
        match kind {
            MAIN => is_volume = vint(&h, &mut pos).is_some_and(|f| f & MHFL_VOLUME != 0),
            FILE => last_file_split_after = Some(flags & HFL_SPLIT_AFTER != 0),
            ENCRYPTION => return Ok(None),
            END => {
                let end_flags = vint(&h, &mut pos).unwrap_or(0);
                return Ok(Some(end_flags & EHFL_NEXT_VOLUME == 0));
            }
            _ => {}
        }
        f.seek(SeekFrom::Current(i64::try_from(data_size).map_err(io::Error::other)?))?;
    }
}

/// Is `name` stored uncompressed in a RAR set in `dir`? `Some(false)` when it is
/// compressed: rar2fs can then only read it front to back, and a read far into the
/// file returns zeros or fails. `None` if no set's first volume holds a file of that
/// name (a plain file, or headers we can't read). Reads only the first volumes' headers.
pub fn stored_in_rar(dir: &Path, name: &str) -> Option<bool> {
    volume_sets(dir)
        .ok()?
        .values()
        .filter_map(|vols| first_file(vols.get(&0)?).ok().flatten())
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, stored)| stored)
}

/// The first file block of a RAR volume: (base name, stored uncompressed).
fn first_file(path: &Path) -> io::Result<Option<(String, bool)>> {
    let mut f = BufReader::new(File::open(path)?);
    let mut sig = [0u8; 8];
    f.read_exact(&mut sig[..7])?;
    let base = |n: &[u8]| {
        let n = String::from_utf8_lossy(n);
        n.rsplit(['/', '\\']).next().unwrap_or_default().to_string()
    };
    if &sig[..7] == RAR4_SIG {
        for _ in 0..32 {
            let mut head = [0u8; 7];
            f.read_exact(&mut head)?;
            let (kind, flags, size) = (head[2], u16_le(&head, 3), usize::from(u16_le(&head, 5)));
            if size < 7 {
                return Ok(None);
            }
            let mut rest = vec![0u8; size - 7];
            f.read_exact(&mut rest)?;
            let block = [&head[..], &rest[..]].concat();
            if kind == 0x73 && flags & 0x0080 != 0 {
                return Ok(None); // encrypted headers
            }
            if kind == 0x74 {
                if block.len() < 32 {
                    return Ok(None);
                }
                let name_len = usize::from(u16_le(&block, 26));
                let at = if flags & 0x0100 != 0 { 40 } else { 32 };
                let Some(raw) = block.get(at..at + name_len) else { return Ok(None) };
                // A Unicode name follows the ASCII one after a NUL.
                let raw = raw.split(|&b| b == 0).next().unwrap_or(raw);
                return Ok(Some((base(raw), block[25] == 0x30)));
            }
            if flags & 0x8000 != 0 && block.len() >= 11 {
                f.seek(SeekFrom::Current(i64::from(u32_le(&block, 7))))?;
            }
        }
        return Ok(None);
    }
    f.read_exact(&mut sig[7..])?;
    if &sig != RAR5_SIG {
        return Ok(None);
    }
    for _ in 0..32 {
        let mut crc = [0u8; 4];
        f.read_exact(&mut crc)?;
        let size = read_vint(&mut f, &mut Vec::new())?;
        if size == 0 || size > 2 * 1024 * 1024 {
            return Ok(None);
        }
        let mut h = vec![0u8; size as usize];
        f.read_exact(&mut h)?;
        let mut pos = 0;
        let (Some(kind), Some(flags)) = (vint(&h, &mut pos), vint(&h, &mut pos)) else { return Ok(None) };
        if flags & 0x0001 != 0 && vint(&h, &mut pos).is_none() {
            return Ok(None);
        }
        let data = if flags & 0x0002 != 0 { vint(&h, &mut pos).unwrap_or(0) } else { 0 };
        match kind {
            2 => {
                let parsed = (|| {
                    let file_flags = vint(&h, &mut pos)?;
                    vint(&h, &mut pos)?; // unpacked size
                    vint(&h, &mut pos)?; // attributes
                    if file_flags & 0x0002 != 0 {
                        pos += 4; // mtime
                    }
                    if file_flags & 0x0004 != 0 {
                        pos += 4; // data CRC
                    }
                    let comp = vint(&h, &mut pos)?;
                    vint(&h, &mut pos)?; // host OS
                    let name_len = vint(&h, &mut pos)? as usize;
                    let name = h.get(pos..pos + name_len)?;
                    Some((base(name), (comp >> 7) & 7 == 0))
                })();
                return Ok(parsed);
            }
            4 => return Ok(None), // encrypted headers
            _ => {}
        }
        f.seek(SeekFrom::Current(i64::try_from(data).map_err(io::Error::other)?))?;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn volume_numbering() {
        assert_eq!(volume_index("Movie.2020.part01.rar"), Some(("movie.2020".into(), 0)));
        assert_eq!(volume_index("Movie.2020.part12.rar"), Some(("movie.2020".into(), 11)));
        assert_eq!(volume_index("movie.rar"), Some(("movie".into(), 0)));
        assert_eq!(volume_index("movie.r00"), Some(("movie".into(), 1)));
        assert_eq!(volume_index("movie.r99"), Some(("movie".into(), 100)));
        assert_eq!(volume_index("movie.s00"), Some(("movie".into(), 101)));
        assert_eq!(volume_index("movie.nfo"), None);
        assert_eq!(volume_index("movie.mkv"), None);
    }

    /// A minimal RAR4 volume: marker, main header, one file block, optional end block.
    fn rar4(volume: bool, split_after: bool, end: Option<bool>) -> Vec<u8> {
        let mut v = RAR4_SIG.to_vec();
        // main header: crc, type 0x73, flags, size 13 (+6 reserved bytes)
        v.extend_from_slice(&[0, 0, 0x73]);
        v.extend_from_slice(&(if volume { 1u16 } else { 0 }).to_le_bytes());
        v.extend_from_slice(&13u16.to_le_bytes());
        v.extend_from_slice(&[0; 6]);
        // file header: 32 fixed bytes + 1-byte name, 4 bytes of packed data
        let flags: u16 = 0x8000 | if split_after { 0x0002 } else { 0 };
        let mut fh = vec![0, 0, 0x74];
        fh.extend_from_slice(&flags.to_le_bytes());
        fh.extend_from_slice(&33u16.to_le_bytes());
        fh.extend_from_slice(&4u32.to_le_bytes()); // pack size
        fh.extend_from_slice(&[0; 15]); // unp size, host os, file crc, ftime, unp ver, method
        fh.extend_from_slice(&1u16.to_le_bytes()); // name size
        fh.extend_from_slice(&[0; 4]); // attr
        fh.push(b'x');
        v.extend_from_slice(&fh);
        v.extend_from_slice(b"DATA");
        if let Some(next) = end {
            v.extend_from_slice(&[0, 0, 0x7b]);
            v.extend_from_slice(&(if next { 1u16 } else { 0 }).to_le_bytes());
            v.extend_from_slice(&7u16.to_le_bytes());
        }
        v
    }

    /// A minimal RAR5 volume: signature, main header, one file block, end block.
    fn rar5(volume: bool, split_after: bool, next_volume: bool) -> Vec<u8> {
        let mut v = RAR5_SIG.to_vec();
        let block = |v: &mut Vec<u8>, body: &[u8]| {
            v.extend_from_slice(&[0; 4]);
            v.push(body.len() as u8);
            v.extend_from_slice(body);
        };
        block(&mut v, &[1, 0, if volume { 1 } else { 0 }]);
        block(&mut v, &[2, 0x02 | if split_after { 0x10 } else { 0 }, 4]);
        v.extend_from_slice(b"DATA");
        block(&mut v, &[5, 0, if next_volume { 1 } else { 0 }]);
        v
    }

    fn write(dir: &Path, name: &str, bytes: &[u8]) {
        File::create(dir.join(name)).unwrap().write_all(bytes).unwrap();
    }

    #[test]
    fn rar4_end_block_decides() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "a.rar", &rar4(true, true, Some(true)));
        write(d.path(), "b.rar", &rar4(true, false, Some(false)));
        assert_eq!(is_last_volume(&d.path().join("a.rar")).unwrap(), Some(false));
        assert_eq!(is_last_volume(&d.path().join("b.rar")).unwrap(), Some(true));
    }

    #[test]
    fn rar4_without_end_block_uses_split_flag() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "a.rar", &rar4(true, true, None));
        write(d.path(), "b.rar", &rar4(true, false, None));
        assert_eq!(is_last_volume(&d.path().join("a.rar")).unwrap(), Some(false));
        assert_eq!(is_last_volume(&d.path().join("b.rar")).unwrap(), Some(true));
    }

    #[test]
    fn rar5_end_block_decides() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "a.rar", &rar5(true, true, true));
        write(d.path(), "b.rar", &rar5(true, false, false));
        assert_eq!(is_last_volume(&d.path().join("a.rar")).unwrap(), Some(false));
        assert_eq!(is_last_volume(&d.path().join("b.rar")).unwrap(), Some(true));
    }

    #[test]
    fn truncated_volume_is_an_error_not_complete() {
        let d = tempfile::tempdir().unwrap();
        let mut bytes = rar4(true, false, Some(false));
        bytes.truncate(20);
        write(d.path(), "x.rar", &bytes);
        assert!(!sets_complete(d.path()));
    }

    #[test]
    fn complete_old_style_set() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "m.rar", &rar4(true, true, Some(true)));
        write(d.path(), "m.r00", &rar4(true, true, Some(true)));
        write(d.path(), "m.r01", &rar4(true, false, Some(false)));
        write(d.path(), "m.nfo", b"info");
        assert!(sets_complete(d.path()));
    }

    #[test]
    fn missing_middle_volume_is_incomplete() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "m.rar", &rar4(true, true, Some(true)));
        write(d.path(), "m.r01", &rar4(true, false, Some(false)));
        assert!(!sets_complete(d.path()));
    }

    #[test]
    fn missing_last_volume_is_incomplete() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "m.part1.rar", &rar5(true, true, true));
        write(d.path(), "m.part2.rar", &rar5(true, true, true));
        assert!(!sets_complete(d.path()));
        write(d.path(), "m.part3.rar", &rar5(true, false, false));
        assert!(sets_complete(d.path()));
    }

    /// Check a real release directory: `RARGATE_RAR_DIR=/path cargo test -- --ignored`.
    #[test]
    #[ignore]
    fn real_release_dir() {
        let dir = std::env::var("RARGATE_RAR_DIR").expect("set RARGATE_RAR_DIR");
        let sets = volume_sets(Path::new(&dir)).unwrap();
        for (base, vols) in &sets {
            let last = vols.values().next_back().unwrap();
            eprintln!("{base}: {} volumes, last {:?} -> {:?}", vols.len(), last, is_last_volume(last));
        }
        assert!(sets_complete(Path::new(&dir)));
    }

    #[test]
    fn no_rar_is_not_complete() {
        let d = tempfile::tempdir().unwrap();
        write(d.path(), "movie.mkv", b"x");
        assert!(!sets_complete(d.path()));
    }

    #[test]
    fn stored_or_compressed_rar4() {
        let d = tempfile::tempdir().unwrap();
        // marker (7) + main header (13): the file block starts at 20, method at +25.
        let mut stored = rar4(false, false, Some(false));
        stored[20 + 25] = 0x30;
        let mut packed = stored.clone();
        packed[20 + 25] = 0x33;
        write(d.path(), "a.rar", &stored);
        assert_eq!(stored_in_rar(d.path(), "X"), Some(true), "name compared case-insensitively");
        assert_eq!(stored_in_rar(d.path(), "other.img"), None);
        write(d.path(), "a.rar", &packed);
        assert_eq!(stored_in_rar(d.path(), "x"), Some(false));
    }

    #[test]
    fn stored_or_compressed_rar5() {
        let d = tempfile::tempdir().unwrap();
        let file = |method: u8| {
            let mut v = RAR5_SIG.to_vec();
            v.extend_from_slice(&[0, 0, 0, 0, 3, 1, 0, 0]); // main header
            // type 2, data, 4 data bytes, file flags 0, size 4, attr 0, compression
            // info (method << 7, as a vint), host OS 0, a 5-byte name.
            let comp = u16::from(method) << 7;
            let body = [2, 0x02, 4, 0, 4, 0, 0x80 | (comp & 0x7F) as u8, (comp >> 7) as u8, 0, 5, b'd', b'/', b'x', b'.', b'i'];
            v.extend_from_slice(&[0, 0, 0, 0, body.len() as u8]);
            v.extend_from_slice(&body);
            v.extend_from_slice(b"DATA");
            v
        };
        write(d.path(), "a.rar", &file(0));
        assert_eq!(stored_in_rar(d.path(), "x.i"), Some(true), "directory part of the name dropped");
        write(d.path(), "a.rar", &file(3));
        assert_eq!(stored_in_rar(d.path(), "x.i"), Some(false));
    }
}
