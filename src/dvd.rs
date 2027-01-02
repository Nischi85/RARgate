//! DVD-Video disc images (`filters.disc_images: dvd`).
//!
//! Media servers can't play an `.iso`/`.img` of a DVD: they see one opaque file with
//! no streams. rargate shows such an image as files built on the fly from it:
//!
//! ```text
//! Movie.2005.PAL.DVDR-G/movie.img                    hidden
//! Movie.2005.PAL.DVDR-G/movie.vob                    the main title, cells in play order
//! Movie.2005.PAL.DVDR-G/movie-extra01-featurette.vob other titles over a minute (extras)
//! Movie.2005.PAL.DVDR-G/movie.swe.idx + movie.swe.sub with `disc_subtitles: external`
//! ```
//!
//! The `.vob` is the title's sectors read straight from the image, except that
//! timestamps after a restart inside the title are shifted to continue the timeline
//! (ffmpeg otherwise takes the restart for the end of the video). Its subtitles stay
//! in it, or, with external subtitles, are replaced by padding of the same size and
//! served as VobSub pairs, which media servers name by language. A `.sub` is the
//! subtitle packs of one stream, renumbered to stream 0; its `.idx` carries the
//! timestamps, file positions and the disc's colour palette.
//!
//! Only the ISO 9660 side of a DVD's UDF bridge is read, which every DVD-Video disc
//! has; Blu-ray images (UDF 2.5, no ISO 9660) are left alone. Titles with camera
//! angles are skipped, as their sectors interleave several angles.
//!
//! This module is pure: parsing, title choice, the subtitle scan and the file layout.
//! `filesystem.rs` decides when to build, caches the result and serves the reads.

use std::io::{Read, Seek, SeekFrom};

use serde::{Deserialize, Serialize};

use crate::avi_merge::Piece;

/// An MPEG program-stream pack; DVD sectors hold exactly one.
pub const PACK: usize = 2048;
const SECTOR: u64 = PACK as u64;
/// Titles shorter than this (menus, logos, trailers) are not shown as extras.
const MIN_EXTRA_MS: u64 = 60_000;
/// At most this many extras per disc.
const MAX_EXTRAS: usize = 20;
/// IFO files are tens of KiB; refuse anything implausibly large.
const MAX_IFO: u64 = 16 * 1024 * 1024;
/// Packs read per request while scanning a title (1 MiB).
const SCAN_CHUNK: usize = 512;
/// A subtitle stream with fewer subtitles than this in a title of at least
/// FORCED_MIN_MS is a forced track (signs, a few foreign lines), not a full one.
const FORCED_MAX_EVENTS: usize = 5;
const FORCED_MIN_MS: u64 = 10 * 60_000;

/// What `PackEdit` does to a pack's payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EditKind {
    Keep,
    /// Keep the pack header, make the payload one padding packet: the subtitle
    /// stays out of the video.
    Pad,
    /// Set the subpicture stream byte at `at` to 0x20: a `.sub` holds one stream,
    /// declared as index 0 in its `.idx`.
    FirstSubStream { at: u16 },
}

/// How the packs of a `Piece::Packs` are changed when read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackEdit {
    pub kind: EditKind,
    /// Added to the pack's clock reference and its packet's PTS/DTS (90 kHz). Some
    /// discs restart their timestamps inside a title, which players and ffmpeg
    /// read as the end of the video; shifting makes the title one timeline.
    pub shift: i64,
}

const TS_MASK: u64 = (1 << 33) - 1;

/// Read or write a 33-bit PES timestamp (5 bytes, marker bits kept).
fn get_ts(b: &[u8]) -> u64 {
    (u64::from((b[0] >> 1) & 7) << 30)
        | (u64::from(b[1]) << 22)
        | (u64::from(b[2] >> 1) << 15)
        | (u64::from(b[3]) << 7)
        | u64::from(b[4] >> 1)
}

fn put_ts(b: &mut [u8], ts: u64) {
    b[0] = (b[0] & 0xF1) | (((ts >> 30) & 7) << 1) as u8;
    b[1] = (ts >> 22) as u8;
    b[2] = (b[2] & 1) | (((ts >> 15) & 0x7F) << 1) as u8;
    b[3] = (ts >> 7) as u8;
    b[4] = (b[4] & 1) | ((ts & 0x7F) << 1) as u8;
}

/// The 33-bit base of an MPEG-2 pack header's SCR (bytes 4–9).
fn get_scr(p: &[u8]) -> u64 {
    (u64::from((p[4] >> 3) & 7) << 30)
        | (u64::from(p[4] & 3) << 28)
        | (u64::from(p[5]) << 20)
        | (u64::from(p[6] >> 3) << 15)
        | (u64::from(p[6] & 3) << 13)
        | (u64::from(p[7]) << 5)
        | u64::from(p[8] >> 3)
}

fn put_scr(p: &mut [u8], scr: u64) {
    p[4] = (p[4] & 0xC4) | (((scr >> 30) & 7) << 3) as u8 | ((scr >> 28) & 3) as u8;
    p[5] = (scr >> 20) as u8;
    p[6] = (p[6] & 0x04) | (((scr >> 15) & 0x1F) << 3) as u8 | ((scr >> 13) & 3) as u8;
    p[7] = (scr >> 5) as u8;
    p[8] = (p[8] & 0x07) | ((scr & 0x1F) << 3) as u8;
}

fn shifted(ts: u64, by: i64) -> u64 {
    (ts as i64).wrapping_add(by) as u64 & TS_MASK
}

impl PackEdit {
    pub fn apply(&self, pack: &mut [u8; PACK]) {
        // Only MPEG-2 pack headers are touched.
        if pack[..4] != [0, 0, 1, 0xBA] || pack[4] >> 6 != 1 {
            return;
        }
        let hdr = 14 + usize::from(pack[13] & 7);
        match self.kind {
            EditKind::Keep => {}
            EditKind::Pad => {
                let body = PACK - hdr - 6;
                pack[hdr..hdr + 4].copy_from_slice(&[0, 0, 1, 0xBE]);
                pack[hdr + 4..hdr + 6].copy_from_slice(&(body as u16).to_be_bytes());
                pack[hdr + 6..].fill(0xFF);
            }
            EditKind::FirstSubStream { at } => pack[usize::from(at)] = 0x20,
        }
        if self.shift == 0 {
            return;
        }
        let scr = get_scr(pack);
        put_scr(pack, shifted(scr, self.shift));
        // The pack's PES packet: video, MPEG audio or private stream 1 (AC3, DTS,
        // LPCM, subpictures) carry PTS/DTS; navigation and padding packets don't.
        let i = hdr;
        let id = pack[i + 3];
        if pack[i..i + 3] != [0, 0, 1] || !(id == 0xBD || (0xC0..=0xEF).contains(&id)) || pack[i + 6] >> 6 != 2 {
            return;
        }
        let flags = pack[i + 7] >> 6;
        if flags & 2 != 0 {
            let pts = get_ts(&pack[i + 9..]);
            put_ts(&mut pack[i + 9..i + 14], shifted(pts, self.shift));
        }
        if flags == 3 {
            let dts = get_ts(&pack[i + 14..]);
            put_ts(&mut pack[i + 14..i + 19], shifted(dts, self.shift));
        }
    }
}

/// One subtitle stream a title plays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubStream {
    /// Private-stream-1 substream id, 0x20–0x3F.
    pub id: u8,
    /// ISO 639-1 code from the IFO, empty if the disc doesn't say.
    pub lang: String,
}

/// A program chain: one playable title.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Title {
    pub vts: u32,
    pub pgc: u32,
    pub duration_ms: u64,
    /// Cells in play order: first and last image sector, inclusive.
    pub cells: Vec<(u64, u64)>,
    pub subs: Vec<SubStream>,
    /// Subtitle colour lookup table, 16 × 0x00YYCrCb.
    pub palette: [u32; 16],
    /// 576 (PAL) or 480 (NTSC).
    pub height: u32,
}

impl Title {
    pub fn sectors(&self) -> u64 {
        self.cells.iter().map(|(f, l)| l - f + 1).sum()
    }

    /// A stable key for the scan cache.
    pub fn key(&self) -> String {
        format!("{}:{}", self.vts, self.pgc)
    }
}

/// One subtitle pack found by `Scanner`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubPack {
    /// Pack number within the title (cells concatenated).
    pub index: u32,
    pub id: u8,
    /// Offset of the substream byte inside the pack.
    pub at: u16,
    /// Presentation time from the start of the title, if the pack starts a subtitle.
    pub ms: Option<u64>,
}

/// A timestamp restart inside a title.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jump {
    /// Pack number (within the title) of the first VOBU after the restart.
    pub index: u32,
    /// What to add to timestamps from here on to continue the timeline (90 kHz).
    pub shift: i64,
}

/// What reading a title once finds: its subtitle packs and timestamp restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scan {
    pub packs: Vec<SubPack>,
    #[serde(default)]
    pub jumps: Vec<Jump>,
    /// Start PTM of the title's first VOBU, where its timeline begins (`None` in
    /// scans saved before v1.7.1, which are redone).
    #[serde(default)]
    pub origin: Option<u64>,
}

fn be16(b: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_be_bytes(b.get(at..at + 2)?.try_into().ok()?))
}

fn be32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

fn le32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

fn read_at<R: Read + Seek>(r: &mut R, off: u64, len: usize) -> Result<Vec<u8>, String> {
    let mut buf = vec![0u8; len];
    r.seek(SeekFrom::Start(off)).map_err(|e| format!("seek {off}: {e}"))?;
    r.read_exact(&mut buf).map_err(|e| format!("read {len} bytes at {off}: {e}"))?;
    Ok(buf)
}

/// Entries of an ISO 9660 directory: (upper-case name without `;1`, first sector,
/// size, is directory).
fn iso_dir<R: Read + Seek>(r: &mut R, sector: u64, size: u64) -> Result<Vec<(String, u64, u64, bool)>, String> {
    if size > 1024 * 1024 {
        return Err("ISO 9660 directory too large".into());
    }
    let d = read_at(r, sector * SECTOR, size as usize)?;
    let mut out = Vec::new();
    let mut i = 0;
    while i < d.len() {
        let len = usize::from(d[i]);
        if len == 0 {
            // Records don't cross sectors: the rest of this one is padding.
            i = (i / PACK + 1) * PACK;
            continue;
        }
        let rec = d.get(i..i + len).ok_or("truncated directory record")?;
        let name_len = usize::from(*rec.get(32).ok_or("short directory record")?);
        let name = rec.get(33..33 + name_len).ok_or("truncated file name")?;
        if name != [0] && name != [1] {
            let name = String::from_utf8_lossy(name);
            let name = name.split(';').next().unwrap_or_default().to_ascii_uppercase();
            let (start, len) = (le32(rec, 2).unwrap_or(0), le32(rec, 10).unwrap_or(0));
            out.push((name, u64::from(start), u64::from(len), rec[25] & 2 != 0));
        }
        i += len;
    }
    Ok(out)
}

/// The files of `VIDEO_TS`, found through the ISO 9660 descriptor.
fn video_ts<R: Read + Seek>(r: &mut R) -> Result<Vec<(String, u64, u64, bool)>, String> {
    let pvd = read_at(r, 16 * SECTOR, PACK)?;
    if pvd[0] != 1 || &pvd[1..6] != b"CD001" {
        return Err("no ISO 9660 volume descriptor (not a DVD-Video image)".into());
    }
    let (root, root_len) = (le32(&pvd, 158).unwrap_or(0), le32(&pvd, 166).unwrap_or(0));
    let entries = iso_dir(r, u64::from(root), u64::from(root_len))?;
    let (_, at, len, _) = entries
        .into_iter()
        .find(|(n, _, _, dir)| *dir && n == "VIDEO_TS")
        .ok_or("no VIDEO_TS folder")?;
    iso_dir(r, at, len)
}

fn bcd(b: u8) -> u64 {
    u64::from(b >> 4) * 10 + u64::from(b & 0x0F)
}

/// A PGC playback time: BCD hours, minutes, seconds, frames (top bits = frame rate).
fn playback_ms(t: &[u8]) -> u64 {
    let fps = if t[3] >> 6 == 1 { 25.0 } else { 29.97 };
    let secs = bcd(t[0]) * 3600 + bcd(t[1]) * 60 + bcd(t[2]);
    secs * 1000 + (bcd(t[3] & 0x3F) as f64 * 1000.0 / fps) as u64
}

/// The titles of one video title set. `vob_start` is the image sector where
/// `VTS_nn_1.VOB` begins, which cell sectors count from.
pub fn parse_vts(ifo: &[u8], vts: u32, vob_start: u64) -> Result<Vec<Title>, String> {
    if ifo.get(..12) != Some(b"DVDVIDEO-VTS") {
        return Err(format!("VTS_{vts:02}_0.IFO: not a title set IFO"));
    }
    let bad = || format!("VTS_{vts:02}_0.IFO: truncated");
    let v_atr = be16(ifo, 0x200).ok_or_else(bad)?;
    let wide = (v_atr >> 10) & 3 == 3;
    let height = if (v_atr >> 12) & 3 == 1 { 576 } else { 480 };
    let n_subs = usize::from(be16(ifo, 0x254).ok_or_else(bad)?).min(32);
    let sub_langs: Vec<String> = (0..n_subs)
        .map(|k| {
            let a = ifo.get(0x256 + 6 * k..0x25C + 6 * k).unwrap_or(&[0; 6]);
            let code = &a[2..4];
            if a[0] & 3 == 1 && code.iter().all(u8::is_ascii_alphabetic) {
                String::from_utf8_lossy(code).to_ascii_lowercase()
            } else {
                String::new()
            }
        })
        .collect();

    let pgcit = be32(ifo, 0xCC).ok_or_else(bad)? as usize * PACK;
    let n_pgc = be16(ifo, pgcit).ok_or_else(bad)?;
    let mut titles = Vec::new();
    for p in 0..usize::from(n_pgc) {
        let off = pgcit + be32(ifo, pgcit + 8 + 8 * p + 4).ok_or_else(bad)? as usize;
        let pg = ifo.get(off..).ok_or_else(bad)?;
        if pg.len() < 0xEC {
            return Err(bad());
        }
        let n_cells = usize::from(pg[3]);
        let cell_off = usize::from(be16(pg, 0xE8).ok_or_else(bad)?);
        let mut cells = Vec::with_capacity(n_cells);
        let mut angles = false;
        for c in 0..n_cells {
            let cp = pg.get(cell_off + 24 * c..cell_off + 24 * c + 24).ok_or_else(bad)?;
            angles |= (cp[0] >> 4) & 3 == 1;
            let (first, last) = (be32(cp, 8).ok_or_else(bad)?, be32(cp, 20).ok_or_else(bad)?);
            if last < first {
                return Err(format!("VTS_{vts:02}_0.IFO: cell ends before it starts"));
            }
            cells.push((vob_start + u64::from(first), vob_start + u64::from(last)));
        }
        if angles || cells.is_empty() {
            continue;
        }
        let mut subs: Vec<SubStream> = Vec::new();
        for (k, lang) in sub_langs.iter().enumerate() {
            let c = &pg[0x1C + 4 * k..0x20 + 4 * k];
            if c[0] & 0x80 == 0 {
                continue;
            }
            // Separate physical streams for 4:3 (byte 0) and widescreen (byte 1).
            let id = 0x20 + ((if wide { c[1] } else { c[0] }) & 0x1F);
            if !subs.iter().any(|s| s.id == id) {
                subs.push(SubStream { id, lang: lang.clone() });
            }
        }
        let mut palette = [0u32; 16];
        for (k, v) in palette.iter_mut().enumerate() {
            *v = be32(pg, 0xA4 + 4 * k).unwrap_or(0) & 0x00FF_FFFF;
        }
        titles.push(Title {
            vts,
            pgc: p as u32 + 1,
            duration_ms: playback_ms(&pg[4..8]),
            cells,
            subs,
            palette,
            height,
        });
    }
    Ok(titles)
}

/// Every title on the disc, main title first, then the extras worth showing.
pub fn read_disc<R: Read + Seek>(r: &mut R) -> Result<Vec<Title>, String> {
    let files = video_ts(r)?;
    let file = |name: &str| files.iter().find(|(n, _, _, dir)| !dir && n == name).map(|(_, s, l, _)| (*s, *l));
    let mut all = Vec::new();
    for vts in 1..=99u32 {
        let Some((ifo_at, ifo_len)) = file(&format!("VTS_{vts:02}_0.IFO")) else { break };
        if ifo_len > MAX_IFO {
            return Err(format!("VTS_{vts:02}_0.IFO is {ifo_len} bytes"));
        }
        // The title VOBs must follow each other in the image for cell sectors to
        // map onto it (they always do on a pressed or burned disc).
        let mut vobs = Vec::new();
        for k in 1..=9 {
            match file(&format!("VTS_{vts:02}_{k}.VOB")) {
                Some(v) => vobs.push(v),
                None => break,
            }
        }
        let Some(&(vob_start, _)) = vobs.first() else { continue };
        if vobs.windows(2).any(|w| w[0].0 + w[0].1.div_ceil(SECTOR) != w[1].0) {
            return Err(format!("VTS_{vts:02} VOB files are not contiguous"));
        }
        let ifo = read_at(r, ifo_at * SECTOR, ifo_len as usize)?;
        all.extend(parse_vts(&ifo, vts, vob_start)?);
    }
    Ok(choose(all))
}

/// The longest title, then other titles of at least a minute that mostly play
/// sectors not already chosen (a "play all" chain repeats its chapters).
fn choose(mut all: Vec<Title>) -> Vec<Title> {
    let Some(main) = (0..all.len()).max_by_key(|&i| (all[i].duration_ms, std::cmp::Reverse(i))) else {
        return all;
    };
    let main = all.remove(main);
    let overlap = |a: &Title, b: &Title| -> u64 {
        a.cells
            .iter()
            .flat_map(|x| b.cells.iter().map(move |y| (x, y)))
            .map(|((f1, l1), (f2, l2))| (l1.min(l2) + 1).saturating_sub(*f1.max(f2)))
            .sum()
    };
    let mut chosen = vec![main];
    for t in all {
        if chosen.len() > MAX_EXTRAS || t.duration_ms < MIN_EXTRA_MS {
            continue;
        }
        let shared: u64 = chosen.iter().map(|c| overlap(&t, c)).sum();
        if shared * 2 < t.sectors() {
            chosen.push(t);
        }
    }
    chosen
}

/// Reads a title's packs in order and records its subtitle packs and timestamp
/// restarts.
pub struct Scanner {
    want: Vec<u8>,
    index: u32,
    /// Start PTM of the current run of continuous VOBUs, and the title time (90 kHz)
    /// it maps to.
    seg_ptm: Option<u64>,
    seg_base: u64,
    /// Start PTM of the title's first VOBU.
    origin: u64,
    last_end: u64,
    packs: Vec<SubPack>,
    jumps: Vec<Jump>,
}

impl Scanner {
    /// `want`: the substream ids to collect.
    pub fn new(want: &[u8]) -> Self {
        Self {
            want: want.to_vec(),
            index: 0,
            seg_ptm: None,
            seg_base: 0,
            origin: 0,
            last_end: 0,
            packs: Vec::new(),
            jumps: Vec::new(),
        }
    }

    /// Feed the next pack of the title.
    pub fn feed(&mut self, pack: &[u8]) {
        let index = self.index;
        self.index += 1;
        if pack.len() != PACK || pack[..4] != [0, 0, 1, 0xBA] || pack[4] >> 6 != 1 {
            return;
        }
        let i = 14 + usize::from(pack[13] & 7);
        if i + 0x33 > PACK {
            return;
        }
        match pack[i..i + 4] {
            // Navigation pack: system header, then PCI with VOBU start/end times.
            [0, 0, 1, 0xBB] => {
                let (Some(s), Some(e)) = (be32(pack, i + 0x2B), be32(pack, i + 0x2F)) else { return };
                let (s, e) = (u64::from(s), u64::from(e));
                match self.seg_ptm {
                    None => {
                        self.seg_ptm = Some(s);
                        self.origin = s;
                    }
                    // Timestamps restart (or leap): carry the played time over.
                    Some(start) if s != self.last_end => {
                        self.seg_base += self.last_end.saturating_sub(start);
                        self.seg_ptm = Some(s);
                        // From here a timestamp t plays at title time seg_base + t - s;
                        // shifted, it continues the first segment's timeline.
                        let shift = self.origin as i64 + self.seg_base as i64 - s as i64;
                        self.jumps.push(Jump { index, shift });
                    }
                    Some(_) => {}
                }
                self.last_end = e;
            }
            [0, 0, 1, 0xBD] => {
                let at = i + 9 + usize::from(pack[i + 8]);
                let Some(&id) = pack.get(at) else { return };
                if !self.want.contains(&id) {
                    return;
                }
                let ms = match self.seg_ptm {
                    Some(start) if pack[i + 7] & 0x80 != 0 => {
                        let pts = get_ts(&pack[i + 9..i + 14]);
                        Some((self.seg_base + pts.saturating_sub(start)) / 90)
                    }
                    _ => None,
                };
                self.packs.push(SubPack { index, id, at: at as u16, ms });
            }
            _ => {}
        }
    }

    pub fn finish(self) -> Scan {
        let origin = self.seg_ptm.map(|_| self.origin);
        Scan { packs: self.packs, jumps: self.jumps, origin }
    }
}

/// Read a title's cells from the image and collect its subtitle packs.
pub fn scan_title<R: Read + Seek>(r: &mut R, title: &Title) -> Result<Scan, String> {
    let want: Vec<u8> = title.subs.iter().map(|s| s.id).collect();
    let mut scanner = Scanner::new(&want);
    let mut buf = vec![0u8; SCAN_CHUNK * PACK];
    for &(first, last) in &title.cells {
        r.seek(SeekFrom::Start(first * SECTOR)).map_err(|e| format!("seek to sector {first}: {e}"))?;
        let mut left = last - first + 1;
        while left > 0 {
            let n = left.min(SCAN_CHUNK as u64) as usize;
            r.read_exact(&mut buf[..n * PACK]).map_err(|e| format!("read near sector {}: {e}", last + 1 - left))?;
            for pack in buf[..n * PACK].chunks_exact(PACK) {
                scanner.feed(pack);
            }
            left -= n as u64;
        }
    }
    Ok(scanner.finish())
}

/// Image byte offset of every pack index, walking the cells once.
struct CellMap<'a> {
    cells: &'a [(u64, u64)],
    cell: usize,
    base: u64,
}

impl CellMap<'_> {
    fn offset(&mut self, index: u32) -> u64 {
        let index = u64::from(index);
        while self.cell < self.cells.len() {
            let (first, last) = self.cells[self.cell];
            if index < self.base + (last - first + 1) {
                return (first + index - self.base) * SECTOR;
            }
            self.base += last - first + 1;
            self.cell += 1;
        }
        u64::MAX
    }
}

/// The video of a title: its cells as image byte ranges, subtitle packs padded,
/// timestamps after a restart shifted. Every piece reads from part `part` (the image).
pub fn vob_pieces(title: &Title, scan: &Scan, part: usize) -> Vec<Piece> {
    let mut pieces = Vec::new();
    let mut pads = scan.packs.iter().map(|p| u64::from(p.index)).peekable();
    let mut jumps = scan.jumps.iter().peekable();
    let mut shift = 0i64;
    // A run of untouched packs: plain bytes, or each pack shifted.
    let run = |pieces: &mut Vec<Piece>, offset: u64, count: u64, shift: i64| {
        if count == 0 {
            return;
        }
        if shift == 0 {
            pieces.push(Piece::Part { part, offset, len: count * SECTOR });
        } else {
            pieces.push(Piece::Packs { part, offset, count, edit: PackEdit { kind: EditKind::Keep, shift } });
        }
    };
    let mut index = 0u64;
    for &(first, last) in &title.cells {
        let count = last - first + 1;
        let mut k = 0u64; // next pack of this cell not yet in a piece
        loop {
            let next_pad = pads.peek().copied().filter(|&p| p < index + count);
            let next_jump = jumps.peek().map(|j| u64::from(j.index)).filter(|&j| j < index + count);
            let stop = match (next_pad, next_jump) {
                (Some(p), Some(j)) => p.min(j),
                (Some(p), None) => p,
                (None, Some(j)) => j,
                (None, None) => break,
            } - index;
            run(&mut pieces, (first + k) * SECTOR, stop - k, shift);
            k = stop;
            if next_jump == Some(index + stop) {
                shift = jumps.next().map_or(shift, |j| j.shift);
            }
            if next_pad == Some(index + stop) {
                pads.next();
                pieces.push(Piece::Packs { part, offset: (first + k) * SECTOR, count: 1, edit: PackEdit { kind: EditKind::Pad, shift } });
                k += 1;
            }
        }
        run(&mut pieces, (first + k) * SECTOR, count - k, shift);
        index += count;
    }
    pieces
}

impl Scan {
    /// Whether this scan can belong to `title`: every pack number inside the
    /// title and in increasing order, every substream byte inside its pack, and
    /// the timeline start known. A saved scan that fails this is redone rather
    /// than trusted.
    pub fn fits(&self, title: &Title) -> bool {
        let n = title.sectors();
        fn rising(mut it: impl Iterator<Item = u32>, n: u64) -> bool {
            let mut last = None;
            it.all(|i| {
                let ok = u64::from(i) < n && last.is_none_or(|l| i > l);
                last = Some(i);
                ok
            })
        }
        self.origin.is_some()
            && rising(self.packs.iter().map(|p| p.index), n)
            && rising(self.jumps.iter().map(|j| j.index), n)
            && self.packs.iter().all(|p| (14..PACK).contains(&usize::from(p.at)))
    }
}

/// Packs to put in front of a title that keeps its subtitles: one empty subtitle
/// per stream the title uses, timed at its start. Media servers list a file's
/// streams from a quick look at its beginning; a disc whose first subtitle comes
/// late would otherwise show none. The streams come in id order, which is the
/// disc's own order.
pub fn subtitle_announcements(scan: &Scan) -> Vec<u8> {
    let Some(origin) = scan.origin else { return Vec::new() };
    let mut ids: Vec<u8> = scan.packs.iter().map(|p| p.id).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut out = Vec::with_capacity(ids.len() * PACK);
    for id in ids {
        // MPEG-2 pack header, clock 0, 10.08 Mbit/s, no stuffing.
        let mut p = vec![0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 0x01, 0x89, 0xC3, 0xF8];
        // A subpicture unit with no picture: one control sequence that only
        // ends the display.
        let spu = [0, 10, 0, 4, 0, 0, 0, 4, 0x02, 0xFF];
        let mut ts = [0x21, 0, 1, 0, 1];
        put_ts(&mut ts, origin);
        let pes_len = 3 + 5 + 1 + spu.len();
        p.extend_from_slice(&[0, 0, 1, 0xBD, 0, pes_len as u8, 0x81, 0x80, 5]);
        p.extend_from_slice(&ts);
        p.push(id);
        p.extend_from_slice(&spu);
        let fill = PACK - p.len() - 6;
        p.extend_from_slice(&[0, 0, 1, 0xBE]);
        p.extend_from_slice(&(fill as u16).to_be_bytes());
        p.resize(PACK, 0xFF);
        out.extend_from_slice(&p);
    }
    out
}

/// One subtitle stream as a VobSub pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubFile {
    /// Name suffix before `.idx`/`.sub`: `.swe`, `.2.eng` for a second English
    /// track, `.eng.forced` for a forced one.
    pub suffix: String,
    pub idx: Vec<u8>,
    pub sub: Vec<Piece>,
}

/// VobSub pairs for every subtitle stream of the title that has at least one
/// subtitle, in the disc's stream order.
pub fn sub_files(title: &Title, scan: &Scan, part: usize) -> Vec<SubFile> {
    let palette: Vec<String> = title.palette.iter().map(|&c| ycrcb_to_rgb(c)).collect();
    let mut out: Vec<SubFile> = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for s in &title.subs {
        let mut map = CellMap { cells: &title.cells, cell: 0, base: 0 };
        let mut sub = Vec::new();
        let mut idx = format!(
            "# VobSub index file, v7 (do not modify this line!)\r\nsize: 720x{}\r\npalette: {}\r\n\r\nid: {}, index: 0\r\n",
            title.height,
            palette.join(", "),
            if s.lang.is_empty() { "--" } else { &s.lang },
        );
        let mut events = 0;
        for p in scan.packs.iter().filter(|p| p.id == s.id) {
            let offset = map.offset(p.index);
            if offset == u64::MAX {
                break;
            }
            if let Some(ms) = p.ms {
                let pos = sub.len() as u64 * SECTOR;
                idx.push_str(&format!(
                    "timestamp: {:02}:{:02}:{:02}:{:03}, filepos: {pos:09x}\r\n",
                    ms / 3_600_000,
                    ms / 60_000 % 60,
                    ms / 1000 % 60,
                    ms % 1000
                ));
                events += 1;
            }
            let edit = PackEdit { kind: EditKind::FirstSubStream { at: p.at }, shift: 0 };
            sub.push(Piece::Packs { part, offset, count: 1, edit });
        }
        if events == 0 {
            continue;
        }
        let lang = lang3(&s.lang);
        let forced = events < FORCED_MAX_EVENTS && title.duration_ms >= FORCED_MIN_MS;
        let kind = if forced { format!("{lang}.forced") } else { lang };
        let n = seen.iter().filter(|k| **k == kind).count();
        let suffix = if n == 0 { format!(".{kind}") } else { format!(".{}.{kind}", n + 1) };
        seen.push(kind);
        out.push(SubFile { suffix, idx: idx.into_bytes(), sub });
    }
    out
}

fn ycrcb_to_rgb(v: u32) -> String {
    let (y, cr, cb) = (f64::from((v >> 16) & 255), f64::from((v >> 8) & 255) - 128.0, f64::from(v & 255) - 128.0);
    let c = |x: f64| x.round().clamp(0.0, 255.0) as u8;
    let (r, g, b) = (c(y + 1.402 * cr), c(y - 0.344_136 * cb - 0.714_136 * cr), c(y + 1.772 * cb));
    format!("{r:02x}{g:02x}{b:02x}")
}

/// ISO 639-2/B code that media servers recognise in a subtitle file name; `und`
/// when the disc names no language.
fn lang3(code: &str) -> String {
    const TABLE: &[(&str, &str)] = &[
        ("ar", "ara"), ("bg", "bul"), ("ca", "cat"), ("cs", "cze"), ("da", "dan"), ("de", "ger"),
        ("el", "gre"), ("en", "eng"), ("es", "spa"), ("et", "est"), ("fi", "fin"), ("fr", "fre"),
        ("he", "heb"), ("hi", "hin"), ("hr", "hrv"), ("hu", "hun"), ("id", "ind"), ("is", "ice"),
        ("it", "ita"), ("ja", "jpn"), ("ko", "kor"), ("lt", "lit"), ("lv", "lav"), ("nl", "dut"),
        ("no", "nor"), ("pl", "pol"), ("pt", "por"), ("ro", "rum"), ("ru", "rus"), ("sk", "slo"),
        ("sl", "slv"), ("sr", "srp"), ("sv", "swe"), ("th", "tha"), ("tr", "tur"), ("uk", "ukr"),
        ("zh", "chi"),
    ];
    if code.is_empty() {
        return "und".into();
    }
    TABLE.iter().find(|(two, _)| *two == code).map(|(_, three)| three.to_string()).unwrap_or_else(|| code.to_string())
}

/// Virtual file name stem for title `n` of a disc (0 = the main title) whose image
/// is `<stem>.<ext>`: the main title is `<stem>.vob`, extras
/// `<stem>-extraNN-featurette.vob`, which Emby and Jellyfin file under the movie's
/// extras. (A dot instead of the dash would make the extras' subtitles look like
/// the main title's; a name not starting with the stem becomes a movie of its own.)
pub fn title_stem(stem: &str, n: usize) -> String {
    if n == 0 {
        stem.to_string()
    } else {
        format!("{stem}-extra{n:02}-featurette")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A 2048-byte pack: pack header, then `payload` (a PES packet), zero-filled.
    fn pack(payload: &[u8]) -> Vec<u8> {
        let mut p = vec![0, 0, 1, 0xBA, 0x44, 0, 4, 0, 4, 1, 1, 0x89, 0xC3, 0xF8];
        p.extend_from_slice(payload);
        p.resize(PACK, 0);
        p
    }

    fn pts_bytes(pts: u64) -> [u8; 5] {
        [
            0x21 | (((pts >> 30) & 7) << 1) as u8,
            (pts >> 22) as u8,
            (((pts >> 15) & 0x7F) << 1) as u8 | 1,
            (pts >> 7) as u8,
            ((pts & 0x7F) << 1) as u8 | 1,
        ]
    }

    fn nav(s_ptm: u32, e_ptm: u32) -> Vec<u8> {
        let mut p = vec![0, 0, 1, 0xBB];
        p.resize(0x2B, 0);
        p.extend_from_slice(&s_ptm.to_be_bytes());
        p.extend_from_slice(&e_ptm.to_be_bytes());
        pack(&p)
    }

    fn subpic(id: u8, pts: Option<u64>) -> Vec<u8> {
        let mut p = vec![0, 0, 1, 0xBD, 0x07, 0xEC, 0x81];
        match pts {
            Some(t) => {
                p.extend_from_slice(&[0x80, 5]);
                p.extend_from_slice(&pts_bytes(t));
            }
            None => p.extend_from_slice(&[0, 0]),
        }
        p.push(id);
        p.extend_from_slice(b"SPU");
        pack(&p)
    }

    #[test]
    fn scanner_times_subtitles_from_title_start_across_jumps() {
        let mut s = Scanner::new(&[0x21]);
        s.feed(&nav(90_000, 180_000)); // 0: title starts at PTM 1 s
        s.feed(&subpic(0x21, Some(135_000))); // 1: 0.5 s into the title
        s.feed(&subpic(0x21, None)); // 2: continuation
        s.feed(&subpic(0x20, Some(140_000))); // 3: a stream not wanted
        s.feed(&nav(180_000, 270_000)); // 4: continuous
        s.feed(&nav(900_000, 990_000)); // 5: jump; 2 s played so far
        s.feed(&subpic(0x21, Some(945_000))); // 6: 2.5 s
        let scan = s.finish();
        let got: Vec<(u32, Option<u64>)> = scan.packs.iter().map(|p| (p.index, p.ms)).collect();
        assert_eq!(got, vec![(1, Some(500)), (2, None), (6, Some(2500))]);
        assert_eq!(scan.packs[0].at, 14 + 9 + 5);
        // Shifted, PTM 900 000 continues at 1 s + 2 s played = 270 000.
        assert_eq!(scan.jumps, vec![Jump { index: 5, shift: 270_000 - 900_000 }]);
        assert_eq!(scan.origin, Some(90_000));
        assert_eq!(Scanner::new(&[]).finish().origin, None, "no navigation pack seen");
    }

    #[test]
    fn pad_keeps_the_pack_header_and_size() {
        let mut p: [u8; PACK] = subpic(0x21, Some(1)).try_into().unwrap();
        let header = p[..14].to_vec();
        PackEdit { kind: EditKind::Pad, shift: 0 }.apply(&mut p);
        assert_eq!(&p[..14], &header[..]);
        assert_eq!(&p[14..18], &[0, 0, 1, 0xBE]);
        assert_eq!(u16::from_be_bytes([p[18], p[19]]) as usize, PACK - 20);
        assert!(p[20..].iter().all(|&b| b == 0xFF));

        let mut p: [u8; PACK] = subpic(0x23, None).try_into().unwrap();
        PackEdit { kind: EditKind::FirstSubStream { at: 14 + 9 }, shift: 0 }.apply(&mut p);
        assert_eq!(p[14 + 9], 0x20);
    }

    #[test]
    fn timestamps_round_trip() {
        for ts in [0u64, 1, 90_000, 324_000_000, TS_MASK] {
            let mut b = pts_bytes(0);
            put_ts(&mut b, ts);
            assert_eq!(get_ts(&b), ts);
            assert_eq!(b[0] & 0xF1, 0x21, "prefix and marker bits kept");
            let mut p = pack(&[]);
            put_scr(&mut p, ts);
            assert_eq!(get_scr(&p), ts);
            assert_eq!(p[4] >> 6, 1, "MPEG-2 marker kept");
        }
        assert_eq!(shifted(5, -10), TS_MASK - 4, "wraps like the 33-bit clock");
    }

    #[test]
    fn shift_moves_clock_and_timestamps_only() {
        // Video PES with PTS and DTS.
        let mut payload = vec![0, 0, 1, 0xE0, 0x07, 0xEC, 0x81, 0xC0, 10];
        payload.extend_from_slice(&pts_bytes(1_000_000));
        let mut dts = pts_bytes(900_000);
        dts[0] = (dts[0] & 0x0F) | 0x10;
        payload.extend_from_slice(&dts);
        payload.extend_from_slice(b"VIDEO");
        let mut p: [u8; PACK] = pack(&payload).try_into().unwrap();
        put_scr(&mut p, 800_000);
        let before = p;
        PackEdit { kind: EditKind::Keep, shift: 50_000 }.apply(&mut p);
        assert_eq!(get_scr(&p), 850_000);
        assert_eq!(get_ts(&p[23..]), 1_050_000);
        assert_eq!(get_ts(&p[28..]), 950_000);
        assert_eq!(p[28] >> 4, 1, "DTS prefix kept");
        assert_eq!(&p[33..38], b"VIDEO");
        PackEdit { kind: EditKind::Keep, shift: -50_000 }.apply(&mut p);
        assert_eq!(p, before);

        // A navigation pack only has its clock moved.
        let mut n: [u8; PACK] = nav(1, 2).try_into().unwrap();
        let body = n[14..].to_vec();
        PackEdit { kind: EditKind::Keep, shift: 7 }.apply(&mut n);
        assert_eq!(&n[14..], &body[..]);
    }

    fn title(cells: Vec<(u64, u64)>, subs: &[(u8, &str)]) -> Title {
        Title {
            vts: 1,
            pgc: 1,
            duration_ms: 1000,
            cells,
            subs: subs.iter().map(|(id, l)| SubStream { id: *id, lang: l.to_string() }).collect(),
            palette: [0x0080_8080; 16],
            height: 576,
        }
    }

    #[test]
    fn vob_pads_subtitle_packs_in_place() {
        // Two cells: sectors 10-14 and 30-31; subtitle packs at title index 1 and 5.
        let t = title(vec![(10, 14), (30, 31)], &[(0x20, "sv")]);
        let scan = Scan {
            packs: vec![
                SubPack { index: 1, id: 0x20, at: 23, ms: Some(0) },
                SubPack { index: 5, id: 0x20, at: 23, ms: Some(1) },
            ],
            jumps: Vec::new(),
            origin: None,
        };
        let s = SECTOR;
        let pad = |shift| PackEdit { kind: EditKind::Pad, shift };
        assert_eq!(vob_pieces(&t, &scan, 0), vec![
            Piece::Part { part: 0, offset: 10 * s, len: s },
            Piece::Packs { part: 0, offset: 11 * s, count: 1, edit: pad(0) },
            Piece::Part { part: 0, offset: 12 * s, len: 3 * s },
            Piece::Packs { part: 0, offset: 30 * s, count: 1, edit: pad(0) },
            Piece::Part { part: 0, offset: 31 * s, len: s },
        ]);
        assert_eq!(vob_pieces(&t, &Scan::default(), 0), vec![
            Piece::Part { part: 0, offset: 10 * s, len: 5 * s },
            Piece::Part { part: 0, offset: 30 * s, len: 2 * s },
        ]);

        // A restart at title pack 3 shifts everything from there, pads included.
        let jumped = Scan { jumps: vec![Jump { index: 3, shift: -9 }], ..scan.clone() };
        let keep = PackEdit { kind: EditKind::Keep, shift: -9 };
        assert_eq!(vob_pieces(&t, &jumped, 0), vec![
            Piece::Part { part: 0, offset: 10 * s, len: s },
            Piece::Packs { part: 0, offset: 11 * s, count: 1, edit: pad(0) },
            Piece::Part { part: 0, offset: 12 * s, len: s },
            Piece::Packs { part: 0, offset: 13 * s, count: 2, edit: keep },
            Piece::Packs { part: 0, offset: 30 * s, count: 1, edit: pad(-9) },
            Piece::Packs { part: 0, offset: 31 * s, count: 1, edit: keep },
        ]);
    }

    #[test]
    fn sub_files_index_events_and_name_languages() {
        let mut t = title(vec![(10, 19)], &[(0x20, "en"), (0x21, "sv"), (0x22, "en"), (0x23, "")]);
        let p = |index, id, ms| SubPack { index, id, at: 23, ms };
        let scan = Scan {
            packs: vec![
                p(2, 0x21, Some(3_723_456)),
                p(3, 0x21, None),
                p(4, 0x21, Some(61_000)),
                p(5, 0x20, Some(1)),
                p(6, 0x22, Some(2)),
                p(7, 0x23, None), // no complete subtitle: skipped
            ],
            jumps: Vec::new(),
            origin: None,
        };
        let files = sub_files(&t, &scan, 0);
        let names: Vec<&str> = files.iter().map(|f| f.suffix.as_str()).collect();
        assert_eq!(names, vec![".eng", ".swe", ".2.eng"]);
        // In a feature-length title, a track of one or two subtitles is forced.
        t.duration_ms = 3_600_000;
        let names: Vec<String> = sub_files(&t, &scan, 0).into_iter().map(|f| f.suffix).collect();
        assert_eq!(names, vec![".eng.forced", ".swe.forced", ".2.eng.forced"]);
        let sv = &files[1];
        assert_eq!(sv.sub.len(), 3);
        let edit = PackEdit { kind: EditKind::FirstSubStream { at: 23 }, shift: 0 };
        assert_eq!(sv.sub[1], Piece::Packs { part: 0, offset: 13 * SECTOR, count: 1, edit });
        let idx = String::from_utf8(sv.idx.clone()).unwrap();
        assert!(idx.starts_with("# VobSub index file, v7"));
        assert!(idx.contains("size: 720x576\r\n"));
        assert!(idx.contains("id: sv, index: 0\r\n"));
        assert!(idx.contains("timestamp: 01:02:03:456, filepos: 000000000\r\n"));
        assert!(idx.contains("timestamp: 00:01:01:000, filepos: 000001000\r\n"));
        assert!(idx.contains("palette: 808080, "));
    }

    #[test]
    fn choose_main_and_distinct_extras() {
        let mk = |pgc, ms, cells: Vec<(u64, u64)>| Title { pgc, duration_ms: ms, ..title(cells, &[]) };
        let chosen = choose(vec![
            mk(1, 30_000, vec![(0, 9)]),            // too short
            mk(2, 3_000_000, vec![(100, 999)]),     // main
            mk(3, 600_000, vec![(100, 400)]),       // a chapter of the main title
            mk(4, 900_000, vec![(1000, 1500)]),     // a real extra
            mk(5, 900_000, vec![(1000, 1500)]),     // the same extra again
        ]);
        let pgcs: Vec<u32> = chosen.iter().map(|t| t.pgc).collect();
        assert_eq!(pgcs, vec![2, 4]);
    }

    #[test]
    fn announcements_open_each_subtitle_stream_at_the_start() {
        let p = |index, id| SubPack { index, id, at: 23, ms: Some(1) };
        let scan = Scan { packs: vec![p(900, 0x22), p(950, 0x20), p(990, 0x22)], jumps: Vec::new(), origin: Some(90_000) };
        let packs = subtitle_announcements(&scan);
        assert_eq!(packs.len(), 2 * PACK, "one pack per stream");
        // The scanner reads them back as timed subtitles of streams 0x20, 0x22.
        let mut s = Scanner::new(&[0x20, 0x22]);
        s.feed(&nav(90_000, 100_000));
        for pack in packs.chunks(PACK) {
            assert_eq!(&pack[..4], &[0, 0, 1, 0xBA]);
            s.feed(pack);
        }
        let got: Vec<(u8, Option<u64>)> = s.finish().packs.iter().map(|p| (p.id, p.ms)).collect();
        assert_eq!(got, vec![(0x20, Some(0)), (0x22, Some(0))]);
        // A padding packet fills each pack exactly.
        let pack = &packs[..PACK];
        let pad_at = 14 + 6 + usize::from(pack[19]);
        assert_eq!(&pack[pad_at..pad_at + 4], &[0, 0, 1, 0xBE]);
        assert_eq!(pad_at + 6 + usize::from(u16::from_be_bytes([pack[pad_at + 4], pack[pad_at + 5]])), PACK);
        assert!(subtitle_announcements(&Scan { origin: None, ..scan }).is_empty());
    }

    #[test]
    fn a_scan_fits_only_its_own_title() {
        let title = Title { vts: 1, pgc: 1, duration_ms: 0, cells: vec![(100, 109)], subs: Vec::new(), palette: [0; 16], height: 576 };
        let p = |index, at| SubPack { index, id: 0x20, at, ms: None };
        let good = Scan { packs: vec![p(2, 23), p(5, 23)], jumps: vec![Jump { index: 9, shift: 1 }], origin: Some(0) };
        assert!(good.fits(&title));
        assert!(!Scan { origin: None, ..good.clone() }.fits(&title), "no timeline start");
        assert!(!Scan { packs: vec![p(5, 23), p(2, 23)], ..good.clone() }.fits(&title), "out of order");
        assert!(!Scan { packs: vec![p(5, 23), p(5, 23)], ..good.clone() }.fits(&title), "repeated");
        assert!(!Scan { packs: vec![p(10, 23)], ..good.clone() }.fits(&title), "past the title");
        assert!(!Scan { packs: vec![p(2, 2048)], ..good.clone() }.fits(&title), "byte outside the pack");
        assert!(!Scan { jumps: vec![Jump { index: 10, shift: 1 }], ..good.clone() }.fits(&title), "jump past the title");
        assert!(!Scan { jumps: vec![Jump { index: 4, shift: 1 }, Jump { index: 3, shift: 1 }], ..good }.fits(&title));
    }

    #[test]
    fn playback_time_is_bcd() {
        assert_eq!(playback_ms(&[0x01, 0x23, 0x45, 0x40 | 0x12]), (3600 + 23 * 60 + 45) * 1000 + 480);
    }

    /// A tiny DVD image: ISO 9660 PVD, root and VIDEO_TS directories, one VTS IFO
    /// with one program chain of two cells and one Swedish subtitle stream.
    fn image() -> Vec<u8> {
        let mut img = vec![0u8; 40 * PACK];
        let put = |img: &mut Vec<u8>, at: usize, b: &[u8]| img[at..at + b.len()].copy_from_slice(b);
        let rec = |name: &[u8], sector: u32, size: u32, dir: bool| {
            let mut r = vec![0u8; 33];
            r[2..6].copy_from_slice(&sector.to_le_bytes());
            r[10..14].copy_from_slice(&size.to_le_bytes());
            r[25] = if dir { 2 } else { 0 };
            r[32] = name.len() as u8;
            r.extend_from_slice(name);
            if r.len() % 2 == 1 {
                r.push(0);
            }
            r[0] = r.len() as u8;
            r
        };
        put(&mut img, 16 * PACK, &[1, b'C', b'D', b'0', b'0', b'1']);
        put(&mut img, 16 * PACK + 156, &rec(&[0], 18, 2048, true));
        put(&mut img, 18 * PACK, &[rec(&[0], 18, 2048, true), rec(&[1], 18, 2048, true), rec(b"VIDEO_TS", 19, 2048, true)].concat());
        put(&mut img, 19 * PACK, &[
            rec(b"VTS_01_0.IFO;1", 20, 4096, false),
            rec(b"VTS_01_1.VOB;1", 30, 4 * 2048, false),
            rec(b"VTS_01_2.VOB;1", 34, 2 * 2048, false),
        ].concat());
        let ifo = 20 * PACK;
        put(&mut img, ifo, b"DVDVIDEO-VTS");
        put(&mut img, ifo + 0xCC, &1u32.to_be_bytes()); // PGCIT at IFO sector 1
        put(&mut img, ifo + 0x200, &(0x1000u16 | 0x0C00).to_be_bytes()); // PAL, 16:9
        put(&mut img, ifo + 0x254, &1u16.to_be_bytes());
        put(&mut img, ifo + 0x256, &[1, 0, b's', b'v', 0, 1]);
        let pgcit = ifo + PACK;
        put(&mut img, pgcit, &1u16.to_be_bytes());
        put(&mut img, pgcit + 12, &16u32.to_be_bytes());
        let pgc = pgcit + 16;
        put(&mut img, pgc + 3, &[2, 0x00, 0x01, 0x30, 0x40]); // 2 cells, 0:01:30.00 at 25 fps
        put(&mut img, pgc + 0x1C, &[0x80, 0x03, 0, 0]); // logical 0 -> wide stream 3
        put(&mut img, pgc + 0xA4, &0x00EB_8080u32.to_be_bytes());
        put(&mut img, pgc + 0xE8, &0xF0u16.to_be_bytes());
        let cell = |first: u32, last: u32| {
            let mut c = vec![0u8; 24];
            c[8..12].copy_from_slice(&first.to_be_bytes());
            c[20..24].copy_from_slice(&last.to_be_bytes());
            c
        };
        put(&mut img, pgc + 0xF0, &[cell(4, 5), cell(0, 1)].concat());
        img
    }

    #[test]
    fn reads_titles_from_an_image() {
        let titles = read_disc(&mut Cursor::new(image())).unwrap();
        assert_eq!(titles.len(), 1);
        let t = &titles[0];
        assert_eq!(t.duration_ms, 90_000);
        assert_eq!(t.cells, vec![(34, 35), (30, 31)]);
        assert_eq!(t.subs, vec![SubStream { id: 0x23, lang: "sv".into() }]);
        assert_eq!(t.height, 576);
        assert_eq!(t.palette[0], 0x00EB_8080);
        assert_eq!(ycrcb_to_rgb(t.palette[0]), "ebebeb");
    }

    #[test]
    fn refuses_images_without_iso9660() {
        let err = read_disc(&mut Cursor::new(vec![0u8; 40 * PACK])).unwrap_err();
        assert!(err.contains("ISO 9660"), "{err}");
    }
}
