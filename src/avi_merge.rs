//! Virtual AVI concatenation for `filters.flatten_multi_cd: merge`.
//!
//! Joining two AVI files byte for byte does not make a playable file: each part has
//! its own header (frame counts, stream lengths) and its own `idx1` index, so readers
//! see only the first part. This module builds the pieces of one merged AVI:
//!
//! ```text
//! [part 1 header, patched] [part 1 movi data] [part 2 movi data] … [combined idx1]
//! ```
//!
//! The header and index are small and live in memory; the movi data stays in the part
//! files and is read through on demand. Only AVI 1.0 single-RIFF files with an `idx1`
//! and identical stream formats are merged; anything else is refused with a reason,
//! and the caller falls back to showing the parts.
//!
//! Also merges per-part `.srt` subtitles, shifting each later part by the running
//! length of the parts before it.

use std::io::{Read, Seek, SeekFrom};

/// Headers bigger than this are not plausible for a scene AVI; refuse rather than
/// hold them in memory.
const MAX_HEADER: u64 = 32 * 1024 * 1024;
/// An idx1 index entry: ckid, flags, offset, size.
const IDX_ENTRY: usize = 16;

#[derive(Debug, Clone)]
pub struct Stream {
    /// Offset of the strh payload inside `AviInfo::header`.
    strh: usize,
    strh_len: usize,
    strf: Vec<u8>,
}

/// What `merge` needs from one part.
#[derive(Debug, Clone)]
pub struct AviInfo {
    /// File bytes from 0 to the end of the `LIST movi` header (12 bytes into the list).
    header: Vec<u8>,
    avih: usize,
    streams: Vec<Stream>,
    /// Offsets of `dmlh` payloads (OpenDML total frames) inside `header`.
    dmlh: Vec<usize>,
    /// Offsets of `indx` chunk ids inside `header`; blanked to JUNK when merging so
    /// readers use the combined idx1 instead of part 1's own super index.
    indx: Vec<usize>,
    /// Where the movi payload (after the `movi` fourcc) starts in the file, and its length.
    pub movi_start: u64,
    pub movi_len: u64,
    /// idx1 entries, offsets rewritten relative to the `movi` fourcc.
    idx: Vec<u8>,
}

fn u32_at(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

fn put_u32(b: &mut [u8], off: usize, v: u32) {
    b[off..off + 4].copy_from_slice(&v.to_le_bytes());
}

fn read_at<R: Read + Seek>(r: &mut R, off: u64, len: usize) -> Result<Vec<u8>, String> {
    let mut buf = vec![0u8; len];
    r.seek(SeekFrom::Start(off)).map_err(|e| format!("seek {off}: {e}"))?;
    r.read_exact(&mut buf).map_err(|e| format!("read {len} bytes at {off}: {e}"))?;
    Ok(buf)
}

impl AviInfo {
    fn avih_u32(&self, field: usize) -> u32 {
        u32_at(&self.header, self.avih + field)
    }

    fn strh_u32(&self, s: usize, field: usize) -> u32 {
        u32_at(&self.header, self.streams[s].strh + field)
    }

    fn fourcc(&self, s: usize) -> &[u8] {
        let o = self.streams[s].strh;
        &self.header[o..o + 4]
    }

    /// Length of the video stream in milliseconds (frames × scale / rate).
    pub fn video_ms(&self) -> Option<u64> {
        let s = (0..self.streams.len()).find(|&s| self.fourcc(s) == b"vids")?;
        let (scale, rate, len) = (self.strh_u32(s, 20) as u64, self.strh_u32(s, 24) as u64, self.strh_u32(s, 32) as u64);
        (rate > 0).then(|| len * scale * 1000 / rate)
    }
}

/// Parse one AVI part: top-level chunks, the hdrl header and the idx1 index.
pub fn parse<R: Read + Seek>(r: &mut R, file_len: u64) -> Result<AviInfo, String> {
    let head = read_at(r, 0, 12)?;
    if &head[0..4] != b"RIFF" || &head[8..12] != b"AVI " {
        return Err("not a RIFF AVI file".into());
    }
    let riff_end = (8 + u32_at(&head, 4) as u64).min(file_len);

    let (mut hdrl, mut movi, mut idx1) = (None, None, None);
    let mut pos = 12u64;
    while pos + 8 <= riff_end {
        let ck = read_at(r, pos, 12.min((file_len - pos) as usize))?;
        let size = u32_at(&ck, 4) as u64;
        match &ck[0..4] {
            b"LIST" if ck.len() >= 12 && &ck[8..12] == b"hdrl" => hdrl = Some((pos, size)),
            b"LIST" if ck.len() >= 12 && &ck[8..12] == b"movi" => movi = Some((pos, size)),
            b"idx1" => idx1 = Some((pos, size)),
            _ => {}
        }
        pos += 8 + size + (size & 1);
    }
    if riff_end + 8 <= file_len {
        let next = read_at(r, riff_end, 4)?;
        if &next == b"RIFF" {
            return Err("OpenDML file with several RIFF chunks (AVIX)".into());
        }
    }
    let (hdrl_pos, hdrl_size) = hdrl.ok_or("no hdrl header list")?;
    let (movi_pos, movi_size) = movi.ok_or("no movi list")?;
    let (idx_pos, idx_size) = idx1.ok_or("no idx1 index")?;
    if hdrl_pos > movi_pos {
        return Err("hdrl after movi".into());
    }
    if movi_size < 4 || movi_pos + 8 + movi_size > file_len {
        return Err("movi list runs past the end of the file".into());
    }
    let header_len = movi_pos + 12;
    if header_len > MAX_HEADER {
        return Err(format!("header of {header_len} bytes is too large"));
    }
    let header = read_at(r, 0, header_len as usize)?;

    // Walk the hdrl list.
    let mut avih = None;
    let mut streams = Vec::new();
    let (mut dmlh, mut indx) = (Vec::new(), Vec::new());
    let hdrl_end = (hdrl_pos + 8 + hdrl_size).min(header_len) as usize;
    let mut p = hdrl_pos as usize + 12;
    while p + 8 <= hdrl_end {
        let size = u32_at(&header, p + 4) as usize;
        let body = p + 8;
        if body + size > hdrl_end {
            return Err("truncated chunk in hdrl".into());
        }
        match &header[p..p + 4] {
            b"avih" if size >= 40 => avih = Some(body),
            b"LIST" if size >= 4 => {
                let kind = &header[body..body + 4];
                let end = body + size;
                let mut q = body + 4;
                let (mut strh, mut strf) = (None, None);
                while q + 8 <= end {
                    let sz = u32_at(&header, q + 4) as usize;
                    if q + 8 + sz > end {
                        return Err("truncated chunk in strl/odml".into());
                    }
                    match (kind, &header[q..q + 4]) {
                        (b"strl", b"strh") if sz >= 48 => strh = Some((q + 8, sz)),
                        (b"strl", b"strf") => strf = Some(header[q + 8..q + 8 + sz].to_vec()),
                        (b"strl", b"indx") => indx.push(q),
                        (b"odml", b"dmlh") if sz >= 4 => dmlh.push(q + 8),
                        _ => {}
                    }
                    q += 8 + sz + (sz & 1);
                }
                if kind == b"strl" {
                    let (strh, strh_len) = strh.ok_or("strl without strh")?;
                    streams.push(Stream { strh, strh_len, strf: strf.ok_or("strl without strf")? });
                }
            }
            _ => {}
        }
        p = body + size + (size & 1);
    }
    let avih = avih.ok_or("no avih header")?;
    if streams.is_empty() {
        return Err("no streams".into());
    }

    // idx1: rewrite offsets relative to the movi fourcc.
    if idx_size == 0 || idx_size % IDX_ENTRY as u64 != 0 {
        return Err("empty or malformed idx1".into());
    }
    let mut idx = read_at(r, idx_pos + 8, idx_size as usize)?;
    let movi_fourcc = movi_pos + 8;
    let first_id = idx[0..4].to_vec();
    let first_off = u32_at(&idx, 8) as u64;
    let id_matches = |at: u64, r: &mut R| -> bool {
        at + 4 <= file_len
            && read_at(r, at, 4).map(|got| got == first_id || got == b"LIST").unwrap_or(false)
    };
    let base = if id_matches(movi_fourcc + first_off, r) {
        0
    } else if id_matches(first_off, r) {
        movi_fourcc
    } else {
        return Err("idx1 offsets match neither relative nor absolute layout".into());
    };
    if base != 0 {
        for e in idx.chunks_exact_mut(IDX_ENTRY) {
            let off = (u32_at(e, 8) as u64).checked_sub(base).ok_or("idx1 entry before movi")?;
            put_u32(e, 8, off as u32);
        }
    }

    Ok(AviInfo {
        header,
        avih,
        streams,
        dmlh,
        indx,
        movi_start: movi_pos + 12,
        movi_len: movi_size - 4,
        idx,
    })
}

/// Why two parts can't be joined, or `Ok` when their formats match.
fn check_compatible(a: &AviInfo, b: &AviInfo) -> Result<(), String> {
    for (field, what) in [(0, "frame rate"), (32, "width"), (36, "height")] {
        if a.avih_u32(field) != b.avih_u32(field) {
            return Err(format!("{what} differs"));
        }
    }
    if a.streams.len() != b.streams.len() {
        return Err("stream count differs".into());
    }
    for s in 0..a.streams.len() {
        if a.fourcc(s) != b.fourcc(s) {
            return Err(format!("stream {s} type differs"));
        }
        let (ha, hb) = (a.streams[s].strh, b.streams[s].strh);
        if !a.header[ha + 4..ha + 8].eq_ignore_ascii_case(&b.header[hb + 4..hb + 8]) {
            return Err(format!("stream {s} codec differs"));
        }
        for (field, what) in [(20, "scale"), (24, "rate"), (44, "sample size")] {
            if a.strh_u32(s, field) != b.strh_u32(s, field) {
                return Err(format!("stream {s} {what} differs"));
            }
        }
        let (fa, fb) = (&a.streams[s].strf, &b.streams[s].strf);
        let same = if a.fourcc(s) == b"vids" && fa.len() == fb.len() && fa.len() >= 24 {
            // BITMAPINFOHEADER.biSizeImage (offset 20) is informational and may vary.
            fa[..20] == fb[..20] && fa[24..] == fb[24..]
        } else {
            fa == fb
        };
        if !same {
            return Err(format!("stream {s} format differs"));
        }
    }
    Ok(())
}

/// One piece of a virtual file (merged AVI, or a DVD title in dvd.rs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece {
    Mem(Vec<u8>),
    /// `len` bytes of part `part`, starting at `offset`.
    Part { part: usize, offset: u64, len: u64 },
    /// `count` MPEG program-stream packs (`dvd::PACK` bytes each) of part `part`
    /// from `offset`, each changed on the way out (see `dvd::PackEdit`).
    Packs { part: usize, offset: u64, count: u64, edit: crate::dvd::PackEdit },
}

impl Piece {
    pub fn len(&self) -> u64 {
        match self {
            Piece::Mem(m) => m.len() as u64,
            Piece::Part { len, .. } => *len,
            Piece::Packs { count, .. } => count * crate::dvd::PACK as u64,
        }
    }
}

/// Build the merged file's pieces from the parsed parts (in order).
pub fn merge(parts: &[AviInfo]) -> Result<Vec<Piece>, String> {
    let first = parts.first().ok_or("no parts")?;
    if parts.len() < 2 {
        return Err("need at least two parts".into());
    }
    for p in &parts[1..] {
        check_compatible(first, p)?;
    }

    let mut pieces = vec![Piece::Mem(Vec::new())];
    let mut idx = Vec::with_capacity(8 + parts.iter().map(|p| p.idx.len()).sum::<usize>());
    idx.extend_from_slice(b"idx1\0\0\0\0");
    let mut movi_total = 0u64;
    for (i, p) in parts.iter().enumerate() {
        for e in p.idx.chunks_exact(IDX_ENTRY) {
            let off = u32_at(e, 8) as u64 + movi_total;
            let off = u32::try_from(off).map_err(|_| "merged file too large for AVI 1.0")?;
            idx.extend_from_slice(&e[..8]);
            idx.extend_from_slice(&off.to_le_bytes());
            idx.extend_from_slice(&e[12..16]);
        }
        pieces.push(Piece::Part { part: i, offset: p.movi_start, len: p.movi_len });
        movi_total += p.movi_len;
        if p.movi_len & 1 == 1 {
            pieces.push(Piece::Mem(vec![0]));
            movi_total += 1;
        }
    }
    let idx_len = (idx.len() - 8) as u32;
    put_u32(&mut idx, 4, idx_len);

    let mut header = first.header.clone();
    let total = header.len() as u64 + movi_total + idx.len() as u64;
    let riff = u32::try_from(total - 8).map_err(|_| "merged file too large for AVI 1.0")?;
    put_u32(&mut header, 4, riff);
    let hl = header.len();
    put_u32(&mut header, hl - 8, (movi_total + 4) as u32);

    let sum = |f: &dyn Fn(&AviInfo) -> u32| -> Result<u32, String> {
        parts.iter().try_fold(0u32, |acc, p| acc.checked_add(f(p)).ok_or_else(|| "counter overflow".to_string()))
    };
    let max = |f: &dyn Fn(&AviInfo) -> u32| parts.iter().map(f).max().unwrap_or(0);
    let avih = first.avih;
    put_u32(&mut header, avih + 16, sum(&|p| p.avih_u32(16))?);
    put_u32(&mut header, avih + 4, max(&|p| p.avih_u32(4)));
    put_u32(&mut header, avih + 28, max(&|p| p.avih_u32(28)));
    for s in 0..first.streams.len() {
        let o = first.streams[s].strh;
        put_u32(&mut header, o + 32, sum(&|p| p.strh_u32(s, 32))?);
        if first.streams[s].strh_len >= 40 {
            put_u32(&mut header, o + 36, max(&|p| p.strh_u32(s, 36)));
        }
    }
    let frames = u32_at(&header, avih + 16);
    for &d in &first.dmlh {
        put_u32(&mut header, d, frames);
    }
    for &i in &first.indx {
        header[i..i + 4].copy_from_slice(b"JUNK");
    }

    pieces[0] = Piece::Mem(header);
    pieces.push(Piece::Mem(idx));
    Ok(pieces)
}

/// Parse `hh:mm:ss,mmm` (also with `.`) into milliseconds.
fn srt_time(s: &[u8]) -> Option<u64> {
    let s = std::str::from_utf8(s).ok()?.trim();
    let (hms, ms) = s.split_once([',', '.'])?;
    let mut it = hms.split(':');
    let (h, m, sec) = (it.next()?.parse::<u64>().ok()?, it.next()?.parse::<u64>().ok()?, it.next()?.parse::<u64>().ok()?);
    if it.next().is_some() {
        return None;
    }
    Some(((h * 60 + m) * 60 + sec) * 1000 + ms.trim().parse::<u64>().ok()?)
}

fn fmt_srt_time(ms: u64) -> String {
    format!("{:02}:{:02}:{:02},{:03}", ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60, ms % 1000)
}

/// Merge per-part SRT subtitles. `parts[i]` is part i's file (or `None` if that part
/// has none) and `offsets_ms[i]` where part i starts in the merged video. Timing
/// lines are shifted and cue numbers continue across parts; the text bytes are
/// copied untouched (so a Latin-1 file stays Latin-1).
pub fn merge_srt(parts: &[Option<Vec<u8>>], offsets_ms: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut cue = 0u64;
    for (content, &shift) in parts.iter().zip(offsets_ms) {
        let Some(content) = content else { continue };
        let content = content.strip_prefix(b"\xEF\xBB\xBF".as_slice()).unwrap_or(content);
        let lines: Vec<&[u8]> = content.split(|&b| b == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l)).collect();
        let timing = |l: &[u8]| -> Option<(u64, u64, Vec<u8>)> {
            let pos = l.windows(3).position(|w| w == b"-->")?;
            let start = srt_time(&l[..pos])?;
            let rest = &l[pos + 3..];
            let end_len = rest.iter().skip_while(|b| **b == b' ').position(|b| *b == b' ').map(|p| p + rest.iter().take_while(|b| **b == b' ').count()).unwrap_or(rest.len());
            let end = srt_time(&rest[..end_len])?;
            Some((start, end, rest[end_len..].to_vec()))
        };
        for (i, line) in lines.iter().enumerate() {
            let is_number = !line.is_empty() && line.iter().all(|b| b.is_ascii_digit() || *b == b' ');
            if is_number && lines.get(i + 1).is_some_and(|n| timing(n).is_some()) {
                cue += 1;
                out.extend_from_slice(cue.to_string().as_bytes());
            } else if let Some((s, e, tail)) = timing(line) {
                out.extend_from_slice(format!("{} --> {}", fmt_srt_time(s + shift), fmt_srt_time(e + shift)).as_bytes());
                out.extend_from_slice(&tail);
            } else {
                out.extend_from_slice(line);
            }
            out.extend_from_slice(b"\r\n");
        }
        if !out.ends_with(b"\r\n\r\n") {
            out.extend_from_slice(b"\r\n");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn chunk(id: &[u8], body: &[u8]) -> Vec<u8> {
        let mut v = id.to_vec();
        v.extend_from_slice(&(body.len() as u32).to_le_bytes());
        v.extend_from_slice(body);
        if body.len() % 2 == 1 {
            v.push(0);
        }
        v
    }

    fn list(kind: &[u8], body: &[u8]) -> Vec<u8> {
        let mut b = kind.to_vec();
        b.extend_from_slice(body);
        chunk(b"LIST", &b)
    }

    /// A tiny two-stream AVI: `frames` video chunks of `vsize` bytes, each followed by
    /// an audio chunk. `absolute` writes idx1 offsets as file offsets.
    pub(crate) fn make_avi(frames: u32, vsize: usize, fill: u8, absolute: bool, odd_audio: bool) -> Vec<u8> {
        let mut avih = vec![0u8; 56];
        put_u32(&mut avih, 0, 40_000);
        put_u32(&mut avih, 4, 1000 + frames);
        put_u32(&mut avih, 16, frames);
        put_u32(&mut avih, 24, 2);
        put_u32(&mut avih, 28, 4096 + frames);
        put_u32(&mut avih, 32, 640);
        put_u32(&mut avih, 36, 272);
        let strh = |kind: &[u8], handler: &[u8], scale: u32, rate: u32, len: u32, ss: u32| {
            let mut h = vec![0u8; 56];
            h[0..4].copy_from_slice(kind);
            h[4..8].copy_from_slice(handler);
            put_u32(&mut h, 20, scale);
            put_u32(&mut h, 24, rate);
            put_u32(&mut h, 32, len);
            put_u32(&mut h, 36, 1000);
            put_u32(&mut h, 44, ss);
            h
        };
        let mut bih = vec![0u8; 40];
        put_u32(&mut bih, 0, 40);
        put_u32(&mut bih, 4, 640);
        put_u32(&mut bih, 20, frames * 7); // biSizeImage, allowed to differ
        let wfx = vec![0x55, 0, 2, 0, 0x80, 0xbb, 0, 0];
        let asize = if odd_audio { 3 } else { 4 };
        let mut strl_v = chunk(b"strh", &strh(b"vids", b"XVID", 1, 25, frames, 0));
        strl_v.extend(chunk(b"strf", &bih));
        strl_v.extend(chunk(b"indx", &[0u8; 24]));
        let mut strl_a = chunk(b"strh", &strh(b"auds", b"\0\0\0\0", 1, 1000, frames * asize as u32, 1));
        strl_a.extend(chunk(b"strf", &wfx));
        let mut hdrl = chunk(b"avih", &avih);
        hdrl.extend(list(b"strl", &strl_v));
        hdrl.extend(list(b"strl", &strl_a));
        hdrl.extend(list(b"odml", &chunk(b"dmlh", &frames.to_le_bytes())));

        let mut movi = Vec::new();
        let mut entries = Vec::new();
        for _ in 0..frames {
            entries.push((b"00dc", movi.len() as u32 + 4, vsize as u32));
            movi.extend(chunk(b"00dc", &vec![fill; vsize]));
            entries.push((b"01wb", movi.len() as u32 + 4, asize as u32));
            movi.extend(chunk(b"01wb", &vec![fill ^ 0xff; asize]));
        }
        let mut body = b"AVI ".to_vec();
        body.extend(list(b"hdrl", &hdrl));
        body.extend(chunk(b"JUNK", &[0u8; 10]));
        let movi_fourcc = 8 + body.len() as u32 + 8;
        body.extend(list(b"movi", &movi));
        let mut idx = Vec::new();
        for (id, off, len) in entries {
            idx.extend_from_slice(id);
            idx.extend_from_slice(&0x10u32.to_le_bytes());
            idx.extend_from_slice(&(if absolute { off + movi_fourcc } else { off }).to_le_bytes());
            idx.extend_from_slice(&len.to_le_bytes());
        }
        body.extend(chunk(b"idx1", &idx));
        chunk(b"RIFF", &body)
    }

    fn assemble(pieces: &[Piece], parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        for p in pieces {
            match p {
                Piece::Mem(m) => out.extend_from_slice(m),
                Piece::Part { part, offset, len } => out.extend_from_slice(&parts[*part][*offset as usize..(*offset + *len) as usize]),
                Piece::Packs { .. } => unreachable!("merge makes no packs"),
            }
        }
        out
    }

    fn info(bytes: &[u8]) -> AviInfo {
        parse(&mut Cursor::new(bytes), bytes.len() as u64).unwrap()
    }

    #[test]
    fn merged_file_parses_with_combined_counts_and_valid_index() {
        let a = make_avi(3, 10, 0x11, false, false);
        let b = make_avi(2, 6, 0x22, true, true);
        let pieces = merge(&[info(&a), info(&b)]).unwrap();
        let m = assemble(&pieces, &[&a, &b]);
        let mi = info(&m);
        assert_eq!(u32_at(&m, 4) as usize, m.len() - 8, "RIFF size");
        assert_eq!(mi.avih_u32(16), 5, "total frames");
        assert_eq!(mi.strh_u32(0, 32), 5, "video length");
        assert_eq!(mi.strh_u32(1, 32), 3 * 4 + 2 * 3, "audio length");
        assert_eq!(mi.avih_u32(4), 1003, "max bytes/sec is the larger one");
        assert!(mi.indx.is_empty(), "indx blanked so readers use idx1");
        assert_eq!(u32_at(&mi.header, mi.dmlh[0]), 5);
        // Every index entry points at a chunk with its id, size and payload.
        let fourcc = mi.movi_start as usize - 4;
        let entries: Vec<_> = mi.idx.chunks_exact(16).collect();
        assert_eq!(entries.len(), 10);
        for (n, e) in entries.iter().enumerate() {
            let at = fourcc + u32_at(e, 8) as usize;
            assert_eq!(&m[at..at + 4], &e[0..4]);
            assert_eq!(u32_at(&m, at + 4), u32_at(e, 12));
            let want = if n < 6 { 0x11 } else { 0x22 };
            let want = if &e[0..4] == b"01wb" { want ^ 0xff } else { want };
            assert_eq!(m[at + 8], want, "entry {n} reads the right part's data");
        }
        assert_eq!(info(&a).video_ms(), Some(120));
    }

    #[test]
    fn refuses_incompatible_or_broken_parts() {
        let a = make_avi(3, 10, 1, false, false);
        let mut b = make_avi(3, 10, 1, false, false);
        // Change part 2's width in avih (hdrl starts at 12+12, avih body at +8).
        let off = 12 + 12 + 8 + 32;
        put_u32(&mut b, off, 720);
        assert!(merge(&[info(&a), info(&b)]).unwrap_err().contains("width"));
        assert!(parse(&mut Cursor::new(b"RIFF\0\0\0\0WAVE".to_vec()), 12).is_err());
        let mut no_idx = a.clone();
        let p = no_idx.windows(4).rposition(|w| w == b"idx1").unwrap();
        no_idx[p..p + 4].copy_from_slice(b"JUNK");
        assert!(parse(&mut Cursor::new(&no_idx), no_idx.len() as u64).unwrap_err().contains("idx1"));
        assert!(merge(&[info(&a)]).is_err(), "one part");
    }

    /// Manual check against real files: MERGE_PARTS="a.avi|b.avi" MERGE_OUT=out.avi
    /// cargo test -- --ignored merge_real_files; then inspect out.avi with ffprobe/ffmpeg.
    #[test]
    #[ignore]
    fn merge_real_files() {
        let parts: Vec<String> = std::env::var("MERGE_PARTS").unwrap().split('|').map(String::from).collect();
        let infos: Vec<AviInfo> = parts
            .iter()
            .map(|p| {
                let mut f = std::fs::File::open(p).unwrap();
                let len = f.metadata().unwrap().len();
                parse(&mut f, len).unwrap()
            })
            .collect();
        for (p, i) in parts.iter().zip(&infos) {
            eprintln!("{p}: video {:?} ms, movi {} bytes, {} index entries", i.video_ms(), i.movi_len, i.idx.len() / 16);
        }
        let pieces = merge(&infos).unwrap();
        let mut out = std::io::BufWriter::new(std::fs::File::create(std::env::var("MERGE_OUT").unwrap()).unwrap());
        for piece in &pieces {
            match piece {
                Piece::Mem(m) => std::io::Write::write_all(&mut out, m).unwrap(),
                Piece::Part { part, offset, len } => {
                    let mut f = std::fs::File::open(&parts[*part]).unwrap();
                    f.seek(SeekFrom::Start(*offset)).unwrap();
                    std::io::copy(&mut f.take(*len), &mut out).unwrap();
                }
                Piece::Packs { .. } => unreachable!("merge makes no packs"),
            }
        }
    }

    #[test]
    fn srt_parts_are_shifted_and_renumbered() {
        let a = b"\xEF\xBB\xBF1\r\n00:00:01,000 --> 00:00:02,500\r\nHej\r\n\r\n2\r\n00:44:00,000 --> 00:44:01,000\r\nSlut\r\n".to_vec();
        let b = b"1\n00:00:03,250 --> 00:00:04,000 X1:0\nB\xe5t\n".to_vec();
        let m = merge_srt(&[Some(a), Some(b)], &[0, 2_700_000]);
        let s = String::from_utf8_lossy(&m);
        assert!(s.starts_with("1\r\n00:00:01,000 --> 00:00:02,500\r\nHej"), "{s}");
        assert!(s.contains("3\r\n00:45:03,250 --> 00:45:04,000 X1:0\r\nB"), "{s}");
        assert!(m.windows(3).any(|w| w == b"B\xe5t"), "non-UTF-8 text kept as is");
        let only_second = merge_srt(&[None, Some(b"1\n00:00:00,500 --> 00:00:01,000\nx\n".to_vec())], &[0, 1000]);
        assert!(String::from_utf8_lossy(&only_second).starts_with("1\r\n00:00:01,500 --> 00:00:02,000"));
    }
}
