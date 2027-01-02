# Changelog

## v1.7.2

- The DVD scan cache (`disc_images_cache`) is now writable by its owner only:
  the folder 0755 and its files 0644, fixed at start for a cache v1.7.0/v1.7.1
  left open to everyone. Files are written whole (temporary file, then rename).
- A saved scan is checked against its title before use (pack numbers inside the
  title and in order, substream byte inside its pack); one that doesn't fit is
  rescanned instead of trusted, so a damaged or tampered cache file can't make
  rargate read the image wrongly or crash.

## v1.7.1

- `disc_images: dvd` with embedded subtitles: each title's `.vob` now opens with one
  empty subtitle per subtitle stream it uses, timed at its start. Media servers list
  a file's streams from a quick look at its beginning, so a disc whose first subtitle
  comes late (Elvis By The Presleys, disc 1) showed no subtitles at all. The streams
  are now listed in the disc's own order. Scans saved by v1.7.0 are redone once (a
  few seconds per disc) to record where each title's timeline starts.

## v1.7.0

- New option `filters.disc_images` (default off). With `dvd`, a DVD-Video `.iso`/`.img`
  image, which Emby, Jellyfin and Plex can't play, is hidden and shown as files read
  from it on the fly:
  - `<image>.vob`: the main (longest) title, its cells in play order, with the
    disc's subtitle streams, which the viewer turns on and off as usual;
  - `<image>-extraNN-featurette.vob`: other titles over a minute that aren't part of
    the main title, filed under the movie's extras.

  Where a disc restarts its timestamps inside a title (players and ffmpeg take that
  for the end of the video), the timestamps after the restart are shifted to continue
  the timeline. Two images named `-cd1`/`-cd2` give `-cd1.vob`/`-cd2.vob`, which the
  server stacks as one movie.
- `filters.disc_subtitles: external` moves the subtitles out of the `.vob` into one
  VobSub pair (`<image>.<lang>.idx` + `.sub`) per stream, so the server lists them by
  language (a track with only a few subtitles in a long title is named
  `.<lang>.forced`, a second one in the same language `.2.<lang>`). The default,
  `embedded`, leaves them in the `.vob`, where they have no language names: an MPEG
  program stream has nowhere to put them. External is not the default because Emby,
  burning picture subtitles into the video after a seek or resume, reads an external
  track from its start and shows the wrong lines.
- Each image is read once, front to back, to find its subtitle packs and timestamp
  restarts: about a minute per disc, in the background, one disc at a time; the image
  is shown as it is until then. The result is saved in `filters.disc_images_cache`
  (default `/var/cache/rargate/dvd`, which is RAM on unRAID), so a restart doesn't read
  the disc again.
- Left as they are: images stored compressed in their RAR set (rar2fs can only read
  those front to back; a read further in returns zeros or fails), Blu-ray images (no
  ISO 9660 file system) and titles with camera angles. The image behind the virtual
  files can't be deleted or changed through the mount.
- Reads of virtual files find their first piece by binary search instead of a scan, as
  a DVD title is made of tens of thousands of pieces.

## v1.6.1

- `deploy/userscripts-shutdown.sh` takes the overlay path from `merged_directory` in
  `/etc/rargate/config.yaml` first. `/var/run/rargate-paths.conf` is shared by every
  rargate instance on the host and rewritten by whichever started last, so a second
  instance without an overlay could leave the path blank, and shutdown would then
  skip unmounting the real overlay.
- Internal cleanup with no change in behaviour: the Emby and Plex batch handlers now
  live in their `BatchProcessor` implementations instead of being forwarded from
  methods with the same name, and a duplicated test was removed.

## v1.6.0

- New option `filters.flatten_multi_cd` (default off). A release split into `CD1`/`CD2`
  (or `Disc1`/`Disc2`) folders is shown as one folder holding
  `<release>-cd1.avi`, `<release>-cd2.avi` and their matching subtitles. Emby, Jellyfin
  and Plex stack parts only when they share a folder, so before this each part was a
  separate movie, identified from file names like `dvf-rba-xvid.avi` that carry no
  title and so often matched the wrong film. Nothing on disk changes. The part folders
  are hidden from listings but still open by name, so paths recorded earlier (Radarr)
  keep working. A release is left as it is unless every part passes validation and
  holds exactly one video.
- `flatten_multi_cd: merge` goes further for AVI releases: the parts appear as one
  `<release>.avi`. rargate builds a new header (combined frame counts and stream
  lengths) and one combined `idx1` index in memory and reads the video data straight
  from the parts, so seeking works across the join. Per-language `.srt` files are
  merged too, with later parts' timings shifted. Parts are merged only if they are
  single-RIFF AVI files with an index and identical stream formats; anything else is
  shown as cd1/cd2 parts. `true`/`false` still work and mean `parts`/`off`.
- Writing to a merged subtitle (Bazarr saving `<release>.en.srt` for the merged
  movie) turns it into a real file in the release folder, which then replaces the
  merged one. The merged video stays read-only.
- Files inside the hidden part folders of a flattened release can't be deleted or
  renamed through the mount. Radarr, rescanning after the switch, drops its old part
  records and deletes their subtitles; those files are what the merged view is
  built from.

## v1.5.1

- Fix: deleting a file through rargate and re-creating the same name straight away
  failed with "No such file or directory" (and a later `rm` with EIO). rar2fs still
  reported the deleted file for a few seconds, rargate passed that on, and the kernel
  then kept the ghost entry for `entry_timeout` (600 s). rargate now remembers the paths
  it created, wrote, renamed or deleted itself for 60 s and answers lookup, getattr,
  open and readdir for those from the source tree. This also fixes a just-rewritten
  file showing its old size (truncated reads).
- Fix: truncation never worked. `setattr` opened the file read-only before
  `set_len`, which fails, and the error was ignored, so overwriting a file with
  shorter content (`> file`, an app rewriting its .nfo) left the old tail behind.
  It now opens for writing and reports a failure.
- Example config: rar2fs `-o warmup=20` removed. Its warmup threads crashed rar2fs
  (SIGSEGV in unrar's `LinksToDirs`) within seconds of starting, about one start in
  three standalone, without rargate involved; with warmup off, 0 crashes in 8 starts.
- Monitor: auto-restart no longer starts Docker against a broken mount. It starts
  Docker only if Docker was running before the restart (a stopped Docker means
  maintenance), and only once rargate and the rar2fs backend are both mounted, list
  entries, and still do 20 s later. Otherwise Docker is held stopped, a warning is
  sent, and it is started automatically when the mounts recover. Before, an
  auto-restart during a rar2fs crash started Docker anyway, the containers bound the
  empty mountpoint, and Emby dropped its library.
- A deleted path's inode number is released, so a re-created file gets a fresh one.
- Directory renames re-key the cached paths under the directory, so files inside a
  renamed folder stay reachable.
- unlink, rmdir, rename, mkdir, mknod, create and open return the real error (EEXIST,
  ENOTEMPTY, EACCES, …) instead of a blanket EIO or ENOENT.
- Deploy: `deploy/rargate.logrotate`, installed to `/etc/logrotate.d/rargate` by
  `userscripts-startup.sh` on every start (size 10M, 5 compressed copies,
  copytruncate so the running writers are undisturbed).
- Example config: `fuse_options.permissions` is now `775` instead of `777`, which
  also silences the world-write warning at startup.

## v1.5.0

- SFV validation: new optional `sfv_validation.verify_rar_without_sfv` (default off). In
  strict mode a release with no `.sfv` is otherwise hidden forever; with this on it is
  shown when its RAR volume set is complete — volumes numbered without gaps (`.rar`,
  `.r00`… or `.partN.rar`) and the last one marked as the final volume in its own RAR4
  or RAR5 headers. Only headers are read. Like the SFV check, this proves every volume
  is present, not that the data's CRCs match.
- Overlay refresh: the last-resort VFS cache drop is rate-limited to one every 2 seconds
  across all directories (a season landing at once used to trigger ~40 in one second),
  and no longer runs a system-wide `sync` first — `drop_caches` never discards dirty
  data, so the sync only cost time.
- Dependencies: fuser 0.15 → 0.20 (FUSE ops now run through `&self`, with the inode and
  open-file tables behind their own locks; reads no longer hold a lock during the rar2fs
  read). fuser is now built without libfuse and mounts through `fusermount3`, which also
  drops RUSTSEC-2021-0154. `allow_other`/`allow_root` map onto fuser's session ACL.
  lru 0.12 → 0.19 (RUSTSEC-2026-0002, -0253), nix 0.31, reqwest 0.13, signal-hook 0.4,
  serde_yaml → serde_yaml_ng (serde_yaml is deprecated); thiserror removed (unused);
  `cargo update` for the rest (rustls, tokio, serde_json, bytes, time and others with
  advisories).
- Write protection: files listed in an SFV that starts with a UTF-8 BOM are now all
  protected. The first entry of such an SFV was previously read as a different name and
  left writable.
- Resource monitor: the rar2fs resource log now follows the rar2fs process serving its
  own instance's backend mount, including after a rar2fs restart. It previously used the
  PID found at startup, falling back to the first `rar2fs` process on the system, which
  could belong to another instance.
- Internal: SFV parsing, mount checks and the inotify watch loop were restructured for
  readability; no behaviour change beyond the two fixes above.

## v1.4.0

- inotify: a Sonarr/Radarr rescan now fires only on a release's **first** announce (the
  "it's valid and visible, import it" moment), not on later re-notifications. A sidecar
  file landing in an already-imported release (a subtitle or `.nfo` written by bazarr &
  co.) still refreshes Emby/Jellyfin/Plex so the subs show up, but no longer pokes the
  *arr apps — that rescan raced the overlay-cache refresh and could make Sonarr briefly
  see the media file as missing and mark it MissingFromDisk.
- SFV validation is now case-insensitive when matching `.sfv` entries to files.
- Filtering: new optional `filters.include_dirs` — a whitelist of top-level directory
  names to expose at the mount root; everything else there is hidden regardless of SFV
  state. Applies only at the root, and is hot-reloadable via SIGHUP like the other
  filter lists.
- SFV validation: a directory that was already a confirmed, exposed media dir and then
  starts failing validation now escalates (loud ERROR + status-file flag) after just
  `regression_escalate_after` failures (default: 3) instead of the normal
  `escalate_after` (default: 25) — that failure pattern means its files were very
  likely deleted or moved out from under it, not a normal still-downloading release,
  so it shouldn't have to wait through many quiet cooldown cycles to get flagged.
- Emby: new top-level content on libraries with real-time monitoring enabled now uses
  a path-scoped update notification instead of a full-library rescan.
- Deploy: each instance gets its own `paths.conf` derived from the `--config` filename,
  so running two instances no longer makes the deploy scripts poll the wrong mount.
- SFV observability: a release that is still downloading (a partial-download file such
  as `.dctmp`, `.part`, `.!qB` or `.tmp` written within the last 6 hours) is no longer
  reported in `stuck_releases` or escalated. A stalled download, or missing volumes with
  no partial files, is still reported.
- SFV observability: a stuck release whose directory is deleted is removed from
  `stuck_releases` (previously it stayed listed until restart). Entries whose directory no
  longer exists are also pruned periodically.
- Install: the safety-net `pkill` before replacing the binary only matches the instance
  being installed (by its `--config` path), not every running rargate process.

## v1.3.0

- Emby: exclude generic "Folder" items from refresh-target matching (refreshing one
  reports success but never triggers discovery), and when no item matches, refresh the
  owning library resolved via `/Library/VirtualFolders` instead of relying on the
  path-based notification alone.

## v1.2.1

- Radarr: when a validated movie release can't be matched to a record by path, fall
  back to matching `<Title>.<Year>` from the folder name (unique fileless record, year
  tolerance ±1) and repoint that record at the validated directory before the rescan.
  Movies that already have a file are never touched.

## v1.2.0

- SFV failure observability: the per-cooldown WARN is throttled to milestone crossings
  (3/10/50/100/500/...) instead of one line per cycle, each line reports how long the
  release has been stuck, and a single loud ERROR fires once when failures cross
  `validation_backoff.escalate_after` (new knob, default: 25). The status JSON gains a
  `stuck_releases` array (worst-first) and `stuck_releases_count`.

## v1.1.1

- SFV validation: strip a leading UTF-8 BOM from `.sfv` lines and resolve subfolder
  entries (`Sample\foo.mkv`) by basename. PowerShell-packed scene releases ship a
  BOM'd `.sfv` whose first line no longer read as a comment, which failed strict
  validation and kept the whole release hidden from the mount.

## v1.1.0

- Radarr: force-import releases whose extracted file carries an obfuscated internal name. After a rescan, if a matched movie still has no file, RARGate issues a manual-import request keyed by movie ID, which imports the in-place file without relying on filename parsing (no move or copy). Controlled by `arr.radarr.force_import` (default: `true`); Radarr only.
- Docs: document the `arr:` (Sonarr/Radarr) block in `deploy/config.yaml.example`.
- Add `deploy/scripts/radarr-backfill-import.sh` to force-import existing movies whose file was never imported.

## v1.0.0 — Initial public release

First public release of RARGate.
