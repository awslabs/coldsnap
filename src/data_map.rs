// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*!
Filesystem hole detection for `ZeroBlocks::OmitHoles`.

Maps the allocated byte ranges of a file with `FIEMAP` on Linux, falling back to
`SEEK_DATA`/`SEEK_HOLE` where `FIEMAP` is unavailable.
*/

use log::debug;
use std::fs::File;
use std::path::Path;

/// A sorted, non-overlapping set of `[start, end)` byte ranges that contain
/// data. Any offset not covered by an extent is a hole.
#[derive(Debug, Clone)]
pub(crate) struct DataMap {
    extents: Vec<(u64, u64)>,
}

impl DataMap {
    /// Treat the entire file as data, so no range is reported as a hole.
    pub(crate) fn full(size: u64) -> Self {
        DataMap {
            extents: if size == 0 {
                Vec::new()
            } else {
                vec![(0, size)]
            },
        }
    }

    /// Build a data map for `path`.
    /// Returns `Ok(None)` if the filesystem does not support hole detection.
    pub(crate) fn from_path(path: &Path, size: u64) -> std::io::Result<Option<Self>> {
        let file = File::open(path)?;
        Ok(Self::from_file(&file, size))
    }

    /// Like [`DataMap::from_path`], for an already-open file. Returns `None` if
    /// neither `FIEMAP` nor `SEEK_DATA`/`SEEK_HOLE` is usable.
    pub(crate) fn from_file(file: &File, size: u64) -> Option<Self> {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            match fiemap::data_extents(file, size) {
                Ok(extents) => return Some(DataMap { extents }),
                Err(e) => debug!("FIEMAP failed ({e}); falling back to SEEK_DATA/SEEK_HOLE"),
            }
        }
        Self::from_seek(file, size)
    }

    /// Build a data map with `SEEK_DATA`/`SEEK_HOLE`.
    #[cfg(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "tvos",
        target_os = "watchos",
        target_os = "visionos",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "illumos",
        target_os = "solaris",
        target_os = "hurd",
    ))]
    fn from_seek(file: &File, size: u64) -> Option<Self> {
        use log::warn;
        use nix::errno::Errno;
        use nix::unistd::Whence;
        use std::convert::TryFrom;

        /// `lseek` with 64-bit offsets, even where `off_t` is 32 bits.
        #[cfg(target_os = "linux")]
        fn seek(file: &File, offset: i64, whence: Whence) -> nix::Result<i64> {
            nix::unistd::lseek64(file, offset, whence)
        }
        #[cfg(not(target_os = "linux"))]
        #[allow(clippy::useless_conversion)]
        fn seek(file: &File, offset: i64, whence: Whence) -> nix::Result<i64> {
            let offset = nix::libc::off_t::try_from(offset).map_err(|_| Errno::EOVERFLOW)?;
            nix::unistd::lseek(file, offset, whence).map(i64::from)
        }

        let size_i = i64::try_from(size).ok()?;

        // On iomap filesystems (XFS, ext4) a cached zero page over an unwritten
        // extent is reported as data, so the map depends on cache state. Flushing
        // and evicting first makes the result consistent; correctness never
        // depends on it.
        if let Err(e) = file.sync_all() {
            warn!("fsync before hole scan failed ({e}); hole map may be less accurate");
        }
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
        {
            use nix::fcntl::{posix_fadvise, PosixFadviseAdvice};
            if let Err(e) = posix_fadvise(file, 0, 0, PosixFadviseAdvice::POSIX_FADV_DONTNEED) {
                debug!("posix_fadvise(DONTNEED) before hole scan failed ({e})");
            }
        }

        let mut extents: Vec<(u64, u64)> = Vec::new();
        let mut pos: i64 = 0;

        while pos < size_i {
            let data_start = match seek(file, pos, Whence::SeekData) {
                Ok(off) => off,
                // No data between `pos` and EOF: the remainder is a hole.
                Err(Errno::ENXIO) => break,
                // ENOTSUP/EINVAL => no SEEK_HOLE support; anything else is
                // unexpected. Either way, disable hole detection.
                Err(e) => {
                    debug!("lseek(SEEK_DATA) at {pos} failed ({e}); disabling hole detection");
                    return None;
                }
            };
            if data_start >= size_i {
                break;
            }
            let data_end = match seek(file, data_start, Whence::SeekHole) {
                Ok(off) => off.min(size_i),
                Err(e) => {
                    debug!(
                        "lseek(SEEK_HOLE) at {data_start} failed ({e}); disabling hole detection"
                    );
                    return None;
                }
            };
            // Guard against looping forever if SEEK_HOLE does not advance.
            if data_end <= data_start {
                debug!("lseek(SEEK_HOLE) did not advance ({data_start} -> {data_end}); disabling hole detection");
                return None;
            }
            extents.push((data_start as u64, data_end as u64));
            pos = data_end;
        }

        Some(DataMap { extents })
    }

    /// `nix` exposes no `SEEK_DATA`/`SEEK_HOLE` on this target, so hole
    /// detection is unavailable without `FIEMAP`.
    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "tvos",
        target_os = "watchos",
        target_os = "visionos",
        target_os = "freebsd",
        target_os = "dragonfly",
        target_os = "illumos",
        target_os = "solaris",
        target_os = "hurd",
    )))]
    fn from_seek(_file: &File, _size: u64) -> Option<Self> {
        debug!("SEEK_DATA/SEEK_HOLE unsupported on this target; disabling hole detection");
        None
    }

    /// Returns `true` if `[offset, offset + len)` overlaps no data extent.
    /// A zero-length range is trivially a hole.
    pub(crate) fn range_is_hole(&self, offset: u64, len: u64) -> bool {
        if len == 0 {
            return true;
        }
        let end = offset.saturating_add(len);
        // Only the first extent ending after `offset` can overlap.
        let idx = self.extents.partition_point(|&(_, e)| e <= offset);
        match self.extents.get(idx) {
            Some(&(start, _)) => start >= end,
            None => true,
        }
    }

    /// Number of data extents in the map (for diagnostics).
    pub(crate) fn extent_count(&self) -> usize {
        self.extents.len()
    }
}

/// `FS_IOC_FIEMAP` extent mapping (see `linux/fiemap.h`).
#[cfg(any(target_os = "linux", target_os = "android"))]
mod fiemap {
    use nix::errno::Errno;
    use std::fs::File;
    use std::mem::size_of;
    use std::os::unix::io::AsRawFd;

    /// Flush dirty (including delayed-allocation) data before mapping.
    const FIEMAP_FLAG_SYNC: u32 = 0x1;
    const FIEMAP_EXTENT_LAST: u32 = 0x1;
    /// Extents requested per ioctl call.
    pub(super) const BATCH: usize = 256;

    #[repr(C)]
    #[derive(Default)]
    struct FiemapHeader {
        fm_start: u64,
        fm_length: u64,
        fm_flags: u32,
        fm_mapped_extents: u32,
        fm_extent_count: u32,
        fm_reserved: u32,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct FiemapExtent {
        fe_logical: u64,
        fe_physical: u64,
        fe_length: u64,
        fe_reserved64: [u64; 2],
        fe_flags: u32,
        fe_reserved: [u32; 3],
    }

    /// `struct fiemap` followed by its flexible `fm_extents` array.
    #[repr(C)]
    struct FiemapRequest {
        header: FiemapHeader,
        extents: [FiemapExtent; BATCH],
    }

    // The request number encodes the size of the header alone, not the buffer.
    nix::ioctl_readwrite_bad!(
        fs_ioc_fiemap,
        nix::request_code_readwrite!(b'f', 11, size_of::<FiemapHeader>()),
        FiemapRequest
    );

    /// Return the sorted, merged `[start, end)` ranges of `file` below `size`
    /// that FIEMAP reports as allocated. Every extent counts as data regardless
    /// of its flags, so unwritten extents are never treated as holes.
    pub(super) fn data_extents(file: &File, size: u64) -> nix::Result<Vec<(u64, u64)>> {
        let mut req = Box::new(FiemapRequest {
            header: FiemapHeader::default(),
            extents: [FiemapExtent::default(); BATCH],
        });
        let mut extents: Vec<(u64, u64)> = Vec::new();
        let mut pos = 0u64;
        let mut flags = FIEMAP_FLAG_SYNC;

        while pos < size {
            req.header = FiemapHeader {
                fm_start: pos,
                fm_length: size - pos,
                fm_flags: flags,
                fm_extent_count: BATCH as u32,
                ..FiemapHeader::default()
            };
            flags = 0;
            // SAFETY: `req` is a valid `struct fiemap` with room for
            // `fm_extent_count` extents, and outlives the call.
            unsafe { fs_ioc_fiemap(file.as_raw_fd(), &mut *req) }?;

            let mapped = (req.header.fm_mapped_extents as usize).min(BATCH);
            let mut last = mapped == 0;
            for fe in &req.extents[..mapped] {
                let start = fe.fe_logical.max(pos);
                let end = fe.fe_logical.saturating_add(fe.fe_length).min(size);
                if start < end {
                    match extents.last_mut() {
                        Some((_, prev_end)) if *prev_end >= start => {
                            *prev_end = (*prev_end).max(end)
                        }
                        _ => extents.push((start, end)),
                    }
                }
                last |= fe.fe_flags & FIEMAP_EXTENT_LAST != 0;
            }
            if last {
                break;
            }
            let next = req.extents[mapped - 1]
                .fe_logical
                .saturating_add(req.extents[mapped - 1].fe_length);
            // Guard against looping forever if the mapping does not advance.
            if next <= pos {
                return Err(Errno::EIO);
            }
            pos = next;
        }
        Ok(extents)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};

    const BLOCK: usize = 512 * 1024;

    #[test]
    fn full_map_has_no_holes_before_eof() {
        let m = DataMap::full(1024);
        assert!(!m.range_is_hole(0, 512));
        assert!(!m.range_is_hole(512, 512));
        assert!(!m.range_is_hole(1000, 512));
        assert!(m.range_is_hole(1024, 512));
        assert_eq!(m.extent_count(), 1);
    }

    #[test]
    fn empty_full_map_is_all_hole() {
        let m = DataMap::full(0);
        assert!(m.range_is_hole(0, 512));
        assert_eq!(m.extent_count(), 0);
    }

    #[test]
    fn range_is_hole_boundaries() {
        // Data at [0,100) and [1000,1100); holes everywhere else.
        let m = DataMap {
            extents: vec![(0, 100), (1000, 1100)],
        };
        assert!(!m.range_is_hole(0, 10));
        assert!(!m.range_is_hole(50, 100));
        assert!(!m.range_is_hole(99, 1));
        assert!(m.range_is_hole(100, 900));
        assert!(m.range_is_hole(200, 700));
        assert!(!m.range_is_hole(100, 901));
        assert!(!m.range_is_hole(900, 200));
        assert!(!m.range_is_hole(1050, 10));
        assert!(m.range_is_hole(1100, 500));
        assert!(m.range_is_hole(50, 0));
        assert!(m.range_is_hole(u64::MAX - 1, 10)); // saturates instead of overflowing
    }

    /// Returns `None` if hole detection is unsupported, in which case the
    /// caller skips its assertions.
    fn scan(f: &File, size: u64) -> Option<DataMap> {
        DataMap::from_file(f, size)
    }

    #[test]
    fn sparse_file_maps_data_and_hole() {
        let mut tf = tempfile::tempfile().expect("create tempfile");
        // Layout: [data block 0][hole block 1][data block 2].
        let payload = vec![0xABu8; BLOCK];
        tf.write_all(&payload).expect("write block 0");
        tf.seek(SeekFrom::Start((2 * BLOCK) as u64))
            .expect("seek to block 2");
        tf.write_all(&payload).expect("write block 2");
        let size = (3 * BLOCK) as u64;

        let Some(map) = scan(&tf, size) else {
            eprintln!("filesystem lacks SEEK_HOLE support; skipping");
            return;
        };
        let b = BLOCK as u64;
        assert!(!map.range_is_hole(0, b), "block 0 should be data");
        assert!(!map.range_is_hole(2 * b, b), "block 2 should be data");
        if map.extent_count() > 1 {
            assert!(map.range_is_hole(b, b), "block 1 should be a hole");
        } else {
            eprintln!("filesystem did not create a hole; skipping hole assertion");
        }
    }

    #[test]
    fn written_zeroes_are_data() {
        let mut tf = tempfile::tempfile().expect("create tempfile");
        tf.write_all(&vec![0u8; 2 * BLOCK]).expect("write zeroes");
        let size = (2 * BLOCK) as u64;

        let Some(map) = scan(&tf, size) else {
            eprintln!("filesystem lacks SEEK_HOLE support; skipping");
            return;
        };
        // Without FIEMAP the map comes from SEEK_HOLE, which reports zeroes the
        // filesystem stored as holes (e.g. ZFS with compression) as holes.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let fiemap_ok = fiemap::data_extents(&tf, size).is_ok();
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let fiemap_ok = false;
        if !fiemap_ok {
            eprintln!("filesystem lacks FIEMAP support; skipping");
            return;
        }
        assert!(!map.range_is_hole(0, size), "written zeroes must be data");
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn zero_range_and_preallocated_extents_are_data() {
        use nix::fcntl::{fallocate, FallocateFlags};
        use std::convert::TryFrom;

        let mut tf = tempfile::tempfile().expect("create tempfile");
        let b = BLOCK as u64;
        // Layout: [data][zero range][preallocated][hole][data].
        tf.write_all(&vec![0xCDu8; BLOCK]).expect("write block 0");
        tf.seek(SeekFrom::Start(4 * b)).expect("seek to block 4");
        tf.write_all(&vec![0xCDu8; BLOCK]).expect("write block 4");
        let size = 5 * b;
        let off = |n: u64| nix::libc::off_t::try_from(n).expect("offset fits off_t");
        if let Err(e) = fallocate(&tf, FallocateFlags::FALLOC_FL_ZERO_RANGE, off(b), off(b))
            .and_then(|_| fallocate(&tf, FallocateFlags::empty(), off(2 * b), off(b)))
        {
            eprintln!("filesystem lacks fallocate zero-range support ({e}); skipping");
            return;
        }

        let Some(map) = scan(&tf, size) else {
            eprintln!("filesystem lacks hole detection support; skipping");
            return;
        };
        if fiemap::data_extents(&tf, size).is_err() {
            eprintln!("filesystem lacks FIEMAP support; skipping");
            return;
        }
        assert!(!map.range_is_hole(b, b), "zero-range block must be data");
        assert!(
            !map.range_is_hole(2 * b, b),
            "preallocated block must be data"
        );
        assert!(!map.range_is_hole(0, b) && !map.range_is_hole(4 * b, b));
        if map.extent_count() > 1 {
            assert!(map.range_is_hole(3 * b, b), "block 3 should be a hole");
        }
    }

    #[test]
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn fiemap_matches_seek_across_batches() {
        let mut tf = tempfile::tempfile().expect("create tempfile");
        // More data extents than one FIEMAP call returns, separated by holes.
        let chunk = 64 * 1024u64;
        let count = 2 * fiemap::BATCH as u64 + 10;
        for i in 0..count {
            tf.seek(SeekFrom::Start(2 * i * chunk)).expect("seek");
            tf.write_all(&vec![0x5Au8; chunk as usize]).expect("write");
        }
        let size = 2 * count * chunk;
        tf.set_len(size).expect("extend with trailing hole");

        let Ok(fiemap) = fiemap::data_extents(&tf, size) else {
            eprintln!("filesystem lacks FIEMAP support; skipping");
            return;
        };
        let Some(seek) = DataMap::from_seek(&tf, size) else {
            eprintln!("filesystem lacks SEEK_HOLE support; skipping");
            return;
        };
        assert_eq!(fiemap, seek.extents);
    }

    #[test]
    fn trailing_hole_and_eof() {
        let mut tf = tempfile::tempfile().expect("create tempfile");
        tf.write_all(&vec![0x01u8; BLOCK]).expect("write block 0");
        let size = (3 * BLOCK) as u64;
        tf.set_len(size).expect("extend with trailing hole");

        let Some(map) = scan(&tf, size) else {
            eprintln!("filesystem lacks SEEK_HOLE support; skipping");
            return;
        };
        let b = BLOCK as u64;
        assert!(!map.range_is_hole(0, b));
        assert!(map.range_is_hole(size, b), "range at EOF is a hole");
        // Unless the filesystem allocated the tail densely, it must be a hole.
        if map.extents.last().map(|&(_, end)| end) != Some(size) {
            assert!(
                map.range_is_hole(b, 2 * b),
                "trailing region should be a hole"
            );
        }
    }
}
