//! Local-disk tier: a warm-start cache of the WAL image and the current
//! snapshot. Each file is framed with a checksum over its payload, so a torn
//! or truncated one reads back as a miss. The object store holds the durable
//! copy, so a damaged or missing cache only costs an extra download.

use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Cache-file framing: magic, checksum, payload length, payload.
const MAGIC: &[u8; 4] = b"WTC2";
const HEADER: usize = 4 + 8 + 8;

/// An injective encoding for identity fields and filename components.
pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut out, "{byte:02x}").expect("writing to String cannot fail");
    }
    out
}

/// Atomically publish through an exclusively created sibling temporary file.
/// The file is disposable: this does not promise power-loss durability.
pub(crate) fn write_atomic(path: &Path, parts: &[&[u8]]) -> io::Result<()> {
    write_atomic_with(path, |file| {
        for part in parts {
            file.write_all(part)?;
        }
        Ok(())
    })
}

fn write_atomic_with(
    path: &Path,
    write: impl FnOnce(&mut fs::File) -> io::Result<()>,
) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let pid = std::process::id();
    // Reuse the common filename after publication removes it. Exclusive
    // creation still separates overlapping writers and stale temporary files.
    let mut tmp = parent.join(format!(".waltier-{pid}.tmp"));
    let mut file = loop {
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
        {
            Ok(file) => break file,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let seq = NEXT.fetch_add(1, Ordering::Relaxed);
                tmp = parent.join(format!(".waltier-{pid}-{seq}.tmp"));
            }
            Err(e) => return Err(e),
        }
    };
    let result = write(&mut file).and_then(|()| {
        drop(file);
        fs::rename(&tmp, path)
    });
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}

/// Catches torn, truncated, and mangled cache files. Not cryptographic.
fn checksum(data: &[u8]) -> u64 {
    checksum_parts(data.len(), &[data])
}

/// Match the WTC2 checksum over concatenated bytes without allocating that
/// concatenation. Carry at most seven bytes across slice boundaries.
fn checksum_parts(total: usize, parts: &[&[u8]]) -> u64 {
    const PRIME: u64 = 0x0000_0100_0000_01B3;
    let mut h = 0xcbf2_9ce4_8422_2325_u64 ^ total as u64;
    let mut tail = [0u8; 8];
    let mut used = 0;
    let word = |h: &mut u64, bytes: &[u8; 8]| {
        *h = (*h ^ u64::from_le_bytes(*bytes)).wrapping_mul(PRIME);
        *h ^= *h >> 29;
    };
    for &part in parts {
        let mut remaining = part;
        if used > 0 {
            let take = (8 - used).min(remaining.len());
            tail[used..used + take].copy_from_slice(&remaining[..take]);
            used += take;
            remaining = &remaining[take..];
            if used == 8 {
                word(&mut h, &tail);
                used = 0;
            }
        }
        let (chunks, remainder) = remaining.as_chunks::<8>();
        for chunk in chunks {
            word(&mut h, chunk);
        }
        tail[used..used + remainder.len()].copy_from_slice(remainder);
        used += remainder.len();
    }
    for &byte in &tail[..used] {
        h = (h ^ byte as u64).wrapping_mul(PRIME);
    }
    h
}

/// Own the frame and borrow its body without copying or shifting payloads.
/// A body received directly from the store starts at offset zero.
pub(crate) struct ReadBody {
    bytes: Vec<u8>,
    start: usize,
}

impl From<Vec<u8>> for ReadBody {
    fn from(bytes: Vec<u8>) -> Self {
        Self { bytes, start: 0 }
    }
}

impl std::ops::Deref for ReadBody {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes[self.start..]
    }
}

fn read_checked(path: &Path, max_payload: usize) -> Option<ReadBody> {
    let file = fs::File::open(path).ok()?;
    let size = usize::try_from(file.metadata().ok()?.len()).ok()?;
    if size < HEADER || size - HEADER > max_payload {
        return None;
    }
    // Read at most one byte past the observed length. Growth or truncation
    // between metadata and EOF makes the entire frame a miss.
    let cap = size.checked_add(1)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(cap).ok()?;
    file.take(cap as u64).read_to_end(&mut bytes).ok()?;
    if bytes.len() != size || &bytes[..4] != MAGIC {
        return None;
    }
    let sum = u64::from_le_bytes(bytes[4..12].try_into().unwrap());
    let len = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
    let payload = &bytes[HEADER..];
    if payload.len() as u64 != len || checksum(payload) != sum {
        return None;
    }
    Some(ReadBody {
        bytes,
        start: HEADER,
    })
}

/// Reserve two slots only in a directory we created. An incomplete setup
/// (including a competing creator still writing the marker) is a cache miss.
fn owned_directory(root: &Path) -> Option<PathBuf> {
    const OWNER: &[u8] = b"WalTier cache v1\n";
    if root.as_os_str().is_empty() {
        return None;
    }
    fs::create_dir_all(root).ok()?;
    let dir = fs::canonicalize(root).ok()?.join(".waltier-cache-v1");
    let marker = dir.join("owner");
    match fs::create_dir(&dir) {
        Ok(()) => fs::File::create_new(&marker).ok()?.write_all(OWNER).ok()?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if !fs::symlink_metadata(&dir).ok()?.is_dir() {
                return None;
            }
            let meta = fs::symlink_metadata(&marker).ok()?;
            if !meta.is_file()
                || meta.len() != OWNER.len() as u64
                || fs::read(marker).ok()? != OWNER
            {
                return None;
            }
        }
        Err(_) => return None,
    }
    Some(dir)
}

#[derive(Clone)]
pub(crate) struct Cache {
    dir: PathBuf,
    identity: Option<Vec<u8>>,
}

impl Cache {
    pub fn disabled() -> Self {
        Self {
            dir: PathBuf::new(),
            identity: None,
        }
    }

    /// Cache failures are misses, including failure to prepare its directory.
    /// Unknown namespaces must not inspect or modify the filesystem at all.
    pub fn new(dir: &Path, namespace: Option<&str>, wal_key: &str) -> Self {
        let Some(ns) = namespace else {
            return Self::disabled();
        };
        let Some(dir) = owned_directory(dir) else {
            return Self::disabled();
        };
        Self {
            dir,
            identity: Some(format!("{}:{ns}{}:{wal_key}", ns.len(), wal_key.len()).into_bytes()),
        }
    }

    pub fn enabled(&self) -> bool {
        self.identity.is_some()
    }

    fn wal_path(&self) -> PathBuf {
        self.dir.join("wal.cache")
    }

    // One replaceable slot. The frame, not the filename, identifies the
    // snapshot. An overlapping upload can evict a hit but never change replay.
    fn snap_path(&self) -> PathBuf {
        self.dir.join("snapshot.cache")
    }

    /// The cached WAL image and the etag it was fetched under.
    pub fn load_wal(&self, max_bytes: usize) -> Option<(String, ReadBody)> {
        self.identity.as_ref()?;
        let mut data = self.load(
            &self.wal_path(),
            b"wal",
            max_bytes.checked_add(2 + u16::MAX as usize)?,
        )?;
        let n = u16::from_le_bytes([*data.first()?, *data.get(1)?]) as usize;
        let etag = String::from_utf8(data.get(2..2 + n)?.to_vec()).ok()?;
        data.start += 2 + n;
        if data.len() > max_bytes {
            return None;
        }
        Some((etag, data))
    }

    pub fn save_wal(&self, etag: &str, image: &[u8]) {
        if self.identity.is_none() {
            return;
        }
        if etag.len() > u16::MAX as usize {
            return;
        }
        self.save(
            &self.wal_path(),
            b"wal",
            &[&(etag.len() as u16).to_le_bytes(), etag.as_bytes()],
            image,
        );
    }

    pub fn load_snapshot(&self, key: &str, max_bytes: usize) -> Option<ReadBody> {
        self.identity.as_ref()?;
        self.load(&self.snap_path(), key.as_bytes(), max_bytes)
    }

    pub fn save_snapshot(&self, key: &str, data: &[u8]) {
        if self.identity.is_none() {
            return;
        }
        self.save(&self.snap_path(), key.as_bytes(), &[], data);
    }

    fn load(&self, path: &Path, key: &[u8], max_data: usize) -> Option<ReadBody> {
        let identity = self.identity.as_ref()?;
        let max_payload = identity
            .len()
            .checked_add(8)?
            .checked_add(key.len())?
            .checked_add(max_data)?;
        let mut data = read_checked(path, max_payload)?;
        let rest = data.strip_prefix(identity.as_slice())?;
        let key_len = u64::from_le_bytes(rest.get(..8)?.try_into().ok()?);
        if key_len != key.len() as u64 {
            return None;
        }
        rest.get(8..)?.strip_prefix(key)?;
        data.start += identity.len() + 8 + key.len();
        Some(data)
    }

    fn save(&self, path: &Path, key: &[u8], fields: &[&[u8]], body: &[u8]) {
        let Some(identity) = &self.identity else {
            return;
        };
        let Some(prefix_len) = [HEADER, identity.len(), 8, key.len()]
            .into_iter()
            .chain(fields.iter().map(|field| field.len()))
            .try_fold(0usize, |total, len| total.checked_add(len))
        else {
            return;
        };
        let Some(payload_len) = (prefix_len - HEADER).checked_add(body.len()) else {
            return;
        };
        // Combine only framing and metadata. Publish with two writes while
        // borrowing the image/snapshot body instead of copying it into a frame.
        let mut prefix = Vec::with_capacity(prefix_len);
        prefix.resize(HEADER, 0);
        prefix.extend_from_slice(identity);
        prefix.extend_from_slice(&(key.len() as u64).to_le_bytes());
        prefix.extend_from_slice(key);
        for field in fields {
            prefix.extend_from_slice(field);
        }
        let sum = checksum_parts(payload_len, &[&prefix[HEADER..], body]);
        prefix[..4].copy_from_slice(MAGIC);
        prefix[4..12].copy_from_slice(&sum.to_le_bytes());
        prefix[12..HEADER].copy_from_slice(&(payload_len as u64).to_le_bytes());
        let _ = write_atomic(path, &[&prefix, body]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cache() -> (Cache, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (Cache::new(dir.path(), Some("test"), "wal"), dir)
    }

    #[test]
    fn wal_and_snapshot_roundtrip() {
        let (c, _d) = cache();
        assert!(c.load_wal(4096).is_none());
        c.save_wal("\"etag-1\"", b"image bytes");
        assert_eq!(
            c.load_wal(4096).map(|(tag, data)| (tag, data.to_vec())),
            Some(("\"etag-1\"".to_string(), b"image bytes".to_vec()))
        );

        assert!(c.load_snapshot("snap/k", 4096).is_none());
        c.save_snapshot("snap/k", b"snapshot bytes");
        assert_eq!(
            c.load_snapshot("snap/k", 4096).as_deref(),
            Some(b"snapshot bytes".as_slice())
        );
    }

    /// Every way a file can be damaged must read back as a miss, never as
    /// bytes the caller would trust.
    #[test]
    fn damaged_files_read_as_misses() {
        let (c, _dir) = cache();
        c.save_wal("\"etag-1\"", b"image bytes");
        c.save_snapshot("snap/k", b"snapshot bytes");
        type Load<'a> = &'a dyn Fn() -> Option<ReadBody>;
        let load: [(PathBuf, Load); 2] = [
            (c.wal_path(), &|| c.load_wal(4096).map(|(_, image)| image)),
            (c.snap_path(), &|| c.load_snapshot("snap/k", 4096)),
        ];

        for (path, load) in load {
            let good = fs::read(&path).unwrap();
            let damaged = [
                good[..good.len() - 1].to_vec(), // truncated tail
                good[..HEADER].to_vec(),         // header only
                good[..HEADER - 1].to_vec(),     // truncated header
                Vec::new(),                      // empty
                [&good[..], b"extra"].concat(),  // trailing bytes
                {
                    let mut d = good.clone(); // a flipped payload bit
                    *d.last_mut().unwrap() ^= 1;
                    d
                },
                {
                    let mut d = good.clone(); // a stale checksum
                    d[4] ^= 1;
                    d
                },
                {
                    let mut d = good.clone(); // wrong magic
                    d[0] = b'X';
                    d
                },
            ];
            for bytes in damaged {
                fs::write(&path, &bytes).unwrap();
                assert!(load().is_none(), "{path:?} from {} bytes", bytes.len());
            }
            fs::write(&path, &good).unwrap();
            assert!(load().is_some(), "{path:?} must survive being restored");
        }
        assert!(c.load_wal(4096).is_some());
        assert!(c.load_snapshot("snap/k", 4096).is_some());
    }

    #[test]
    fn snapshot_slot_replaces_only_the_cached_snapshot() {
        let (c, _d) = cache();
        c.save_wal("\"etag\"", b"image");
        for key in ["snap/a", "snap/b", "snap/c"] {
            c.save_snapshot(key, key.as_bytes());
        }
        assert!(c.load_snapshot("snap/a", 4096).is_none());
        assert!(c.load_snapshot("snap/b", 4096).is_none());
        assert_eq!(
            c.load_snapshot("snap/c", 4096).as_deref(),
            Some(b"snap/c".as_slice())
        );
        assert!(c.load_wal(4096).is_some(), "the image cache is untouched");

        assert_eq!(fs::read_dir(&c.dir).unwrap().count(), 3);
        assert!(c.load_wal(4096).is_some());
    }

    #[test]
    fn cache_identity_covers_backend_wal_key_and_snapshot_key() {
        let dir = tempfile::tempdir().unwrap();
        let a = Cache::new(dir.path(), Some("backend-a"), "a/wal");
        a.save_wal("same-etag", b"history-a");
        a.save_snapshot("snap/same", b"snapshot-a");
        for (namespace, wal_key) in [
            (Some("backend-b"), "a/wal"),
            (Some("backend-a"), "b/wal"),
            (None, "a/wal"),
        ] {
            let b = Cache::new(dir.path(), namespace, wal_key);
            assert!(b.load_wal(4096).is_none());
            assert!(b.load_snapshot("snap/same", 4096).is_none());
        }
        // Even a deliberately misplaced, checksum-valid record must miss.
        assert!(a.load_snapshot("snap/different", 4096).is_none());
        let unknown = Cache::new(dir.path(), None, "a/wal");
        unknown.save_wal("same-etag", b"wrong");
        assert_eq!(&*a.load_wal(4096).unwrap().1, b"history-a");
    }

    #[test]
    fn shared_cache_writers_never_publish_a_partial_or_foreign_record() {
        let dir = tempfile::tempdir().unwrap();
        std::thread::scope(|scope| {
            for n in 0..8 {
                let dir = dir.path();
                scope.spawn(move || {
                    let key = format!("{n}/wal");
                    let c = Cache::new(dir, Some("backend"), &key);
                    let payload = vec![n as u8; 8192];
                    for _ in 0..32 {
                        c.save_wal("same-etag", &payload);
                        c.save_snapshot("same-snapshot-key", &payload);
                        if let Some((_, bytes)) = c.load_wal(payload.len()) {
                            assert_eq!(&*bytes, payload);
                        }
                        if let Some(bytes) = c.load_snapshot("same-snapshot-key", payload.len()) {
                            assert_eq!(&*bytes, payload);
                        }
                    }
                });
            }
        });
        assert!(
            fs::read_dir(dir.path().join(".waltier-cache-v1"))
                .unwrap()
                .all(|e| { !e.unwrap().file_name().to_string_lossy().ends_with(".tmp") })
        );
    }

    #[test]
    fn failed_atomic_preparation_preserves_the_published_version() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("object");
        write_atomic(&path, &[b"old-etag", b"old-data"]).unwrap();
        let error = write_atomic_with(&path, |file| {
            file.write_all(b"new-etag-partial-data")?;
            Err(io::Error::other("injected disk-full during preparation"))
        });
        assert!(error.is_err());
        assert_eq!(fs::read(path).unwrap(), b"old-etagold-data");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn atomic_writers_preserve_an_existing_preferred_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let preferred = dir
            .path()
            .join(format!(".waltier-{}.tmp", std::process::id()));
        fs::write(&preferred, b"another writer's temporary bytes").unwrap();
        let path = dir.path().join("object");
        write_atomic(&path, &[b"new version"]).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"new version");
        assert_eq!(
            fs::read(&preferred).unwrap(),
            b"another writer's temporary bytes"
        );
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn overlapping_atomic_writers_publish_only_their_own_complete_frames() {
        use std::sync::mpsc;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("object");
        let (prepared, preparation) = mpsc::channel();
        let (release, released) = mpsc::channel();
        std::thread::scope(|scope| {
            let path = &path;
            let first = scope.spawn(move || {
                write_atomic_with(path, |file| {
                    file.write_all(b"first-")?;
                    prepared.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(5)).unwrap();
                    file.write_all(b"complete")
                })
            });
            preparation.recv_timeout(Duration::from_secs(5)).unwrap();
            // The first writer owns the preferred name until it is released.
            let second = write_atomic(path, &[b"second-complete"]);
            let published = fs::read(path);
            release.send(()).unwrap();
            first.join().unwrap().unwrap();
            second.unwrap();
            assert_eq!(published.unwrap(), b"second-complete");
        });
        assert_eq!(fs::read(path).unwrap(), b"first-complete");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn checksum_separates_content_and_length() {
        assert_ne!(checksum(b""), checksum(b"\0"));
        assert_ne!(checksum(b"abcdefgh"), checksum(b"abcdefgi"));
        assert_ne!(checksum(b"abcdefghi"), checksum(b"abcdefgh"));
        assert_eq!(checksum(b"abcdefghij"), checksum(b"abcdefghij"));
    }
    #[test]
    fn streaming_checksum_matches_wtc2_across_every_part_alignment() {
        // Independent legacy checksum spelling anchors format compatibility.
        fn legacy(data: &[u8]) -> u64 {
            let mut hash = 0xcbf2_9ce4_8422_2325_u64 ^ data.len() as u64;
            let (chunks, remainder) = data.as_chunks::<8>();
            for chunk in chunks {
                hash = (hash ^ u64::from_le_bytes(*chunk)).wrapping_mul(0x0000_0100_0000_01B3);
                hash ^= hash >> 29;
            }
            for &byte in remainder {
                hash = (hash ^ byte as u64).wrapping_mul(0x0000_0100_0000_01B3);
            }
            hash
        }
        let bytes: Vec<u8> = (0..97).collect();
        for end in 0..=bytes.len() {
            for split in 0..=end {
                assert_eq!(
                    checksum_parts(end, &[&bytes[..split], &[], &bytes[split..end]]),
                    legacy(&bytes[..end])
                );
            }
            let parts: Vec<&[u8]> = bytes[..end].chunks(3).collect();
            assert_eq!(checksum_parts(end, &parts), legacy(&bytes[..end]));
        }
        let dir = tempfile::tempdir().unwrap();
        for length in 0..16 {
            let cache = Cache::new(dir.path(), Some(&"n".repeat(length)), "unaligned/wal");
            cache.save_wal(&"e".repeat(length), &bytes);
            assert_eq!(&*cache.load_wal(bytes.len()).unwrap().1, bytes);
            let mut corrupted = fs::read(cache.wal_path()).unwrap();
            *corrupted.last_mut().unwrap() ^= 1;
            fs::write(cache.wal_path(), corrupted).unwrap();
            assert!(cache.load_wal(bytes.len()).is_none());
        }
    }

    #[test]
    fn cache_frames_preserve_wtc2_with_empty_and_large_metadata() {
        fn frame(payload: &[u8]) -> Vec<u8> {
            [
                MAGIC.as_slice(),
                &checksum(payload).to_le_bytes(),
                &(payload.len() as u64).to_le_bytes(),
                payload,
            ]
            .concat()
        }
        for (namespace_len, key_len, etag_len, body_len) in
            [(0, 0, 0, 0), (1, 7, 9, 31), (8192, 16384, 65535, 65536)]
        {
            let dir = tempfile::tempdir().unwrap();
            let namespace = "n".repeat(namespace_len);
            let key = "k".repeat(key_len);
            let etag = "e".repeat(etag_len);
            let body = vec![0x5a; body_len];
            let cache = Cache::new(dir.path(), Some(&namespace), "wal");
            let identity = format!("{namespace_len}:{namespace}3:wal");

            let wal_payload = [
                identity.as_bytes(),
                &3u64.to_le_bytes(),
                b"wal",
                &(etag_len as u16).to_le_bytes(),
                etag.as_bytes(),
                &body,
            ]
            .concat();
            cache.save_wal(&etag, &body);
            assert_eq!(fs::read(cache.wal_path()).unwrap(), frame(&wal_payload));
            let (tag, image) = cache.load_wal(body_len).unwrap();
            assert_eq!(tag, etag);
            assert_eq!(&*image, body);

            let snap_payload = [
                identity.as_bytes(),
                &(key_len as u64).to_le_bytes(),
                key.as_bytes(),
                &body,
            ]
            .concat();
            cache.save_snapshot(&key, &body);
            assert_eq!(fs::read(cache.snap_path()).unwrap(), frame(&snap_payload));
            assert_eq!(
                cache.load_snapshot(&key, body_len).as_deref(),
                Some(body.as_slice())
            );
        }
    }

    #[test]
    fn byte_budgets_reject_oversized_cache_files_and_allow_exact_bodies() {
        let (c, _dir) = cache();
        c.save_wal("etag", b"four");
        assert_eq!(&*c.load_wal(4).unwrap().1, b"four");
        assert!(c.load_wal(3).is_none());
        c.save_snapshot("s", b"four");
        assert_eq!(&*c.load_snapshot("s", 4).unwrap(), b"four");
        assert!(c.load_snapshot("s", 3).is_none());
        // A large sparse file is rejected from its metadata, without reading
        // its body or allocating for its claimed size.
        fs::File::create(c.snap_path())
            .unwrap()
            .set_len(1 << 30)
            .unwrap();
        assert!(c.load_snapshot("s", 4).is_none());
        fs::File::create(c.wal_path())
            .unwrap()
            .set_len(1 << 30)
            .unwrap();
        assert!(c.load_wal(4).is_none());
    }
}
