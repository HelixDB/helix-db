//! Immutable Tantivy split construction and local split-directory adapters.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::fs::File;
use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::MmapDirectory;
use tantivy::directory::{DirectoryLock, FileHandle, FileSlice, OwnedBytes, WatchHandle, WritePtr};
use tantivy::{Directory, HasLen};

use crate::error::HelixDbError;

use super::hot_directory::write_hotcache;
use super::{TextSplitRef, META_JSON_FILE};

const SPLIT_TRAILER_MAGIC: [u8; 8] = *b"HLXSPT01";
const SPLIT_TRAILER_VERSION: u32 = 1;
const SPLIT_TRAILER_LEN: usize =
    SPLIT_TRAILER_MAGIC.len() + std::mem::size_of::<u32>() + std::mem::size_of::<u64>();

/// Returns whether persisted split offsets and lengths exactly cover the blob.
///
/// The footer and hot-cache payloads are each followed by their encoded
/// `u32` length. The final trailer contains the fixed magic, version, and
/// footer offset. Keeping this equation beside the writer constants prevents
/// lifecycle validation from silently accepting a shorter, imaginary trailer.
pub(crate) fn split_reference_layout_is_exact(
    footer_offset: u64,
    footer_len: u32,
    hotcache_len: u32,
    total_size: u64,
) -> bool {
    footer_offset
        .checked_add(u64::from(footer_len))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<u32>() as u64))
        .and_then(|bytes| bytes.checked_add(u64::from(hotcache_len)))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<u32>() as u64))
        .and_then(|bytes| bytes.checked_add(SPLIT_TRAILER_LEN as u64))
        == Some(total_size)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TextSplitFooterEntry {
    pub(crate) start: u64,
    pub(crate) end: u64,
    pub(crate) size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TextSplitFooterData {
    pub(crate) version: u32,
    pub(crate) files: BTreeMap<String, TextSplitFooterEntry>,
}

#[derive(Clone)]
pub(crate) struct TextSplitFooterCacheEntry {
    pub(crate) footer: Arc<TextSplitFooterData>,
    pub(crate) hotcache_bytes: Arc<[u8]>,
}

pub(crate) struct BuiltTextSplit {
    pub bytes: Vec<u8>,
    pub footer_offset: u64,
    pub footer_len: u32,
    pub hotcache_len: u32,
    pub total_size_bytes: u64,
}

#[derive(Clone)]
pub(crate) struct TextSplitDirectory {
    body: FileSlice,
    footer: Arc<TextSplitFooterData>,
}

impl fmt::Debug for TextSplitDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TextSplitDirectory")
    }
}

pub(crate) fn build_split_bundle(dir: &Path) -> Result<BuiltTextSplit, HelixDbError> {
    let file_names = fs::read_dir(dir)
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to list Tantivy files for split bundle '{}': {err}",
                dir.display()
            ))
        })?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let file_name = entry.file_name().to_string_lossy().into_owned();
            if !file_name.ends_with(".lock") {
                Some(file_name)
            } else {
                None
            }
        })
        .map(std::path::PathBuf::from)
        .collect::<Vec<_>>();
    let directory = MmapDirectory::open(dir).map_err(|error| {
        HelixDbError::Config(format!(
            "failed to open Tantivy directory '{}': {error}",
            dir.display()
        ))
    })?;
    build_split_bundle_from_directory(&directory, file_names)
}

/// Bundles one immutable Tantivy directory with the deployed split layout.
pub(crate) fn build_split_bundle_from_directory<D>(
    directory: &D,
    file_names: impl IntoIterator<Item = std::path::PathBuf>,
) -> Result<BuiltTextSplit, HelixDbError>
where
    D: Directory + Clone,
{
    let mut file_names = file_names.into_iter().collect::<Vec<_>>();
    file_names.sort();

    let mut split_bytes = Vec::new();
    let mut files = BTreeMap::new();

    for file_path in file_names {
        let file_name = file_path.to_string_lossy().into_owned();
        let payload = directory
            .open_read(&file_path)
            .and_then(|file| {
                file.read_bytes().map_err(|error| OpenReadError::IoError {
                    io_error: Arc::new(error),
                    filepath: file_path.clone(),
                })
            })
            .map_err(|error| {
                HelixDbError::Config(format!(
                    "failed to read Tantivy file '{}' for split bundle: {err}",
                    file_name,
                    err = error,
                ))
            })?;
        let start = split_bytes.len() as u64;
        split_bytes.extend_from_slice(payload.as_slice());
        let end = split_bytes.len() as u64;
        files.insert(
            file_name,
            TextSplitFooterEntry {
                start,
                end,
                size_bytes: payload.len() as u64,
            },
        );
    }

    let footer_bytes = serde_json::to_vec(&TextSplitFooterData {
        version: SPLIT_TRAILER_VERSION,
        files,
    })
    .map_err(|err| HelixDbError::Config(format!("failed to encode text split footer: {err}")))?;
    let footer_len = u32::try_from(footer_bytes.len()).map_err(|_| {
        HelixDbError::Config("text split footer exceeds 32-bit length limit".into())
    })?;
    let mut hotcache_bytes = Vec::new();
    write_hotcache(directory.clone(), &mut hotcache_bytes)?;
    let hotcache_len = u32::try_from(hotcache_bytes.len()).map_err(|_| {
        HelixDbError::Config("text split hotcache exceeds 32-bit length limit".into())
    })?;
    let footer_offset = split_bytes.len() as u64;

    split_bytes.extend_from_slice(&footer_bytes);
    split_bytes.extend_from_slice(&footer_len.to_le_bytes());
    split_bytes.extend_from_slice(&hotcache_bytes);
    split_bytes.extend_from_slice(&hotcache_len.to_le_bytes());
    split_bytes.extend_from_slice(&SPLIT_TRAILER_MAGIC);
    split_bytes.extend_from_slice(&SPLIT_TRAILER_VERSION.to_le_bytes());
    split_bytes.extend_from_slice(&footer_offset.to_le_bytes());

    Ok(BuiltTextSplit {
        total_size_bytes: split_bytes.len() as u64,
        bytes: split_bytes,
        footer_offset,
        footer_len,
        hotcache_len,
    })
}

pub(crate) fn decode_split_footer_bytes(bytes: &[u8]) -> Result<TextSplitFooterData, HelixDbError> {
    let footer: TextSplitFooterData = serde_json::from_slice(bytes).map_err(|err| {
        HelixDbError::Config(format!("failed to decode text split footer: {err}"))
    })?;
    if footer.version != SPLIT_TRAILER_VERSION {
        return Err(HelixDbError::Config(format!(
            "unsupported text split footer version {}",
            footer.version
        )));
    }
    Ok(footer)
}

pub(crate) fn open_split_directory_from_file(
    path: &Path,
) -> Result<TextSplitDirectory, HelixDbError> {
    let file = File::open(path).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to open text split bundle '{}': {err}",
            path.display()
        ))
    })?;
    let file_slice = FileSlice::new(Arc::new(LocalSplitFileHandle::new(file).map_err(
        |err| {
            HelixDbError::Config(format!(
                "failed to read metadata for text split bundle '{}': {err}",
                path.display()
            ))
        },
    )?));
    open_split_directory(file_slice)
}

/// Opens a local split bundle through a read-only memory map, so its reads
/// are page-cache loads rather than one read call and one copy each. A merge
/// reads every posting list of its inputs, and with
/// [`open_split_directory_from_file`] those calls took about a third of its
/// CPU.
///
/// The file must not change while the directory or anything opened from it
/// lives: callers map only files they own, such as one compaction's
/// downloaded inputs in its private temporary directory.
pub(crate) fn map_split_directory_from_file(
    path: &Path,
) -> Result<TextSplitDirectory, HelixDbError> {
    /// A read-only map: its bytes never move while it lives, however the
    /// value holding it moves.
    struct MappedSplit(memmap2::Mmap);

    impl std::ops::Deref for MappedSplit {
        type Target = [u8];

        fn deref(&self) -> &[u8] {
            &self.0
        }
    }

    // SAFETY: the dereferenced slice is the mapping itself, whose address is
    // fixed until the map is dropped.
    unsafe impl stable_deref_trait::StableDeref for MappedSplit {}

    let file = File::open(path).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to open text split bundle '{}': {err}",
            path.display()
        ))
    })?;
    // SAFETY: the caller owns the file and nothing writes or truncates it
    // while it is mapped (see above).
    let map = unsafe { memmap2::Mmap::map(&file) }.map_err(|err| {
        HelixDbError::Config(format!(
            "failed to map text split bundle '{}': {err}",
            path.display()
        ))
    })?;
    open_split_directory(FileSlice::new(Arc::new(OwnedBytes::new(MappedSplit(map)))))
}

pub(crate) fn read_footer_cache_entry_from_file(
    path: &Path,
    split_ref: &TextSplitRef,
) -> Result<TextSplitFooterCacheEntry, HelixDbError> {
    let file = File::open(path).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to open cached text split bundle '{}': {err}",
            path.display()
        ))
    })?;
    let file_len = file
        .metadata()
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to stat cached text split bundle '{}': {err}",
                path.display()
            ))
        })?
        .len();
    if file_len != split_ref.total_size_bytes {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' has size {} but expected {}",
            path.display(),
            file_len,
            split_ref.total_size_bytes
        )));
    }
    let payload = read_local_range(
        &file,
        split_ref.footer_offset as usize..split_ref.total_size_bytes as usize,
    )
    .map_err(|err| {
        HelixDbError::Config(format!(
            "failed to read cached footer payload from '{}': {err}",
            path.display()
        ))
    })?;
    decode_footer_cache_entry_bytes(&payload, split_ref)
}

pub(crate) fn validate_split_bundle_file(
    path: &Path,
    expected: &TextSplitRef,
) -> Result<u64, HelixDbError> {
    let file = File::open(path).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to open cached text split bundle '{}': {err}",
            path.display()
        ))
    })?;
    let parsed = parse_split_metadata(FileSlice::new(Arc::new(
        LocalSplitFileHandle::new(file).map_err(|err| {
            HelixDbError::Config(format!(
                "failed to read metadata for cached text split bundle '{}': {err}",
                path.display()
            ))
        })?,
    )))?;

    if parsed.total_size_bytes != expected.total_size_bytes {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' has size {} but expected {}",
            path.display(),
            parsed.total_size_bytes,
            expected.total_size_bytes
        )));
    }
    if parsed.total_size_bytes != expected.blob.size_bytes {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' size {} disagrees with blob size {}",
            path.display(),
            parsed.total_size_bytes,
            expected.blob.size_bytes
        )));
    }
    if parsed.footer_offset != expected.footer_offset {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' footer offset {} but expected {}",
            path.display(),
            parsed.footer_offset,
            expected.footer_offset
        )));
    }
    if parsed.footer_len != expected.footer_len {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' footer length {} but expected {}",
            path.display(),
            parsed.footer_len,
            expected.footer_len
        )));
    }
    if parsed.hotcache_len != expected.hotcache_len {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' hotcache length {} but expected {}",
            path.display(),
            parsed.hotcache_len,
            expected.hotcache_len
        )));
    }
    if !parsed.footer.files.contains_key(META_JSON_FILE) {
        return Err(HelixDbError::Config(format!(
            "cached text split bundle '{}' is missing meta.json",
            path.display()
        )));
    }

    Ok(parsed.total_size_bytes)
}

#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) fn open_split_directory_from_bytes(
    bytes: Vec<u8>,
) -> Result<TextSplitDirectory, HelixDbError> {
    open_split_directory(FileSlice::from(Arc::<[u8]>::from(bytes.into_boxed_slice())))
}

fn open_split_directory(file: FileSlice) -> Result<TextSplitDirectory, HelixDbError> {
    let parsed = parse_split_metadata(file)?;
    Ok(TextSplitDirectory {
        body: parsed.body,
        footer: Arc::new(parsed.footer),
    })
}

struct ParsedSplitMetadata {
    body: FileSlice,
    footer: TextSplitFooterData,
    footer_offset: u64,
    footer_len: u32,
    hotcache_len: u32,
    total_size_bytes: u64,
    _hotcache_bytes: Arc<[u8]>,
}

fn parse_split_metadata(file: FileSlice) -> Result<ParsedSplitMetadata, HelixDbError> {
    let total_size = file.len();
    if total_size < SPLIT_TRAILER_LEN + std::mem::size_of::<u32>() * 2 {
        return Err(HelixDbError::Config(
            "text split bundle is too small to contain a footer".into(),
        ));
    }

    let trailer = file
        .slice_from_end(SPLIT_TRAILER_LEN)
        .read_bytes()
        .map_err(|err| HelixDbError::Config(format!("failed to read text split trailer: {err}")))?;

    if trailer[..SPLIT_TRAILER_MAGIC.len()] != SPLIT_TRAILER_MAGIC[..] {
        return Err(HelixDbError::Config(
            "text split bundle trailer magic mismatch".into(),
        ));
    }

    let version_start = SPLIT_TRAILER_MAGIC.len();
    let version_end = version_start + std::mem::size_of::<u32>();
    let version = u32::from_le_bytes(
        trailer[version_start..version_end]
            .try_into()
            .expect("version slice length"),
    );
    if version != SPLIT_TRAILER_VERSION {
        return Err(HelixDbError::Config(format!(
            "unsupported text split trailer version {version}"
        )));
    }

    let footer_offset = u64::from_le_bytes(
        trailer[version_end..]
            .try_into()
            .expect("footer offset slice length"),
    );

    let trailer_start = total_size - SPLIT_TRAILER_LEN;
    let hotcache_len_end = trailer_start;
    let hotcache_len_start = hotcache_len_end - std::mem::size_of::<u32>();
    let hotcache_len = u32::from_le_bytes(
        file.slice(hotcache_len_start..hotcache_len_end)
            .read_bytes()
            .map_err(|err| {
                HelixDbError::Config(format!("failed to read text split hotcache length: {err}"))
            })?
            .as_slice()
            .try_into()
            .expect("hotcache length slice length"),
    );

    let hotcache_start = hotcache_len_start
        .checked_sub(hotcache_len as usize)
        .ok_or_else(|| HelixDbError::Config("text split hotcache exceeds file size".into()))?;
    let footer_len_end = hotcache_start;
    let footer_len_start = footer_len_end - std::mem::size_of::<u32>();
    let footer_len = u32::from_le_bytes(
        file.slice(footer_len_start..footer_len_end)
            .read_bytes()
            .map_err(|err| {
                HelixDbError::Config(format!("failed to read text split footer length: {err}"))
            })?
            .as_slice()
            .try_into()
            .expect("footer length slice length"),
    );

    let footer_start = footer_len_start
        .checked_sub(footer_len as usize)
        .ok_or_else(|| HelixDbError::Config("text split footer exceeds file size".into()))?;
    if footer_start as u64 != footer_offset {
        return Err(HelixDbError::Config(format!(
            "text split trailer footer offset {} does not match computed footer start {}",
            footer_offset, footer_start
        )));
    }

    let footer_bytes = file
        .slice(footer_start..footer_len_start)
        .read_bytes()
        .map_err(|err| HelixDbError::Config(format!("failed to read text split footer: {err}")))?;
    let footer = decode_split_footer_bytes(footer_bytes.as_slice())?;
    let hotcache_bytes = file
        .slice(hotcache_start..hotcache_len_start)
        .read_bytes()
        .map_err(|err| {
            HelixDbError::Config(format!("failed to read text split hotcache: {err}"))
        })?;

    Ok(ParsedSplitMetadata {
        body: file.slice_to(footer_start),
        footer,
        footer_offset,
        footer_len,
        hotcache_len,
        total_size_bytes: u64::try_from(total_size)
            .map_err(|_| HelixDbError::Config("text split size exceeds u64".into()))?,
        _hotcache_bytes: Arc::<[u8]>::from(hotcache_bytes.as_slice().to_vec().into_boxed_slice()),
    })
}

pub(crate) fn decode_footer_cache_entry_bytes(
    payload: &[u8],
    split_ref: &TextSplitRef,
) -> Result<TextSplitFooterCacheEntry, HelixDbError> {
    let footer_len = split_ref.footer_len as usize;
    let hotcache_len = split_ref.hotcache_len as usize;
    let expected_payload_len = footer_len
        + std::mem::size_of::<u32>()
        + hotcache_len
        + std::mem::size_of::<u32>()
        + SPLIT_TRAILER_LEN;
    if payload.len() != expected_payload_len {
        return Err(HelixDbError::Config(format!(
            "text split footer payload has length {} but expected {}",
            payload.len(),
            expected_payload_len
        )));
    }

    let footer_bytes = &payload[..footer_len];
    let stored_footer_len = u32::from_le_bytes(
        payload[footer_len..footer_len + std::mem::size_of::<u32>()]
            .try_into()
            .expect("footer len slice"),
    );
    if stored_footer_len != split_ref.footer_len {
        return Err(HelixDbError::Config(format!(
            "text split footer payload stored footer length {} but expected {}",
            stored_footer_len, split_ref.footer_len
        )));
    }

    let hotcache_start = footer_len + std::mem::size_of::<u32>();
    let hotcache_end = hotcache_start + hotcache_len;
    let stored_hotcache_len = u32::from_le_bytes(
        payload[hotcache_end..hotcache_end + std::mem::size_of::<u32>()]
            .try_into()
            .expect("hotcache len slice"),
    );
    if stored_hotcache_len != split_ref.hotcache_len {
        return Err(HelixDbError::Config(format!(
            "text split footer payload stored hotcache length {} but expected {}",
            stored_hotcache_len, split_ref.hotcache_len
        )));
    }

    let trailer = &payload[hotcache_end + std::mem::size_of::<u32>()..];
    if trailer[..SPLIT_TRAILER_MAGIC.len()] != SPLIT_TRAILER_MAGIC[..] {
        return Err(HelixDbError::Config(
            "text split footer payload trailer magic mismatch".into(),
        ));
    }

    let version_start = SPLIT_TRAILER_MAGIC.len();
    let version_end = version_start + std::mem::size_of::<u32>();
    let version = u32::from_le_bytes(
        trailer[version_start..version_end]
            .try_into()
            .expect("trailer version slice"),
    );
    if version != SPLIT_TRAILER_VERSION {
        return Err(HelixDbError::Config(format!(
            "unsupported text split trailer version {version}"
        )));
    }
    let trailer_footer_offset = u64::from_le_bytes(
        trailer[version_end..]
            .try_into()
            .expect("trailer footer offset slice"),
    );
    if trailer_footer_offset != split_ref.footer_offset {
        return Err(HelixDbError::Config(format!(
            "text split footer payload trailer footer offset {} but expected {}",
            trailer_footer_offset, split_ref.footer_offset
        )));
    }

    Ok(TextSplitFooterCacheEntry {
        footer: Arc::new(decode_split_footer_bytes(footer_bytes)?),
        hotcache_bytes: Arc::<[u8]>::from(
            payload[hotcache_start..hotcache_end]
                .to_vec()
                .into_boxed_slice(),
        ),
    })
}

fn path_key(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn read_local_range(file: &File, range: Range<usize>) -> io::Result<Vec<u8>> {
    if range.is_empty() {
        return Ok(Vec::new());
    }

    let mut buffer = vec![0; range.end.saturating_sub(range.start)];

    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buffer, range.start as u64)?;
    }

    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek};

        let mut cloned = file.try_clone()?;
        cloned.seek(io::SeekFrom::Start(range.start as u64))?;
        cloned.read_exact(&mut buffer)?;
    }

    Ok(buffer)
}

#[derive(Debug)]
struct LocalSplitFileHandle {
    file: File,
    len: usize,
}

impl LocalSplitFileHandle {
    fn new(file: File) -> io::Result<Self> {
        let len = file.metadata()?.len() as usize;
        Ok(Self { file, len })
    }
}

#[async_trait]
impl FileHandle for LocalSplitFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        if range.end > self.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "requested range {}..{} exceeds local split length {}",
                    range.start, range.end, self.len
                ),
            ));
        }
        Ok(OwnedBytes::new(read_local_range(&self.file, range)?))
    }

    async fn read_bytes_async(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.read_bytes(range)
    }
}

impl HasLen for LocalSplitFileHandle {
    fn len(&self) -> usize {
        self.len
    }
}

impl Directory for TextSplitDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        Ok(Arc::new(self.open_read(path)?))
    }

    fn open_read(&self, path: &Path) -> Result<FileSlice, OpenReadError> {
        let path_key = path_key(path);
        let entry = self
            .footer
            .files
            .get(&path_key)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        Ok(self.body.slice(entry.start as usize..entry.end as usize))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let file_slice = self.open_read(path)?;
        let payload = file_slice
            .read_bytes()
            .map_err(|err| OpenReadError::wrap_io_error(err, path.to_path_buf()))?;
        Ok(payload.to_vec())
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.footer.files.contains_key(&path_key(path)))
    }

    fn delete(&self, _path: &Path) -> Result<(), DeleteError> {
        unimplemented!("read-only")
    }

    fn open_write(&self, _path: &Path) -> Result<WritePtr, OpenWriteError> {
        unimplemented!("read-only")
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
        unimplemented!("read-only")
    }

    fn sync_directory(&self) -> io::Result<()> {
        unimplemented!("read-only")
    }

    fn watch(
        &self,
        _watch_callback: tantivy::directory::WatchCallback,
    ) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }

    fn acquire_lock(&self, _lock: &tantivy::directory::Lock) -> Result<DirectoryLock, LockError> {
        Ok(DirectoryLock::from(Box::new(|| {})))
    }
}

#[cfg(test)]
mod tests;
