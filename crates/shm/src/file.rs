//! A file mapped in memory, shared with the other processes that map it

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;

use memmap2::{Mmap, MmapMut};

/// The pages that the system gives a mapping: each is written once at its creation
const PAGE: usize = 4096;

/// A file mapped in memory and shared with the other processes that map it: the memory of a channel that tools and
/// other processes on the host read. In `/dev/shm` (Linux, a tmpfs) it stays in memory; elsewhere the system writes it
/// back to the disk now and then, which the threads that use it don't wait for.
#[derive(Debug)]
pub struct MappedFile {
    path: PathBuf,
    /// Always there: taken by the drop, which unmaps before it removes the file (Windows removes no mapped file)
    map: Option<Map>,
    /// The device and the inode of the file (the volume and the index on Windows): what `at_path()` compares
    identity: (u64, u64),
    /// Removed with this
    owner: bool,
}

#[derive(Debug)]
enum Map {
    Write(MmapMut),
    Read(Mmap),
}

impl MappedFile {
    /// Creates the file, replacing one of the same path, with `size` bytes of zeros, mapped to read and write. Every
    /// page is written once here, so the first writes of the channel don't fault. The file is removed when this is
    /// dropped, unless [`keep`](Self::keep) or another file replaced it.
    pub fn create(path: impl Into<PathBuf>, size: u64) -> io::Result<Self> {
        let path = path.into();
        if size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("empty mapped file {}", path.display()),
            ));
        }
        // A reader that still maps the old file keeps it, unchanged
        let _ = fs::remove_file(&path);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(failed("can't create", &path))?;
        let mapped = file.set_len(size).and_then(|()| {
            // SAFETY: a new file, which only the instance writes, and only through this mapping
            let map = unsafe { MmapMut::map_mut(&file)? };
            Ok((map, identity(&file)?))
        });
        let (mut map, identity) = mapped.map_err(|e| {
            let _ = fs::remove_file(&path);
            failed("can't map", &path)(e)
        })?;
        // Closed before the pages are written: macOS writes back the dirty pages of a file at its close, and a page
        // made clean faults again at its next write
        drop(file);
        for page in (0..map.len()).step_by(PAGE) {
            // SAFETY: inside the mapping, which nobody else writes yet. Volatile: a fresh page reads 0, and the write
            // is what makes the system give it now.
            unsafe { map.as_mut_ptr().add(page).write_volatile(0) };
        }
        Ok(Self { path, map: Some(Map::Write(map)), identity, owner: true })
    }

    /// Maps an existing file, read only
    pub fn open(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        let file = File::open(&path).map_err(failed("can't open", &path))?;
        let size = file.metadata().map_err(failed("can't open", &path))?.len();
        if size == 0 {
            let empty = io::Error::new(io::ErrorKind::InvalidData, "empty");
            return Err(failed("can't map an empty file", &path)(empty));
        }
        // SAFETY: mapped to read only. The engine that writes the file does so through atomics, in the protocol of
        // each segment, which its readers follow.
        let map = unsafe { Mmap::map(&file) }.map_err(failed("can't map", &path))?;
        let identity = identity(&file).map_err(failed("can't open", &path))?;
        Ok(Self { path, map: Some(Map::Read(map)), identity, owner: false })
    }

    /// The first byte, aligned to a page
    #[inline]
    pub fn data(&self) -> NonNull<u8> {
        // memmap2 gives the pointer of the mapping, not of a slice: writing through the one of a writable map is sound
        let ptr = match self.map() {
            Map::Write(map) => map.as_ptr(),
            Map::Read(map) => map.as_ptr(),
        };
        NonNull::new(ptr.cast_mut()).expect("a mapping is not at 0")
    }

    #[inline]
    pub fn size(&self) -> u64 {
        match self.map() {
            Map::Write(map) => map.len() as u64,
            Map::Read(map) => map.len() as u64,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Made by [`create`](Self::create): mapped to read and write
    pub fn writable(&self) -> bool {
        matches!(self.map(), Map::Write(_))
    }

    /// Moves the file to `path`, replacing one there. A reader that opens `path` then finds the file with what was
    /// written before: [`create`](Self::create) under another name, write, `rename()` publishes it whole.
    pub fn rename(&mut self, path: impl Into<PathBuf>) -> io::Result<()> {
        let path = path.into();
        fs::rename(&self.path, &path).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("can't rename {} to {}: {e}", self.path.display(), path.display()),
            )
        })?;
        self.path = path;
        Ok(())
    }

    /// The file stays after this is dropped
    pub fn keep(&mut self) {
        self.owner = false;
    }

    /// Whether [`path`](Self::path) still names this file: false once it was removed or replaced, even by a file of the
    /// same content. A file that a process maps keeps its inode, so another file can't have it meanwhile.
    pub fn at_path(&self) -> bool {
        File::open(&self.path).and_then(|file| identity(&file)).is_ok_and(|found| found == self.identity)
    }

    fn map(&self) -> &Map {
        self.map.as_ref().expect("mapped until dropped")
    }
}

impl Drop for MappedFile {
    /// Unmaps, and removes the file if created here and still at its path: not the file that replaced it
    fn drop(&mut self) {
        let remove = self.owner && self.at_path();
        drop(self.map.take());
        if remove {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// An error of `what` with `path`, keeping its kind
fn failed<'a>(what: &'static str, path: &'a Path) -> impl Fn(io::Error) -> io::Error + 'a {
    move |e| io::Error::new(e.kind(), format!("{what} {}: {e}", path.display()))
}

/// The device and the inode of an open file
#[cfg(unix)]
fn identity(file: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;

    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}

/// The volume and the index of an open file: what the device and the inode are on Unix
#[cfg(windows)]
fn identity(file: &File) -> io::Result<(u64, u64)> {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Storage::FileSystem::{BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle};

    // SAFETY: zeros are a valid BY_HANDLE_FILE_INFORMATION, which only has integers
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: the handle of an open file, and a struct that outlives the call
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((
        u64::from(info.dwVolumeSerialNumber),
        u64::from(info.nFileIndexHigh) << 32 | u64::from(info.nFileIndexLow),
    ))
}
