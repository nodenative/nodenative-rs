//! The shared memory of an instance: its folder, its lock, and its segments

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::header::set_text;
use crate::{MappedFile, ShmError, ShmHeader, ShmKind, ShmState};

/// The cache line of the segments: the containers of the payloads are aligned to it, and a reader refuses a segment
/// of another. 128 bytes on Apple's arm64, 64 elsewhere, as `util::CacheLineSize` of the C++ version, whose tools then
/// read the segments of this one. In a process, `CachePadded` aligns to 128 bytes on x86-64 too, for the prefetch of
/// pairs of lines; between processes, the layout of C++ wins.
pub const CACHE_LINE: u32 =
    if cfg!(all(target_vendor = "apple", target_arch = "aarch64")) { 128 } else { 64 };

const FOLDER_PREFIX: &str = "nodenative.";
const LOCK_FILE: &str = "lock";
/// A segment that [`SharedMemory::create`] is still writing
const NEW_PREFIX: &str = ".new.";

/// The shared memory of an engine instance: the folder `<dir>/nodenative.<instance>`, with a segment per symbol table
/// and per shared container, and a lock that the process holds while it lives (`flock`, `LockFileEx` on Windows: the
/// system releases it when the process ends, however it ends). Tools find what runs, and the segments of an instance
/// by its name. Dropped: the segments left, and the folder, are removed.
#[derive(Debug)]
pub struct SharedMemory {
    instance: String,
    dir: PathBuf,
    path: PathBuf,
    /// Locked while this lives, with the pid of the process in it
    lock: Option<File>,
}

impl SharedMemory {
    /// Takes the folder of the instance: an error if a process that runs has it. Removes the segments that a process
    /// which ended left there. `dir`: [`default_dir()`](Self::default_dir) if `None`.
    pub fn new(instance: &str, dir: Option<&Path>) -> Result<Self, ShmError> {
        if !valid_instance(instance) {
            return Err(ShmError::Instance(instance.into()));
        }
        let dir = dir.map_or_else(Self::default_dir, Path::to_path_buf);
        let path = Self::folder(&dir, instance);
        match fs::create_dir(&path) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => {
                return Err(failed("can't create", &path, e));
            }
            _ => {}
        }
        let lock_path = path.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| failed("can't open", &lock_path, e))?;
        if !lock::try_lock(&lock, true).map_err(|e| failed("can't lock", &lock_path, e))? {
            let pid = read_pid(&lock);
            return Err(ShmError::Running { instance: instance.into(), pid, path });
        }
        // What a process that ended left
        for name in files_in(&path) {
            if name != LOCK_FILE {
                let _ = fs::remove_file(path.join(name));
            }
        }
        write_pid(&lock).map_err(|e| failed("can't write", &lock_path, e))?;
        Ok(Self { instance: instance.into(), dir, path, lock: Some(lock) })
    }

    /// `/dev/shm` on Linux (in memory), the temporary folder of the user on Windows, else `$TMPDIR`, else `/tmp`
    pub fn default_dir() -> PathBuf {
        if cfg!(target_os = "linux") {
            return PathBuf::from("/dev/shm");
        }
        let dir = if cfg!(windows) {
            std::env::temp_dir()
        } else {
            std::env::var_os("TMPDIR")
                .filter(|dir| !dir.is_empty())
                .map_or_else(|| "/tmp".into(), PathBuf::from)
        };
        // Without the separator at the end, as the C++ version: both name the folders alike
        dir.components().collect()
    }

    /// `<dir>/nodenative.<instance>`
    pub fn folder(dir: &Path, instance: &str) -> PathBuf {
        dir.join(format!("{FOLDER_PREFIX}{instance}"))
    }

    /// The file of a segment: its parts joined by `.`, each with the bytes other than letters, digits, `-` and `_`
    /// written `%XX`. `["lvc", "prices", "a/b"]`: `lvc.prices.a%2Fb`
    pub fn file_name(parts: &[&str]) -> String {
        let mut name = String::new();
        for (k, part) in parts.iter().enumerate() {
            if k > 0 {
                name.push('.');
            }
            for byte in part.bytes() {
                if byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' {
                    name.push(char::from(byte));
                } else {
                    name.push_str(&format!("%{byte:02X}"));
                }
            }
        }
        name
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Of the folder
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// A new segment of `payload_size` bytes, zeroed, in the file `file` of the folder. Its header has the magic, the
    /// layout, the kind, the size, the pid, the time, the cache line and the instance; the caller fills the rest, then
    /// calls [`ready()`](ShmSegment::ready). Made under a hidden name, then renamed: a reader never opens a file whose
    /// header is still zeros.
    pub fn create(&self, file: &str, kind: ShmKind, payload_size: u64) -> Result<ShmSegment, ShmError> {
        let size = ShmHeader::SIZE.checked_add(payload_size).ok_or_else(|| {
            let e = io::Error::new(io::ErrorKind::InvalidInput, format!("a payload of {payload_size} bytes"));
            failed("can't create", &self.path.join(file), e)
        })?;
        let mut segment =
            ShmSegment { file: MappedFile::create(self.path.join(format!("{NEW_PREFIX}{file}")), size)? };
        let header = segment.header_mut();
        header.magic = ShmHeader::MAGIC;
        header.layout = ShmHeader::LAYOUT;
        header.kind = kind as u32;
        header.file_size = size;
        header.pid = i64::from(std::process::id());
        header.created =
            SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_nanos() as i64);
        header.cache_line = CACHE_LINE;
        set_text(&mut header.instance, &self.instance)?;
        segment.file.rename(self.path.join(file))?;
        Ok(segment)
    }
}

impl Drop for SharedMemory {
    /// Removes the segments left, the lock, and the folder
    fn drop(&mut self) {
        for name in files_in(&self.path) {
            if name != LOCK_FILE {
                let _ = fs::remove_file(self.path.join(name));
            }
        }
        // Removed while locked: a process that opens it meanwhile finds it locked, and one that opens it after makes
        // another file
        let _ = fs::remove_file(self.path.join(LOCK_FILE));
        drop(self.lock.take());
        let _ = fs::remove_dir(&self.path);
    }
}

/// A segment of the engine: its header, then the payload, from [`ShmHeader::SIZE`]. Dropped: its state is set to
/// [`Stopped`](ShmState::Stopped), and its file removed.
#[derive(Debug)]
pub struct ShmSegment {
    file: MappedFile,
}

impl ShmSegment {
    pub fn header(&self) -> &ShmHeader {
        // SAFETY: the mapping starts at a page, so aligned, and has the header's bytes; any bytes are a valid header
        unsafe { self.file.data().cast::<ShmHeader>().as_ref() }
    }

    /// While the engine fills the segment, before [`ready()`](Self::ready): later, readers read the fields, and only
    /// the atomics change
    pub fn header_mut(&mut self) -> &mut ShmHeader {
        // SAFETY: as header(), mapped to write, and borrowed mutably through self: this process has no other reference
        unsafe { self.file.data().cast::<ShmHeader>().as_mut() }
    }

    /// The first byte of the payload, which the container of the segment reads and writes. Aligned to a page.
    pub fn payload(&self) -> NonNull<u8> {
        // SAFETY: the file has the header's bytes, then the payload's
        unsafe { self.file.data().add(ShmHeader::SIZE as usize) }
    }

    pub fn payload_size(&self) -> u64 {
        self.file.size() - ShmHeader::SIZE
    }

    pub fn path(&self) -> &Path {
        self.file.path()
    }

    /// Its readers can read it: the state is [`Running`](ShmState::Running) (release)
    pub fn ready(&self) {
        self.header().state.store(ShmState::Running as u32, Ordering::Release);
    }
}

impl Drop for ShmSegment {
    fn drop(&mut self) {
        self.header().state.store(ShmState::Stopped as u32, Ordering::Release);
    }
}

/// A segment that another process writes, mapped read only
#[derive(Debug)]
pub struct ShmReader {
    file: MappedFile,
}

impl ShmReader {
    /// Maps a segment and checks its header: the magic number, the layout, the size and the cache line
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, ShmError> {
        let reader = Self { file: MappedFile::open(path)? };
        match reader.wrong() {
            Some(why) => Err(ShmError::Segment { path: reader.path().into(), why }),
            None => Ok(reader),
        }
    }

    /// What the header says that this program can't read
    fn wrong(&self) -> Option<String> {
        if self.file.size() < ShmHeader::SIZE {
            return Some("not a segment of shared memory, too small".into());
        }
        let header = self.header();
        if header.magic != ShmHeader::MAGIC {
            return Some("not a segment of shared memory".into());
        }
        if header.layout != ShmHeader::LAYOUT {
            return Some(format!(
                "layout {} of shared memory, this program reads {}",
                header.layout,
                ShmHeader::LAYOUT
            ));
        }
        if header.file_size != self.file.size() {
            return Some(format!("size {}, the header says {}", self.file.size(), header.file_size));
        }
        let line = header.cache_line;
        (line != CACHE_LINE)
            .then(|| format!("written with cache lines of {line} bytes, this program uses {CACHE_LINE}"))
    }

    /// The fields other than the state and the counters: once the state is [`Running`](ShmState::Running), before
    /// which the engine may still write them
    pub fn header(&self) -> &ShmHeader {
        // SAFETY: the mapping starts at a page, so aligned, and open() checked that it has the header's bytes; any
        // bytes are a valid header, and the fields that change are atomics
        unsafe { self.file.data().cast::<ShmHeader>().as_ref() }
    }

    /// The first byte of the payload. Aligned to a page.
    pub fn payload(&self) -> NonNull<u8> {
        // SAFETY: open() checked that the file has the header's bytes
        unsafe { self.file.data().add(ShmHeader::SIZE as usize) }
    }

    pub fn payload_size(&self) -> u64 {
        self.file.size() - ShmHeader::SIZE
    }

    pub fn path(&self) -> &Path {
        self.file.path()
    }

    /// Whether its path still names this segment: an instance that runs again makes new files. Not the pid in the
    /// header, which the new process may have too (the first process of a container is 1 at each start).
    pub fn at_path(&self) -> bool {
        self.file.at_path()
    }
}

/// The shared memory of an instance, as a tool sees it
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShmInstance {
    pub instance: String,
    pub path: PathBuf,
    /// A process holds its lock
    pub running: bool,
    /// Of the process that took it last
    pub pid: i64,
    /// File names, sorted
    pub segments: Vec<String>,
}

/// The instances that have a folder in `dir`, sorted by name
pub fn list_shared_memory(dir: &Path) -> Vec<ShmInstance> {
    let mut instances = Vec::new();
    for name in files_in(dir) {
        let Some(instance) = name.strip_prefix(FOLDER_PREFIX) else { continue };
        let path = dir.join(&name);
        if !path.is_dir() {
            continue;
        }
        let (running, pid) = locked(&path);
        let segments = files_in(&path)
            .into_iter()
            .filter(|file| file != LOCK_FILE && !file.starts_with(NEW_PREFIX))
            .collect();
        instances.push(ShmInstance { instance: instance.into(), path, running, pid, segments });
    }
    instances
}

pub fn find_shared_memory(dir: &Path, instance: &str) -> Option<ShmInstance> {
    list_shared_memory(dir).into_iter().find(|found| found.instance == instance)
}

/// The pid of the process that holds the lock of an instance, if one does: opens its lock file, without listing the
/// folder
pub fn shared_memory_running(dir: &Path, instance: &str) -> Option<i64> {
    let (running, pid) = locked(&SharedMemory::folder(dir, instance));
    running.then_some(pid)
}

/// 1 to 63 letters, digits, `-`, `_` and `.`, not `.` nor `..`
fn valid_instance(instance: &str) -> bool {
    (1..=63).contains(&instance.len())
        && instance != "."
        && instance != ".."
        && instance.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

/// The names of the files of a folder, sorted; none if it can't be read
fn files_in(path: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(path)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .collect();
    names.sort();
    names
}

/// Whether a process holds the lock of the folder, and the pid in it
fn locked(path: &Path) -> (bool, i64) {
    let Ok(file) = File::open(path.join(LOCK_FILE)) else { return (false, 0) };
    let pid = read_pid(&file);
    // A shared lock, released when the file closes: it fails while the instance holds its own
    (lock::try_lock(&file, false).is_ok_and(|locked| !locked), pid)
}

/// The pid at the start of the lock file, 0 if there is none
fn read_pid(mut file: &File) -> i64 {
    let mut text = [0; 31];
    let read = file.seek(SeekFrom::Start(0)).and_then(|_| file.read(&mut text)).unwrap_or(0);
    let text = &text[..read];
    let digits = text.iter().position(|byte| !byte.is_ascii_digit()).unwrap_or(text.len());
    std::str::from_utf8(&text[..digits]).ok().and_then(|digits| digits.parse().ok()).unwrap_or(0)
}

/// `<pid>\n`, all of the file
fn write_pid(mut file: &File) -> io::Result<()> {
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(format!("{}\n", std::process::id()).as_bytes())
}

fn failed(what: &str, path: &Path, e: io::Error) -> ShmError {
    ShmError::Io(io::Error::new(e.kind(), format!("{what} {}: {e}", path.display())))
}

/// The lock of an instance: `flock`, as the C++ version
#[cfg(unix)]
mod lock {
    use std::fs::{File, TryLockError};
    use std::io;

    /// False if another file holds it
    pub(super) fn try_lock(file: &File, exclusive: bool) -> io::Result<bool> {
        match if exclusive { file.try_lock() } else { file.try_lock_shared() } {
            Ok(()) => Ok(true),
            Err(TryLockError::WouldBlock) => Ok(false),
            Err(TryLockError::Error(e)) => Err(e),
        }
    }
}

/// The lock of an instance: one byte far beyond the pid, as the C++ version. Windows locks are mandatory: a locked
/// byte can't be read, and `File::try_lock` locks them all.
#[cfg(windows)]
mod lock {
    use std::fs::File;
    use std::io;
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
    use windows_sys::Win32::Storage::FileSystem::{
        LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    /// False if another handle holds it
    pub(super) fn try_lock(file: &File, exclusive: bool) -> io::Result<bool> {
        // SAFETY: zeros are a valid OVERLAPPED, which only has integers and a handle
        let mut at: OVERLAPPED = unsafe { std::mem::zeroed() };
        at.Anonymous.Anonymous.OffsetHigh = 0x4000_0000; // byte 2^62
        let flags = LOCKFILE_FAIL_IMMEDIATELY | if exclusive { LOCKFILE_EXCLUSIVE_LOCK } else { 0 };
        // SAFETY: the handle of an open file, and an OVERLAPPED that outlives the call, which doesn't wait
        if unsafe { LockFileEx(file.as_raw_handle(), flags, 0, 1, 0, &mut at) } != 0 {
            return Ok(true);
        }
        let e = io::Error::last_os_error();
        if e.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) { Ok(false) } else { Err(e) }
    }
}
