//! The shared memory of an instance: its folder, its lock, its segments, and what tools see of them

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use nodenative::{Flex, Record, element, message};
use nodenative_core::RecordInfo;
use nodenative_shm::{
    CACHE_LINE, MappedFile, SharedMemory, ShmError, ShmHeader, ShmKind, ShmReader, ShmState,
    find_shared_memory, list_shared_memory, set_text, shared_memory_running,
};

/// A folder of the test's own, empty
fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nn-shm-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn pid() -> i64 {
    i64::from(std::process::id())
}

/// The record of a symbol table: 8 bytes
static MAIN: RecordInfo = RecordInfo::of::<u64>("test.Main", 1);

#[element]
struct Level {
    price: i64,
}

/// A record with arrays
#[message("test.Book", version = 2, arrays(bids: Level, asks: Level))]
struct Book {
    seq: u64,
}

#[test]
fn a_segment_and_its_header() {
    let dir = dir("segment");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    assert_eq!((memory.instance(), memory.dir()), ("demo", dir.as_path()));
    assert_eq!(memory.path(), dir.join("nodenative.demo"));
    let before = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
    let mut segment = memory.create("symbols.main", ShmKind::Symbols, 100).unwrap();
    assert_eq!(segment.path(), memory.path().join("symbols.main"));
    assert_eq!(segment.payload_size(), 100);
    let header = segment.header();
    assert_eq!((header.magic, header.layout), (*b"nnshm\0\0\x01", 1));
    assert_eq!((header.kind(), header.file_size, header.pid), (Some(ShmKind::Symbols), 4196, pid()));
    assert!(header.created >= before && header.created < before + 60_000_000_000);
    assert_eq!(
        (header.cache_line, header.state(), header.instance()),
        (CACHE_LINE, Some(ShmState::Starting), "demo".into())
    );
    let info = &MAIN;
    let header = segment.header_mut();
    header.set_record(info, &[]).unwrap();
    set_text(&mut header.name, "main").unwrap();
    header.params[0] = 7;
    // SAFETY: the payload has 100 bytes, which nobody reads yet
    unsafe { segment.payload().write(42) };
    segment.ready();
    let mut book = memory.create("lvc.book.Books", ShmKind::Lvc, 8).unwrap();
    book.header_mut().set_record(Flex::<Book>::INFO, &[10, 20]).unwrap();
    let header = book.header();
    assert_eq!((header.dims, header.max_dims), (2, [10, 20, 0, 0, 0, 0, 0, 0]));
    assert_eq!(
        (header.version, header.record_size, header.type_name()),
        (2, Flex::<Book>::INFO.size, "test.Book".into())
    );

    let reader = ShmReader::open(segment.path()).unwrap();
    let header = reader.header();
    assert_eq!(header.state(), Some(ShmState::Running));
    assert_eq!((header.type_id, header.version, header.record_size), (info.id.0, 1, 8));
    assert_eq!(
        (header.dims, header.type_name(), header.name(), header.params[0]),
        (0, "test.Main".into(), "main".into(), 7)
    );
    assert_eq!((reader.payload_size(), reader.path()), (100, segment.path()));
    // SAFETY: the payload has 100 bytes
    assert_eq!(unsafe { reader.payload().read() }, 42);
    assert!(reader.at_path());
    segment.header().counters[0].store(3, Ordering::Release);
    assert_eq!((reader.header().counter(0), reader.header().counter(7)), (3, 0));
    // The engine's segment goes: stopped, and its file removed
    drop(segment);
    assert_eq!(reader.header().state(), Some(ShmState::Stopped));
    assert!(!reader.at_path());
    // SAFETY: still mapped by the reader, which nobody writes anymore
    assert_eq!(unsafe { reader.payload().read() }, 42, "still mapped");
}

#[test]
fn an_instance_runs_once() {
    let dir = dir("once");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    let error = SharedMemory::new("demo", Some(&dir)).unwrap_err();
    let path = dir.join("nodenative.demo");
    assert!(matches!(&error, ShmError::Running { pid: p, .. } if *p == pid()), "{error:?}");
    let expected =
        format!("shared memory: instance demo runs already, in process {} ({})", pid(), path.display());
    assert_eq!(error.to_string(), expected);
    assert_eq!(shared_memory_running(&dir, "demo"), Some(pid()));
    assert_eq!(fs::read_to_string(path.join("lock")).unwrap(), format!("{}\n", pid()));
    // Another instance in the same folder
    let other = SharedMemory::new("other", Some(&dir)).unwrap();
    // A file that the instance didn't remove: the folder goes anyway
    fs::write(path.join("left"), "").unwrap();
    drop(memory);
    assert!(!path.exists(), "the folder goes with the instance");
    assert_eq!(shared_memory_running(&dir, "demo"), None);
    let again = SharedMemory::new("demo", Some(&dir)).unwrap();
    drop((again, other));
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
}

/// The child process of `a_process_that_ended`: takes the instance, makes a segment, and ends without dropping them
#[test]
fn child_that_ends() {
    let Some(dir) = std::env::var_os("NN_SHM_CHILD") else { return };
    let memory = SharedMemory::new("crashed", Some(Path::new(&dir))).unwrap();
    let segment = memory.create("lvc.prices.Quotes", ShmKind::Lvc, 64).unwrap();
    segment.ready();
    std::process::exit(0); // without the drops, as a process that crashes
}

/// The system releases the lock of a process that ended, however it ended. Its files stay, which tools still read,
/// until the next start of the instance removes them.
#[test]
fn a_process_that_ended() {
    let dir = dir("ended");
    let exe = std::env::current_exe().unwrap();
    let child = Command::new(exe)
        .args(["--exact", "child_that_ends", "--nocapture", "--test-threads=1"])
        .env("NN_SHM_CHILD", &dir)
        .output()
        .unwrap();
    assert!(child.status.success(), "{}", String::from_utf8_lossy(&child.stderr));
    let found = find_shared_memory(&dir, "crashed").expect("its folder stays");
    assert!(!found.running);
    assert!(found.pid > 0 && found.pid != pid());
    assert_eq!(found.segments, ["lvc.prices.Quotes"]);
    let reader = ShmReader::open(found.path.join("lvc.prices.Quotes")).unwrap();
    assert_eq!(
        (reader.header().state(), reader.header().kind()),
        (Some(ShmState::Running), Some(ShmKind::Lvc))
    );
    assert_eq!(reader.header().pid, found.pid);
    assert_eq!(shared_memory_running(&dir, "crashed"), None);
    // A longer text than the pid that replaces it
    fs::write(found.path.join("lock"), "123456789012345678901234567890").unwrap();

    let memory = SharedMemory::new("crashed", Some(&dir)).unwrap();
    assert_eq!(fs::read_to_string(found.path.join("lock")).unwrap(), format!("{}\n", pid()));
    let found = find_shared_memory(&dir, "crashed").unwrap();
    assert!(found.running && found.segments.is_empty(), "{found:?}");
    assert_eq!(found.pid, pid());
    assert!(!reader.at_path());
    drop(memory);
}

#[test]
fn what_tools_list() {
    let dir = dir("list");
    assert!(list_shared_memory(&dir).is_empty());
    assert!(list_shared_memory(&dir.join("none")).is_empty());
    let b = SharedMemory::new("b", Some(&dir)).unwrap();
    let a = SharedMemory::new("a", Some(&dir)).unwrap();
    let _symbols = a.create("symbols.main", ShmKind::Symbols, 8).unwrap();
    let _lvc = a.create(&SharedMemory::file_name(&["lvc", "prices", "a/b"]), ShmKind::Lvc, 8).unwrap();
    // Not instances, or not segments: other files, and a segment still written
    fs::write(dir.join("nodenative.file"), "").unwrap();
    fs::create_dir(dir.join("other")).unwrap();
    fs::write(a.path().join(".new.disruptor.events"), "").unwrap();
    let listed = list_shared_memory(&dir);
    let names: Vec<&str> = listed.iter().map(|found| found.instance.as_str()).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(listed[0].segments, ["lvc.prices.a%2Fb", "symbols.main"]);
    assert!(listed.iter().all(|found| found.running && found.pid == pid()));
    assert_eq!(listed[1], find_shared_memory(&dir, "b").unwrap());
    assert_eq!(listed[1].path, b.path());
    assert_eq!(find_shared_memory(&dir, "c"), None);
}

#[test]
fn names() {
    let dir = dir("names");
    let long = "x".repeat(63);
    for good in ["demo", "a.b-c_D9", long.as_str()] {
        drop(SharedMemory::new(good, Some(&dir)).unwrap());
    }
    for bad in ["", ".", "..", "a/b", "é", &"x".repeat(64)] {
        let error = SharedMemory::new(bad, Some(&dir)).unwrap_err();
        let expected =
            format!("shared memory: the instance {bad:?} has 1 to 63 letters, digits, '-', '_' and '.'");
        assert_eq!(error.to_string(), expected);
    }
    assert_eq!(SharedMemory::file_name(&["lvc", "prices-1_a", "Quotes"]), "lvc.prices-1_a.Quotes");
    assert_eq!(SharedMemory::file_name(&["lvc", "a.b c%", "é"]), "lvc.a%2Eb%20c%25.%C3%A9");
    assert_eq!(SharedMemory::folder(Path::new("dir"), "demo"), Path::new("dir").join("nodenative.demo"));
    let default = SharedMemory::default_dir();
    if cfg!(target_os = "linux") {
        assert_eq!(default, Path::new("/dev/shm"));
    }
    assert!(default.is_absolute() && default.is_dir(), "{default:?}");
    let text = default.to_string_lossy();
    assert!(text.len() <= 3 || !text.ends_with(['/', '\\']), "{text}");
}

#[test]
fn texts_of_the_header() {
    let mut field = [7u8; 8];
    set_text(&mut field, "1234567").unwrap();
    assert_eq!(&field, b"1234567\0");
    let error = set_text(&mut field, "12345678").unwrap_err();
    assert_eq!(error.to_string(), "shared memory: 12345678 is longer than 7 characters");
    let dir = dir("texts");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    let mut segment = memory.create("x", ShmKind::Symbols, 8).unwrap();
    let header = segment.header_mut();
    set_text(&mut header.node, &"n".repeat(63)).unwrap();
    assert!(set_text(&mut header.node, &"n".repeat(64)).is_err());
    assert_eq!(header.node(), "n".repeat(63));
    // What this program doesn't know, as another version may write it
    header.kind = 9;
    header.state.store(7, Ordering::Relaxed);
    assert_eq!((header.kind(), header.state()), (None, None));
    let names: Vec<_> = [ShmKind::Symbols, ShmKind::Lvc, ShmKind::Disruptor, ShmKind::ConflatedDisruptor]
        .map(ShmKind::name)
        .into();
    assert_eq!(names, ["symbols", "lvc", "disruptor", "conflated disruptor"]);
}

/// The cache line of the C++ version, whose reader refuses the segments of another
#[test]
fn the_cache_line_of_the_cpp_version() {
    let line = if cfg!(all(target_vendor = "apple", target_arch = "aarch64")) { 128 } else { 64 };
    assert_eq!(CACHE_LINE, line);
    #[cfg(target_arch = "x86_64")]
    assert_eq!(CACHE_LINE, 64);
}

#[test]
fn files_that_are_not_segments() {
    let dir = dir("not");
    let memory = SharedMemory::new("demo", Some(&dir)).unwrap();
    let error = |path: &Path| ShmReader::open(path).unwrap_err().to_string();
    let small = dir.join("small");
    fs::write(&small, [0; 100]).unwrap();
    assert_eq!(error(&small), format!("{}: not a segment of shared memory, too small", small.display()));
    let zeros = dir.join("zeros");
    fs::write(&zeros, vec![0; 4096]).unwrap();
    assert_eq!(error(&zeros), format!("{}: not a segment of shared memory", zeros.display()));
    let mut segment = memory.create("x", ShmKind::Symbols, 8).unwrap();
    let path = segment.path().to_owned();
    let wrong = |segment: &mut nodenative_shm::ShmSegment, change: &dyn Fn(&mut ShmHeader), why: &str| {
        let header = segment.header_mut();
        let saved = (header.layout, header.file_size, header.cache_line);
        change(header);
        assert_eq!(error(&path), format!("{}: {why}", path.display()));
        (header.layout, header.file_size, header.cache_line) = saved;
    };
    wrong(&mut segment, &|header| header.layout = 2, "layout 2 of shared memory, this program reads 1");
    wrong(&mut segment, &|header| header.file_size = 5, "size 4104, the header says 5");
    let line = CACHE_LINE / 2;
    let why = format!("written with cache lines of {line} bytes, this program uses {CACHE_LINE}");
    wrong(&mut segment, &|header| header.cache_line = line, &why);
    ShmReader::open(&path).unwrap();
    let missing = dir.join("missing");
    let error = ShmReader::open(&missing).unwrap_err();
    assert!(matches!(&error, ShmError::Io(e) if e.kind() == ErrorKind::NotFound), "{error:?}");
    assert!(error.to_string().starts_with(&format!("shared memory: can't open {}: ", missing.display())));
}

#[test]
fn mapped_files() {
    let dir = dir("mapped");
    let path = dir.join("file");
    let error = MappedFile::create(&path, 0).unwrap_err();
    assert_eq!(
        (error.kind(), error.to_string()),
        (ErrorKind::InvalidInput, format!("empty mapped file {}", path.display()))
    );
    let empty = dir.join("empty");
    fs::write(&empty, "").unwrap();
    let error = MappedFile::open(&empty).unwrap_err();
    assert!(
        error.to_string().starts_with(&format!("can't map an empty file {}", empty.display())),
        "{error}"
    );

    // A reader keeps the file that it maps, unchanged, when another replaces it
    let first = MappedFile::create(&path, 5000).unwrap();
    assert!(first.writable() && first.size() == 5000);
    // SAFETY: inside the 5000 bytes, which this test alone writes
    unsafe { first.data().add(4999).write(1) };
    let reader = MappedFile::open(&path).unwrap();
    assert!(!reader.writable() && reader.at_path());
    let second = MappedFile::create(&path, 100).unwrap();
    assert!(!reader.at_path() && !first.at_path() && second.at_path());
    // SAFETY: inside the 5000 bytes of the file that the reader maps
    assert_eq!(unsafe { reader.data().add(4999).read() }, 1);
    // The first goes without removing the second
    drop(first);
    assert!(second.at_path());
    let mut kept = second;
    kept.rename(dir.join("renamed")).unwrap();
    assert_eq!(kept.path(), dir.join("renamed"));
    assert!(kept.at_path() && !path.exists());
    kept.keep();
    drop(kept);
    assert_eq!(fs::metadata(dir.join("renamed")).unwrap().len(), 100);
    let error = MappedFile::open(&path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);
}
