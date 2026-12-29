//! The pages of a new segment are the process's from its creation: the engine's first writes don't fault. Alone in its
//! file, so that no other test faults pages of the process meanwhile.

#![cfg(unix)]

use nodenative_shm::MappedFile;

/// The faults that the system served without reading a file: a page given to the process, or made writable again
fn minor_faults() -> i64 {
    // SAFETY: zeros are a valid rusage, which getrusage fills
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: a valid pointer, to a struct of the right type
    assert_eq!(unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) }, 0);
    usage.ru_minflt as i64
}

/// On macOS, a file closed after its pages were written has them written back, clean: each faulted again at its first
/// write
#[test]
fn writes_into_a_new_file_dont_fault() {
    let dir = std::env::temp_dir().join(format!("nn-shm-pages-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    const PAGES: usize = 1024;
    let file = MappedFile::create(dir.join("file"), (PAGES * 4096) as u64).unwrap();
    let data = file.data();
    let before = minor_faults();
    for page in 0..PAGES {
        // SAFETY: inside the mapping, which only this test writes
        unsafe { data.add(page * 4096 + 64).write_volatile(1) };
    }
    let faults = minor_faults() - before;
    assert!(faults < PAGES as i64 / 8, "{faults} faults for {PAGES} pages");
    drop(file);
    std::fs::remove_dir_all(&dir).unwrap();
}
