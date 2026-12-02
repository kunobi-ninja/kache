//! Scheduler helpers for tests that hold permit slots the way a compile does
//! and watch what other processes hold and wait for.

use std::fs;
use std::ops::Range;
use std::path::Path;
#[cfg(unix)]
use std::process::Child;

/// The permit pool size kache uses on this machine.
#[allow(dead_code)]
pub fn pool() -> u32 {
    std::thread::available_parallelism().map_or(1, |n| n.get() as u32)
}

/// How many of those slots tests can take: the ones above the compile reserve.
#[allow(dead_code)]
pub fn test_slots() -> u32 {
    pool() - (pool() / 4).max(1)
}

/// Whether the pool has a test slot, with a note on a machine where it has
/// none.
#[allow(dead_code)]
pub fn has_test_slots(test: &str) -> bool {
    let has = test_slots() > 0;
    if !has {
        eprintln!("skipping {test}: a one-slot pool");
    }
    has
}

/// Lock every permit slot file in `range` that is free, as a compile would.
#[allow(dead_code)]
pub fn lock_slots(cache: &Path, range: Range<u32>) -> Vec<fs::File> {
    let permits = cache.join("scheduler/permits");
    fs::create_dir_all(&permits).unwrap();
    range
        .filter_map(|index| {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(permits.join(index.to_string()))
                .unwrap();
            file.try_lock().ok().map(|()| file)
        })
        .collect()
}

/// How many permit slots in `range` another process holds.
#[allow(dead_code)]
pub fn held_permits(cache: &Path, range: Range<u32>) -> usize {
    range
        .filter(|index| {
            let path = cache.join("scheduler/permits").join(index.to_string());
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .is_ok_and(|file| matches!(file.try_lock(), Err(fs::TryLockError::WouldBlock)))
        })
        .count()
}

/// Wait until `count` requests are queued for slots while `child` runs.
#[cfg(unix)]
#[allow(dead_code)]
pub fn wait_until_queued(cache: &Path, count: usize, child: &mut Child) {
    let queue = cache.join("scheduler/queue");
    super::process::wait_until(child, &format!("{count} requests queued"), || {
        fs::read_dir(&queue).map_or(0, Iterator::count) >= count
    });
}
