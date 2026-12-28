use rayon_core::{ThreadBuilder, ThreadPoolBuilder};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::Mutex;
use std::time::Duration;

fn sum(range: std::ops::Range<u64>) -> u64 {
    if range.end - range.start <= 64 {
        return range.sum();
    }
    let mid = range.start + (range.end - range.start) / 2;
    let (a, b) = rayon_core::join(|| sum(range.start..mid), || sum(mid..range.end));
    a + b
}

#[test]
#[cfg_attr(any(target_os = "emscripten", target_family = "wasm"), ignore)]
fn the_pool_works_before_its_threads_run_and_takes_them_as_they_come() {
    static HELD: Mutex<Vec<ThreadBuilder>> = Mutex::new(Vec::new());
    ThreadPoolBuilder::new()
        .num_threads(3)
        .use_current_thread()
        .spawn_handler(|thread| {
            HELD.lock().unwrap().push(thread);
            Ok(())
        })
        .build_global_without_waiting()
        .unwrap();
    assert_eq!(HELD.lock().unwrap().len(), 2, "both threads are held, neither runs");
    assert_eq!(rayon_core::current_num_threads(), 3);

    // The calling thread is all of the pool that runs.
    static SPAWNED: AtomicUsize = AtomicUsize::new(0);
    for _ in 0..2 {
        assert_eq!(sum(0..10_000), 49_995_000);
        rayon_core::scope(|s| {
            for _ in 0..100 {
                s.spawn(|_| {
                    assert_eq!(rayon_core::current_thread_index(), Some(0));
                    SPAWNED.fetch_add(1, Ordering::Relaxed);
                });
            }
        });
    }
    assert_eq!(SPAWNED.load(Ordering::Relaxed), 200);

    // Work from outside the pool runs once a held thread does.
    let (done, answer) = channel();
    std::thread::spawn(move || done.send(sum(0..1_000)).unwrap());
    assert!(answer.recv_timeout(Duration::from_millis(50)).is_err());
    let held = std::mem::take(&mut *HELD.lock().unwrap());
    for thread in held {
        std::thread::spawn(move || thread.run());
    }
    assert_eq!(answer.recv_timeout(Duration::from_secs(60)), Ok(499_500));

    // Both threads and the calling one meet here.
    let barrier = std::sync::Barrier::new(3);
    rayon_core::scope(|s| {
        s.spawn_broadcast(|_, _| {
            barrier.wait();
        });
    });
    assert_eq!(sum(0..10_000), 49_995_000);
}
