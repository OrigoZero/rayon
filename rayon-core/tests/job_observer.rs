//! `set_job_observer`: a worker reports every job it runs, the jobs it runs
//! while it waits inside another job nest inside that job, and nothing is
//! reported while no observer is installed.

use rayon_core::{set_job_observer, JobObserver, ThreadPool, ThreadPoolBuilder};
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::Mutex;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Begin {
        thread: String,
        token: u64,
        depth: usize,
    },
    End {
        thread: String,
        token: u64,
        depth: usize,
        /// The token of the innermost job this thread had begun and not ended.
        innermost: Option<u64>,
    },
}

static EVENTS: Mutex<Vec<Event>> = Mutex::new(Vec::new());
static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static OPEN: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

fn thread_name() -> String {
    std::thread::current().name().unwrap_or("").to_string()
}

fn begin() -> u64 {
    let token = NEXT_TOKEN.fetch_add(1, Ordering::Relaxed);
    let depth = OPEN.with(|open| {
        let mut open = open.borrow_mut();
        open.push(token);
        open.len()
    });
    EVENTS.lock().unwrap().push(Event::Begin {
        thread: thread_name(),
        token,
        depth,
    });
    token
}

fn end(token: u64) {
    let (depth, innermost) = OPEN.with(|open| {
        let mut open = open.borrow_mut();
        let depth = open.len();
        (depth, open.pop())
    });
    EVENTS.lock().unwrap().push(Event::End {
        thread: thread_name(),
        token,
        depth,
        innermost,
    });
}

static OBSERVER: JobObserver = JobObserver { begin, end };

/// Runs `work` on a pool of `threads` workers named `<name>-<index>`, then
/// drops the pool and waits until every worker has exited, so every job's
/// `end` is in `EVENTS`. Returns the events of that pool's workers.
fn on_pool(name: &'static str, threads: usize, work: impl FnOnce(&ThreadPool)) -> Vec<Event> {
    let (exited, exits) = mpsc::channel();
    let pool = ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(move |index| format!("{name}-{index}"))
        .exit_handler(move |_| exited.send(()).unwrap())
        .build()
        .unwrap();
    work(&pool);
    drop(pool);
    for _ in 0..threads {
        exits.recv().unwrap();
    }
    let prefix = format!("{name}-");
    EVENTS
        .lock()
        .unwrap()
        .iter()
        .filter(|event| match event {
            Event::Begin { thread, .. } | Event::End { thread, .. } => thread.starts_with(&prefix),
        })
        .cloned()
        .collect()
}

fn begin_event(thread: &str, token: u64, depth: usize) -> Event {
    Event::Begin {
        thread: thread.to_string(),
        token,
        depth,
    }
}

fn end_event(thread: &str, token: u64, depth: usize) -> Event {
    Event::End {
        thread: thread.to_string(),
        token,
        depth,
        innermost: Some(token),
    }
}

fn token_of(event: &Event) -> u64 {
    match event {
        Event::Begin { token, .. } | Event::End { token, .. } => *token,
    }
}

#[test]
#[cfg_attr(any(target_os = "emscripten", target_family = "wasm"), ignore)]
fn a_worker_reports_each_job_it_runs_and_nests_the_jobs_it_runs_while_waiting() {
    // Nothing is reported before an observer is installed.
    let unobserved = on_pool("unobserved", 2, |pool| {
        pool.install(|| rayon_core::join(|| (), || ()));
        pool.broadcast(|_| ());
    });
    assert_eq!(unobserved, Vec::new());

    set_job_observer(Some(&OBSERVER));

    // One worker: `install` runs as one job, and the three tasks its scope
    // spawns run on the same worker while it waits at the end of the scope,
    // each nested inside the `install` job.
    let ran = AtomicUsize::new(0);
    let nested = on_pool("nested", 1, |pool| {
        pool.install(|| {
            rayon_core::scope(|s| {
                for _ in 0..3 {
                    s.spawn(|_| {
                        ran.fetch_add(1, Ordering::Relaxed);
                    });
                }
            })
        });
    });
    assert_eq!(ran.load(Ordering::Relaxed), 3);
    assert_eq!(nested.len(), 8, "{nested:#?}");
    let outer = token_of(&nested[0]);
    let mut expected = vec![begin_event("nested-0", outer, 1)];
    for task in 0..3 {
        let token = token_of(&nested[1 + task * 2]);
        expected.push(begin_event("nested-0", token, 2));
        expected.push(end_event("nested-0", token, 2));
    }
    expected.push(end_event("nested-0", outer, 1));
    assert_eq!(nested, expected);

    // Four workers: a broadcast runs one job on each worker.
    let broadcast = on_pool("broadcast", 4, |pool| {
        pool.broadcast(|_| ());
    });
    for index in 0..4 {
        let thread = format!("broadcast-{index}");
        let events: Vec<_> = broadcast
            .iter()
            .filter(|event| match event {
                Event::Begin { thread: t, .. } | Event::End { thread: t, .. } => *t == thread,
            })
            .cloned()
            .collect();
        assert_eq!(events.len(), 2, "{thread}: {events:#?}");
        let token = token_of(&events[0]);
        assert_eq!(
            events,
            vec![begin_event(&thread, token, 1), end_event(&thread, token, 1)]
        );
    }

    // Removing the observer stops the reports.
    set_job_observer(None);
    let removed = on_pool("removed", 2, |pool| {
        pool.install(|| rayon_core::join(|| (), || ()));
        pool.broadcast(|_| ());
    });
    assert_eq!(removed, Vec::new());
}
