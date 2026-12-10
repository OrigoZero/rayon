//! A process-wide observer of the jobs worker threads run.

use std::ptr;
use std::sync::atomic::{fence, AtomicPtr, Ordering};

/// Functions every worker thread of every thread pool calls around each job it
/// runs, installed with [`set_job_observer()`].
///
/// A worker calls `begin` just before it runs a job and `end` on the same
/// thread once the job returns, handing `end` the value `begin` returned. A
/// worker that waits inside a job (in [`join()`](crate::join), at the end of a
/// [`scope()`](crate::scope), in a broadcast) runs other jobs meanwhile, so the
/// calls nest: the `begin` and `end` of a job run during the wait come between
/// those of the job that waits.
///
/// Both run on the worker between two of its jobs, so each returns quickly and
/// never waits on work of a pool.
#[derive(Clone, Copy, Debug)]
pub struct JobObserver {
    /// Called on the worker thread just before it runs a job. The value it
    /// returns is handed to `end` for that job.
    pub begin: fn() -> u64,
    /// Called on the same worker thread once that job returns, with the value
    /// its `begin` returned.
    pub end: fn(u64),
}

static JOB_OBSERVER: AtomicPtr<JobObserver> = AtomicPtr::new(ptr::null_mut());

/// Installs `observer` for every worker thread of every thread pool in the
/// process, the global pool included, or removes the installed one with
/// `None`.
///
/// A job reports to the observer it began with: a job that is running when the
/// observer changes calls `end` on the observer whose `begin` it called. While
/// no observer is installed, a worker spends one relaxed atomic load per job.
pub fn set_job_observer(observer: Option<&'static JobObserver>) {
    let observer = observer.map_or(ptr::null_mut(), |observer| {
        observer as *const JobObserver as *mut JobObserver
    });
    JOB_OBSERVER.store(observer, Ordering::Release);
}

/// The observer installed now.
#[inline]
pub(super) fn current() -> Option<&'static JobObserver> {
    let observer = JOB_OBSERVER.load(Ordering::Relaxed);
    if observer.is_null() {
        return None;
    }
    // Pairs with the release store in `set_job_observer`, so the observer's
    // fields read as they were when it was installed.
    fence(Ordering::Acquire);
    // SAFETY: `set_job_observer` stores only null or a `&'static JobObserver`.
    Some(unsafe { &*observer })
}
