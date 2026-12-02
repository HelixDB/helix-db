//! Low-priority CPU pools for index maintenance.
//!
//! Building text and substring splits for queued writes and index builds,
//! and merging splits, is background work: it must not take the CPU the
//! requests that queue it need. It runs here, on process-wide pools of one
//! thread per available core whose threads run at nice [`NICE`] on Linux:
//! idle cores run it at full speed, and a core with request work runs the
//! requests first. Threads a job starts (Tantivy's writer and merge threads)
//! inherit that priority.
//!
//! Builds and merges have a pool each ([`Work`]): a merge of up to 256 MiB
//! runs for seconds, and on a small host it would otherwise hold back the
//! builds publication waits for.
//!
//! Contract:
//!
//! - [`run`] returns the job's value, or an error when the job panicked; a
//!   panic neither aborts the process nor stops the pool.
//! - Each pool queues its jobs first in, first out, and runs at most one per
//!   available core at a time.
//! - Elsewhere than Linux the threads keep the default priority.

use std::num::NonZeroUsize;
use std::sync::OnceLock;

use crate::error::HelixDbError;

/// Nice value of the pools' threads on Linux, the lowest: a busy core gives
/// them about a seventieth of the time it gives a default-priority thread.
///
/// On a 2 vCPU bench host, nice 10 still added 56% to the p95 of edge
/// writes while a bulk load's backlog published; nice 19 added none, and the
/// backlog published as fast once the writes stopped. While requests
/// saturate the CPU, maintenance waits for idle time; a backlog that grows
/// meanwhile is bounded by the operation queue's admission limits.
pub(crate) const NICE: i32 = 19;

/// What a maintenance job does, which picks its pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Work {
    /// Builds a split from documents: publication epochs and index builds.
    Build,
    /// Reads or merges existing splits: compaction.
    Merge,
}

impl Work {
    fn pool(self) -> &'static rayon::ThreadPool {
        static BUILD: OnceLock<rayon::ThreadPool> = const { OnceLock::new() };
        static MERGE: OnceLock<rayon::ThreadPool> = const { OnceLock::new() };
        let (pool, name) = match self {
            Self::Build => (&BUILD, "helix-index-build"),
            Self::Merge => (&MERGE, "helix-index-merge"),
        };
        pool.get_or_init(|| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(std::thread::available_parallelism().map_or(1, NonZeroUsize::get))
                .thread_name(move |index| format!("{name}-{index}"))
                .start_handler(|_| lower_priority())
                .build()
                .expect("an index maintenance pool starts its threads")
        })
    }
}

#[cfg(target_os = "linux")]
fn lower_priority() {
    // Linux keeps the nice value per thread; `who` names this thread.
    // SAFETY: gettid has no preconditions.
    let thread = libc::id_t::try_from(unsafe { libc::gettid() }).expect("a thread id is positive");
    // SAFETY: setpriority only reads its arguments.
    if unsafe { libc::setpriority(libc::PRIO_PROCESS, thread, NICE) } != 0 {
        tracing::warn!(
            error = %std::io::Error::last_os_error(),
            "index maintenance threads keep the default priority"
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn lower_priority() {}

/// Runs `job` on the pool of `work` and returns its value.
pub(crate) async fn run<R: Send + 'static>(
    work: Work,
    job: impl FnOnce() -> R + Send + 'static,
) -> Result<R, HelixDbError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    work.pool().spawn_fifo(move || {
        // The receiver may be gone when the caller was cancelled; the value
        // is dropped then, as a blocking task's would be.
        let _ = sender.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)));
    });
    receiver
        .await
        .map_err(|_| {
            HelixDbError::InvariantViolation("an index maintenance job was dropped".to_string())
        })?
        .map_err(|panic| {
            let message = panic
                .downcast_ref::<&str>()
                .map(|message| (*message).to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            HelixDbError::InvariantViolation(format!(
                "an index maintenance job panicked: {message}"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn jobs_return_their_value_and_a_panic_is_an_error() {
        assert_eq!(run(Work::Build, || 2 + 2).await.unwrap(), 4);
        let Err(HelixDbError::InvariantViolation(message)) =
            run(Work::Merge, || -> u8 { panic!("boom") }).await
        else {
            panic!("a panicking job is an invariant violation");
        };
        assert!(message.contains("boom"), "{message}");
        // The pool keeps serving after a panic.
        assert_eq!(run(Work::Merge, || "still").await.unwrap(), "still");
    }

    #[tokio::test]
    async fn jobs_run_on_their_pool_at_the_maintenance_priority() {
        for (work, prefix) in [
            (Work::Build, "helix-index-build-"),
            (Work::Merge, "helix-index-merge-"),
        ] {
            let (name, nice) = run(work, || {
                let name = std::thread::current().name().map(str::to_string);
                #[cfg(target_os = "linux")]
                let nice = {
                    // SAFETY: gettid has no preconditions; getpriority only
                    // reads its arguments.
                    let thread = libc::id_t::try_from(unsafe { libc::gettid() }).unwrap();
                    Some(unsafe { libc::getpriority(libc::PRIO_PROCESS, thread) })
                };
                #[cfg(not(target_os = "linux"))]
                let nice = None::<i32>;
                (name, nice)
            })
            .await
            .unwrap();
            assert!(
                name.is_some_and(|name| name.starts_with(prefix)),
                "{work:?}"
            );
            #[cfg(target_os = "linux")]
            assert_eq!(nice, Some(NICE));
            #[cfg(not(target_os = "linux"))]
            assert_eq!(nice, None);
            // A thread the job starts inherits the priority.
            #[cfg(target_os = "linux")]
            {
                let child = run(work, || {
                    std::thread::spawn(|| {
                        // SAFETY: as above.
                        let thread = libc::id_t::try_from(unsafe { libc::gettid() }).unwrap();
                        unsafe { libc::getpriority(libc::PRIO_PROCESS, thread) }
                    })
                    .join()
                    .unwrap()
                })
                .await
                .unwrap();
                assert_eq!(child, NICE);
            }
        }
    }

    /// Merges occupying every merge thread leave builds running.
    #[tokio::test]
    async fn a_busy_merge_pool_never_holds_back_a_build() {
        let threads = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        let (release, held) = std::sync::mpsc::channel::<()>();
        let held = std::sync::Arc::new(std::sync::Mutex::new(held));
        let (started, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
        let merges = (0..threads)
            .map(|_| {
                let held = std::sync::Arc::clone(&held);
                let started = started.clone();
                tokio::spawn(run(Work::Merge, move || {
                    started.send(()).unwrap();
                    held.lock().unwrap().recv().unwrap();
                }))
            })
            .collect::<Vec<_>>();
        // Every merge thread is taken before the build is submitted: one
        // merge waits on the receiver, the others on its lock.
        for _ in 0..threads {
            started_rx.recv().await.unwrap();
        }
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(10), run(Work::Build, || 7))
                .await
                .expect("a build runs while every merge thread is busy")
                .unwrap(),
            7
        );
        (0..threads).for_each(|_| release.send(()).unwrap());
        for merge in merges {
            merge.await.unwrap().unwrap();
        }
    }
}
