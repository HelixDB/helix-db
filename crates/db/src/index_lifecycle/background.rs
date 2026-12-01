//! Low-priority CPU pool for index maintenance.
//!
//! Building text and substring splits for queued writes and index builds,
//! and merging splits, is background work: it must not take the CPU the
//! requests that queue it need. It runs here, on a process-wide pool of one
//! thread per available core whose threads run at nice [`NICE`] on Linux:
//! idle cores run it at full speed, and a core with request work runs the
//! requests first. Threads a job starts (Tantivy's writer and merge threads)
//! inherit that priority.
//!
//! Contract:
//!
//! - [`run`] returns the job's value, or an error when the job panicked; a
//!   panic neither aborts the process nor stops the pool.
//! - Jobs start in submission order, at most one per available core at a
//!   time, so background work never oversubscribes the CPU.
//! - Elsewhere than Linux the threads keep the default priority.

use std::num::NonZeroUsize;
use std::sync::OnceLock;

use crate::error::HelixDbError;

/// Nice value of the pool's threads on Linux: a busy core gives them about a
/// tenth of the time it gives a default-priority thread, so maintenance
/// still progresses while requests saturate the CPU.
pub(crate) const NICE: i32 = 10;

fn pool() -> &'static rayon::ThreadPool {
    static POOL: OnceLock<rayon::ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(std::thread::available_parallelism().map_or(1, NonZeroUsize::get))
            .thread_name(|index| format!("helix-index-{index}"))
            .start_handler(|_| lower_priority())
            .build()
            .expect("the index maintenance pool starts its threads")
    })
}

#[cfg(target_os = "linux")]
fn lower_priority() {
    // Linux keeps the nice value per thread; `who` names this thread.
    // SAFETY: gettid has no preconditions.
    let thread = libc::id_t::try_from(unsafe { libc::gettid() })
        .expect("a thread id is positive");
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

/// Runs `job` on the maintenance pool and returns its value.
pub(crate) async fn run<R: Send + 'static>(
    job: impl FnOnce() -> R + Send + 'static,
) -> Result<R, HelixDbError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    pool().spawn_fifo(move || {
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
        assert_eq!(run(|| 2 + 2).await.unwrap(), 4);
        let Err(HelixDbError::InvariantViolation(message)) =
            run(|| -> u8 { panic!("boom") }).await
        else {
            panic!("a panicking job is an invariant violation");
        };
        assert!(message.contains("boom"), "{message}");
        // The pool keeps serving after a panic.
        assert_eq!(run(|| "still").await.unwrap(), "still");
    }

    #[tokio::test]
    async fn jobs_run_on_pool_threads_at_the_maintenance_priority() {
        let (name, nice) = run(|| {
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
        assert!(name.is_some_and(|name| name.starts_with("helix-index-")));
        #[cfg(target_os = "linux")]
        assert_eq!(nice, Some(NICE));
        #[cfg(not(target_os = "linux"))]
        assert_eq!(nice, None);
        // A thread the job starts inherits the priority.
        #[cfg(target_os = "linux")]
        {
            let child = run(|| {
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
