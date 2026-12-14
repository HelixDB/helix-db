use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use slatedb::Db;
use tokio::sync::{watch, Mutex, Notify};
use tokio::task::JoinHandle;

/// Single-flight coordinator that coalesces foreground WAL flush requests from
/// durable commits into at most one in-flight `Db::flush()` at a time.
///
/// The background worker holds a `Weak<Db>` so dropping a writer without
/// calling `close()` cannot retain storage, and `Drop` wakes the worker to
/// exit. Callers still await `await_durable_through` for the authoritative
/// `durable_seq` and `close_reason` boundary.
pub(crate) struct ForegroundWalFlusher {
    requested_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    shutdown: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ForegroundWalFlusher {
    pub(crate) fn start(db: &Arc<Db>) -> Self {
        let requested_seq = Arc::new(AtomicU64::new(0));
        let notify = Arc::new(Notify::new());
        let (shutdown, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run_flusher(
            Arc::downgrade(db),
            Arc::clone(&requested_seq),
            Arc::clone(&notify),
            shutdown_rx,
        ));
        Self {
            requested_seq,
            notify,
            shutdown,
            task: Mutex::new(Some(handle)),
        }
    }

    pub(crate) fn request_flush_through(&self, sequence: u64) {
        if sequence == 0 || *self.shutdown.borrow() {
            return;
        }
        let previous = self.requested_seq.fetch_max(sequence, Ordering::AcqRel);
        if sequence > previous {
            self.notify.notify_one();
        }
    }

    pub(crate) fn begin_shutdown(&self) {
        let _ = self.shutdown.send(true);
        self.notify.notify_one();
    }

    pub(crate) async fn join(&self) {
        let Some(handle) = self.task.lock().await.take() else {
            return;
        };
        let _ = handle.await;
    }
}

impl Drop for ForegroundWalFlusher {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        self.notify.notify_one();
    }
}

async fn run_flusher(
    weak_db: Weak<Db>,
    requested_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut completed_target = 0_u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let Some(db) = weak_db.upgrade() else {
            break;
        };
        let status = db.status();
        if status.close_reason.is_some() {
            break;
        }
        let target = requested_seq.load(Ordering::Acquire);
        if target > completed_target && target > status.durable_seq {
            let flush_result = tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                result = db.flush() => result,
            };
            completed_target = target;
            if flush_result.is_err() && db.status().close_reason.is_some() {
                break;
            }
            continue;
        }
        drop(db);

        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if *shutdown.borrow() {
            break;
        }
        let Some(db) = weak_db.upgrade() else {
            break;
        };
        let status = db.status();
        if status.close_reason.is_some() {
            break;
        }
        let target = requested_seq.load(Ordering::Acquire);
        if target > completed_target && target > status.durable_seq {
            continue;
        }
        drop(db);

        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            () = notified => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use slatedb::config::WriteOptions;
    use slatedb::object_store::ObjectStore;
    use slatedb::Db;

    use super::ForegroundWalFlusher;
    use crate::search::vector::gated_wal::{GatedWalStore, WalUploads};

    #[tokio::test]
    async fn dropping_flusher_cancels_stalled_flush_and_releases_db() {
        let gate = Arc::new(GatedWalStore::new());
        let settings = slatedb::Settings {
            flush_interval: None,
            ..Default::default()
        };
        let db = Arc::new(
            Db::builder(
                "flusher-drop-releases-db",
                Arc::clone(&gate) as Arc<dyn ObjectStore>,
            )
            .with_settings(settings)
            .build()
            .await
            .unwrap(),
        );

        gate.uploads.send_replace(WalUploads::Held);
        let handle = db
            .put_with_options(
                b"k",
                b"v",
                &Default::default(),
                &WriteOptions {
                    await_durable: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let flusher = ForegroundWalFlusher::start(&db);
        flusher.request_flush_through(handle.seqnum());

        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&db) < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("flusher upgrades Weak<Db> while stalled inside db.flush()");

        let weak_db = Arc::downgrade(&db);
        drop(flusher);
        drop(db);

        tokio::time::timeout(Duration::from_secs(5), async {
            while weak_db.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("dropping flusher cancels stalled db.flush() and releases Arc<Db>");
    }
}
