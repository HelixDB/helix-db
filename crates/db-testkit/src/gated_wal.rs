//! An object store whose WAL uploads a test holds, fails, and counts.
//!
//! Every other path passes through, so a writer opens normally and a test
//! decides exactly when, and whether, a commit reaches durable storage.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use tokio::sync::watch;

/// In-memory object store with test control over WAL uploads.
///
/// ```
/// use helix_db_testkit::gated_wal::GatedWalStore;
///
/// let store = GatedWalStore::default();
/// store.hold();
/// store.release();
/// assert_eq!(store.uploads(), 0);
/// ```
#[derive(Debug)]
pub struct GatedWalStore {
    inner: Arc<InMemory>,
    held: watch::Sender<bool>,
    failing: AtomicBool,
    uploads: AtomicUsize,
}

impl Default for GatedWalStore {
    fn default() -> Self {
        Self::from_memory(InMemory::new())
    }
}

impl GatedWalStore {
    /// A store over `memory`'s objects whose WAL uploads pass through.
    ///
    /// ```
    /// use helix_db_testkit::gated_wal::GatedWalStore;
    /// use object_store::memory::InMemory;
    ///
    /// let store = GatedWalStore::from_memory(InMemory::new());
    /// assert_eq!(store.uploads(), 0);
    /// ```
    pub fn from_memory(memory: InMemory) -> Self {
        Self {
            inner: Arc::new(memory),
            held: watch::Sender::new(false),
            failing: AtomicBool::new(false),
            uploads: AtomicUsize::new(0),
        }
    }

    /// The same objects as a restarted process sees them, with WAL uploads
    /// passing through and none counted.
    ///
    /// Uploads this store holds never land, so a database it served loses
    /// its WAL tail as a crash would.
    ///
    /// ```
    /// use helix_db_testkit::gated_wal::GatedWalStore;
    ///
    /// let crashed = GatedWalStore::default();
    /// crashed.hold();
    /// let restarted = crashed.restarted();
    /// assert_eq!(restarted.uploads(), 0);
    /// ```
    pub fn restarted(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            held: watch::Sender::new(false),
            failing: AtomicBool::new(false),
            uploads: AtomicUsize::new(0),
        }
    }

    /// Makes WAL uploads wait until [`Self::release`] or [`Self::fail`].
    pub fn hold(&self) {
        self.held.send_replace(true);
    }

    /// Lets held and later WAL uploads proceed.
    pub fn release(&self) {
        self.held.send_replace(false);
    }

    /// Waits until [`Self::hold`] is in effect, for a test whose uploads
    /// another task holds.
    pub async fn wait_held(&self) {
        self.held
            .subscribe()
            .wait_for(|held| *held)
            .await
            .expect("the store owns the sender");
    }

    /// Fails held and later WAL uploads, which closes the writer as a crash
    /// would stop it: nothing it has not uploaded reaches storage.
    pub fn fail(&self) {
        self.failing.store(true, Ordering::SeqCst);
        self.release();
    }

    /// Restores WAL uploads for the next writer.
    pub fn recover(&self) {
        self.failing.store(false, Ordering::SeqCst);
    }

    /// How many WAL uploads have reached storage.
    pub fn uploads(&self) -> usize {
        self.uploads.load(Ordering::SeqCst)
    }
}

impl fmt::Display for GatedWalStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("gated-wal-memory")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedWalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        if location.as_ref().contains("/wal/") {
            self.held
                .subscribe()
                .wait_for(|held| !held)
                .await
                .expect("the store owns the sender");
            if self.failing.load(Ordering::SeqCst) {
                // SlateDB retries transient errors, but not this one.
                return Err(object_store::Error::NotImplemented {
                    operation: "put".to_string(),
                    implementer: self.to_string(),
                });
            }
            self.uploads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use object_store::ObjectStoreExt;

    use super::*;

    /// A restarted store reads what landed and uploads freely, while the
    /// upload its predecessor holds never lands.
    #[tokio::test]
    async fn a_restarted_store_shares_objects_and_drops_the_held_tail() {
        let memory = InMemory::new();
        memory
            .put(&Path::from("db/wal/1"), PutPayload::from_static(b"durable"))
            .await
            .unwrap();
        let crashed = GatedWalStore::from_memory(memory);
        assert_eq!(crashed.uploads(), 0);

        let mut held = Box::pin(crashed.wait_held());
        assert!(futures::poll!(&mut held).is_pending());
        crashed.hold();
        held.await;
        let lost = Path::from("db/wal/2");
        let mut tail = Box::pin(crashed.put(&lost, PutPayload::from_static(b"tail")));
        assert!(futures::poll!(&mut tail).is_pending());

        let restarted = crashed.restarted();
        restarted
            .put(&Path::from("db/wal/3"), PutPayload::from_static(b"next"))
            .await
            .unwrap();
        assert_eq!((crashed.uploads(), restarted.uploads()), (0, 1));
        assert!(restarted.get(&Path::from("db/wal/1")).await.is_ok());
        assert!(crashed.get(&Path::from("db/wal/3")).await.is_ok());
        assert!(futures::poll!(&mut tail).is_pending());
        assert!(matches!(
            restarted.get(&lost).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
}
