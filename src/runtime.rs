//! The async/sync bridge.
//!
//! Tantivy's [`Directory`](tantivy::directory::Directory) trait is synchronous;
//! SlateDB's API is asynchronous. [`SlateRuntime`] owns a multi-threaded tokio
//! runtime running on its own OS thread. Synchronous directory methods dispatch
//! futures onto it and block on a plain [`std::sync::mpsc`] channel.
//!
//! This works from any caller — ordinary synchronous code, Tantivy's own merge
//! threads, or inside a user's `#[tokio::main]` — because the calling thread only
//! ever parks on a channel (which never panics and needs no async context) while
//! the future runs on *this* runtime's worker threads.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread;
use std::time::Duration;

use slatedb::object_store::ObjectStore;
use slatedb::object_store::path::Path as ObjectStorePath;
use slatedb::{Db, Settings};
use tokio::runtime::{Builder, Handle};

use crate::error::{bridge_io, slate_io};

/// How long the backend thread waits for SlateDB background tasks to wind down.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// What the backend thread sends back once the database is open (or fails to).
type Ready = io::Result<(Handle, Arc<Db>)>;

/// A multi-threaded tokio runtime on a dedicated OS thread, owning the SlateDB [`Db`].
pub(crate) struct SlateRuntime {
    handle: Handle,
    shutdown: SyncSender<()>,
}

impl SlateRuntime {
    /// Spawn the backend thread, open the database on it, and return a handle to
    /// the runtime together with the opened [`Db`].
    pub(crate) fn start(
        store: Arc<dyn ObjectStore>,
        path: String,
        settings: Option<Settings>,
    ) -> io::Result<(SlateRuntime, Arc<Db>)> {
        let (ready_tx, ready_rx) = sync_channel::<Ready>(1);
        let (shutdown_tx, shutdown_rx) = sync_channel::<()>(1);

        thread::Builder::new()
            .name("slatedb-search-runtime".into())
            .spawn(move || backend_main(store, path, settings, ready_tx, shutdown_rx))
            .map_err(|e| bridge_io(&format!("failed to spawn backend thread: {e}")))?;

        match ready_rx.recv() {
            Ok(Ok((handle, db))) => Ok((SlateRuntime { handle, shutdown: shutdown_tx }, db)),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(bridge_io("backend thread exited before the database opened")),
        }
    }

    /// Run `fut` to completion on the backend runtime, blocking the calling thread.
    pub(crate) fn block_on<F, T>(&self, fut: F) -> io::Result<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = sync_channel::<T>(1);
        self.handle.spawn(async move {
            let _ = tx.send(fut.await);
        });
        rx.recv()
            .map_err(|_| bridge_io("backend task did not complete (worker panicked or runtime stopped)"))
    }

    /// Like [`block_on`](Self::block_on), flattening a SlateDB result into an [`io::Error`].
    pub(crate) fn run<F, T>(&self, fut: F) -> io::Result<T>
    where
        F: Future<Output = Result<T, slatedb::Error>> + Send + 'static,
        T: Send + 'static,
    {
        match self.block_on(fut)? {
            Ok(value) => Ok(value),
            Err(err) => Err(slate_io(err)),
        }
    }
}

impl Drop for SlateRuntime {
    fn drop(&mut self) {
        // Signal the backend thread, then detach. We never join: the dropping
        // thread may be a worker of the caller's own runtime, and a committed
        // index is already durable (commit calls `sync_directory`), so a
        // backgrounded `close()` loses no data.
        let _ = self.shutdown.send(());
    }
}

/// Body of the dedicated backend thread: build the runtime, open the database,
/// serve work, and shut down cleanly on signal.
fn backend_main(
    store: Arc<dyn ObjectStore>,
    path: String,
    settings: Option<Settings>,
    ready_tx: SyncSender<Ready>,
    shutdown_rx: Receiver<()>,
) {
    let runtime = match Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            let _ = ready_tx.send(Err(bridge_io(&format!("failed to build tokio runtime: {e}"))));
            return;
        }
    };

    let handle = runtime.handle().clone();
    let opened = runtime.block_on(async {
        let mut builder = Db::builder(ObjectStorePath::from(path.as_str()), store);
        if let Some(settings) = settings {
            builder = builder.with_settings(settings);
        }
        builder.build().await
    });

    let db = match opened {
        Ok(db) => Arc::new(db),
        Err(e) => {
            let _ = ready_tx.send(Err(slate_io(e)));
            // `runtime` drops here, on this thread, in a synchronous context.
            return;
        }
    };

    if ready_tx.send(Ok((handle, Arc::clone(&db)))).is_err() {
        // The caller gave up before we finished opening; nothing more to do.
        return;
    }
    drop(ready_tx);

    // Park (synchronously) until the directory is dropped. The runtime's worker
    // threads keep serving `block_on` work while this owner thread sleeps here.
    let _ = shutdown_rx.recv();
    let _ = runtime.block_on(db.close());

    // Every `block_on` above has fully returned, so shutting the runtime down
    // here happens in a synchronous context and cannot panic.
    runtime.shutdown_timeout(SHUTDOWN_GRACE);
}
