//! Runtime-agnostic [`CqReactor`] trait decoupling Sluice's `CompletionQueue`
//! wake/drain loop from any single async runtime (`tokio`, `async-io`/`smol`,
//! `compio`, or custom executors), with zero mandatory third-party dependencies.
//!
//! ## Platform Wake Contract
//! - **Unix** (`#[cfg(unix)]`): A wake fd (`eventfd` on Linux, self-pipe on
//!   macOS/BSD) is registered **once** via [`CqReactor::register_fd`] returning
//!   a persistent [`ReactorWakeFd`] handle (zero per-wake `epoll_ctl(ADD/DEL)`
//!   or `AsyncFd` recreation).
//! - **Windows / non-Unix** (`#[cfg(not(unix))]`): `CompletionQueue::wake_fn`
//!   signals an in-process non-blocking wakeup (loopback UDP datagram on Windows
//!   or runtime-native `Notify`), and the driver schedules the drain loop via
//!   [`CqReactor::spawn_drain`] without POSIX file descriptors.
//!
//! ## Bridging `async-io` / `compio` / Custom Executors
//! External runtimes implement [`CqReactor`] (and [`ReactorWakeFd`] on Unix +
//! [`ReactorTaskHandle`]) directly with no extra dependencies required in
//! `sluice`:
//! - `async-io` / `smol`: wrap `async_io::Async<BorrowedFd>` in a
//!   [`ReactorWakeFd`] whose `wait_readable` awaits `Async::readable().await`,
//!   and spawn the drain future via `async_executor::Executor::spawn`.
//! - `compio`: bridge via `compio::runtime::spawn` and a wake fd / driver
//!   readiness handle implementing [`ReactorWakeFd`].

use core::future::Future;
use core::pin::Pin;
#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::unix::io::RawFd;
use std::sync::Arc;

/// Persistent registered OS wake file descriptor handle (registered once at
/// driver creation, reused across every CQ wakeup with zero `epoll_ctl` churn).
#[cfg(unix)]
pub trait ReactorWakeFd: Send + Sync + 'static {
    /// Awaits readability of the registered fd and clears reactor readiness
    /// before returning (Dekker clear-before-drain discipline).
    fn wait_readable<'a>(&'a self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;

    /// Optional zero-allocation direct poll fast path.
    ///
    /// Returning `Some(poll)` avoids per-wakeup `Box::pin` heap allocation in
    /// the CQ drain loop. Implementations that override this method MUST clear
    /// reactor readiness before returning `Some(Poll::Ready(Ok(())))`.
    /// The default implementation returns `None`, falling back to
    /// [`Self::wait_readable`].
    fn poll_readable(
        &self,
        _cx: &mut core::task::Context<'_>,
    ) -> Option<core::task::Poll<io::Result<()>>> {
        None
    }
}

/// Opaque handle to a background CQ drain task spawned by a [`CqReactor`].
pub trait ReactorTaskHandle: Send + 'static {
    /// Gracefully awaits completion of the spawned drain task.
    fn join(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    /// Non-blocking abort invoked from `Drop` if `close().await` was not called.
    fn abort_now(&mut self);
}

/// Runtime-agnostic wake + task-spawning abstraction for Sluice's `CompletionQueue`.
///
/// Implementing [`CqReactor`] allows any async executor (`tokio`, `async-io` /
/// `smol`, `compio`, `monoio`, or an embedded event loop) to drive Sluice's
/// lock-free `CqSlabInner` without adding mandatory runtime dependencies to
/// `sluice`.
pub trait CqReactor: Send + Sync + 'static {
    /// Registers an OS wake file descriptor (`eventfd` on Linux, self-pipe on
    /// macOS/BSD) **once** and returns a persistent [`ReactorWakeFd`] handle.
    #[cfg(unix)]
    fn register_fd(&self, fd: RawFd) -> io::Result<Box<dyn ReactorWakeFd>>;

    /// Spawns the single-consumer CQ drain loop on the underlying runtime.
    fn spawn_drain(
        &self,
        fut: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Box<dyn ReactorTaskHandle>;
}

/// Shared boxed reactor handle used by runtime-agnostic CQ drivers.
pub type SharedReactor = Arc<dyn CqReactor>;

/* --------------------------------------------------------------------------
 * Thread-per-core `!Send` Local Reactor Traits (`LocalCqReactor`)
 * -------------------------------------------------------------------------- */

/// Thread-local (`!Send`) persistent wake file descriptor handle for
/// thread-per-core runtimes (`compio`, `monoio`, `glommio`, or custom
/// single-threaded `poll`/`epoll`/`kqueue` loops).
///
/// Direct `poll_readable` eliminates per-wakeup `Box::pin` allocations.
#[cfg(unix)]
pub trait LocalWakeFd: 'static {
    /// Polls readability of the registered wake fd and clears readiness before
    /// returning `Poll::Ready(Ok(()))`.
    fn poll_readable(
        &mut self,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<io::Result<()>>;
}

/// Opaque handle to a single-threaded (`!Send`) CQ drain task spawned by a
/// [`LocalCqReactor`].
pub trait LocalTaskHandle: 'static {
    /// Gracefully awaits completion of the spawned local drain task.
    fn join(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()>>>;

    /// Non-blocking abort invoked from `Drop` if `close().await` was not called.
    fn abort_now(&mut self);
}

/// Thread-per-core (`!Send`) wake + task-spawning abstraction for
/// [`crate::cq_driver::LocalCqDriver`].
pub trait LocalCqReactor: 'static {
    /// Registers an OS wake file descriptor **once** and returns a persistent
    /// [`LocalWakeFd`] handle.
    #[cfg(unix)]
    fn register_fd(&self, fd: RawFd) -> io::Result<Box<dyn LocalWakeFd>>;

    /// Spawns the single-consumer local CQ drain loop on the current thread.
    fn spawn_drain(&self, fut: Pin<Box<dyn Future<Output = ()>>>) -> Box<dyn LocalTaskHandle>;
}

/* --------------------------------------------------------------------------
 * Built-in Tokio Implementation (`feature = "tokio"`)
 * -------------------------------------------------------------------------- */
#[cfg(feature = "tokio")]
mod tokio_impl {
    use super::*;
    use tokio::task::JoinHandle;

    #[cfg(unix)]
    struct BorrowedFd(RawFd);

    #[cfg(unix)]
    impl std::os::unix::io::AsRawFd for BorrowedFd {
        #[inline]
        fn as_raw_fd(&self) -> RawFd {
            self.0
        }
    }

    #[cfg(unix)]
    struct TokioWakeFd {
        afd: tokio::io::unix::AsyncFd<BorrowedFd>,
    }

    #[cfg(unix)]
    impl ReactorWakeFd for TokioWakeFd {
        fn wait_readable<'a>(
            &'a self,
        ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
            Box::pin(async move {
                let mut guard = self.afd.readable().await?;
                guard.clear_ready();
                Ok(())
            })
        }

        fn poll_readable(
            &self,
            cx: &mut core::task::Context<'_>,
        ) -> Option<core::task::Poll<io::Result<()>>> {
            match self.afd.poll_read_ready(cx) {
                core::task::Poll::Pending => Some(core::task::Poll::Pending),
                core::task::Poll::Ready(Ok(mut guard)) => {
                    guard.clear_ready();
                    Some(core::task::Poll::Ready(Ok(())))
                }
                core::task::Poll::Ready(Err(err)) => Some(core::task::Poll::Ready(Err(err))),
            }
        }
    }

    struct TokioTaskHandle(Option<JoinHandle<()>>);

    impl ReactorTaskHandle for TokioTaskHandle {
        fn join(mut self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let handle = self.0.take();
            Box::pin(async move {
                if let Some(h) = handle {
                    let _ = h.await;
                }
            })
        }

        fn abort_now(&mut self) {
            if let Some(h) = self.0.take() {
                h.abort();
            }
        }
    }

    /// Default [`CqReactor`] backed by `tokio::runtime::Handle::current()`.
    #[derive(Clone, Debug, Default)]
    pub struct TokioReactor;

    impl CqReactor for TokioReactor {
        #[cfg(unix)]
        fn register_fd(&self, fd: RawFd) -> io::Result<Box<dyn ReactorWakeFd>> {
            #[allow(deprecated)]
            let afd = tokio::io::unix::AsyncFd::new(BorrowedFd(fd))?;
            Ok(Box::new(TokioWakeFd { afd }))
        }

        fn spawn_drain(
            &self,
            fut: Pin<Box<dyn Future<Output = ()> + Send>>,
        ) -> Box<dyn ReactorTaskHandle> {
            Box::new(TokioTaskHandle(Some(tokio::spawn(fut))))
        }
    }
}

#[cfg(feature = "tokio")]
pub use tokio_impl::TokioReactor;
