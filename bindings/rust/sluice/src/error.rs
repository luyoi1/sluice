use core::ffi::CStr;
use core::fmt;
use sluice_sys::{slc_err_str, slc_err_t};

/// Typed error code returned by Sluice C99 APIs (`< 0`).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SluiceError {
    pub code: slc_err_t,
}

impl SluiceError {
    #[inline]
    pub const fn new(code: slc_err_t) -> Self {
        Self { code }
    }

    #[inline]
    pub fn as_str(&self) -> &'static str {
        unsafe {
            let ptr = slc_err_str(self.code);
            if ptr.is_null() {
                "SLC_ERR_UNKNOWN"
            } else {
                CStr::from_ptr(ptr).to_str().unwrap_or("SLC_ERR_UNKNOWN")
            }
        }
    }

    #[inline]
    pub fn is_busy(self) -> bool {
        self.code == sluice_sys::SLC_ERR_BUSY
    }

    #[inline]
    pub fn is_cancelled(self) -> bool {
        self.code == sluice_sys::SLC_ERR_CANCELLED
    }

    #[inline]
    pub fn is_fork_poisoned(self) -> bool {
        self.code == sluice_sys::SLC_ERR_FORK_POISONED
    }

    #[inline]
    pub fn is_engine_closing(self) -> bool {
        self.code == sluice_sys::SLC_ERR_ENGINE_CLOSING
    }

    #[inline]
    pub fn is_over_budget(self) -> bool {
        self.code == sluice_sys::SLC_ERR_OVER_BUDGET
    }

    #[inline]
    pub fn is_deadline_exceeded(self) -> bool {
        self.code == sluice_sys::SLC_ERR_DEADLINE_EXCEEDED
    }

    #[inline]
    pub fn is_self_destroy(self) -> bool {
        self.code == sluice_sys::SLC_ERR_SELF_DESTROY
    }

    #[inline]
    pub fn is_would_deadlock(self) -> bool {
        self.code == sluice_sys::SLC_ERR_WOULD_DEADLOCK
    }
}

impl fmt::Debug for SluiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SluiceError({}: {})", self.code, self.as_str())
    }
}

impl fmt::Display for SluiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.as_str(), self.code)
    }
}

impl std::error::Error for SluiceError {}

pub type Result<T> = core::result::Result<T, SluiceError>;

#[inline]
pub(crate) fn check(rc: slc_err_t) -> Result<()> {
    if rc == sluice_sys::SLC_OK {
        Ok(())
    } else {
        Err(SluiceError::new(rc))
    }
}

/// Error returned by [`crate::OrderedCommitter::try_submit`], returning
/// ownership of the rejected `Box<T>` because `< 0` transfers no ownership.
pub struct SubmitError<T> {
    pub error: SluiceError,
    pub value: Box<T>,
}

impl<T> fmt::Debug for SubmitError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubmitError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Display for SubmitError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl<T> std::error::Error for SubmitError<T> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// Error returned by [`crate::Engine::close`] when engine teardown did not
/// complete (for example `SLC_ERR_BUSY` while child handles or `Engine` clones
/// remain alive or quiesce timed out, `SLC_ERR_SELF_DESTROY`, or
/// `SLC_ERR_WOULD_DEADLOCK`).
///
/// Returns the still-valid [`crate::Engine`] handle so callers can drop
/// remaining children, move off a Sluice worker thread, or retry `close()`
/// with a longer quiesce timeout.
pub struct EngineCloseError {
    pub error: SluiceError,
    pub engine: crate::Engine,
}

impl fmt::Debug for EngineCloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineCloseError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for EngineCloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for EngineCloseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<EngineCloseError> for SluiceError {
    fn from(err: EngineCloseError) -> Self {
        err.error
    }
}
