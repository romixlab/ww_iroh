//! The clock behind the time limits of the accepting side.

use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::time::Duration;
use std::sync::Arc;

use tokio::time::Instant;

/// A wait of a [`Clock`].
pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Times the waits of the accepting side; a test gives one it moves by hand.
///
/// QUIC keeps its own time: how long a peer may send no packet at all is not measured with this clock.
pub trait Clock: fmt::Debug + Send + Sync + 'static {
    /// The time since a moment the clock picks once. It never goes back.
    fn now(&self) -> Duration;

    /// Completes `duration` after this call, not after its first poll.
    fn sleep(&self, duration: Duration) -> Sleep;
}

/// The system's time, through tokio's timer.
#[derive(Debug, Clone, Copy)]
pub struct SystemClock(Instant);

impl SystemClock {
    /// A clock that counts from now.
    #[must_use]
    pub fn new() -> Self {
        Self(Instant::now())
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// The link's [`Clock`] as the WireWeaver listener takes it, for the time a stream has to say what it opens.
#[derive(Debug, Clone)]
pub struct LinkClock(Arc<dyn Clock>);

impl LinkClock {
    pub(crate) fn new(clock: &Arc<dyn Clock>) -> Self {
        Self(Arc::clone(clock))
    }
}

impl ww_device::Clock for LinkClock {
    fn now(&self) -> ww_device::Instant {
        // u64 microseconds last for half a million years
        ww_device::Instant::from_micros(u64::try_from(self.0.now().as_micros()).unwrap_or(u64::MAX))
    }

    async fn wait_until(&self, at: ww_device::Instant) {
        self.0
            .sleep(Duration::from_micros(at.as_micros()).saturating_sub(self.0.now()))
            .await;
    }
}
