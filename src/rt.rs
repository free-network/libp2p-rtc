//! The runtime services the library uses: tokio natively, the browser's event loop on wasm.
//! Clocks come from `web_time`, which is `std::time` natively (std's panic on wasm).

use std::future::Future;
use std::time::Duration;

pub(crate) use web_time::{Instant, SystemTime, UNIX_EPOCH};

/// A spawned task; [`JoinHandle::abort`] cancels it. Dropping the handle doesn't.
pub(crate) struct JoinHandle(futures::future::AbortHandle);

impl JoinHandle {
    pub(crate) fn abort(&self) {
        self.0.abort();
    }
}

/// Runs `task` in the background.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn spawn(task: impl Future<Output = ()> + Send + 'static) -> JoinHandle {
    let (task, handle) = futures::future::abortable(task);
    tokio::spawn(task);
    JoinHandle(handle)
}

/// Runs `task` in the background (on the page's event loop: wasm has one thread).
#[cfg(target_arch = "wasm32")]
pub(crate) fn spawn(task: impl Future<Output = ()> + 'static) -> JoinHandle {
    let (task, handle) = futures::future::abortable(task);
    wasm_bindgen_futures::spawn_local(async {
        let _ = task.await;
    });
    JoinHandle(handle)
}

pub(crate) async fn sleep(duration: Duration) {
    futures_timer::Delay::new(duration).await;
}

pub(crate) async fn sleep_until(deadline: Instant) {
    sleep(deadline.saturating_duration_since(Instant::now())).await;
}

/// `future` ran out of time.
#[derive(Debug)]
pub(crate) struct Elapsed;

impl std::fmt::Display for Elapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("timed out")
    }
}

impl std::error::Error for Elapsed {}

/// `future`'s output, or [`Elapsed`] if it takes longer than `duration`.
pub(crate) async fn timeout<T>(duration: Duration, future: impl Future<Output = T>) -> Result<T, Elapsed> {
    use futures::future::{select, Either};
    let future = std::pin::pin!(future);
    match select(future, std::pin::pin!(sleep(duration))).await {
        Either::Left((output, _)) => Ok(output),
        Either::Right(_) => Err(Elapsed),
    }
}

/// Ticks every `period`, the first time at once, like tokio's. A late tick doesn't make up for
/// the ones it missed.
pub(crate) struct Interval {
    next: Instant,
    period: Duration,
}

pub(crate) fn interval(period: Duration) -> Interval {
    Interval { next: Instant::now(), period }
}

impl Interval {
    /// The next tick comes at once.
    pub(crate) fn reset_immediately(&mut self) {
        self.next = Instant::now();
    }

    pub(crate) async fn tick(&mut self) -> Instant {
        sleep_until(self.next).await;
        let now = Instant::now();
        self.next = (self.next + self.period).max(now);
        now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn timers_tick_and_time_out() {
        let start = Instant::now();
        let mut every = interval(Duration::from_millis(20));
        every.tick().await; // at once
        every.tick().await;
        every.tick().await;
        let took = start.elapsed();
        assert!(took >= Duration::from_millis(40) && took < Duration::from_millis(500), "{took:?}");
        assert!(timeout(Duration::from_millis(10), sleep(Duration::from_secs(5))).await.is_err());
        assert_eq!(timeout(Duration::from_secs(5), async { 7 }).await.unwrap(), 7);
        let task = spawn(async { sleep(Duration::from_secs(60)).await });
        task.abort();
    }
}
