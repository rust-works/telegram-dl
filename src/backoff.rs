//! Rate-limit handling: `FLOOD_WAIT`, exponential backoff and a request pacer.
//!
//! * [`Pacer`] spaces requests out so a back-fill stays gentle.
//! * [`Retrier`] retries an operation according to how its error is classified:
//!   a flood wait sleeps at least as long as the server asked (plus jitter),
//!   a transient error backs off exponentially up to a cap, and a fatal error
//!   is returned at once.

use std::fmt::Display;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::source::SourceError;

/// How an error should be handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// The server asked for this long a pause. Never retry sooner.
    FloodWait(Duration),
    /// Worth retrying after a backoff.
    Transient,
    /// Retrying will not help.
    Fatal,
}

pub trait Classify {
    fn class(&self) -> ErrorClass;
}

impl Classify for SourceError {
    fn class(&self) -> ErrorClass {
        match self {
            SourceError::FloodWait { seconds } => {
                ErrorClass::FloodWait(Duration::from_secs(*seconds))
            }
            SourceError::Transient(_) => ErrorClass::Transient,
            SourceError::Fatal(_) | SourceError::ChatUnavailable(_) => ErrorClass::Fatal,
        }
    }
}

/// A source of randomness in `[0, 1)`, injectable so tests are deterministic.
pub trait Jitter: Send {
    fn unit(&mut self) -> f64;
}

/// The real thing.
#[derive(Debug, Default, Clone, Copy)]
pub struct RandomJitter;

impl Jitter for RandomJitter {
    fn unit(&mut self) -> f64 {
        rand::random::<f64>()
    }
}

/// Always the same value, for tests.
#[derive(Debug, Clone, Copy)]
pub struct FixedJitter(pub f64);

impl Jitter for FixedJitter {
    fn unit(&mut self) -> f64 {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetryPolicy {
    /// First transient backoff; doubles on each further attempt.
    pub base: Duration,
    /// Upper bound of one transient backoff.
    pub cap: Duration,
    /// Failed attempts tolerated for transient errors before giving up.
    pub max_attempts: u32,
    /// Random extra time added to a flood wait, as a fraction of the wait
    /// (plus `flood_jitter_min`). `0.1` adds up to 10%.
    pub flood_jitter_fraction: f64,
    /// Minimum jitter ceiling, so a one second wait still gets spread out.
    pub flood_jitter_min: Duration,
    /// A flood wait longer than this is not slept through; the error is returned.
    pub max_flood_wait: Duration,
    /// Flood waits tolerated in one operation before giving up.
    pub max_flood_waits: u32,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            cap: Duration::from_secs(60),
            max_attempts: 8,
            flood_jitter_fraction: 0.1,
            flood_jitter_min: Duration::from_secs(2),
            max_flood_wait: Duration::from_secs(24 * 3600),
            max_flood_waits: 50,
        }
    }
}

impl RetryPolicy {
    /// Backoff before transient retry number `attempt` (1-based): `base * 2^(attempt-1)`,
    /// capped, then spread over the upper half so concurrent clients do not synchronise.
    pub fn transient_delay(&self, attempt: u32, jitter: &mut impl Jitter) -> Duration {
        let exp = attempt.saturating_sub(1).min(32);
        let raw = self
            .base
            .checked_mul(1u32.checked_shl(exp).unwrap_or(u32::MAX))
            .unwrap_or(self.cap)
            .min(self.cap);
        raw.mul_f64(0.5 + 0.5 * jitter.unit())
    }

    /// Sleep for a flood wait: at least what was asked, never less.
    pub fn flood_delay(&self, asked: Duration, jitter: &mut impl Jitter) -> Duration {
        let ceiling = asked
            .mul_f64(self.flood_jitter_fraction)
            .max(self.flood_jitter_min);
        asked + ceiling.mul_f64(jitter.unit())
    }
}

pub struct Retrier<J = RandomJitter> {
    policy: RetryPolicy,
    jitter: J,
}

impl Retrier<RandomJitter> {
    pub fn new(policy: RetryPolicy) -> Self {
        Self::with_jitter(policy, RandomJitter)
    }
}

impl<J: Jitter> Retrier<J> {
    pub fn with_jitter(policy: RetryPolicy, jitter: J) -> Self {
        Self { policy, jitter }
    }

    pub fn policy(&self) -> &RetryPolicy {
        &self.policy
    }

    /// Run `op`, retrying according to the class of its errors. Returns the last
    /// error once the policy gives up.
    pub async fn run<T, E, F>(&mut self, mut op: F) -> Result<T, E>
    where
        E: Classify + Display,
        F: AsyncFnMut() -> Result<T, E>,
    {
        let mut attempts = self.attempts();
        loop {
            match op().await {
                Ok(value) => return Ok(value),
                Err(err) => attempts.failed(err).await?,
            }
        }
    }

    /// Start counting the attempts of one operation, for callers that cannot
    /// express the operation as a closure (for example, because it borrows
    /// something mutably or must stay `Send`).
    ///
    /// ```ignore
    /// let mut attempts = retrier.attempts();
    /// let value = loop {
    ///     match fetch().await {
    ///         Ok(v) => break v,
    ///         Err(e) => attempts.failed(e).await?, // sleeps, or returns the error
    ///     }
    /// };
    /// ```
    pub fn attempts(&mut self) -> Attempts<'_, J> {
        Attempts {
            retrier: self,
            transient: 0,
            floods: 0,
        }
    }
}

/// The retry state of one operation. See [`Retrier::attempts`].
pub struct Attempts<'a, J> {
    retrier: &'a mut Retrier<J>,
    transient: u32,
    floods: u32,
}

impl<J: Jitter> Attempts<'_, J> {
    /// Record a failure. Sleeps and returns `Ok(())` if the operation should be
    /// retried; returns the error back if the policy gives up.
    pub async fn failed<E: Classify + Display>(&mut self, err: E) -> Result<(), E> {
        let policy = &self.retrier.policy;
        match err.class() {
            ErrorClass::Fatal => Err(err),
            ErrorClass::FloodWait(asked) => {
                self.floods += 1;
                if asked > policy.max_flood_wait || self.floods > policy.max_flood_waits {
                    tracing::error!(%err, ?asked, "giving up on flood wait");
                    return Err(err);
                }
                let delay = policy.flood_delay(asked, &mut self.retrier.jitter);
                tracing::warn!(%err, ?delay, "rate limited; sleeping");
                tokio::time::sleep(delay).await;
                Ok(())
            }
            ErrorClass::Transient => {
                self.transient += 1;
                if self.transient >= policy.max_attempts {
                    tracing::error!(%err, attempts = self.transient, "giving up");
                    return Err(err);
                }
                let delay = policy.transient_delay(self.transient, &mut self.retrier.jitter);
                tracing::warn!(%err, ?delay, attempt = self.transient, "transient error; retrying");
                tokio::time::sleep(delay).await;
                Ok(())
            }
        }
    }
}

/// Spaces requests at least `interval` apart. Clones share one schedule, so the
/// back-fill and the media downloader draw from the same budget.
#[derive(Debug, Clone)]
pub struct Pacer {
    interval: Duration,
    next: Arc<Mutex<Option<Instant>>>,
}

#[derive(Debug, thiserror::Error)]
#[error("requests per second must be a positive, finite number (got {0})")]
pub struct InvalidRate(pub f64);

impl Pacer {
    pub fn per_second(requests_per_second: f64) -> Result<Self, InvalidRate> {
        if !requests_per_second.is_finite() || requests_per_second <= 0.0 {
            return Err(InvalidRate(requests_per_second));
        }
        Ok(Self::every(Duration::from_secs_f64(
            1.0 / requests_per_second,
        )))
    }

    pub fn every(interval: Duration) -> Self {
        Self {
            interval,
            next: Arc::new(Mutex::new(None)),
        }
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Wait for this caller's slot. The first call returns immediately. Idle time
    /// does not build up credit, so there is no burst after a pause.
    pub async fn wait(&self) {
        let slot = {
            let mut next = self.next.lock().expect("pacer lock poisoned");
            let now = Instant::now();
            let slot = next.map_or(now, |n| n.max(now));
            *next = Some(slot + self.interval);
            slot
        };
        tokio::time::sleep_until(slot).await;
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn flood(seconds: u64) -> SourceError {
        SourceError::FloodWait { seconds }
    }

    /// An operation that fails with the scripted errors, then succeeds.
    fn failing(
        errors: Vec<SourceError>,
    ) -> (RefCell<std::vec::IntoIter<SourceError>>, RefCell<u32>) {
        (RefCell::new(errors.into_iter()), RefCell::new(0))
    }

    async fn attempt(
        script: &(RefCell<std::vec::IntoIter<SourceError>>, RefCell<u32>),
    ) -> Result<&'static str, SourceError> {
        *script.1.borrow_mut() += 1;
        match script.0.borrow_mut().next() {
            Some(e) => Err(e),
            None => Ok("done"),
        }
    }

    #[test]
    fn errors_are_classified() {
        assert_eq!(flood(7).class(), ErrorClass::FloodWait(secs(7)));
        assert_eq!(
            SourceError::Transient("x".into()).class(),
            ErrorClass::Transient
        );
        assert_eq!(SourceError::Fatal("x".into()).class(), ErrorClass::Fatal);
    }

    #[test]
    fn flood_delay_is_never_shorter_than_asked() {
        let policy = RetryPolicy::default();
        for j in [0.0, 0.25, 0.5, 0.999] {
            let d = policy.flood_delay(secs(30), &mut FixedJitter(j));
            assert!(d >= secs(30), "{d:?} with jitter {j}");
            assert!(d <= secs(33), "{d:?} with jitter {j}");
        }
    }

    #[test]
    fn short_floods_still_get_jitter_headroom() {
        let policy = RetryPolicy::default();
        let d = policy.flood_delay(secs(1), &mut FixedJitter(0.999));
        assert!(d > secs(2) && d <= secs(3), "{d:?}");
    }

    #[test]
    fn transient_delay_doubles_then_stays_at_the_cap() {
        let policy = RetryPolicy::default();
        // Jitter 0.999.. keeps the delay at the top of its range.
        let top = |attempt| {
            policy
                .transient_delay(attempt, &mut FixedJitter(1.0 - f64::EPSILON))
                .as_secs_f64()
        };
        let expected = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0, 60.0];
        for (i, want) in expected.iter().enumerate() {
            assert!((top(i as u32 + 1) - want).abs() < 0.01, "attempt {}", i + 1);
        }
        // Even a huge attempt count cannot overflow.
        assert!(top(u32::MAX) <= 60.0);
    }

    #[test]
    fn transient_delay_is_spread_over_the_upper_half() {
        let policy = RetryPolicy::default();
        let low = policy.transient_delay(4, &mut FixedJitter(0.0));
        let high = policy.transient_delay(4, &mut FixedJitter(0.999));
        assert_eq!(low, secs(4));
        assert!(high > secs(7) && high <= secs(8), "{high:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_flood_wait_sleeps_at_least_as_long_as_asked_then_retries() {
        let mut retrier = Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.0));
        let script = failing(vec![flood(30)]);
        let start = Instant::now();
        let result = retrier.run(|| attempt(&script)).await;
        assert_eq!(result.unwrap(), "done");
        assert_eq!(*script.1.borrow(), 2);
        assert!(start.elapsed() >= secs(30), "{:?}", start.elapsed());
        assert!(start.elapsed() < secs(33));
    }

    #[tokio::test(start_paused = true)]
    async fn jitter_adds_to_a_flood_wait_but_never_subtracts() {
        let mut retrier = Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.999));
        let script = failing(vec![flood(10)]);
        let start = Instant::now();
        retrier.run(|| attempt(&script)).await.unwrap();
        assert!(start.elapsed() > secs(10) && start.elapsed() <= secs(12));
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_back_off_exponentially_and_then_succeed() {
        let mut retrier = Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.0));
        let t = || SourceError::Transient("reset".into());
        let script = failing(vec![t(), t(), t()]);
        let start = Instant::now();
        retrier.run(|| attempt(&script)).await.unwrap();
        // Jitter 0 picks the lower half: 0.5s + 1s + 2s.
        assert_eq!(start.elapsed(), Duration::from_millis(3500));
        assert_eq!(*script.1.borrow(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_give_up_after_max_attempts_with_the_last_error() {
        let policy = RetryPolicy {
            max_attempts: 3,
            ..RetryPolicy::default()
        };
        let mut retrier = Retrier::with_jitter(policy, FixedJitter(0.0));
        let script = failing(
            (0..10)
                .map(|i| SourceError::Transient(format!("failure {i}")))
                .collect(),
        );
        let err = retrier.run(|| attempt(&script)).await.unwrap_err();
        assert_eq!(err, SourceError::Transient("failure 2".into()));
        assert_eq!(*script.1.borrow(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn fatal_errors_are_returned_without_sleeping_or_retrying() {
        let mut retrier = Retrier::new(RetryPolicy::default());
        let script = failing(vec![SourceError::Fatal("bad credentials".into())]);
        let start = Instant::now();
        let err = retrier.run(|| attempt(&script)).await.unwrap_err();
        assert_eq!(err, SourceError::Fatal("bad credentials".into()));
        assert_eq!(*script.1.borrow(), 1);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn an_enormous_flood_wait_is_surfaced_instead_of_slept_through() {
        let mut retrier = Retrier::new(RetryPolicy::default());
        let script = failing(vec![flood(3 * 24 * 3600)]);
        let start = Instant::now();
        let err = retrier.run(|| attempt(&script)).await.unwrap_err();
        assert_eq!(err, flood(3 * 24 * 3600));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_flood_waits_eventually_give_up() {
        let policy = RetryPolicy {
            max_flood_waits: 3,
            ..RetryPolicy::default()
        };
        let mut retrier = Retrier::with_jitter(policy, FixedJitter(0.0));
        let script = failing(vec![flood(1); 10]);
        assert!(retrier.run(|| attempt(&script)).await.is_err());
        assert_eq!(*script.1.borrow(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn flood_and_transient_errors_are_counted_separately() {
        let policy = RetryPolicy {
            max_attempts: 2,
            ..RetryPolicy::default()
        };
        let mut retrier = Retrier::with_jitter(policy, FixedJitter(0.0));
        // Two floods then one transient fits, because max_attempts only counts the transient one.
        let script = failing(vec![flood(1), flood(1), SourceError::Transient("x".into())]);
        assert_eq!(retrier.run(|| attempt(&script)).await.unwrap(), "done");
    }

    #[tokio::test(start_paused = true)]
    async fn the_attempts_guard_works_without_a_closure() {
        let mut retrier = Retrier::with_jitter(RetryPolicy::default(), FixedJitter(0.0));
        let script = failing(vec![flood(5), SourceError::Transient("x".into())]);
        let mut attempts = retrier.attempts();
        let start = Instant::now();
        let value = loop {
            match attempt(&script).await {
                Ok(v) => break v,
                Err(e) => attempts.failed(e).await.unwrap(),
            }
        };
        assert_eq!(value, "done");
        assert!(start.elapsed() >= secs(5));

        let mut attempts = retrier.attempts();
        let fatal = attempts.failed(SourceError::Fatal("no".into())).await;
        assert_eq!(fatal, Err(SourceError::Fatal("no".into())));
    }

    #[tokio::test(start_paused = true)]
    async fn the_pacer_spaces_requests_by_the_interval() {
        let pacer = Pacer::per_second(2.0).unwrap();
        let start = Instant::now();
        pacer.wait().await;
        assert_eq!(
            start.elapsed(),
            Duration::ZERO,
            "the first request is not delayed"
        );
        pacer.wait().await;
        pacer.wait().await;
        assert_eq!(start.elapsed(), secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_time_does_not_buy_a_burst() {
        let pacer = Pacer::every(secs(1));
        pacer.wait().await;
        tokio::time::sleep(secs(60)).await;
        let resumed = Instant::now();
        pacer.wait().await;
        pacer.wait().await;
        pacer.wait().await;
        assert_eq!(
            resumed.elapsed(),
            secs(2),
            "three requests after a pause still take 2s"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn clones_share_one_budget() {
        let a = Pacer::every(secs(1));
        let b = a.clone();
        let start = Instant::now();
        a.wait().await;
        b.wait().await;
        a.wait().await;
        assert_eq!(start.elapsed(), secs(2));
    }

    #[test]
    fn invalid_rates_are_rejected() {
        for rate in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(Pacer::per_second(rate).is_err(), "{rate}");
        }
        assert!(Pacer::per_second(0.25).is_ok());
    }
}
