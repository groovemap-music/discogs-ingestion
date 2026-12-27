//! The one way a test captures what the code logs or traces.
//!
//! `tracing` caches, for every callsite, whether any subscriber wants it (its `Interest`), in one
//! table shared by the whole process. A test's subscriber is thread-local (`set_default`,
//! `with_default`), so while two tests run on two threads the table is rebuilt as each test's
//! dispatcher comes and goes, and a callsite first hit while no dispatcher wanted it can be left
//! cached as `never`. The next test to capture that callsite then sees nothing, and which test
//! fails depends on what ran beside it.
//!
//! The fix is one process-wide subscriber that accepts every callsite, installed before the first
//! capture: the cached interest is then `always` for the life of the process, whatever other
//! dispatchers come and go, and each event still goes only to the current thread's own
//! subscriber, which filters it itself. No test sleeps, retries or runs alone.
//!
//! Use [`with_default`] and [`set_default`] in place of `tracing::subscriber::with_default` and
//! `set_default`, in every test that reads logs or spans.

use std::sync::Once;
use tracing::subscriber::{DefaultGuard, Interest};
use tracing::{Event, Metadata, Subscriber, span};

static ACCEPT_EVERY_CALLSITE: Once = Once::new();

/// The process-wide subscriber: it says `always` to every callsite, so the cached interest never
/// depends on which test's subscriber is installed at that moment, and does nothing else. It is
/// consulted only on a thread with no scoped subscriber of its own (a runtime worker, say), where
/// it keeps events off (`enabled` is false) and gives each span an inert id, as having no
/// subscriber at all did. It is not a `Registry`: a registry on such a thread would be asked to
/// close spans that a test's own registry opened.
struct AcceptEveryCallsite;

impl Subscriber for AcceptEveryCallsite {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::always()
    }
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

/// Install the process-wide subscriber that keeps every callsite's interest at `always`. Idempotent;
/// if some other global subscriber is already installed, that one stays.
fn accept_every_callsite() {
    ACCEPT_EVERY_CALLSITE.call_once(|| {
        let _ = tracing::subscriber::set_global_default(AcceptEveryCallsite);
    });
}

/// `tracing::subscriber::with_default`, safe against the shared interest cache.
pub(crate) fn with_default<S, T>(subscriber: S, body: impl FnOnce() -> T) -> T
where
    S: Subscriber + Send + Sync + 'static,
{
    accept_every_callsite();
    tracing::subscriber::with_default(subscriber, body)
}

/// `tracing::subscriber::set_default`, safe against the shared interest cache.
#[allow(dead_code)] // the binary's tests only scope a subscriber to a closure
pub(crate) fn set_default<S>(subscriber: S) -> DefaultGuard
where
    S: Subscriber + Send + Sync + 'static,
{
    accept_every_callsite();
    tracing::subscriber::set_default(subscriber)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn log_one_event_from_a_fixed_callsite() {
        tracing::info!("seen by whoever captures");
    }

    /// Many threads capture the same callsite at once, each with its own subscriber coming and
    /// going; every one of them sees its event. Without the process-wide subscriber, this is the
    /// interleaving that leaves a callsite cached as `never`.
    #[test]
    fn every_concurrent_capture_sees_the_event_from_a_shared_callsite() {
        let threads: Vec<_> = (0..16)
            .map(|_| {
                std::thread::spawn(|| {
                    for _ in 0..200 {
                        let buffer = Buffer::default();
                        let writer = buffer.clone();
                        let subscriber = tracing_subscriber::fmt().with_ansi(false).with_writer(move || writer.clone()).finish();
                        with_default(subscriber, log_one_event_from_a_fixed_callsite);
                        let text = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
                        assert!(text.contains("seen by whoever captures"), "{text:?}");
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    }
}
