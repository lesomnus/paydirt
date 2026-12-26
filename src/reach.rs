//! A process's first contact with what its configuration names, tried again
//! for a moment while nothing answers (payday's `config/reach.go`).
//!
//! In a cluster that enforces NetworkPolicy, a new pod's first connections are
//! refused for about a second, until the policy that lets it out is in place;
//! a proxy started beside the app and a database finishing its own start look
//! the same. So the contact is made again after 200 ms, then twice as long each
//! time up to 2 s, and no attempt begins more than 10 s after the first: nine
//! attempts at what never comes.
//!
//! These are constants and not configuration: what is down for longer is the
//! orchestrator's to restart for, where it is seen. What was answered -- a
//! password, a certificate, a name no resolver knows -- is returned at once.
//!
//! It is for the first contact only. What a running server loses is said by
//! the call that finds out. The store (`paydirt_store::Store::open`), the
//! `postgres` and `nats` watch brokers and the `opensearch` engine make theirs
//! through it; a broker or an engine an app registers may too, with [`reach`].
use futures_util::FutureExt;
use std::{
    error::Error,
    io,
    time::{Duration, Instant},
};

const WITHIN: Duration = Duration::from_secs(10);
const FIRST: Duration = Duration::from_millis(200);
const MOST: Duration = Duration::from_secs(2);

/// How an attempt failed: in what words, and whether nothing answered it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failed {
    pub said: String,
    /// Nothing answered, so it is worth another attempt.
    pub unreached: bool,
}
impl From<String> for Failed {
    /// An answer, which is final.
    fn from(said: String) -> Self {
        Self {
            said,
            unreached: false,
        }
    }
}
impl From<Failed> for String {
    fn from(failed: Failed) -> Self {
        failed.said
    }
}

/// Makes the first contact with `what`, which is how the log names it, on
/// tokio's clock. It waits no longer once it is dropped.
#[cfg(any(
    feature = "watch-postgres",
    feature = "watch-nats",
    feature = "search-opensearch"
))]
pub async fn reach<T, F>(what: &str, attempt: impl FnMut() -> F) -> Result<T, Failed>
where
    F: Future<Output = Result<T, Failed>>,
{
    struct Tokio(Instant);
    impl Clock for Tokio {
        fn now(&self) -> Duration {
            self.0.elapsed()
        }
        fn sleep(&self, d: Duration) -> impl Future<Output = ()> + Send {
            tokio::time::sleep(d)
        }
    }
    patiently(&Tokio(Instant::now()), what, attempt).await
}

/// [`reach`] for a client that blocks its thread, which waits on it too.
pub fn blocking<T>(
    what: &str,
    mut attempt: impl FnMut() -> Result<T, Failed>,
) -> Result<T, Failed> {
    struct Thread(Instant);
    impl Clock for Thread {
        fn now(&self) -> Duration {
            self.0.elapsed()
        }
        async fn sleep(&self, d: Duration) {
            std::thread::sleep(d)
        }
    }
    patiently(&Thread(Instant::now()), what, || {
        std::future::ready(attempt())
    })
    .now_or_never()
    .expect("only the thread is waited on")
}

trait Clock {
    fn now(&self) -> Duration;
    fn sleep(&self, d: Duration) -> impl Future<Output = ()> + Send;
}

async fn patiently<T, F>(
    clock: &impl Clock,
    what: &str,
    mut attempt: impl FnMut() -> F,
) -> Result<T, Failed>
where
    F: Future<Output = Result<T, Failed>>,
{
    let start = clock.now();
    let mut wait = FIRST;
    for n in 1.. {
        let failed = match attempt().await {
            Ok(v) => {
                if n > 1 {
                    crate::log::say(&format!(
                        "level=INFO msg=\"{what}: reached\" attempts={n} after={:?}",
                        ms(clock.now() - start)
                    ));
                }
                return Ok(v);
            }
            Err(e) => e,
        };
        if !failed.unreached {
            return Err(failed);
        }
        let (after, err) = (clock.now() - start, failed.said.trim_end());
        // The last wait is cut to the bound, so that the last attempt is made at it.
        let left = WITHIN.saturating_sub(after);
        let after = ms(after);
        if left.is_zero() {
            crate::log::say(&format!(
                "level=ERROR msg=\"{what}: cannot be reached; giving up\" attempts={n} after={after:?} err={err:?}"
            ));
            return Err(Failed {
                said: format!("not reached in {after:?}: {err}"),
                unreached: true,
            });
        }
        let now = wait.min(left);
        crate::log::say(&format!(
            "level=WARN msg=\"{what}: cannot be reached; trying again\" attempt={n} wait={:?} err={err:?}",
            ms(now)
        ));
        clock.sleep(now).await;
        wait = (2 * wait).min(MOST);
    }
    unreachable!("an attempt is the last")
}

fn ms(d: Duration) -> Duration {
    Duration::from_millis((d.as_secs_f64() * 1e3).round() as u64)
}

/// Whether `err`, or what caused it, is a connection nothing took, or one
/// closed or timed out before anything was said on it, or a resolver that
/// could not be asked. It is of an attempt to connect: elsewhere a file that
/// is not there would be read as a socket that is not there yet.
pub fn unreached(err: &(dyn Error + 'static)) -> bool {
    let mut cause = Some(err);
    while let Some(e) = cause {
        let Some(io) = e.downcast_ref::<io::Error>() else {
            cause = e.source();
            continue;
        };
        if refusal(io.kind()) || unasked(&io.to_string()) {
            return true;
        }
        // A TLS refusal is within one of these, of another kind.
        cause = io.get_ref().map(|e| e as &(dyn Error + 'static));
    }
    false
}

/// What the operating system says of a connection nothing took, or a client
/// of one that ended with nothing said. A Unix socket's file is there only
/// while its server runs.
pub fn refusal(kind: io::ErrorKind) -> bool {
    use io::ErrorKind::*;
    matches!(
        kind,
        ConnectionRefused
            | HostUnreachable
            | NetworkUnreachable
            | NetworkDown
            | ConnectionReset
            | ConnectionAborted
            | BrokenPipe
            | TimedOut
            | AddrNotAvailable
            | NotFound
            | UnexpectedEof
    )
}

/// Whether `said` ends in the C library's words for a name that could not be
/// asked about (`EAI_AGAIN`: glibc's, and musl's), which have no kind. A name
/// no resolver knows is an answer.
pub fn unasked(said: &str) -> bool {
    ["Temporary failure in name resolution", ": Try again"]
        .iter()
        .any(|v| said.trim_end().ends_with(v))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A clock that moves when it is waited on, or when a test moves it.
    #[derive(Default)]
    struct Ticking {
        now: Mutex<Duration>,
        slept: Mutex<Vec<u128>>,
    }
    impl Ticking {
        fn pass(&self, d: Duration) {
            *self.now.lock().unwrap() += d;
        }
    }
    impl Clock for Ticking {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }
        async fn sleep(&self, d: Duration) {
            self.slept.lock().unwrap().push(d.as_millis());
            self.pass(d);
        }
    }

    static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());
    /// What was said of `what`, each line without `level=`.
    fn heard(what: &str) -> Vec<String> {
        let lines = HEARD.lock().unwrap();
        let of = format!("\"{what}: ");
        lines.iter().filter(|l| l.contains(&of)).cloned().collect()
    }
    fn listen() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| crate::log::hear(|l| HEARD.lock().unwrap().push(l.into())));
    }
    fn refused() -> Failed {
        Failed {
            said: "refused\n".into(),
            unreached: true,
        }
    }

    #[tokio::test]
    async fn the_first_contact_is_tried_for_ten_seconds() {
        listen();
        let clock = Ticking::default();
        let mut n = 0;
        let end: Result<(), _> = patiently(&clock, "never", || {
            n += 1;
            async { Err(refused()) }
        })
        .await;
        assert_eq!(end.unwrap_err().said, "not reached in 10s: refused");
        assert_eq!(n, 9);
        assert_eq!(
            *clock.slept.lock().unwrap(),
            [200, 400, 800, 1600, 2000, 2000, 2000, 1000]
        );
        let mut want: Vec<_> = ["200ms", "400ms", "800ms", "1.6s", "2s", "2s", "2s", "1s"]
            .iter()
            .enumerate()
            .map(|(i, wait)| {
                format!(
                    "level=WARN msg=\"never: cannot be reached; trying again\" attempt={} wait={wait} err=\"refused\"",
                    i + 1
                )
            })
            .collect();
        want.push("level=ERROR msg=\"never: cannot be reached; giving up\" attempts=9 after=10s err=\"refused\"".into());
        assert_eq!(heard("never"), want);
    }

    #[tokio::test]
    async fn what_comes_up_is_reached_and_the_log_says_so() {
        listen();
        let clock = Ticking::default();
        let mut n = 0;
        let end = patiently(&clock, "late", || {
            n += 1;
            let up = n == 3;
            async move { if up { Ok("up") } else { Err(refused()) } }
        })
        .await;
        assert_eq!(end, Ok("up"));
        let said = heard("late");
        assert_eq!(said.len(), 3);
        assert_eq!(
            said[2],
            "level=INFO msg=\"late: reached\" attempts=3 after=600ms"
        );
        // One made at once says nothing at all.
        let end = patiently(&clock, "there", || async { Ok(()) }).await;
        assert_eq!(end, Ok(()));
        assert!(heard("there").is_empty());
    }

    #[tokio::test]
    async fn an_answer_is_returned_as_it_is() {
        listen();
        let clock = Ticking::default();
        let mut n = 0;
        let end: Result<(), _> = patiently(&clock, "answered", || {
            n += 1;
            async { Err("wrong password".to_owned().into()) }
        })
        .await;
        assert_eq!(end, Err("wrong password".to_owned().into()));
        assert_eq!(n, 1);
        assert!(clock.slept.lock().unwrap().is_empty());
        assert!(heard("answered").is_empty());
    }

    /// An attempt that is slow to fail spends the bound rather than adding to it.
    #[tokio::test]
    async fn the_bound_is_time_and_not_attempts() {
        listen();
        let clock = Ticking::default();
        let mut n = 0;
        let end: Result<(), _> = patiently(&clock, "slow", || {
            n += 1;
            clock.pass(Duration::from_secs(6));
            async { Err(refused()) }
        })
        .await;
        assert_eq!(end.unwrap_err().said, "not reached in 12.2s: refused");
        assert_eq!(n, 2);
        assert_eq!(heard("slow").len(), 2);
    }

    /// A caller asked to stop drops what it waits for.
    #[tokio::test]
    async fn what_is_dropped_is_not_tried_again() {
        struct Stopped<'a>(&'a tokio::sync::Notify);
        impl Clock for Stopped<'_> {
            fn now(&self) -> Duration {
                Duration::ZERO
            }
            fn sleep(&self, _: Duration) -> impl Future<Output = ()> + Send {
                self.0.notify_one();
                std::future::pending()
            }
        }
        let waiting = tokio::sync::Notify::new();
        let clock = Stopped(&waiting);
        let mut n = 0;
        let contact = patiently(&clock, "stopped", || {
            n += 1;
            async { Err::<(), _>(refused()) }
        });
        tokio::select! {
            _ = contact => panic!("it ended"),
            _ = waiting.notified() => {}
        }
        assert_eq!(n, 1);
    }

    /// The thread's own clock waits, and waits what is said.
    #[test]
    fn a_thread_waits_too() {
        let (began, mut n) = (Instant::now(), 0);
        let end = blocking("thread", || {
            n += 1;
            if n == 2 { Ok(()) } else { Err(refused()) }
        });
        assert_eq!(end, Ok(()));
        assert!(began.elapsed() >= FIRST);
    }

    #[test]
    fn a_cause_is_looked_for_beneath() {
        let within = |kind, e| io::Error::new(kind, e);
        let refused = io::Error::from(io::ErrorKind::ConnectionRefused);
        assert!(unreached(&within(io::ErrorKind::Other, refused)));
        assert!(!unreached(&within(
            io::ErrorKind::InvalidData,
            io::Error::other("invalid peer certificate")
        )));
        let lookup = |why| io::Error::other(format!("failed to lookup address information: {why}"));
        assert!(unreached(&lookup("Temporary failure in name resolution")));
        assert!(unreached(&lookup("Try again")));
        assert!(!unreached(&lookup("Name or service not known")));
        assert!(!unreached(&io::Error::other("no")));
    }
}
