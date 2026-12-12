//! Where a sandbox keeps the files its rows refer to (payday's
//! `dbsqlite3wasm.SandboxFiles`, `files_js.go`), for the `PAYDAY_SANDBOX_DIR`
//! the page started it with: in memory for none, beside a database in memory;
//! and otherwise flob's store in the origin's private file system, under
//! [FILES_DIR] in the generation's directory, beside the database there.
//!
//! Under the generation's directory and nowhere else, because that directory
//! is what a reset takes: the page removes the whole of it, so a row and its
//! bytes are kept, reset and removed together. A directory of its own and not
//! the generation's itself, because the store sweeps what it finds under its
//! root as it opens.
//!
//! The store is one opener's at a time, across every worker and tab of the
//! origin, and the opener before this one is usually a worker the page has
//! just terminated -- the last leader's, closed with its tab -- whose hold the
//! browser lets go of a moment later. So a directory another opener holds is
//! tried again for up to [TAKE_WITHIN] before it is an error; what holds it
//! after that is a server still running, and the error says so.
//!
//! The store lives in the worker of the server, which is a dedicated one, as
//! flob's OPFS store asks: it writes through synchronous access handles.
use super::{Options, Store};
use crate::environment::PAYDAY_SANDBOX_DIR;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// The directory under `PAYDAY_SANDBOX_DIR` a kept sandbox keeps its files in.
pub const FILES_DIR: &str = "files";

/// Patience in taking the files' directory, which another server can hold:
/// the first wait is about what Chromium takes to release a terminated
/// worker's hold, and the bound is well past it.
pub const TAKE_FIRST: Duration = Duration::from_millis(5);
pub const TAKE_MOST: Duration = Duration::from_millis(200);
pub const TAKE_WITHIN: Duration = Duration::from_secs(2);

/// The directory of a kept sandbox's files, under the generation's `dir`.
pub fn files_dir_of(dir: &str) -> String {
    format!("{}/{FILES_DIR}", dir.trim_end_matches('/'))
}

/// A duration as Go writes one rounded to the millisecond, as payday's
/// message says it: `2.004s`, `2s`, `150ms`.
fn go_duration(d: Duration) -> String {
    let ms = d.as_millis();
    if ms == 0 {
        return "0s".into();
    }
    if ms < 1000 {
        return format!("{ms}ms");
    }
    let s = format!("{}.{:03}", ms / 1000, ms % 1000);
    format!("{}s", s.trim_end_matches('0').trim_end_matches('.'))
}

/// What `open` answers, tried again for a moment while what it says is held
/// (`held`): up to `within` after the first attempt, waiting `first`, then
/// twice as long each time since, up to `most` (payday's `take`). `elapsed`
/// is the time since it began and `sleep` waits, which a browser and a test
/// each have their own of.
#[allow(clippy::too_many_arguments)]
pub async fn take<T, E, O, OF, S, SF>(
    what: &str,
    held: impl Fn(&E) -> bool,
    first: Duration,
    most: Duration,
    within: Duration,
    elapsed: impl Fn() -> Duration,
    sleep: S,
    mut open: O,
) -> Result<T, String>
where
    E: std::fmt::Display,
    O: FnMut() -> OF,
    OF: Future<Output = Result<T, E>>,
    S: Fn(Duration) -> SF,
    SF: Future<Output = ()>,
{
    let mut wait = first;
    let mut n = 1u32;
    loop {
        let err = match open().await {
            Ok(v) => {
                if n > 1 {
                    super::error::log(&format!(
                        "{what}: taken after {n} attempts and {}",
                        go_duration(elapsed())
                    ));
                }
                return Ok(v);
            }
            Err(e) => e,
        };
        if !held(&err) {
            return Err(err.to_string());
        }
        let after = elapsed();
        let Some(left) = within.checked_sub(after).filter(|l| !l.is_zero()) else {
            return Err(format!(
                "{what}: still held by another server after {} and {n} attempts: {err}",
                go_duration(after)
            ));
        };
        sleep(wait.min(left)).await;
        wait = (wait * 2).min(most);
        n += 1;
    }
}

/// The files of a sandbox, and what holds their directory, if they are kept.
pub struct Files {
    store: Arc<Store>,
    #[cfg(target_arch = "wasm32")]
    kept: Option<flob::OpfsStores>,
}

impl Files {
    /// The files of the generation `dir` (`PAYDAY_SANDBOX_DIR`): in memory
    /// for an empty one, and otherwise in OPFS under [files_dir_of], once the
    /// directory is taken. Off a browser, a directory is said to be one only
    /// a browser has, rather than answered with memory, which would be files
    /// a kept row outlives.
    pub async fn open(dir: &str) -> Result<Self, String> {
        if dir.is_empty() {
            return Ok(Self {
                store: Store::in_memory(),
                #[cfg(target_arch = "wasm32")]
                kept: None,
            });
        }
        let at = files_dir_of(dir);
        let named = |e: String| format!("{PAYDAY_SANDBOX_DIR}={dir:?}: the files at {at}: {e}");
        #[cfg(target_arch = "wasm32")]
        {
            let start = js_sys::Date::now();
            let pool = take(
                "sandbox files",
                |e: &flob::Error| matches!(e, flob::Error::InUse),
                TAKE_FIRST,
                TAKE_MOST,
                TAKE_WITHIN,
                || Duration::from_millis((js_sys::Date::now() - start).max(0.0) as u64),
                sleep,
                || flob::OpfsStores::open(&at),
            )
            .await
            .map_err(named)?;
            let stores: Arc<dyn flob::Stores> = Arc::new(pool.clone());
            let store = match Store::new(stores, Options::default()) {
                Ok(s) => Arc::new(s),
                Err(e) => {
                    pool.close();
                    return Err(named(e));
                }
            };
            Ok(Self {
                store,
                kept: Some(pool),
            })
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = Options::default;
            Err(named(
                "only a browser's dedicated worker keeps files in its origin's private file system"
                    .into(),
            ))
        }
    }

    /// The store, for the database's gate and the handler.
    pub fn store(&self) -> Arc<Store> {
        self.store.clone()
    }

    /// Whether the files are kept in the generation's directory rather than
    /// in memory.
    pub fn kept(&self) -> bool {
        #[cfg(target_arch = "wasm32")]
        return self.kept.is_some();
        #[cfg(not(target_arch = "wasm32"))]
        false
    }

    /// Lets go of the directory, so the next server takes it at once: what a
    /// server that will serve no more does. Every operation on the files
    /// fails from then on. Memory has nothing to let go of.
    pub fn close(&self) {
        #[cfg(target_arch = "wasm32")]
        if let Some(pool) = &self.kept {
            pool.close();
        }
    }
}

/// Waits `d`, on the worker's own timer.
#[cfg(target_arch = "wasm32")]
async fn sleep(d: Duration) {
    use wasm_bindgen::{JsCast, JsValue};
    let ms = d.as_millis().min(i32::MAX as u128) as i32;
    let p = js_sys::Promise::new(&mut |resolve, _| {
        let g = js_sys::global();
        if let Ok(f) = js_sys::Reflect::get(&g, &JsValue::from_str("setTimeout"))
            .and_then(|f| f.dyn_into::<js_sys::Function>())
        {
            let _ = f.call2(&g, &resolve, &JsValue::from(ms));
        } else {
            let _ = resolve.call0(&JsValue::UNDEFINED);
        }
    });
    let _ = wasm_bindgen_futures::JsFuture::from(p).await;
}

#[cfg(test)]
mod tests {
    //! payday's `config/dbsqlite3wasm/sandbox_test.go`, the cases of the
    //! files, each named after the one it ports.
    use super::*;
    use std::cell::Cell;
    use std::time::Instant;

    /// TestASandboxKeepsItsFilesInTheGenerationsDirectory: the files go under
    /// the directory the page removes on a reset, beside the database and not
    /// in it. That the page takes that directory with everything in it is the
    /// browser test's; this is the name.
    #[tokio::test]
    async fn test_a_sandbox_keeps_its_files_in_the_generations_directory() {
        for dir in [
            "/payday-sandbox/payday/0123abcd",
            "/payday-sandbox/payday/0123abcd/",
        ] {
            assert_eq!(files_dir_of(dir), "/payday-sandbox/payday/0123abcd/files");
        }

        // In memory without one, here as in a browser.
        let f = Files::open("").await.unwrap();
        assert!(!f.kept());
        let store = f.store();
        let any: &dyn std::any::Any = &**store.stores();
        assert!(any.downcast_ref::<flob::MemStores>().is_some());

        // With one, only a browser has it, and off one that is said rather
        // than answered with memory, which would be files a kept row outlives.
        let err = Files::open("/payday-sandbox/payday/0123abcd")
            .await
            .err()
            .unwrap();
        assert!(err.contains(PAYDAY_SANDBOX_DIR), "{err}");
        assert!(
            err.contains("/payday-sandbox/payday/0123abcd/files"),
            "{err}"
        );
    }

    #[derive(Debug, PartialEq)]
    enum E {
        Held,
        Quota,
    }
    impl std::fmt::Display for E {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(match self {
                E::Held => "opfs: held",
                E::Quota => "quota",
            })
        }
    }

    const FIRST: Duration = Duration::from_millis(1);
    const MOST: Duration = Duration::from_millis(4);
    const WITHIN: Duration = Duration::from_millis(100);

    async fn take_with(open: impl FnMut() -> Result<i32, E>) -> Result<i32, String> {
        let open = std::cell::RefCell::new(open);
        let start = Instant::now();
        take(
            "files",
            |e: &E| *e == E::Held,
            FIRST,
            MOST,
            WITHIN,
            || start.elapsed(),
            tokio::time::sleep,
            || {
                let v = (open.borrow_mut())();
                async move { v }
            },
        )
        .await
    }

    /// TestTakingTheFilesWaitsForTheLastServerToLetGo: the store's directory
    /// is one opener's at a time, and the opener before is usually a worker
    /// the page has just terminated. What is held is tried again, for a bound;
    /// nothing else is.
    #[tokio::test]
    async fn test_taking_the_files_waits_for_the_last_server_to_let_go() {
        // Held a moment.
        let n = Cell::new(0);
        let v = take_with(|| {
            n.set(n.get() + 1);
            if n.get() < 4 { Err(E::Held) } else { Ok(7) }
        })
        .await;
        assert_eq!(v, Ok(7));
        assert_eq!(n.get(), 4);

        // Held throughout.
        let n = Cell::new(0);
        let start = Instant::now();
        let err = take_with(|| {
            n.set(n.get() + 1);
            Err(E::Held)
        })
        .await
        .unwrap_err();
        assert!(err.contains("opfs: held"), "{err}");
        assert!(
            err.contains("files: still held by another server after "),
            "{err}"
        );
        assert!(start.elapsed() >= WITHIN);
        assert!(start.elapsed() < 10 * WITHIN);
        assert!(n.get() > 3);

        // Anything else.
        let n = Cell::new(0);
        let err = take_with(|| {
            n.set(n.get() + 1);
            Err(E::Quota)
        })
        .await
        .unwrap_err();
        assert_eq!(err, "quota");
        assert_eq!(n.get(), 1);
    }

    /// Not a port: the time in the message, as Go writes it.
    #[test]
    fn test_a_duration_is_written_as_go_writes_it() {
        for (ms, s) in [
            (0, "0s"),
            (150, "150ms"),
            (2000, "2s"),
            (2004, "2.004s"),
            (1500, "1.5s"),
        ] {
            assert_eq!(go_duration(Duration::from_millis(ms)), s);
        }
    }
}
