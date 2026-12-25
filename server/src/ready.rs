//! What probes the process: whether it runs (`/healthz`) and whether to send
//! it calls (`/readyz`), payday's `serve.Live` and `serve.Ready` at the paths
//! its apps mount them at. Both answer anybody, on every listener.
use crate::Serving;
use axum::{
    Router,
    body::Body,
    http::{HeaderValue, StatusCode, header},
    response::Response,
    routing::get,
};
use futures_util::future::BoxFuture;
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

/// Where a prober asks whether the process answers at all.
pub const LIVE: &str = "/healthz";
/// Where a prober asks whether to send it calls.
pub const READY: &str = "/readyz";
/// How long the checks of one probe have between them. It is under the second
/// a Kubernetes probe waits where it says nothing, so that a check too slow to
/// pass is a 503 and a line in this process's log, and not a timeout only the
/// prober saw.
const WITHIN: Duration = Duration::from_millis(800);

type Check = Box<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// Whether to send this process calls: 200 when every check passes, and 503
/// when one does not or once the process was told to stop.
///
/// The checks are run in turn on every probe, up to the first that fails. What
/// one failed with is not in the answer, which is anybody's to ask for and
/// might say where the database is. It is in the log, once as the check begins
/// to fail and once as all of them pass again, and not once a probe.
#[derive(Default)]
pub struct Ready {
    checks: Vec<Check>,
    stopping: AtomicBool,
    /// Which of the checks failed last, counted from one, and zero for none.
    failing: AtomicUsize,
}

impl Ready {
    /// Asks `check` too, after those there are.
    pub fn check<F, Fut>(mut self, check: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        self.checks.push(Box::new(move || Box::pin(check())));
        self
    }

    /// Ends when the server is to begin its stop: `drain` after `signal`.
    ///
    /// In between, everything is still answered and nothing is ready, which is
    /// the time whatever sends this process calls needs to notice and send them
    /// elsewhere. With no drain the listeners close at the signal, and a call
    /// sent before that was noticed is refused.
    pub async fn stop(&self, signal: impl Future<Output = ()>, drain: Duration) {
        signal.await;
        self.stopping.store(true, Ordering::Release);
        if !drain.is_zero() {
            paydirt::log::say(&format!(
                "level=INFO msg=\"stopping: draining, everything is still answered and nothing is ready\" drain={drain:?}"
            ));
            tokio::time::sleep(drain).await;
        }
    }

    async fn asked(&self) -> (StatusCode, &'static str) {
        if self.stopping.load(Ordering::Acquire) {
            return (StatusCode::SERVICE_UNAVAILABLE, "stopping");
        }
        let until = tokio::time::Instant::now() + WITHIN;
        for (i, check) in self.checks.iter().enumerate() {
            let said = tokio::time::timeout_at(until, check())
                .await
                .unwrap_or_else(|_| Err(format!("no answer within {WITHIN:?}")));
            if let Err(e) = said {
                if self.failing.swap(i + 1, Ordering::AcqRel) != i + 1 {
                    paydirt::log::say(&format!(
                        "level=ERROR msg=\"not ready: a check fails, and probes are told 503 until it passes\" err={e:?}"
                    ));
                }
                return (StatusCode::SERVICE_UNAVAILABLE, "not ready");
            }
        }
        if self.failing.swap(0, Ordering::AcqRel) != 0 {
            paydirt::log::say("level=INFO msg=\"ready again: every check passes\"");
        }
        (StatusCode::OK, "ok")
    }
}

fn probed((status, say): (StatusCode, &'static str)) -> Response {
    let mut res = Response::new(Body::from(format!("{say}\n")));
    *res.status_mut() = status;
    let h = res.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    // An answer kept is one about some earlier moment.
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

/// `router` with the two probes on it, when the app gave a [Ready].
pub(crate) fn mount(router: Router, spec: &Serving) -> Router {
    let Some(ready) = spec.ready.clone() else {
        return router;
    };
    router
        .route(
            LIVE,
            // It asks nothing on purpose: what probes it restarts the process,
            // which mends no database.
            get(|| async { probed((StatusCode::OK, "ok")) }).fallback(crate::edge::only_read),
        )
        .route(
            READY,
            get(move || {
                let ready: Arc<Ready> = ready.clone();
                async move { probed(ready.asked().await) }
            })
            .fallback(crate::edge::only_read),
        )
}
