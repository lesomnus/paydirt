//! The protections a Checker and a Lister are called inside: a bounded number
//! of calls outstanding, a timeout, and a panic or an error read as "could not
//! say" -- payday's `decision.Bound`.
use super::Failed;
use crate::{Fault, Result};
use futures_channel::oneshot;
use futures_util::{
    FutureExt,
    future::{BoxFuture, Either, select},
};
use std::{
    collections::VecDeque,
    future::Future,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::Duration,
};

/// A timer: a future that is ready once the duration has passed.
pub type Sleep = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

pub(super) const BUSY: &str = "relation checker is busy";
pub(super) const FAILED: &str = "relation checker failed";
const LATE: &str = "relation checker did not answer in time";

#[cfg(all(feature = "relations", not(target_arch = "wasm32")))]
pub(super) fn default_sleep() -> Option<Sleep> {
    Some(Arc::new(|d| Box::pin(tokio::time::sleep(d))))
}
#[cfg(not(all(feature = "relations", not(target_arch = "wasm32"))))]
pub(super) fn default_sleep() -> Option<Sleep> {
    None
}

pub(super) struct Bound {
    timeout: Duration,
    sleep: Sleep,
    slots: Arc<Slots>,
}

struct Slots {
    limit: usize,
    state: Mutex<State>,
}
#[derive(Default)]
struct State {
    used: usize,
    // Each waiter is handed a slot whole: the one given back goes to the
    // first still waiting, so a burst is served in order and a slot is never
    // free while somebody waits for one.
    waiting: VecDeque<oneshot::Sender<()>>,
}

/// A slot taken; given back when dropped.
struct Slot(Arc<Slots>);
impl Drop for Slot {
    fn drop(&mut self) {
        let mut s = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        while let Some(w) = s.waiting.pop_front() {
            if w.send(()).is_ok() {
                return;
            }
        }
        s.used -= 1;
    }
}

impl Bound {
    pub(super) fn new(timeout: Duration, limit: usize, sleep: Sleep) -> Self {
        Self {
            timeout,
            sleep,
            slots: Arc::new(Slots {
                limit,
                state: Default::default(),
            }),
        }
    }

    fn take(&self) -> Option<Slot> {
        let mut s = self.slots.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.used < self.slots.limit {
            s.used += 1;
            return Some(Slot(self.slots.clone()));
        }
        None
    }

    /// A slot, waiting for one up to the timeout.
    async fn wait(&self) -> Option<Slot> {
        let rx = {
            let mut s = self.slots.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.used < self.slots.limit {
                s.used += 1;
                return Some(Slot(self.slots.clone()));
            }
            let (tx, rx) = oneshot::channel();
            s.waiting.push_back(tx);
            rx
        };
        match select(rx, (self.sleep)(self.timeout)).await {
            Either::Left((Ok(()), _)) => Some(Slot(self.slots.clone())),
            Either::Left((Err(_), _)) => None,
            Either::Right((_, mut rx)) => {
                // Closed first, so no slot is handed to a waiter that left;
                // one handed over in the meantime is ours, and given back.
                rx.close();
                match rx.try_recv() {
                    Ok(Some(())) => Some(Slot(self.slots.clone())),
                    _ => None,
                }
            }
        }
    }

    /// Runs `call` in a slot, taken at once (`wait` false) or waited for, and
    /// bounded by the timeout once the slot is taken: so the worst case of one
    /// call is a timeout waiting and a timeout asking.
    pub(super) async fn run<T, F>(&self, wait: bool, call: F) -> Result<T>
    where
        F: Future<Output = std::result::Result<T, Failed>> + Send + 'static,
    {
        let slot = if wait { self.wait().await } else { self.take() };
        let Some(slot) = slot else {
            return Err(Fault::unavailable(BUSY));
        };
        let called = AssertUnwindSafe(call).catch_unwind();
        let answer = match select(Box::pin(called), (self.sleep)(self.timeout)).await {
            Either::Left((Ok(Ok(v)), _)) => Ok(v),
            // Whatever it says, it is that it could not say; a panic is no
            // answer either, and never read as a yes.
            Either::Left((Ok(Err(_)), _)) | Either::Left((Err(_), _)) => {
                Err(Fault::unavailable(FAILED))
            }
            Either::Right(_) => Err(Fault::deadline(LATE)),
        };
        drop(slot);
        answer
    }
}
