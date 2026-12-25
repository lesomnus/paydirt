//! What waits for one subscriber, counted the same on every broker (payday's
//! `watch/backlog.go`).
use super::{Event, Result, Subscription};
use futures_util::{Stream, StreamExt};
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
};

/// How a subscription a broker ended says so, in payday's words
/// (`watch.ErrBehind`): its subscriber did not keep up, or the broker lost its
/// place. A stream answers it ResourceExhausted: a client asks again at once
/// and is given what matches now.
pub const BEHIND: &str =
    "this stream fell behind and was cut off; ask again and you will be given what is there now";

/// How many changes one subscriber may have waiting before it is cut off with
/// [`BEHIND`], whichever broker carries them (payday's `watch.Backlog`).
///
/// Changes and not events, because how many changes an event holds is the
/// broker's business: `memory` and `postgres` hand over what a call wrote as
/// one event, NATS hands over one for each row, and the outbox's drain
/// publishes one for each row whichever it is. It is four calls of the 1000
/// rows an AddMany may add, or two with the outbox on, which publishes each
/// change again.
///
/// Every change of a waiting event counts, those outside the subscriber's
/// interest too, since all of them are held. An event of any size is taken by
/// a subscriber with nothing waiting.
pub const BACKLOG: usize = 4096;
/// How much one subscriber's waiting changes may hold, beside [`BACKLOG`]
/// (payday's `watch.BacklogBytes`).
pub const BACKLOG_BYTES: usize = 32 << 20;

/// What an event counts for against a backlog, and against the drain's rate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Weight {
    pub changes: usize,
    pub bytes: usize,
}
impl Weight {
    pub fn of(event: &Event) -> Self {
        // The two are base64 here and the bytes themselves in payday.
        let size = |text: &str| text.len() / 4 * 3;
        Self {
            // An event that says no change waits as one that says one.
            changes: event.changes.len().max(1),
            bytes: event
                .changes
                .iter()
                .map(|c| size(&c.resource) + size(&c.signal))
                .sum(),
        }
    }
}

#[derive(Default)]
struct State {
    events: VecDeque<(Arc<Event>, Weight)>,
    held: Weight,
    /// Nothing more is put here: the feed ended, or the subscriber left.
    ended: bool,
    waker: Option<Waker>,
}
type Shared = Arc<Mutex<State>>;
fn lock(shared: &Shared) -> MutexGuard<'_, State> {
    shared.lock().unwrap_or_else(|e| e.into_inner())
}
/// Ends what waits. The events are the caller's to drop, outside the lock.
fn finish(state: &mut State) -> (VecDeque<(Arc<Event>, Weight)>, Option<Waker>) {
    state.ended = true;
    state.held = Weight::default();
    (std::mem::take(&mut state.events), state.waker.take())
}

/// The two ends of what waits for one subscriber. An application's own broker
/// uses it to count as every other one does.
pub fn backlog() -> (Feed, Waiting) {
    let shared = Shared::default();
    (
        Feed(shared.clone()),
        Waiting {
            shared,
            told: false,
            guard: None,
        },
    )
}

/// The broker's end. The subscription ends with [`BEHIND`] once this is
/// dropped.
pub struct Feed(Shared);
impl Feed {
    /// Adds an event, and answers false when there is nobody to add it for:
    /// the subscriber left, or had too much waiting and was cut now. It never
    /// waits.
    pub fn put(&self, event: Arc<Event>) -> bool {
        let weight = Weight::of(&event);
        self.put_weighed(event, weight)
    }
    pub(super) fn put_weighed(&self, event: Arc<Event>, weight: Weight) -> bool {
        let mut state = lock(&self.0);
        if state.ended {
            return false;
        }
        // An event stops counting as it is taken, under this lock, so nobody
        // is cut for one it has.
        let fits = state.events.is_empty()
            || state.held.changes + weight.changes <= BACKLOG
                && state.held.bytes + weight.bytes <= BACKLOG_BYTES;
        if !fits {
            let (dropped, waker) = finish(&mut state);
            drop(state);
            drop(dropped);
            waker.into_iter().for_each(Waker::wake);
            return false;
        }
        state.held.changes += weight.changes;
        state.held.bytes += weight.bytes;
        state.events.push_back((event, weight));
        let waker = state.waker.take();
        drop(state);
        waker.into_iter().for_each(Waker::wake);
        true
    }
    /// Ends the subscription because the broker lost its place, whose `cause`
    /// is the log's: what was missed cannot be told, so the subscriber is told
    /// what one that fell behind is. Nothing is said of one that had left.
    #[cfg(any(feature = "watch-nats", feature = "watch-postgres"))]
    pub(super) fn lost(self, broker: &str, cause: &str) {
        if !lock(&self.0).ended {
            crate::log::say(&format!(
                "level=WARN msg=\"watch: a live subscription was interrupted\" broker={broker} cause={cause:?}"
            ));
        }
    }
}
impl Drop for Feed {
    fn drop(&mut self) {
        let (dropped, waker) = finish(&mut lock(&self.0));
        drop(dropped);
        waker.into_iter().for_each(Waker::wake);
    }
}

/// The subscriber's end: the events in the order they were put, and then
/// [`BEHIND`]. One that is cut is told at once and not given what waited, all
/// of which it reads again.
pub struct Waiting {
    shared: Shared,
    told: bool,
    guard: Option<Box<dyn Send>>,
}
impl Waiting {
    /// The subscription, which drops `guard` as it is dropped.
    pub fn holding(mut self, guard: impl Send + 'static) -> Subscription {
        self.guard = Some(Box::new(guard));
        self.boxed()
    }
}
impl Stream for Waiting {
    type Item = Result<Arc<Event>>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.told {
            return Poll::Ready(None);
        }
        let mut state = lock(&self.shared);
        if let Some((event, weight)) = state.events.pop_front() {
            state.held.changes -= weight.changes;
            state.held.bytes -= weight.bytes;
            return Poll::Ready(Some(Ok(event)));
        }
        if !state.ended {
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        drop(state);
        self.told = true;
        Poll::Ready(Some(Err(BEHIND.to_owned())))
    }
}
impl Drop for Waiting {
    fn drop(&mut self) {
        let ended = finish(&mut lock(&self.shared));
        drop(ended);
    }
}
