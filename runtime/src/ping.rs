//! Whether the app's database answers, for what probes the process.
use crate::{Connection, Fault, Result};
use futures_channel::oneshot;
use std::sync::mpsc;

/// Asks a database whether it answers, over a connection of its own: the
/// store's is held by the calls being answered, however long they take.
///
/// One question is out at a time, on a thread of its own, and those asked
/// meanwhile are answered with it. So a database that does not answer has one
/// connection waiting on it and not one a probe, and the process ends without
/// waiting for that one.
pub struct Ping(mpsc::Sender<oneshot::Sender<Result<()>>>);

impl Ping {
    /// Connects when it is first asked, and again after a failure.
    pub fn new(url: &str) -> std::io::Result<Self> {
        let url = url.to_owned();
        let (ask, asked) = mpsc::channel::<oneshot::Sender<Result<()>>>();
        std::thread::Builder::new()
            .name("paydirt-ping".into())
            .spawn(move || {
                let mut db = None;
                while let Ok(first) = asked.recv() {
                    let mut waiting: Vec<_> =
                        std::iter::once(first).chain(asked.try_iter()).collect();
                    waiting.retain(|w| !w.is_canceled());
                    if waiting.is_empty() {
                        continue;
                    }
                    let said = match db.take() {
                        Some(db) => Ok(db),
                        None => Connection::open(&url),
                    }
                    .and_then(|mut c| c.ping().map(|()| db = Some(c)));
                    for w in waiting {
                        let _ = w.send(said.clone());
                    }
                }
            })?;
        Ok(Self(ask))
    }

    /// Whether the database answers. Whoever asks bounds how long it waits.
    pub fn ask(&self) -> impl Future<Output = Result<()>> + Send + use<> {
        let (answer, said) = oneshot::channel();
        let _ = self.0.send(answer);
        async move {
            said.await
                .unwrap_or_else(|_| Err(Fault::unavailable("nothing asks the database")))
        }
    }
}
