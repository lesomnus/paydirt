//! Whether a store that can sign an upload does (payday's `asset/direct.go`):
//! asked as the process starts ([Store::check]) and at each ask
//! ([Store::ask]), and said where an operator reads it.
use super::error::log;
use super::{Error, Store};
use crate::refusal::{ConnectError, ErrorCode, Reason, after, refuse};
use flob::SystemTime;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

/// How long a client is told to wait for a store that gave no answer.
pub(super) const RETRY_UNANSWERED: Duration = Duration::from_secs(5);

/// How long a cause that was logged is not logged again: once for a cause and
/// not once for a request, and again while it lasts.
const SAY_AGAIN: Duration = Duration::from_secs(60 * 60);

/// An ask of a store that can sign an upload and will not. The words are the
/// caller's to read and so name nothing of the store; the cause is on the log.
/// FailedPrecondition, not Unavailable: the next replica reads the same
/// credential, and nothing a client sends changes the answer.
pub(super) fn no_direct_upload() -> Error {
    Error::connect(refuse(
        Reason::NoDirectUpload,
        "this server cannot have a file sent to its store; its operator has to set the store up for it",
    ))
}

/// An ask of a store that did not answer whether it signs, or failed to sign.
pub(super) fn upload_unanswered() -> Error {
    Error::connect(after(
        RETRY_UNANSWERED,
        ConnectError::new(
            ErrorCode::Unavailable,
            "the file store did not answer; try again",
        ),
    ))
}

/// The causes a store gave for not signing an upload, and when each was last
/// logged.
#[derive(Default)]
pub(super) struct Unsigned(Mutex<BTreeMap<String, SystemTime>>);

impl Unsigned {
    /// Whether `cause` is to be logged now.
    pub(super) fn first(&self, cause: &str, now: SystemTime) -> bool {
        let mut said = self.0.lock().unwrap_or_else(|e| e.into_inner());
        said.retain(|_, at| now.duration_since(*at).map_or(true, |d| d < SAY_AGAIN));
        if said.contains_key(cause) {
            return false;
        }
        said.insert(cause.to_owned(), now);
        true
    }
}

impl Store {
    /// Asks a store that can take an upload straight from a client whether it
    /// does ([flob::PresignChecker]: a bucket). A server asks it once as it
    /// starts, and does not serve on an error.
    ///
    /// A bucket that will not is refused with what it said, or, with
    /// [super::Options::upload_through_server], logged. One that gave no
    /// answer is logged and is no refusal, since a bucket that is away for a
    /// minute is no reason not to come up: an ask is Unavailable until it
    /// answers. A store that cannot sign -- a directory, a database, memory --
    /// has nothing to say. It does not prove the right to write the uploads'
    /// own keys, which only an upload does.
    pub async fn check(&self) -> Result<(), String> {
        let Some(c) = flob::as_presign_checker(&**self.stores()) else {
            return Ok(());
        };
        match c.check_presign().await {
            Ok(()) => Ok(()),
            Err(e @ flob::Error::PresignUnavailable(_)) if !self.through => Err(format!(
                "assets: the file store can take an upload straight from a client and will not ({e}); set the store up for it -- its credential may have no right to `probe/` -- or have every upload go through this server with `assets.upload_through_server: true`"
            )),
            Err(e) => {
                self.say_unsigned(&e);
                Ok(())
            }
        }
    }

    /// Logs why a store that can sign an upload did not, once for each cause.
    pub(super) fn say_unsigned(&self, err: &flob::Error) {
        let refused = matches!(err, flob::Error::PresignUnavailable(_));
        let text = err.to_string();
        // What tells two causes apart. No answer is one, whatever the network
        // said this time. A refusal's is read up to the service's own XML,
        // whose request identifier is another each time.
        let cause = if refused {
            text.split('<').next().unwrap_or_default()
        } else {
            "no answer"
        };
        if !self.unsigned.first(cause, SystemTime::now()) {
            return;
        }
        let what = match (self.through, refused) {
            (true, _) => "uploads go through this server (assets.upload_through_server)",
            (false, true) => "every upload is refused until it does",
            (false, false) => "asks are refused until it does",
        };
        log(&format!(
            "asset: the file store did not sign an upload; {what}: {text}"
        ));
    }
}
