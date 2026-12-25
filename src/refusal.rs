//! What a refusal says beside its code and its sentence, as payday's `pderr`
//! puts it: the fields a request got wrong (`google.rpc.BadRequest`), why,
//! where one code is several causes (`google.rpc.ErrorInfo`), and how long to
//! wait, where waiting is the answer (`google.rpc.RetryInfo`).
//!
//! A page reads the three through `@lesomnus/payday/pderr`, so a reason's
//! spelling, its meaning and its code are a contract, and the sentence beside
//! it is not.
use base64::{Engine, engine::general_purpose::STANDARD, engine::general_purpose::STANDARD_NO_PAD};
use connectrpc::ErrorDetail;
pub use connectrpc::{ConnectError, ErrorCode};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The `domain` of every `ErrorInfo` that says one of these reasons. An app
/// with reasons of its own says them under a domain of its own.
pub const DOMAIN: &str = "payday";

/// Why a call was refused, for a cause a caller has to tell from another of
/// the same code (payday's `pderr.Reason`). Most refusals have none.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Reason {
    /// A Patch or an Apply tested the row and found it otherwise: read it again.
    PatchTestFailed,
    /// An Erase of a row another row still names.
    RowInUse,
    /// A file named by a digest nothing was uploaded under for the tenant.
    FileNotUploaded,
    /// A file that would go straight to a store that will not take it.
    NoDirectUpload,
    /// A call served as a member of a tenant, from a caller who is in none.
    NoTenant,
    /// A List that names no rows, from a caller who may read more of them
    /// than it is narrowed by.
    TooManyReadable,
    /// A caller asking faster than it may: served after the wait beside it.
    RateLimited,
    /// A stream ended because its subscriber did not keep up, or its broker
    /// lost it: open it again at once.
    FellBehind,
    /// A message or an upload larger than the server takes.
    TooLarge,
    /// One call that counts as more calls than a caller may make at once.
    CallTooCostly,
    /// A bearer token this server does not know, or no longer honours.
    UnknownToken,
    /// A stream that outlived the credential it was opened with.
    CredentialExpired,
    /// A credential, or what it is allowed, that changed under a call.
    CredentialChanged,
    /// A stream of changes asked of a deployment that publishes none.
    NoBroker,
    /// A method the server has and no caller may call.
    MethodClosed,
}

impl Reason {
    pub const ALL: [Self; 15] = [
        Self::PatchTestFailed,
        Self::RowInUse,
        Self::FileNotUploaded,
        Self::NoDirectUpload,
        Self::NoTenant,
        Self::TooManyReadable,
        Self::RateLimited,
        Self::FellBehind,
        Self::TooLarge,
        Self::CallTooCostly,
        Self::UnknownToken,
        Self::CredentialExpired,
        Self::CredentialChanged,
        Self::NoBroker,
        Self::MethodClosed,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PatchTestFailed => "PATCH_TEST_FAILED",
            Self::RowInUse => "ROW_IN_USE",
            Self::FileNotUploaded => "FILE_NOT_UPLOADED",
            Self::NoDirectUpload => "NO_DIRECT_UPLOAD",
            Self::NoTenant => "NO_TENANT",
            Self::TooManyReadable => "TOO_MANY_READABLE",
            Self::RateLimited => "RATE_LIMITED",
            Self::FellBehind => "FELL_BEHIND",
            Self::TooLarge => "TOO_LARGE",
            Self::CallTooCostly => "CALL_TOO_COSTLY",
            Self::UnknownToken => "UNKNOWN_TOKEN",
            Self::CredentialExpired => "CREDENTIAL_EXPIRED",
            Self::CredentialChanged => "CREDENTIAL_CHANGED",
            Self::NoBroker => "NO_BROKER",
            Self::MethodClosed => "METHOD_CLOSED",
        }
    }

    /// The one code a refusal for this reason has.
    pub fn code(self) -> ErrorCode {
        match self {
            Self::PatchTestFailed
            | Self::RowInUse
            | Self::FileNotUploaded
            | Self::NoDirectUpload
            | Self::NoTenant
            | Self::TooManyReadable => ErrorCode::FailedPrecondition,
            Self::RateLimited | Self::FellBehind | Self::TooLarge => ErrorCode::ResourceExhausted,
            Self::CallTooCostly => ErrorCode::InvalidArgument,
            Self::UnknownToken | Self::CredentialExpired | Self::CredentialChanged => {
                ErrorCode::Unauthenticated
            }
            Self::NoBroker | Self::MethodClosed => ErrorCode::Unimplemented,
        }
    }
}

/// Refuses for `reason`, with its code and the reason beside it.
pub fn refuse(reason: Reason, message: impl Into<String>) -> ConnectError {
    because(reason, ConnectError::new(reason.code(), message))
}

/// `err` with `reason` beside it, its code, its message and every other
/// detail as they were. One of another code than the reason's comes back
/// untouched, and so does one that already says a reason of payday's.
pub fn because(reason: Reason, err: ConnectError) -> ConnectError {
    if err.code != reason.code() || said(&err).is_some() {
        return err;
    }
    let mut info = Vec::new();
    bytes(1, reason.as_str().as_bytes(), &mut info);
    bytes(2, DOMAIN.as_bytes(), &mut info);
    err.with_detail(detail("google.rpc.ErrorInfo", &info))
}

/// `err` with how long to wait before the same call is made again: only for a
/// refusal that waiting is the answer to.
pub fn after(wait: Duration, err: ConnectError) -> ConnectError {
    let mut delay = Vec::new();
    for (tag, v) in [(1, wait.as_secs()), (2, u64::from(wait.subsec_nanos()))] {
        if v != 0 {
            varint(tag << 3, &mut delay);
            varint(v, &mut delay);
        }
    }
    let mut info = Vec::new();
    bytes(1, &delay, &mut info);
    err.with_detail(detail("google.rpc.RetryInfo", &info))
}

/// `err` with the fields the request got wrong, each its path from the root of
/// the request in proto field names, and what is wrong with it.
pub fn violating<'a>(
    violations: impl IntoIterator<Item = (&'a str, &'a str)>,
    err: ConnectError,
) -> ConnectError {
    let mut all = Vec::new();
    for (field, description) in violations {
        let mut one = Vec::new();
        bytes(1, field.as_bytes(), &mut one);
        bytes(2, description.as_bytes(), &mut one);
        bytes(1, &one, &mut all);
    }
    err.with_detail(detail("google.rpc.BadRequest", &all))
}

/// `request` as the JSON a store is handed, an `Any` in the store's form
/// ([`crate::any`]). A value JSON has no form for, such
/// as a `Timestamp` out of its range, is refused at its field.
pub fn request<T: Serialize>(request: &T) -> Result<serde_json::Value, ConnectError> {
    let mut track = serde_path_to_error::Track::new();
    let json = serde_path_to_error::Serializer::new(serde_json::value::Serializer, &mut track);
    crate::any::stored(|| request.serialize(json)).map_err(|err| {
        let why = err.to_string();
        let path = track.path();
        if path.iter().next().is_none() {
            return ConnectError::invalid_argument(why);
        }
        // The path is of JSON names, and a violation's of proto names.
        let mut field = String::new();
        for c in path.to_string().chars() {
            if c.is_ascii_uppercase() {
                field.push('_');
            }
            field.push(c.to_ascii_lowercase());
        }
        let err = ConnectError::invalid_argument(format!("{field}: {why}"));
        violating([(&*field, &*why)], err)
    })
}

/// The reason of payday's `err` says, if it says one this server knows.
pub fn reason_of(err: &ConnectError) -> Option<Reason> {
    let said = said(err)?;
    Reason::ALL.into_iter().find(|r| r.as_str() == said)
}

/// How long `err` says to wait before the same call is made again.
pub fn retry_after(err: &ConnectError) -> Option<Duration> {
    let info = details(err, "google.rpc.RetryInfo").next()?;
    let delay = fields(&info)
        .into_iter()
        .find_map(|(n, v)| match v {
            Wire::Bytes(b) if n == 1 => Some(b.to_vec()),
            _ => None,
        })
        .unwrap_or_default();
    let of = |k: u64| {
        fields(&delay)
            .into_iter()
            .find_map(|(n, v)| match v {
                Wire::Varint(v) if n == k => Some(v),
                _ => None,
            })
            .unwrap_or_default()
    };
    Some(Duration::new(of(1), u32::try_from(of(2)).ok()?))
}

/// The field violations of `err`: each field and what is wrong with it.
pub fn violations(err: &ConnectError) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for all in details(err, "google.rpc.BadRequest") {
        for (n, v) in fields(&all) {
            if let (1, Wire::Bytes(one)) = (n, v) {
                out.push((text(one, 1), text(one, 2)));
            }
        }
    }
    out
}

/// The reason under payday's domain, known here or not.
fn said(err: &ConnectError) -> Option<String> {
    details(err, "google.rpc.ErrorInfo")
        .find(|b| text(b, 2) == DOMAIN)
        .map(|b| text(&b, 1))
}

/// A detail as Connect carries it. The value is padded, which Connect lets a
/// server do and has every client read: drpc-rs decodes it into the frame's
/// `details` with a decoder that drops an unpadded one.
fn detail(name: &str, message: &[u8]) -> ErrorDetail {
    ErrorDetail {
        type_url: name.into(),
        value: Some(STANDARD.encode(message)),
        debug: None,
    }
}

/// The messages of the details of `err` that are a `name`, whether the type
/// is said bare or as a URL.
fn details<'a>(err: &'a ConnectError, name: &'a str) -> impl Iterator<Item = Vec<u8>> + 'a {
    err.details
        .iter()
        .filter(move |d| d.type_url.rsplit('/').next() == Some(name))
        .filter_map(|d| {
            let value = d.value.as_deref().unwrap_or("").trim_end_matches('=');
            STANDARD_NO_PAD.decode(value).ok()
        })
}

fn varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn bytes(field: u64, data: &[u8], out: &mut Vec<u8>) {
    varint(field << 3 | 2, out);
    varint(data.len() as u64, out);
    out.extend_from_slice(data);
}

enum Wire<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

/// The fields of the message `b`, by number, up to the first that is neither
/// a varint nor length-delimited, or is cut short.
fn fields(b: &[u8]) -> Vec<(u64, Wire<'_>)> {
    fn read(b: &[u8], i: &mut usize) -> Option<u64> {
        let (mut v, mut shift) = (0u64, 0);
        loop {
            let byte = *b.get(*i)?;
            *i += 1;
            v |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(v);
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
    }
    let (mut i, mut out) = (0, Vec::new());
    while i < b.len() {
        let Some(tag) = read(b, &mut i) else { break };
        let Some(v) = read(b, &mut i) else { break };
        match tag & 7 {
            0 => out.push((tag >> 3, Wire::Varint(v))),
            2 => {
                let end = usize::try_from(v).ok().and_then(|n| i.checked_add(n));
                let Some(v) = end.and_then(|end| b.get(i..end)) else {
                    break;
                };
                out.push((tag >> 3, Wire::Bytes(v)));
                i += v.len();
            }
            _ => break,
        }
    }
    out
}

fn text(b: &[u8], field: u64) -> String {
    fields(b)
        .into_iter()
        .find_map(|(n, v)| match v {
            Wire::Bytes(v) if n == field => Some(String::from_utf8_lossy(v).into_owned()),
            _ => None,
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reason_is_spelled_one_way_and_said_once() {
        for r in Reason::ALL {
            // The runtime's Fault carries it between the workers of a sandbox.
            assert_eq!(serde_json::to_value(r).unwrap(), r.as_str());
            let err = refuse(r, "no");
            assert_eq!((err.code, reason_of(&err)), (r.code(), Some(r)));
            assert_eq!(because(r, err).details.len(), 1);
        }
        // Another code, and an app's own reason, are left as they were.
        let gone = because(Reason::RowInUse, ConnectError::not_found("gone"));
        assert!(gone.details.is_empty());
        let mut app = Vec::new();
        bytes(1, b"ROW_IN_USE", &mut app);
        bytes(2, b"app", &mut app);
        let app = ConnectError::failed_precondition("no")
            .with_detail(detail("type.googleapis.com/google.rpc.ErrorInfo", &app));
        assert_eq!(reason_of(&app), None);
        assert_eq!(
            reason_of(&because(Reason::RowInUse, app)),
            Some(Reason::RowInUse)
        );
    }

    #[test]
    fn a_value_json_has_no_form_for_is_refused_at_its_field() {
        struct Never;
        impl Serialize for Never {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("no time"))
            }
        }
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Filter {
            #[serde(skip_serializing_if = "Option::is_none")]
            date_attested_from: Option<Never>,
        }
        #[derive(Serialize)]
        struct List {
            filters: Vec<Filter>,
        }
        let of = |vs: Vec<Option<Never>>| List {
            filters: vs
                .into_iter()
                .map(|date_attested_from| Filter { date_attested_from })
                .collect(),
        };
        assert_eq!(
            request(&of(vec![None])).unwrap(),
            serde_json::json!({"filters":[{}]})
        );
        let err = request(&of(vec![None, Some(Never)])).unwrap_err();
        let field = "filters[1].date_attested_from";
        assert_eq!(violations(&err), [(field.into(), "no time".into())]);
        assert_eq!(err.message.as_deref(), Some(&*format!("{field}: no time")));
        assert!(violations(&request(&Never).unwrap_err()).is_empty());
    }

    #[test]
    fn a_wait_and_the_fields_are_read_back() {
        for wait in [
            Duration::ZERO,
            Duration::from_millis(1),
            Duration::new(90_061, 999_999_999),
        ] {
            let err = after(wait, refuse(Reason::RateLimited, "wait"));
            assert_eq!(retry_after(&err), Some(wait));
        }
        let long = "가".repeat(100);
        let vs = [("slug.tenant.alias", "is empty"), ("", long.as_str())];
        let err = violating(vs, ConnectError::invalid_argument("no"));
        let read = violations(&err);
        let read: Vec<_> = read.iter().map(|(f, d)| (f.as_str(), d.as_str())).collect();
        assert_eq!(read, vs);
        assert_eq!((retry_after(&err), reason_of(&err)), (None, None));
    }
}
