//! What the file store refuses with, as payday's `asset` package words it
//! (`asset/errors.go`), and its translation to a Connect error.
use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
use std::fmt;
use std::sync::Arc;

/// One field a request got wrong, as `google.rpc.BadRequest` carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub field: String,
    pub description: String,
}

impl Violation {
    pub fn new(field: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            description: description.into(),
        }
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.field.is_empty() {
            f.write_str(&self.description)
        } else {
            write!(f, "{}: {}", self.field, self.description)
        }
    }
}

/// A refusal of the store: a code, the sentence the caller reads, the fields
/// it is about, and -- for a store that failed -- the cause, which is for a
/// log and never for the caller (payday's `StoreError`).
#[derive(Clone)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    pub violations: Vec<Violation>,
    cause: Option<Arc<dyn std::error::Error + Send + Sync>>,
    too_large: bool,
    unclaimable: bool,
    connect: Option<Box<ConnectError>>,
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("code", &self.code)
            .field("message", &self.message)
            .field("violations", &self.violations)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl Error {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            violations: Vec::new(),
            cause: None,
            too_large: false,
            unclaimable: false,
            connect: None,
        }
    }

    /// InvalidArgument over `violations`, its message every one of them joined
    /// with "; ", as payday's `pderr.Invalid` writes it.
    pub fn invalid(violations: Vec<Violation>) -> Self {
        let message = violations
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        Self {
            violations,
            ..Self::new(ErrorCode::InvalidArgument, message)
        }
    }

    pub fn invalid_field(field: &str, why: &str) -> Self {
        Self::invalid(vec![Violation::new(field, why)])
    }

    /// What the gate's own reads refused with, passed through as it was.
    pub fn connect(err: ConnectError) -> Self {
        Self {
            connect: Some(Box::new(err.clone())),
            ..Self::new(err.code, err.message.clone().unwrap_or_default())
        }
    }

    /// A refusal of more bytes than an upload may be: ResourceExhausted, which
    /// a handler answers as 413 (payday's `ErrTooLarge`).
    pub fn too_large(limit: u64) -> Self {
        Self {
            too_large: true,
            ..Self::new(
                ErrorCode::ResourceExhausted,
                format!("the upload is larger than the {limit} bytes the server takes"),
            )
        }
    }

    pub fn is_too_large(&self) -> bool {
        self.too_large
    }

    /// A digest neither the namespace nor the store's pool holds (payday's
    /// `errUnclaimable`): what an ask is answered with an upload for.
    pub(crate) fn is_unclaimable(&self) -> bool {
        self.unclaimable
    }

    /// The store's own error, which is not quoted: a directory store's names
    /// the path it failed on, and an S3 store's the bucket.
    pub fn cause(&self) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
        self.cause.as_deref()
    }

    /// The Connect error a caller is answered with. A store's failure is
    /// said on the log here, its cause with it, and the caller reads only
    /// that it failed.
    pub fn into_connect(self) -> ConnectError {
        if let Some(cause) = &self.cause {
            log(&format!("asset: the file store failed: {cause}"));
        }
        if let Some(err) = self.connect {
            return *err;
        }
        let err = ConnectError::new(self.code, self.message);
        if self.violations.is_empty() {
            return err;
        }
        err.with_detail(bad_request(&self.violations))
    }
}

impl From<Error> for ConnectError {
    fn from(err: Error) -> Self {
        err.into_connect()
    }
}

/// `google.rpc.BadRequest` with its field violations, as the generated
/// transport writes the runtime's.
fn bad_request(violations: &[Violation]) -> ErrorDetail {
    fn varint(mut v: u64, out: &mut Vec<u8>) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }
    fn entry(tag: u8, data: &[u8], out: &mut Vec<u8>) {
        out.push(tag);
        varint(data.len() as u64, out);
        out.extend_from_slice(data);
    }
    let mut bytes = Vec::new();
    for v in violations {
        let mut detail = Vec::new();
        entry(10, v.field.as_bytes(), &mut detail);
        entry(18, v.description.as_bytes(), &mut detail);
        entry(10, &detail, &mut bytes);
    }
    use base64::Engine;
    ErrorDetail {
        type_url: "google.rpc.BadRequest".into(),
        value: Some(base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes)),
        debug: None,
    }
}

/// The store failed: Internal, in words of its own, with the store's error
/// kept for the log the server writes it to.
pub(crate) fn failed(err: flob::Error) -> Error {
    Error {
        cause: Some(Arc::new(err)),
        ..Error::new(
            ErrorCode::Internal,
            "the file store failed; it is on the server's log",
        )
    }
}

/// A `ref` whose digest neither the tenant's namespace nor the store's pool
/// holds: FailedPrecondition, the request well written and naming nothing.
pub(crate) fn unclaimable() -> Error {
    Error {
        unclaimable: true,
        violations: vec![Violation::new(
            "ref.digest",
            "nothing was uploaded under this digest",
        )],
        ..Error::new(
            ErrorCode::FailedPrecondition,
            "ref.digest: nothing was uploaded under this digest",
        )
    }
}

/// A call that named no tenant, which is a bug in the caller.
pub(crate) fn no_tenant() -> Error {
    Error::new(
        ErrorCode::Internal,
        "a file is a tenant's, and this was asked of none",
    )
}

pub(crate) fn not_found() -> Error {
    Error::new(
        ErrorCode::NotFound,
        "no file of this tenant has this digest",
    )
}

/// payday's `asset.At`: every field the refusal names moved underneath
/// `field`, the FailedPrecondition of a digest nothing was uploaded under
/// included, which keeps its code. What names no field comes back as it was.
pub fn at(field: &str, mut err: Error) -> Error {
    if err.connect.is_some() {
        return err;
    }
    match err.code {
        ErrorCode::InvalidArgument => {
            if err.violations.is_empty() {
                err.violations.push(Violation::new("", err.message.clone()));
            }
        }
        ErrorCode::FailedPrecondition if !err.violations.is_empty() => {}
        _ => return err,
    }
    let violations = err
        .violations
        .into_iter()
        .map(|v| Violation::new(join(field, &v.field), v.description))
        .collect();
    let code = err.code;
    Error {
        code,
        ..Error::invalid(violations)
    }
}

/// A path underneath a name, as payday's `pderr` puts it: "items" and "[2].x"
/// is "items[2].x".
fn join(field: &str, sub: &str) -> String {
    if field.is_empty() {
        sub.into()
    } else if sub.is_empty() {
        field.into()
    } else if sub.starts_with('[') {
        format!("{field}{sub}")
    } else {
        format!("{field}.{sub}")
    }
}

/// Says `line` on the server's log: standard error, where the server's own
/// lines go, and the worker's console in a browser, which has none. A test
/// reads what was said with [said].
pub(crate) fn log(line: &str) {
    #[cfg(not(target_arch = "wasm32"))]
    eprintln!("{line}");
    #[cfg(target_arch = "wasm32")]
    {
        use wasm_bindgen::{JsCast, JsValue};
        let g = js_sys::global();
        if let Ok(console) = js_sys::Reflect::get(&g, &JsValue::from_str("console"))
            && let Ok(f) = js_sys::Reflect::get(&console, &JsValue::from_str("log"))
                .and_then(|f| f.dyn_into::<js_sys::Function>())
        {
            let _ = f.call1(&console, &JsValue::from_str(line));
        }
    }
    #[cfg(test)]
    SAID.lock().unwrap().push(line.to_owned());
}

#[cfg(test)]
static SAID: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Every line [log] said, in this process: a test looks for a cause of its
/// own making, which no other test says.
#[cfg(test)]
pub(crate) fn said() -> String {
    SAID.lock().unwrap().join("\n")
}
