//! The files a request names on the command line (payday's `pdcmd/files.go`):
//! where a `payday.Asset` is expected, `"@path"` is that file.
//!
//! ```text
//! app robot patch @acme/arm-01 '{"manual": "@./manual.pdf"}'
//! ```
//!
//! Every file is opened as the request is read, so that one that cannot be
//! read is the command line's mistake before anything is uploaded or called.
//! With a client the file is uploaded before the call, to the namespace of
//! the caller's own tenant or of the one `--files-for` names, and written as
//! the `ref` the upload answered; with none its bytes are written inside the
//! call, `embedded`. Either way `name` is the file's base name and
//! `media_type` what its extension says, and nothing for an extension that
//! says nothing.
use super::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::{ConnectError, ErrorCode};
use paydirt::asset::client::{Client, Upload, media_type_of, violations};
use paydirt::refusal::{Reason, reason_of};
use serde_json::{Value, json};
use std::path::PathBuf;

/// The message a `"@path"` stands in for.
const ASSET: &str = "payday.Asset";

/// The tenant `--files-for` names: an identifier of a tenant, and nothing
/// else -- a holder's would put the file in a namespace no row is of.
pub(super) fn files_for(v: &str, policies: &paydirt_store::Policies) -> Result<[u8; 16]> {
    let id = uuid::Uuid::parse_str(v)
        .map_err(|e| format!("--files-for {v}: not a tenant's identifier: {e}"))?;
    let tenant = policies
        .iter()
        .find(|(_, p)| p.entity.get("tenant").is_some())
        .map(|(n, _)| n.as_str());
    if let Some(domain) = tenant.and_then(|t| __APP_CRATE__::transport::domains().lookup(t)) {
        __APP_CRATE__::transport::domains()
            .check_id(id.as_bytes(), domain)
            .map_err(|e| format!("--files-for {v}: {}", e.message))?;
    }
    Ok(id.into_bytes())
}

/// One `"@path"`: where in the request it is, and the file.
struct Slot {
    at: Vec<String>,
    path: PathBuf,
}

/// The files a request names, opened as it is read and sent once all of it
/// has been.
pub(super) struct Named {
    tenant: Option<[u8; 16]>,
    slots: Vec<Slot>,
    embedded: Vec<String>,
    uploaded: Vec<String>,
}

impl Named {
    pub(super) fn new(tenant: Option<[u8; 16]>) -> Self {
        Self {
            tenant,
            slots: Vec::new(),
            embedded: Vec::new(),
            uploaded: Vec::new(),
        }
    }

    /// Finds every `"@path"` of `body`, a request of `ty`, and checks that
    /// its file can be read: a file not there, or a directory, is refused at
    /// its field, `REQ: <field>: ...`, before anything is sent.
    pub(super) fn find(&mut self, body: &mut Value, ty: &str, schema: &Value) -> Result<()> {
        let mut found = Vec::new();
        walk(body, ty, schema, &mut Vec::new(), &mut found)?;
        for (at, text) in found {
            let shown = at.join(".");
            let p = text.strip_prefix('@').unwrap_or(&text);
            if p.is_empty() {
                return Err(format!("REQ: {shown}: {text:?} names no file: a file is \"@\" and its path").into());
            }
            let path = PathBuf::from(p);
            let refused = |why: String| -> Box<dyn std::error::Error> { format!("REQ: {shown}: {why}").into() };
            let meta = std::fs::metadata(&path).map_err(|e| refused(format!("open {p}: {e}")))?;
            if meta.is_dir() {
                return Err(refused(format!("{p} is a directory, and a file is what is written here")));
            }
            std::fs::File::open(&path).map_err(|e| refused(format!("open {p}: {e}")))?;
            self.slots.push(Slot { at, path });
        }
        Ok(())
    }

    /// Uploads each file, or embeds it when there is no client, and fills its
    /// place in `body`.
    pub(super) async fn send(
        &mut self,
        body: &mut Value,
        files: impl FnOnce() -> Result<Option<Client>>,
    ) -> Result<()> {
        if self.slots.is_empty() {
            return Ok(());
        }
        let client = files()?;
        for s in &self.slots {
            let name = s
                .path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let ty = media_type_of(&name);
            let shown = s.path.display().to_string();
            let mut a = match &client {
                None => {
                    let b = std::fs::read(&s.path).map_err(|e| format!("{shown}: {e}"))?;
                    self.embedded.push(shown);
                    json!({"embedded": STANDARD.encode(b)})
                }
                Some(c) => {
                    let mut o = Upload::default();
                    if let Some(t) = self.tenant {
                        o = o.tenant(t);
                    }
                    let up = c.upload_file(&s.path, o).await.map_err(|e| self.unsent(&shown, e))?;
                    self.uploaded.push(shown);
                    let r = up.to_json()["ref"].clone();
                    json!({"ref": r})
                }
            };
            a["name"] = json!(name);
            if !ty.is_empty() {
                a["mediaType"] = json!(ty);
            }
            *place(body, &s.at) = a;
        }
        Ok(())
    }

    /// The refusal of the upload of `path`, with `--files-for` named where
    /// the caller is of no tenant and named none, and what to change where the
    /// server takes no file for the tenant it named.
    fn unsent(&self, path: &str, e: ConnectError) -> Box<dyn std::error::Error> {
        let mut out = ConnectError::new(e.code, format!("upload {path}: {}", e.message.as_deref().unwrap_or_default()));
        out.details = e.details.clone();
        match self.tenant {
            None if reason_of(&e) == Some(Reason::NoTenant) => with_hint(
                &out,
                "this caller is of no tenant of its own: say the tenant of the row the file is for with --files-for <tenant>".into(),
            ),
            Some(t) if e.code == ErrorCode::NotFound => with_hint(&out, format!(
                "the server takes no file from this caller for tenant {} (--files-for): it takes them for the caller's own tenant, and for another only where the app says so (Handler::with_tenant_rule)",
                paydirt::format_id(&t).unwrap_or_default(),
            )),
            _ => Box::new(out),
        }
    }

    /// `err`, a refusal of a call that carried files, with what to do about
    /// it: a file the server would not take inside the call, or one that
    /// went to a namespace the row did not take it from.
    pub(super) fn explain(&self, err: Box<dyn std::error::Error>) -> Box<dyn std::error::Error> {
        let Some(e) = err.downcast_ref::<ConnectError>() else {
            return err;
        };
        let vs = violations(e);
        let on = |leaf: &str| {
            vs.iter()
                .any(|(f, _)| f == leaf || f.ends_with(&format!(".{leaf}")))
        };
        if !self.uploaded.is_empty() {
            if e.code != ErrorCode::FailedPrecondition || !on("ref.digest") {
                return err;
            }
            let files = self.uploaded.join(", ");
            let hint = match self.tenant {
                None => format!("{files} was uploaded for the caller's own tenant, and a row takes only a file uploaded for its own: for a row of another tenant, say that tenant with --files-for <tenant>"),
                Some(t) => format!("{files} was uploaded for tenant {} (--files-for), and a row takes only a file uploaded for its own: is the row of that one?", paydirt::format_id(&t).unwrap_or_default()),
            };
            return with_hint(e, hint);
        }
        // Too large for a message says no reason, being refused before any of
        // the server's code ran; a rate limit says one, and is not this.
        let large = e.code == ErrorCode::ResourceExhausted && matches!(reason_of(e), None | Some(Reason::TooLarge));
        if self.embedded.is_empty() || !(large || on("embedded")) {
            return err;
        }
        with_hint(e, format!(
            "{} was sent inside the call, since this command has no address to upload files to, and the server takes only a small file that way: run the command against the server's HTTP address ({}) to upload it",
            self.embedded.join(", "),
            paydirt::environment::PAYDIRT_URL,
        ))
    }
}

/// `e` with `hint` after its message, its code and details as they were.
fn with_hint(e: &ConnectError, hint: String) -> Box<dyn std::error::Error> {
    let mut out = ConnectError::new(
        e.code,
        format!("{}\n{hint}", e.message.as_deref().unwrap_or_default()),
    );
    out.details = e.details.clone();
    Box::new(out)
}

/// Refuses, for `--in protojson`, a string where a `payday.Asset` is
/// expected: protojson exactly, where a string is not one.
pub(super) fn no_paths(body: &Value, ty: &str, schema: &Value) -> Result<()> {
    let mut body = body.clone();
    let mut found = Vec::new();
    walk(&mut body, ty, schema, &mut Vec::new(), &mut found)?;
    match found.first() {
        Some((at, _)) => Err(format!(
            "REQ: {}: a string is not a {ASSET} in protojson, and `--in protojson` reads no \"@path\"",
            at.join(".")
        )
        .into()),
        None => Ok(()),
    }
}

/// Every string of `v`, a value of `ty`, where a `payday.Asset` is
/// expected, with where it is.
fn walk(
    v: &mut Value,
    ty: &str,
    schema: &Value,
    at: &mut Vec<String>,
    found: &mut Vec<(Vec<String>, String)>,
) -> Result<()> {
    if ty == ASSET {
        if let Some(text) = v.as_str() {
            found.push((at.clone(), text.to_owned()));
        }
        return Ok(());
    }
    if let Value::Array(items) = v {
        for (i, item) in items.iter_mut().enumerate() {
            at.push(i.to_string());
            walk(item, ty, schema, at, found)?;
            at.pop();
        }
        return Ok(());
    }
    let Some(fields) = schema[ty]["fields"].as_array() else {
        return Ok(());
    };
    let Some(obj) = v.as_object_mut() else {
        return Ok(());
    };
    for (k, v) in obj.iter_mut() {
        let field = if schema[ty]["map"] == true {
            fields.iter().find(|f| f["number"] == 2)
        } else {
            fields
                .iter()
                .find(|f| f["name"] == k.as_str() || f["proto"] == k.as_str())
        };
        let Some(target) = field.and_then(|f| f["target"].as_str()).filter(|t| !t.is_empty()) else {
            continue;
        };
        at.push(k.clone());
        walk(v, target, schema, at, found)?;
        at.pop();
    }
    Ok(())
}

/// The value at `at` in `v`, which [walk] found there.
fn place<'a>(v: &'a mut Value, at: &[String]) -> &'a mut Value {
    at.iter().fold(v, |v, k| match v {
        Value::Array(items) => &mut items[k.parse::<usize>().unwrap_or(0)],
        other => &mut other[k.as_str()],
    })
}
