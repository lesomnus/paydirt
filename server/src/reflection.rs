//! gRPC's server reflection, `grpc.reflection.v1` and `v1alpha`, which is what
//! lets grpcurl and the like ask a server what it offers without holding its
//! protobuf definitions.
//!
//! It tells the whole schema, each service, message and field, to a caller with
//! no credential. No row is in it. It is off unless the deployment says
//! `serving.allow_reflection`.
//!
//! The two versions differ in name alone, and their messages are read and
//! written here by field number, as unknown fields of an `Empty`: a page has no
//! use for them, so only gRPC and binary protobuf are served.
use buffa::{UnknownField, UnknownFieldData, UnknownFields};
use buffa_descriptor::DescriptorPool;
use buffa_types::google::protobuf::Empty;
use connectrpc::{
    ConnectError, RequestContext, Response, ServiceStream, bidi_streaming_handler_fn,
};
use futures_util::StreamExt;
use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    sync::Arc,
};

const VERSIONS: [&str; 2] = [
    "grpc.reflection.v1.ServerReflection",
    "grpc.reflection.v1alpha.ServerReflection",
];
const METHOD: &str = "ServerReflectionInfo";

/// The path of each version's one RPC.
pub(crate) fn paths() -> impl Iterator<Item = String> {
    VERSIONS.iter().map(|v| format!("/{v}/{METHOD}"))
}

struct File {
    /// The file as it was compiled, options of the app's own kinds with it.
    bytes: Vec<u8>,
    imports: Vec<String>,
}

struct Schema {
    pool: DescriptorPool,
    files: HashMap<String, File>,
    services: Vec<String>,
}

fn texts(fields: &UnknownFields, number: u32) -> Vec<String> {
    fields
        .iter()
        .filter(|f| f.number == number)
        .filter_map(|f| match &f.data {
            UnknownFieldData::LengthDelimited(b) => String::from_utf8(b.clone()).ok(),
            _ => None,
        })
        .collect()
}
fn put(to: &mut UnknownFields, number: u32, data: UnknownFieldData) {
    to.push(UnknownField { number, data });
}
fn text(to: &mut UnknownFields, number: u32, v: &str) {
    put(
        to,
        number,
        UnknownFieldData::LengthDelimited(v.as_bytes().to_vec()),
    );
}
fn message(to: &mut UnknownFields, number: u32, v: &UnknownFields) {
    let mut bytes = Vec::with_capacity(v.encoded_len());
    v.write_to(&mut bytes);
    put(to, number, UnknownFieldData::LengthDelimited(bytes));
}

impl Schema {
    /// `set` is a `google.protobuf.FileDescriptorSet` with every file it
    /// imports, and `methods` what the server serves, as `Service/Method`.
    fn new<'a>(set: &[u8], methods: impl Iterator<Item = &'a str>) -> crate::Result<Self> {
        let pool = DescriptorPool::decode(set)?;
        let mut files = HashMap::new();
        for f in UnknownFields::decode_from_slice(set)? {
            let UnknownFieldData::LengthDelimited(bytes) = f.data else {
                continue;
            };
            let said = UnknownFields::decode_from_slice(&bytes)?;
            let name = texts(&said, 1).pop().unwrap_or_default();
            let imports = texts(&said, 3);
            files.insert(name, File { bytes, imports });
        }
        // Of what is served, what the schema describes: a client asks next
        // about each service it is told of.
        let services: BTreeSet<_> = methods
            .filter_map(|m| m.trim_start_matches('/').split_once('/'))
            .map(|(service, _)| service)
            .filter(|s| pool.service_by_name(s).is_some())
            .map(str::to_owned)
            .collect();
        Ok(Self {
            pool,
            files,
            services: services.into_iter().collect(),
        })
    }

    /// The file `name` and each it imports, but for those `sent` on this stream.
    fn with_imports(&self, name: &str, sent: &mut HashSet<String>) -> UnknownFields {
        let mut out = UnknownFields::new();
        let mut next = VecDeque::from([name.to_owned()]);
        let mut seen = HashSet::new();
        while let Some(name) = next.pop_front() {
            if !seen.insert(name.clone()) {
                continue;
            }
            let Some(file) = self.files.get(&name) else {
                continue;
            };
            next.extend(file.imports.iter().cloned());
            if sent.insert(name) {
                put(
                    &mut out,
                    1,
                    UnknownFieldData::LengthDelimited(file.bytes.clone()),
                );
            }
        }
        out
    }

    /// Answers one request of a stream, which was sent the files `sent`.
    fn answer(
        &self,
        asked: UnknownFields,
        sent: &mut HashSet<String>,
    ) -> Result<Empty, ConnectError> {
        // The `oneof message_request`: the last one written is the one asked.
        let Some((number, body)) = asked.iter().rev().find_map(|f| match &f.data {
            UnknownFieldData::LengthDelimited(b) if (3..=7).contains(&f.number) => {
                Some((f.number, b.clone()))
            }
            _ => None,
        }) else {
            return Err(ConnectError::invalid_argument(
                "a reflection request asks for one of the files, the extensions or the services",
            ));
        };
        let named = || String::from_utf8_lossy(&body).into_owned();
        let file = |file: Option<String>, what: String, sent: &mut HashSet<String>| {
            file.filter(|n| self.files.contains_key(n))
                .map(|n| (4, self.with_imports(&n, sent)))
                .ok_or(what)
        };
        let holding = |symbol: &str| {
            self.pool
                .file_containing_symbol(symbol)
                .and_then(|f| f.name.as_deref().map(str::to_owned))
        };
        let said = match number {
            3 => file(Some(named()), format!("no file {}", named()), sent),
            4 => file(holding(&named()), format!("no symbol {}", named()), sent),
            5 => {
                let of = UnknownFields::decode_from_slice(&body)
                    .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
                let kind = texts(&of, 1).pop().unwrap_or_default();
                let n = of
                    .iter()
                    .filter(|f| f.number == 2)
                    .find_map(|f| match f.data {
                        UnknownFieldData::Varint(v) => u32::try_from(v).ok(),
                        _ => None,
                    })
                    .unwrap_or_default();
                let found = self
                    .pool
                    .message_index(&kind)
                    .and_then(|m| self.pool.extension_for(m, n))
                    .and_then(|e| holding(e.full_name()));
                file(found, format!("no extension {n} of {kind}"), sent)
            }
            6 => {
                let kind = named();
                self.pool
                    .message_index(&kind)
                    .map(|m| {
                        let mut out = UnknownFields::new();
                        text(&mut out, 1, &kind);
                        for e in self.pool.extensions_of(m) {
                            put(
                                &mut out,
                                2,
                                UnknownFieldData::Varint(u64::from(e.field().number())),
                            );
                        }
                        (5, out)
                    })
                    .ok_or(format!("no message {kind}"))
            }
            _ => {
                let mut out = UnknownFields::new();
                for name in &self.services {
                    let mut service = UnknownFields::new();
                    text(&mut service, 1, name);
                    message(&mut out, 1, &service);
                }
                Ok((6, out))
            }
        };
        let mut res = Empty::default();
        let out = &mut res.__buffa_unknown_fields;
        for host in texts(&asked, 1) {
            text(out, 1, &host);
        }
        message(out, 2, &asked);
        match said {
            Ok((number, v)) => message(out, number, &v),
            Err(what) => {
                let mut e = UnknownFields::new();
                put(&mut e, 1, UnknownFieldData::Varint(NOT_FOUND));
                text(&mut e, 2, &what);
                message(out, 7, &e);
            }
        }
        Ok(res)
    }
}
/// gRPC's `NOT_FOUND`.
const NOT_FOUND: u64 = 5;

/// The service of both versions, over the schema `set` and the `methods` the
/// server serves.
pub(crate) fn router<'a>(
    set: &[u8],
    methods: impl Iterator<Item = &'a str>,
) -> crate::Result<connectrpc::Router> {
    let schema = Arc::new(Schema::new(set, methods)?);
    let mut router = connectrpc::Router::new();
    for version in VERSIONS {
        let schema = schema.clone();
        router = router.route_bidi_stream(
            version,
            METHOD,
            bidi_streaming_handler_fn(move |_: RequestContext, mut asks: ServiceStream<Empty>| {
                let schema = schema.clone();
                let mut sent = HashSet::new();
                async move {
                    Response::stream_ok(futures_util::stream::poll_fn(move |cx| {
                        asks.poll_next_unpin(cx).map(|next| {
                            next.map(|asked| {
                                schema.answer(asked?.__buffa_unknown_fields, &mut sent)
                            })
                        })
                    }))
                }
            }),
        );
    }
    Ok(router)
}
