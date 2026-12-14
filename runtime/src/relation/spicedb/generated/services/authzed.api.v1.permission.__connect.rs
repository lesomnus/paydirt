///Shorthand for `OwnedView<WriteRelationshipsRequestView<'static>>`.
pub type OwnedWriteRelationshipsRequestView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsRequestView<
        'static,
    >,
>;
///Shorthand for `OwnedView<WriteRelationshipsResponseView<'static>>`.
pub type OwnedWriteRelationshipsResponseView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsResponseView<
        'static,
    >,
>;
///Shorthand for `OwnedView<CheckBulkPermissionsRequestView<'static>>`.
pub type OwnedCheckBulkPermissionsRequestView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsRequestView<
        'static,
    >,
>;
///Shorthand for `OwnedView<CheckBulkPermissionsResponseView<'static>>`.
pub type OwnedCheckBulkPermissionsResponseView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsResponseView<
        'static,
    >,
>;
///Shorthand for `OwnedView<LookupResourcesRequestView<'static>>`.
pub type OwnedLookupResourcesRequestView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesRequestView<
        'static,
    >,
>;
///Shorthand for `OwnedView<LookupResourcesResponseView<'static>>`.
pub type OwnedLookupResourcesResponseView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesResponseView<
        'static,
    >,
>;
///Shorthand for `OwnedView<WriteSchemaRequestView<'static>>`.
pub type OwnedWriteSchemaRequestView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaRequestView<
        'static,
    >,
>;
///Shorthand for `OwnedView<WriteSchemaResponseView<'static>>`.
pub type OwnedWriteSchemaResponseView = ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaResponseView<
        'static,
    >,
>;
impl ::connectrpc::Encodable<
    crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsResponse,
>
for crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsResponseView<
    '_,
> {
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self, codec)
    }
}
impl ::connectrpc::Encodable<
    crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsResponse,
>
for ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsResponseView<
        'static,
    >,
> {
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self.reborrow(), codec)
    }
}
impl ::connectrpc::Encodable<
    crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsResponse,
>
for crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsResponseView<
    '_,
> {
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self, codec)
    }
}
impl ::connectrpc::Encodable<
    crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsResponse,
>
for ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsResponseView<
        'static,
    >,
> {
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self.reborrow(), codec)
    }
}
impl ::connectrpc::Encodable<
    crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesResponse,
>
for crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesResponseView<
    '_,
> {
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self, codec)
    }
}
impl ::connectrpc::Encodable<
    crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesResponse,
>
for ::buffa::view::OwnedView<
    crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesResponseView<
        'static,
    >,
> {
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self.reborrow(), codec)
    }
}
impl ::connectrpc::Encodable<crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaResponse>
    for crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaResponseView<
        '_,
    >
{
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self, codec)
    }
}
impl ::connectrpc::Encodable<crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaResponse>
    for ::buffa::view::OwnedView<
        crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaResponseView<
            'static,
        >,
    >
{
    fn encode(
        &self,
        codec: ::connectrpc::CodecFormat,
    ) -> ::std::result::Result<::buffa::bytes::Bytes, ::connectrpc::ConnectError> {
        ::connectrpc::__codegen::encode_view_body(self.reborrow(), codec)
    }
}
/// Full service name for this service.
pub const PERMISSIONS_SERVICE_SERVICE_NAME: &str = "authzed.api.v1.PermissionsService";
/// Static [`Spec`](::connectrpc::Spec) for the server-side `WriteRelationships` RPC.
///
/// The dispatcher surfaces this on
/// [`RequestContext::spec`](::connectrpc::RequestContext::spec).
pub const PERMISSIONS_SERVICE_WRITE_RELATIONSHIPS_SPEC: ::connectrpc::Spec =
    ::connectrpc::Spec::server(
        "/authzed.api.v1.PermissionsService/WriteRelationships",
        ::connectrpc::StreamType::Unary,
    )
    .with_idempotency_level(::connectrpc::IdempotencyLevel::Unknown);
/// Static [`Spec`](::connectrpc::Spec) for the server-side `CheckBulkPermissions` RPC.
///
/// The dispatcher surfaces this on
/// [`RequestContext::spec`](::connectrpc::RequestContext::spec).
pub const PERMISSIONS_SERVICE_CHECK_BULK_PERMISSIONS_SPEC: ::connectrpc::Spec =
    ::connectrpc::Spec::server(
        "/authzed.api.v1.PermissionsService/CheckBulkPermissions",
        ::connectrpc::StreamType::Unary,
    )
    .with_idempotency_level(::connectrpc::IdempotencyLevel::Unknown);
/// Static [`Spec`](::connectrpc::Spec) for the server-side `LookupResources` RPC.
///
/// The dispatcher surfaces this on
/// [`RequestContext::spec`](::connectrpc::RequestContext::spec).
pub const PERMISSIONS_SERVICE_LOOKUP_RESOURCES_SPEC: ::connectrpc::Spec =
    ::connectrpc::Spec::server(
        "/authzed.api.v1.PermissionsService/LookupResources",
        ::connectrpc::StreamType::ServerStream,
    )
    .with_idempotency_level(::connectrpc::IdempotencyLevel::Unknown);
/// Server trait for PermissionsService.
///
/// # Implementing handlers
///
/// Implement methods with plain `async fn`; the returned future satisfies
/// the `Send` bound automatically.
///
/// **Unary and server-streaming requests** arrive as
/// [`ServiceRequest<'_, Req>`](::connectrpc::ServiceRequest): a zero-copy
/// view of the request plus its body, valid for the duration of the call.
/// Fields are read directly (`request.name` is a `&str` into the decoded
/// buffer) and the borrow may be held across `.await` points. Anything
/// that must outlive the call — `tokio::spawn`, channels, server state,
/// or data captured by a returned response stream — takes owned data:
/// call `request.to_owned_message()` (or copy the specific fields)
/// first.
///
/// **Client-streaming and bidi requests** arrive as
/// [`InboundStream<Req>`](::connectrpc::InboundStream) — a
/// `ServiceStream` of [`StreamMessage`](::connectrpc::StreamMessage)s.
/// Each item owns its decoded buffer and is `Send + 'static`, so items
/// can be buffered or moved into spawned tasks; read fields zero-copy
/// through the generated accessor methods (`item.name()`) or `.view()`,
/// convert with `.to_owned_message()`, or yield an item back unchanged —
/// `StreamMessage<M>` implements `Encodable<M>`.
///
/// Request types resolved through `extern_path` (e.g. well-known types
/// from another crate) use the same wrappers; the crate that owns the
/// type must be generated with buffa ≥ 0.8.0 and views enabled so the
/// backing `HasMessageView` impl exists.
///
/// The `impl Encodable<Out>` return bound accepts the owned `Out`, the
/// generated `OutView<'_>` / `OwnedOutView`,
/// [`MaybeBorrowed`](::connectrpc::MaybeBorrowed), or
/// [`PreEncoded`](::connectrpc::PreEncoded) for handlers that encode a
/// non-`'static` view internally and pass the bytes across the handler
/// boundary. View bodies are not emitted for output types mapped via
/// `extern_path` (the impl would be an orphan); return owned for
/// WKT/extern outputs.
///
/// Server-streaming and bidi-streaming methods return
/// `ServiceStream<impl Encodable<Out> + Send + use<Self>>`. The
/// `use<Self>` precise-capturing clause excludes `&self`'s lifetime and
/// the request's lifetime (unary methods use `use<'a, Self>` and may
/// borrow from `&self`), so stream items must be `'static` and cannot
/// borrow from the request. To stream view-encoded data, encode each
/// item inside the stream body and yield
/// [`PreEncoded`](::connectrpc::PreEncoded) — see its `# Streaming
/// example` doc.
#[allow(clippy::type_complexity)]
pub trait PermissionsService: Send + Sync + 'static {
    /// Handle the WriteRelationships RPC.
    ///
    /// `'a` lets the response body borrow from `&self` (e.g. server-resident state).
    ///
    /// `request` is borrowed from the request body and is valid for the
    /// duration of the call; message fields are read directly on it
    /// (zero-copy). The response cannot borrow from `request` — use
    /// `.to_owned_message()` (or copy the specific fields) for anything
    /// returned, stored, or moved into `tokio::spawn`.
    fn write_relationships<'a>(
        &'a self,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<
            '_,
            crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsRequest,
        >,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsResponse,
            > + Send
            + use<'a, Self>,
        >,
    > + Send;
    /// Handle the CheckBulkPermissions RPC.
    ///
    /// `'a` lets the response body borrow from `&self` (e.g. server-resident state).
    ///
    /// `request` is borrowed from the request body and is valid for the
    /// duration of the call; message fields are read directly on it
    /// (zero-copy). The response cannot borrow from `request` — use
    /// `.to_owned_message()` (or copy the specific fields) for anything
    /// returned, stored, or moved into `tokio::spawn`.
    fn check_bulk_permissions<'a>(
        &'a self,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<
            '_,
            crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsRequest,
        >,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsResponse,
            > + Send
            + use<'a, Self>,
        >,
    > + Send;
    /// Handle the LookupResources RPC.
    ///
    /// `request` is borrowed from the request body and is valid for the
    /// duration of the call (until the response stream is returned);
    /// message fields are read directly on it (zero-copy). Data the
    /// returned stream needs must be copied out or converted via
    /// `.to_owned_message()`.
    fn lookup_resources(
        &self,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<
            '_,
            crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesRequest,
        >,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            ::connectrpc::ServiceStream<
                impl ::connectrpc::Encodable<
                    crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesResponse,
                > + Send
                + use<Self>,
            >,
        >,
    > + Send;
}
/// Extension trait for registering a service implementation with a Router.
///
/// This trait is automatically implemented for all types that implement the service trait.
/// Prefer [`Router::add_service`](::connectrpc::Router::add_service) for
/// top-down registration; `register` remains available for compatibility
/// and cases where the service-first call shape is more convenient.
///
/// # Example
///
/// ```rust,ignore
/// use std::sync::Arc;
///
/// let service = Arc::new(MyServiceImpl);
/// let router = service.register(Router::new());
/// ```
pub trait PermissionsServiceExt: PermissionsService {
    /// Register this service implementation with a Router.
    ///
    /// Takes ownership of the `Arc<Self>` and returns a new Router with
    /// this service's methods registered.
    fn register(self: ::std::sync::Arc<Self>, router: ::connectrpc::Router)
    -> ::connectrpc::Router;
}
impl<S: PermissionsService> PermissionsServiceExt for S {
    fn register(
        self: ::std::sync::Arc<Self>,
        router: ::connectrpc::Router,
    ) -> ::connectrpc::Router {
        router
            .route_view(
                PERMISSIONS_SERVICE_SERVICE_NAME,
                "WriteRelationships",
                {
                    let svc = ::std::sync::Arc::clone(&self);
                    ::connectrpc::view_handler_fn(move |
                        ctx,
                        req: ::buffa::view::OwnedView<
                            crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsRequestView<
                                'static,
                            >,
                        >,
                        format|
                    {
                        let svc = ::std::sync::Arc::clone(&svc);
                        async move {
                            let sreq = ::connectrpc::ServiceRequest::<
                                crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsRequest,
                            >::from_parts(req.reborrow(), req.bytes());
                            svc.write_relationships(ctx, sreq)
                                .await?
                                .encode::<
                                    crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsResponse,
                                >(format)
                        }
                    })
                },
            )
            .with_spec(PERMISSIONS_SERVICE_WRITE_RELATIONSHIPS_SPEC)
            .route_view(
                PERMISSIONS_SERVICE_SERVICE_NAME,
                "CheckBulkPermissions",
                {
                    let svc = ::std::sync::Arc::clone(&self);
                    ::connectrpc::view_handler_fn(move |
                        ctx,
                        req: ::buffa::view::OwnedView<
                            crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsRequestView<
                                'static,
                            >,
                        >,
                        format|
                    {
                        let svc = ::std::sync::Arc::clone(&svc);
                        async move {
                            let sreq = ::connectrpc::ServiceRequest::<
                                crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsRequest,
                            >::from_parts(req.reborrow(), req.bytes());
                            svc.check_bulk_permissions(ctx, sreq)
                                .await?
                                .encode::<
                                    crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsResponse,
                                >(format)
                        }
                    })
                },
            )
            .with_spec(PERMISSIONS_SERVICE_CHECK_BULK_PERMISSIONS_SPEC)
            .route_view_server_stream::<
                _,
                _,
                crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesResponse,
            >(
                PERMISSIONS_SERVICE_SERVICE_NAME,
                "LookupResources",
                ::connectrpc::view_streaming_handler_fn({
                    let svc = ::std::sync::Arc::clone(&self);
                    move |
                        ctx,
                        req: ::buffa::view::OwnedView<
                            crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesRequestView<
                                'static,
                            >,
                        >|
                    {
                        let svc = ::std::sync::Arc::clone(&svc);
                        async move {
                            let sreq = ::connectrpc::ServiceRequest::<
                                crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesRequest,
                            >::from_parts(req.reborrow(), req.bytes());
                            svc.lookup_resources(ctx, sreq).await
                        }
                    }
                }),
            )
            .with_spec(PERMISSIONS_SERVICE_LOOKUP_RESOURCES_SPEC)
    }
}
/// Type-inference marker used by [`Router::add_service`](::connectrpc::Router::add_service).
#[doc(hidden)]
pub struct PermissionsServiceRegisterMarker;
impl<S: PermissionsService> ::connectrpc::ServiceRegister<PermissionsServiceRegisterMarker>
    for ::std::sync::Arc<S>
{
    fn register_service(self, router: ::connectrpc::Router) -> ::connectrpc::Router {
        <S as PermissionsServiceExt>::register(self, router)
    }
}
/// Monomorphic dispatcher for `PermissionsService`.
///
/// Unlike `.register(Router)` which type-erases each method into an `Arc<dyn ErasedHandler>` stored in a `HashMap`, this struct dispatches via a compile-time `match` on method name: no vtable, no hash lookup.
///
/// # Example
///
/// ```rust,ignore
/// use connectrpc::ConnectRpcService;
///
/// let server = PermissionsServiceServer::new(MyImpl);
/// let service = ConnectRpcService::new(server);
/// // hand `service` to axum/hyper as a fallback_service
/// ```
pub struct PermissionsServiceServer<T> {
    inner: ::std::sync::Arc<T>,
}
impl<T: PermissionsService> PermissionsServiceServer<T> {
    /// Wrap a service implementation in a monomorphic dispatcher.
    pub fn new(service: T) -> Self {
        Self {
            inner: ::std::sync::Arc::new(service),
        }
    }
    /// Wrap an already-`Arc`'d service implementation.
    pub fn from_arc(inner: ::std::sync::Arc<T>) -> Self {
        Self { inner }
    }
}
impl<T> Clone for PermissionsServiceServer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: ::std::sync::Arc::clone(&self.inner),
        }
    }
}
impl<T: PermissionsService> ::connectrpc::Dispatcher for PermissionsServiceServer<T> {
    #[inline]
    fn lookup(&self, path: &str) -> Option<::connectrpc::dispatcher::codegen::MethodDescriptor> {
        let method = path.strip_prefix("authzed.api.v1.PermissionsService/")?;
        match method {
            "WriteRelationships" => Some(
                ::connectrpc::dispatcher::codegen::MethodDescriptor::unary(false)
                    .with_spec(PERMISSIONS_SERVICE_WRITE_RELATIONSHIPS_SPEC),
            ),
            "CheckBulkPermissions" => Some(
                ::connectrpc::dispatcher::codegen::MethodDescriptor::unary(false)
                    .with_spec(PERMISSIONS_SERVICE_CHECK_BULK_PERMISSIONS_SPEC),
            ),
            "LookupResources" => Some(
                ::connectrpc::dispatcher::codegen::MethodDescriptor::server_streaming()
                    .with_spec(PERMISSIONS_SERVICE_LOOKUP_RESOURCES_SPEC),
            ),
            _ => None,
        }
    }
    fn call_unary(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::Payload,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::UnaryResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.PermissionsService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_unary(path);
        };
        let _ = (&ctx, &request, &format);
        match method {
            "WriteRelationships" => {
                let svc = ::std::sync::Arc::clone(&self.inner);
                Box::pin(async move {
                    let body = ::connectrpc::dispatcher::codegen::request_proto_bytes::<
                        crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsRequest,
                    >(request.encoded()?, format)?;
                    let req: crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsRequestView<
                        '_,
                    > = ::connectrpc::dispatcher::codegen::decode_borrowed_request_view(
                        &body,
                    )?;
                    let req = ::connectrpc::ServiceRequest::<
                        crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsRequest,
                    >::from_parts(&req, &body);
                    svc.write_relationships(ctx, req)
                        .await?
                        .encode::<
                            crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsResponse,
                        >(format)
                })
            }
            "CheckBulkPermissions" => {
                let svc = ::std::sync::Arc::clone(&self.inner);
                Box::pin(async move {
                    let body = ::connectrpc::dispatcher::codegen::request_proto_bytes::<
                        crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsRequest,
                    >(request.encoded()?, format)?;
                    let req: crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsRequestView<
                        '_,
                    > = ::connectrpc::dispatcher::codegen::decode_borrowed_request_view(
                        &body,
                    )?;
                    let req = ::connectrpc::ServiceRequest::<
                        crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsRequest,
                    >::from_parts(&req, &body);
                    svc.check_bulk_permissions(ctx, req)
                        .await?
                        .encode::<
                            crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsResponse,
                        >(format)
                })
            }
            _ => ::connectrpc::dispatcher::codegen::unimplemented_unary(path),
        }
    }
    fn call_server_streaming(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        request: ::buffa::bytes::Bytes,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::StreamingResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.PermissionsService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_streaming(path);
        };
        let _ = (&ctx, &request, &format);
        match method {
            "LookupResources" => {
                let svc = ::std::sync::Arc::clone(&self.inner);
                Box::pin(async move {
                    let body = ::connectrpc::dispatcher::codegen::request_proto_bytes::<
                        crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesRequest,
                    >(request, format)?;
                    let req: crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesRequestView<
                        '_,
                    > = ::connectrpc::dispatcher::codegen::decode_borrowed_request_view(
                        &body,
                    )?;
                    let req = ::connectrpc::ServiceRequest::<
                        crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesRequest,
                    >::from_parts(&req, &body);
                    let resp = svc.lookup_resources(ctx, req).await?;
                    Ok(
                        resp
                            .map_body(|s| ::connectrpc::dispatcher::codegen::encode_response_stream::<
                                crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesResponse,
                                _,
                                _,
                            >(s, format)),
                    )
                })
            }
            _ => ::connectrpc::dispatcher::codegen::unimplemented_streaming(path),
        }
    }
    fn call_client_streaming(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        requests: ::connectrpc::dispatcher::codegen::RequestStream,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::UnaryResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.PermissionsService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_unary(path);
        };
        let _ = (&ctx, &requests, &format);
        match method {
            _ => ::connectrpc::dispatcher::codegen::unimplemented_unary(path),
        }
    }
    fn call_bidi_streaming(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        requests: ::connectrpc::dispatcher::codegen::RequestStream,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::StreamingResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.PermissionsService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_streaming(path);
        };
        let _ = (&ctx, &requests, &format);
        match method {
            _ => ::connectrpc::dispatcher::codegen::unimplemented_streaming(path),
        }
    }
}
/// Client for this service.
///
/// Generic over `T: ClientTransport`. For **gRPC** (HTTP/2), use
/// `Http2Connection` — it has honest `poll_ready` and composes with
/// `tower::balance` for multi-connection load balancing. For **Connect
/// over HTTP/1.1** (or unknown protocol), use `HttpClient`.
///
/// # Example (gRPC / HTTP/2)
///
/// ```rust,ignore
/// use connectrpc::client::{Http2Connection, ClientConfig};
/// use connectrpc::Protocol;
///
/// let uri: http::Uri = "http://localhost:8080".parse()?;
/// let conn = Http2Connection::connect_plaintext(uri.clone()).await?.shared(1024);
/// let config = ClientConfig::new(uri).with_protocol(Protocol::Grpc);
///
/// let client = PermissionsServiceClient::new(conn, config);
/// let response = client.write_relationships(request).await?;
/// ```
///
/// # Example (Connect / HTTP/1.1 or ALPN)
///
/// ```rust,ignore
/// use connectrpc::client::{HttpClient, ClientConfig};
///
/// let http = HttpClient::plaintext();  // cleartext http:// only
/// let config = ClientConfig::new("http://localhost:8080".parse()?);
///
/// let client = PermissionsServiceClient::new(http, config);
/// let response = client.write_relationships(request).await?;
/// ```
///
/// # Working with the response
///
/// Unary calls return [`UnaryResponse<OwnedView<FooView>>`](::connectrpc::client::UnaryResponse).
/// [`view()`](::connectrpc::client::UnaryResponse::view) borrows the response
/// message, so field access is zero-copy:
///
/// ```rust,ignore
/// let resp = client.write_relationships(request).await?;
/// let name: &str = resp.view().name;  // borrow into the response buffer
/// ```
///
/// If you need the owned struct (e.g. to store or pass by value), use
/// [`into_owned()`](::connectrpc::client::UnaryResponse::into_owned):
///
/// ```rust,ignore
/// let owned = client.write_relationships(request).await?.into_owned();
/// ```
///
/// [`into_view()`](::connectrpc::client::UnaryResponse::into_view) keeps the
/// zero-copy decoded body (an `OwnedView`) without copying; field access on it
/// goes through `.reborrow()`. Streaming responses yield one
/// [`StreamMessage`](::connectrpc::StreamMessage) per received message from
/// `.message().await` — read fields zero-copy through the generated accessor
/// methods (`msg.name()`) or `.view()`, or convert with `.to_owned_message()`.
#[derive(Clone)]
pub struct PermissionsServiceClient<T> {
    transport: T,
    config: ::connectrpc::client::ClientConfig,
}
impl<T> PermissionsServiceClient<T>
where
    T: ::connectrpc::client::ClientTransport,
    <T::ResponseBody as ::connectrpc::http_body::Body>::Error: ::std::fmt::Display,
{
    /// Create a new client with the given transport and configuration.
    pub fn new(transport: T, config: ::connectrpc::client::ClientConfig) -> Self {
        Self { transport, config }
    }
    /// Get the client configuration.
    pub fn config(&self) -> &::connectrpc::client::ClientConfig {
        &self.config
    }
    /// Get a mutable reference to the client configuration.
    pub fn config_mut(&mut self) -> &mut ::connectrpc::client::ClientConfig {
        &mut self.config
    }
    /// Call the WriteRelationships RPC. Sends a request to /authzed.api.v1.PermissionsService/WriteRelationships.
    pub async fn write_relationships(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsRequest,
    ) -> Result<
        ::connectrpc::client::UnaryResponse<
            ::buffa::view::OwnedView<
                crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsResponseView<
                    'static,
                >,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        self.write_relationships_with_options(request, ::connectrpc::client::CallOptions::default())
            .await
    }
    /// Call the WriteRelationships RPC with explicit per-call options. Options override [`ClientConfig`](::connectrpc::client::ClientConfig) defaults.
    pub async fn write_relationships_with_options(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::WriteRelationshipsRequest,
        options: ::connectrpc::client::CallOptions,
    ) -> Result<
        ::connectrpc::client::UnaryResponse<
            ::buffa::view::OwnedView<
                crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteRelationshipsResponseView<
                    'static,
                >,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        ::connectrpc::client::call_unary(
            &self.transport,
            &self.config,
            PERMISSIONS_SERVICE_SERVICE_NAME,
            "WriteRelationships",
            request,
            options,
        )
        .await
    }
    /// Call the CheckBulkPermissions RPC. Sends a request to /authzed.api.v1.PermissionsService/CheckBulkPermissions.
    pub async fn check_bulk_permissions(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsRequest,
    ) -> Result<
        ::connectrpc::client::UnaryResponse<
            ::buffa::view::OwnedView<
                crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsResponseView<
                    'static,
                >,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        self.check_bulk_permissions_with_options(
            request,
            ::connectrpc::client::CallOptions::default(),
        )
        .await
    }
    /// Call the CheckBulkPermissions RPC with explicit per-call options. Options override [`ClientConfig`](::connectrpc::client::ClientConfig) defaults.
    pub async fn check_bulk_permissions_with_options(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::CheckBulkPermissionsRequest,
        options: ::connectrpc::client::CallOptions,
    ) -> Result<
        ::connectrpc::client::UnaryResponse<
            ::buffa::view::OwnedView<
                crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::CheckBulkPermissionsResponseView<
                    'static,
                >,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        ::connectrpc::client::call_unary(
            &self.transport,
            &self.config,
            PERMISSIONS_SERVICE_SERVICE_NAME,
            "CheckBulkPermissions",
            request,
            options,
        )
        .await
    }
    /// Call the LookupResources RPC. Sends a request to /authzed.api.v1.PermissionsService/LookupResources.
    pub async fn lookup_resources(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesRequest,
    ) -> Result<
        ::connectrpc::client::ServerStream<
            T::ResponseBody,
            crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesResponseView<
                'static,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        self.lookup_resources_with_options(request, ::connectrpc::client::CallOptions::default())
            .await
    }
    /// Call the LookupResources RPC with explicit per-call options. Options override [`ClientConfig`](::connectrpc::client::ClientConfig) defaults.
    pub async fn lookup_resources_with_options(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::LookupResourcesRequest,
        options: ::connectrpc::client::CallOptions,
    ) -> Result<
        ::connectrpc::client::ServerStream<
            T::ResponseBody,
            crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::LookupResourcesResponseView<
                'static,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        ::connectrpc::client::call_server_stream(
            &self.transport,
            &self.config,
            PERMISSIONS_SERVICE_SERVICE_NAME,
            "LookupResources",
            request,
            options,
        )
        .await
    }
}
/// Full service name for this service.
pub const SCHEMA_SERVICE_SERVICE_NAME: &str = "authzed.api.v1.SchemaService";
/// Static [`Spec`](::connectrpc::Spec) for the server-side `WriteSchema` RPC.
///
/// The dispatcher surfaces this on
/// [`RequestContext::spec`](::connectrpc::RequestContext::spec).
pub const SCHEMA_SERVICE_WRITE_SCHEMA_SPEC: ::connectrpc::Spec = ::connectrpc::Spec::server(
    "/authzed.api.v1.SchemaService/WriteSchema",
    ::connectrpc::StreamType::Unary,
)
.with_idempotency_level(::connectrpc::IdempotencyLevel::Unknown);
/// Server trait for SchemaService.
///
/// # Implementing handlers
///
/// Implement methods with plain `async fn`; the returned future satisfies
/// the `Send` bound automatically.
///
/// **Unary and server-streaming requests** arrive as
/// [`ServiceRequest<'_, Req>`](::connectrpc::ServiceRequest): a zero-copy
/// view of the request plus its body, valid for the duration of the call.
/// Fields are read directly (`request.name` is a `&str` into the decoded
/// buffer) and the borrow may be held across `.await` points. Anything
/// that must outlive the call — `tokio::spawn`, channels, server state,
/// or data captured by a returned response stream — takes owned data:
/// call `request.to_owned_message()` (or copy the specific fields)
/// first.
///
/// **Client-streaming and bidi requests** arrive as
/// [`InboundStream<Req>`](::connectrpc::InboundStream) — a
/// `ServiceStream` of [`StreamMessage`](::connectrpc::StreamMessage)s.
/// Each item owns its decoded buffer and is `Send + 'static`, so items
/// can be buffered or moved into spawned tasks; read fields zero-copy
/// through the generated accessor methods (`item.name()`) or `.view()`,
/// convert with `.to_owned_message()`, or yield an item back unchanged —
/// `StreamMessage<M>` implements `Encodable<M>`.
///
/// Request types resolved through `extern_path` (e.g. well-known types
/// from another crate) use the same wrappers; the crate that owns the
/// type must be generated with buffa ≥ 0.8.0 and views enabled so the
/// backing `HasMessageView` impl exists.
///
/// The `impl Encodable<Out>` return bound accepts the owned `Out`, the
/// generated `OutView<'_>` / `OwnedOutView`,
/// [`MaybeBorrowed`](::connectrpc::MaybeBorrowed), or
/// [`PreEncoded`](::connectrpc::PreEncoded) for handlers that encode a
/// non-`'static` view internally and pass the bytes across the handler
/// boundary. View bodies are not emitted for output types mapped via
/// `extern_path` (the impl would be an orphan); return owned for
/// WKT/extern outputs.
///
/// Server-streaming and bidi-streaming methods return
/// `ServiceStream<impl Encodable<Out> + Send + use<Self>>`. The
/// `use<Self>` precise-capturing clause excludes `&self`'s lifetime and
/// the request's lifetime (unary methods use `use<'a, Self>` and may
/// borrow from `&self`), so stream items must be `'static` and cannot
/// borrow from the request. To stream view-encoded data, encode each
/// item inside the stream body and yield
/// [`PreEncoded`](::connectrpc::PreEncoded) — see its `# Streaming
/// example` doc.
#[allow(clippy::type_complexity)]
pub trait SchemaService: Send + Sync + 'static {
    /// Handle the WriteSchema RPC.
    ///
    /// `'a` lets the response body borrow from `&self` (e.g. server-resident state).
    ///
    /// `request` is borrowed from the request body and is valid for the
    /// duration of the call; message fields are read directly on it
    /// (zero-copy). The response cannot borrow from `request` — use
    /// `.to_owned_message()` (or copy the specific fields) for anything
    /// returned, stored, or moved into `tokio::spawn`.
    fn write_schema<'a>(
        &'a self,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<
            '_,
            crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaRequest,
        >,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaResponse,
            > + Send
            + use<'a, Self>,
        >,
    > + Send;
}
/// Extension trait for registering a service implementation with a Router.
///
/// This trait is automatically implemented for all types that implement the service trait.
/// Prefer [`Router::add_service`](::connectrpc::Router::add_service) for
/// top-down registration; `register` remains available for compatibility
/// and cases where the service-first call shape is more convenient.
///
/// # Example
///
/// ```rust,ignore
/// use std::sync::Arc;
///
/// let service = Arc::new(MyServiceImpl);
/// let router = service.register(Router::new());
/// ```
pub trait SchemaServiceExt: SchemaService {
    /// Register this service implementation with a Router.
    ///
    /// Takes ownership of the `Arc<Self>` and returns a new Router with
    /// this service's methods registered.
    fn register(self: ::std::sync::Arc<Self>, router: ::connectrpc::Router)
    -> ::connectrpc::Router;
}
impl<S: SchemaService> SchemaServiceExt for S {
    fn register(
        self: ::std::sync::Arc<Self>,
        router: ::connectrpc::Router,
    ) -> ::connectrpc::Router {
        router
            .route_view(
                SCHEMA_SERVICE_SERVICE_NAME,
                "WriteSchema",
                {
                    let svc = ::std::sync::Arc::clone(&self);
                    ::connectrpc::view_handler_fn(move |
                        ctx,
                        req: ::buffa::view::OwnedView<
                            crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaRequestView<
                                'static,
                            >,
                        >,
                        format|
                    {
                        let svc = ::std::sync::Arc::clone(&svc);
                        async move {
                            let sreq = ::connectrpc::ServiceRequest::<
                                crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaRequest,
                            >::from_parts(req.reborrow(), req.bytes());
                            svc.write_schema(ctx, sreq)
                                .await?
                                .encode::<
                                    crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaResponse,
                                >(format)
                        }
                    })
                },
            )
            .with_spec(SCHEMA_SERVICE_WRITE_SCHEMA_SPEC)
    }
}
/// Type-inference marker used by [`Router::add_service`](::connectrpc::Router::add_service).
#[doc(hidden)]
pub struct SchemaServiceRegisterMarker;
impl<S: SchemaService> ::connectrpc::ServiceRegister<SchemaServiceRegisterMarker>
    for ::std::sync::Arc<S>
{
    fn register_service(self, router: ::connectrpc::Router) -> ::connectrpc::Router {
        <S as SchemaServiceExt>::register(self, router)
    }
}
/// Monomorphic dispatcher for `SchemaService`.
///
/// Unlike `.register(Router)` which type-erases each method into an `Arc<dyn ErasedHandler>` stored in a `HashMap`, this struct dispatches via a compile-time `match` on method name: no vtable, no hash lookup.
///
/// # Example
///
/// ```rust,ignore
/// use connectrpc::ConnectRpcService;
///
/// let server = SchemaServiceServer::new(MyImpl);
/// let service = ConnectRpcService::new(server);
/// // hand `service` to axum/hyper as a fallback_service
/// ```
pub struct SchemaServiceServer<T> {
    inner: ::std::sync::Arc<T>,
}
impl<T: SchemaService> SchemaServiceServer<T> {
    /// Wrap a service implementation in a monomorphic dispatcher.
    pub fn new(service: T) -> Self {
        Self {
            inner: ::std::sync::Arc::new(service),
        }
    }
    /// Wrap an already-`Arc`'d service implementation.
    pub fn from_arc(inner: ::std::sync::Arc<T>) -> Self {
        Self { inner }
    }
}
impl<T> Clone for SchemaServiceServer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: ::std::sync::Arc::clone(&self.inner),
        }
    }
}
impl<T: SchemaService> ::connectrpc::Dispatcher for SchemaServiceServer<T> {
    #[inline]
    fn lookup(&self, path: &str) -> Option<::connectrpc::dispatcher::codegen::MethodDescriptor> {
        let method = path.strip_prefix("authzed.api.v1.SchemaService/")?;
        match method {
            "WriteSchema" => Some(
                ::connectrpc::dispatcher::codegen::MethodDescriptor::unary(false)
                    .with_spec(SCHEMA_SERVICE_WRITE_SCHEMA_SPEC),
            ),
            _ => None,
        }
    }
    fn call_unary(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::Payload,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::UnaryResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.SchemaService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_unary(path);
        };
        let _ = (&ctx, &request, &format);
        match method {
            "WriteSchema" => {
                let svc = ::std::sync::Arc::clone(&self.inner);
                Box::pin(async move {
                    let body = ::connectrpc::dispatcher::codegen::request_proto_bytes::<
                        crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaRequest,
                    >(request.encoded()?, format)?;
                    let req: crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaRequestView<
                        '_,
                    > = ::connectrpc::dispatcher::codegen::decode_borrowed_request_view(
                        &body,
                    )?;
                    let req = ::connectrpc::ServiceRequest::<
                        crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaRequest,
                    >::from_parts(&req, &body);
                    svc.write_schema(ctx, req)
                        .await?
                        .encode::<
                            crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaResponse,
                        >(format)
                })
            }
            _ => ::connectrpc::dispatcher::codegen::unimplemented_unary(path),
        }
    }
    fn call_server_streaming(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        request: ::buffa::bytes::Bytes,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::StreamingResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.SchemaService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_streaming(path);
        };
        let _ = (&ctx, &request, &format);
        match method {
            _ => ::connectrpc::dispatcher::codegen::unimplemented_streaming(path),
        }
    }
    fn call_client_streaming(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        requests: ::connectrpc::dispatcher::codegen::RequestStream,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::UnaryResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.SchemaService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_unary(path);
        };
        let _ = (&ctx, &requests, &format);
        match method {
            _ => ::connectrpc::dispatcher::codegen::unimplemented_unary(path),
        }
    }
    fn call_bidi_streaming(
        &self,
        path: &str,
        ctx: ::connectrpc::RequestContext,
        requests: ::connectrpc::dispatcher::codegen::RequestStream,
        format: ::connectrpc::CodecFormat,
    ) -> ::connectrpc::dispatcher::codegen::StreamingResult {
        let Some(method) = path.strip_prefix("authzed.api.v1.SchemaService/") else {
            return ::connectrpc::dispatcher::codegen::unimplemented_streaming(path);
        };
        let _ = (&ctx, &requests, &format);
        match method {
            _ => ::connectrpc::dispatcher::codegen::unimplemented_streaming(path),
        }
    }
}
/// Client for this service.
///
/// Generic over `T: ClientTransport`. For **gRPC** (HTTP/2), use
/// `Http2Connection` — it has honest `poll_ready` and composes with
/// `tower::balance` for multi-connection load balancing. For **Connect
/// over HTTP/1.1** (or unknown protocol), use `HttpClient`.
///
/// # Example (gRPC / HTTP/2)
///
/// ```rust,ignore
/// use connectrpc::client::{Http2Connection, ClientConfig};
/// use connectrpc::Protocol;
///
/// let uri: http::Uri = "http://localhost:8080".parse()?;
/// let conn = Http2Connection::connect_plaintext(uri.clone()).await?.shared(1024);
/// let config = ClientConfig::new(uri).with_protocol(Protocol::Grpc);
///
/// let client = SchemaServiceClient::new(conn, config);
/// let response = client.write_schema(request).await?;
/// ```
///
/// # Example (Connect / HTTP/1.1 or ALPN)
///
/// ```rust,ignore
/// use connectrpc::client::{HttpClient, ClientConfig};
///
/// let http = HttpClient::plaintext();  // cleartext http:// only
/// let config = ClientConfig::new("http://localhost:8080".parse()?);
///
/// let client = SchemaServiceClient::new(http, config);
/// let response = client.write_schema(request).await?;
/// ```
///
/// # Working with the response
///
/// Unary calls return [`UnaryResponse<OwnedView<FooView>>`](::connectrpc::client::UnaryResponse).
/// [`view()`](::connectrpc::client::UnaryResponse::view) borrows the response
/// message, so field access is zero-copy:
///
/// ```rust,ignore
/// let resp = client.write_schema(request).await?;
/// let name: &str = resp.view().name;  // borrow into the response buffer
/// ```
///
/// If you need the owned struct (e.g. to store or pass by value), use
/// [`into_owned()`](::connectrpc::client::UnaryResponse::into_owned):
///
/// ```rust,ignore
/// let owned = client.write_schema(request).await?.into_owned();
/// ```
///
/// [`into_view()`](::connectrpc::client::UnaryResponse::into_view) keeps the
/// zero-copy decoded body (an `OwnedView`) without copying; field access on it
/// goes through `.reborrow()`. Streaming responses yield one
/// [`StreamMessage`](::connectrpc::StreamMessage) per received message from
/// `.message().await` — read fields zero-copy through the generated accessor
/// methods (`msg.name()`) or `.view()`, or convert with `.to_owned_message()`.
#[derive(Clone)]
pub struct SchemaServiceClient<T> {
    transport: T,
    config: ::connectrpc::client::ClientConfig,
}
impl<T> SchemaServiceClient<T>
where
    T: ::connectrpc::client::ClientTransport,
    <T::ResponseBody as ::connectrpc::http_body::Body>::Error: ::std::fmt::Display,
{
    /// Create a new client with the given transport and configuration.
    pub fn new(transport: T, config: ::connectrpc::client::ClientConfig) -> Self {
        Self { transport, config }
    }
    /// Get the client configuration.
    pub fn config(&self) -> &::connectrpc::client::ClientConfig {
        &self.config
    }
    /// Get a mutable reference to the client configuration.
    pub fn config_mut(&mut self) -> &mut ::connectrpc::client::ClientConfig {
        &mut self.config
    }
    /// Call the WriteSchema RPC. Sends a request to /authzed.api.v1.SchemaService/WriteSchema.
    pub async fn write_schema(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaRequest,
    ) -> Result<
        ::connectrpc::client::UnaryResponse<
            ::buffa::view::OwnedView<
                crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaResponseView<
                    'static,
                >,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        self.write_schema_with_options(request, ::connectrpc::client::CallOptions::default())
            .await
    }
    /// Call the WriteSchema RPC with explicit per-call options. Options override [`ClientConfig`](::connectrpc::client::ClientConfig) defaults.
    pub async fn write_schema_with_options(
        &self,
        request: crate::relation::spicedb::proto::authzed::api::v1::WriteSchemaRequest,
        options: ::connectrpc::client::CallOptions,
    ) -> Result<
        ::connectrpc::client::UnaryResponse<
            ::buffa::view::OwnedView<
                crate::relation::spicedb::proto::authzed::api::v1::__buffa::view::WriteSchemaResponseView<
                    'static,
                >,
            >,
        >,
        ::connectrpc::ConnectError,
    >{
        ::connectrpc::client::call_unary(
            &self.transport,
            &self.config,
            SCHEMA_SERVICE_SERVICE_NAME,
            "WriteSchema",
            request,
            options,
        )
        .await
    }
}
