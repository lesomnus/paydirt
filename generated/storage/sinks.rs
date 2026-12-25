#[path = "../server.rs"]
pub mod server;
#[path = "intercept.rs"]
pub mod intercept;
use crate::transport::Database;
use ::connectrpc::{RequestContext, Response, Router, ServiceRequest, ServiceResult};
impl<
    N: crate::services::r#app::AccessService,
> crate::services::r#app::AccessServiceLayer<N> for crate::storage::intercept::Layer {
    fn get<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AccessGetRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Access> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.AccessService/Get", ctx)?;
            call.receive::<crate::proto::r#app::r#AccessGetRequest>(request.bytes())?;
            let reply = next.get(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Access, _>(reply)
        }
    }
    fn list<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AccessListRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::AccessListResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.AccessService/List", ctx)?;
            call.receive::<crate::proto::r#app::r#AccessListRequest>(request.bytes())?;
            let reply = next.list(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#AccessListResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#app::ArchivedService,
> crate::services::r#app::ArchivedServiceLayer<N> for crate::storage::intercept::Layer {}
impl<
    N: crate::services::r#app::AuditService,
> crate::services::r#app::AuditServiceLayer<N> for crate::storage::intercept::Layer {
    fn add<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditAddRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Audit> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.AuditService/Add", ctx)?;
            call.receive::<crate::proto::r#app::r#AuditAddRequest>(request.bytes())?;
            let reply = next.add(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Audit, _>(reply)
        }
    }
    fn get<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditGetRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Audit> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.AuditService/Get", ctx)?;
            call.receive::<crate::proto::r#app::r#AuditGetRequest>(request.bytes())?;
            let reply = next.get(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Audit, _>(reply)
        }
    }
    fn list<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditListRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::AuditListResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.AuditService/List", ctx)?;
            call.receive::<crate::proto::r#app::r#AuditListRequest>(request.bytes())?;
            let reply = next.list(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#AuditListResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#app::TenantService,
> crate::services::r#app::TenantServiceLayer<N> for crate::storage::intercept::Layer {
    fn add<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantAddRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Tenant> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.TenantService/Add", ctx)?;
            call.receive::<crate::proto::r#app::r#TenantAddRequest>(request.bytes())?;
            let reply = next.add(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Tenant, _>(reply)
        }
    }
    fn get<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantGetRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Tenant> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.TenantService/Get", ctx)?;
            call.receive::<crate::proto::r#app::r#TenantGetRequest>(request.bytes())?;
            let reply = next.get(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Tenant, _>(reply)
        }
    }
    fn patch<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantPatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Tenant> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.TenantService/Patch", ctx)?;
            call.receive::<crate::proto::r#app::r#TenantPatchRequest>(request.bytes())?;
            let reply = next.patch(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Tenant, _>(reply)
        }
    }
    fn erase<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantRef>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::TenantEraseResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.TenantService/Erase", ctx)?;
            call.receive::<crate::proto::r#app::r#TenantRef>(request.bytes())?;
            let reply = next.erase(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#TenantEraseResponse, _>(reply)
        }
    }
    fn list<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantListRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::TenantListResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.TenantService/List", ctx)?;
            call.receive::<crate::proto::r#app::r#TenantListRequest>(request.bytes())?;
            let reply = next.list(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#TenantListResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#app::HolderService,
> crate::services::r#app::HolderServiceLayer<N> for crate::storage::intercept::Layer {
    fn add<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderAddRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Holder> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.HolderService/Add", ctx)?;
            call.receive::<crate::proto::r#app::r#HolderAddRequest>(request.bytes())?;
            let reply = next.add(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Holder, _>(reply)
        }
    }
    fn get<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderGetRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Holder> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.HolderService/Get", ctx)?;
            call.receive::<crate::proto::r#app::r#HolderGetRequest>(request.bytes())?;
            let reply = next.get(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Holder, _>(reply)
        }
    }
    fn patch<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderPatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Holder> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.HolderService/Patch", ctx)?;
            call.receive::<crate::proto::r#app::r#HolderPatchRequest>(request.bytes())?;
            let reply = next.patch(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Holder, _>(reply)
        }
    }
    fn erase<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderRef>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::HolderEraseResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.HolderService/Erase", ctx)?;
            call.receive::<crate::proto::r#app::r#HolderRef>(request.bytes())?;
            let reply = next.erase(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#HolderEraseResponse, _>(reply)
        }
    }
    fn list<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderListRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::HolderListResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.HolderService/List", ctx)?;
            call.receive::<crate::proto::r#app::r#HolderListRequest>(request.bytes())?;
            let reply = next.list(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#HolderListResponse, _>(reply)
        }
    }
    fn watch(
        &self,
        next: &N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderWatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            ::connectrpc::ServiceStream<
                impl ::connectrpc::Encodable<
                    crate::proto::app::HolderWatchResponse,
                > + Send + use<N>,
            >,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.HolderService/Watch", ctx)?;
            call.receive::<crate::proto::r#app::r#HolderWatchRequest>(request.bytes())?;
            let reply = next.watch(call.ctx.clone(), request).await;
            call.stream::<crate::proto::r#app::r#HolderWatchResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#app::OutboxService,
> crate::services::r#app::OutboxServiceLayer<N> for crate::storage::intercept::Layer {}
impl<N: crate::services::r#app::OwedService> crate::services::r#app::OwedServiceLayer<N>
for crate::storage::intercept::Layer {}
impl<
    N: crate::services::r#app::RowSealService,
> crate::services::r#app::RowSealServiceLayer<N> for crate::storage::intercept::Layer {}
impl<
    N: crate::services::r#app::StoreMarkService,
> crate::services::r#app::StoreMarkServiceLayer<N> for crate::storage::intercept::Layer {}
impl<N: crate::services::r#app::CellService> crate::services::r#app::CellServiceLayer<N>
for crate::storage::intercept::Layer {
    fn add<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellAddRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.CellService/Add", ctx)?;
            call.receive::<crate::proto::r#app::r#CellAddRequest>(request.bytes())?;
            let reply = next.add(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Cell, _>(reply)
        }
    }
    fn get<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellGetRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.CellService/Get", ctx)?;
            call.receive::<crate::proto::r#app::r#CellGetRequest>(request.bytes())?;
            let reply = next.get(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Cell, _>(reply)
        }
    }
    fn patch<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellPatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.CellService/Patch", ctx)?;
            call.receive::<crate::proto::r#app::r#CellPatchRequest>(request.bytes())?;
            let reply = next.patch(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Cell, _>(reply)
        }
    }
    fn apply<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellApplyRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.CellService/Apply", ctx)?;
            call.receive::<crate::proto::r#app::r#CellApplyRequest>(request.bytes())?;
            let reply = next.apply(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Cell, _>(reply)
        }
    }
    fn erase<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellRef>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::CellEraseResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.CellService/Erase", ctx)?;
            call.receive::<crate::proto::r#app::r#CellRef>(request.bytes())?;
            let reply = next.erase(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#CellEraseResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#app::RobotService,
> crate::services::r#app::RobotServiceLayer<N> for crate::storage::intercept::Layer {
    fn add<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotAddRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Robot> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Add", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotAddRequest>(request.bytes())?;
            let reply = next.add(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Robot, _>(reply)
        }
    }
    fn add_many<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotAddManyRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::RobotAddManyResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/AddMany", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotAddManyRequest>(request.bytes())?;
            let reply = next.add_many(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#RobotAddManyResponse, _>(reply)
        }
    }
    fn get<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotGetRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Robot> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Get", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotGetRequest>(request.bytes())?;
            let reply = next.get(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Robot, _>(reply)
        }
    }
    fn patch<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotPatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Robot> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Patch", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotPatchRequest>(request.bytes())?;
            let reply = next.patch(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Robot, _>(reply)
        }
    }
    fn apply<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotApplyRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Robot> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Apply", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotApplyRequest>(request.bytes())?;
            let reply = next.apply(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Robot, _>(reply)
        }
    }
    fn erase<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotRef>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::RobotEraseResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Erase", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotRef>(request.bytes())?;
            let reply = next.erase(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#RobotEraseResponse, _>(reply)
        }
    }
    fn list<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotListRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::app::RobotListResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/List", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotListRequest>(request.bytes())?;
            let reply = next.list(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#RobotListResponse, _>(reply)
        }
    }
    fn watch(
        &self,
        next: &N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotWatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            ::connectrpc::ServiceStream<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotWatchResponse,
                > + Send + use<N>,
            >,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Watch", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotWatchRequest>(request.bytes())?;
            let reply = next.watch(call.ctx.clone(), request).await;
            call.stream::<crate::proto::r#app::r#RobotWatchResponse, _>(reply)
        }
    }
    fn r#move<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotMoveRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<crate::proto::app::Robot> + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/app.RobotService/Move", ctx)?;
            call.receive::<crate::proto::r#app::r#RobotMoveRequest>(request.bytes())?;
            let reply = next.r#move(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#app::r#Robot, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#payday::GrantService,
> crate::services::r#payday::GrantServiceLayer<N> for crate::storage::intercept::Layer {
    fn watch(
        &self,
        next: &N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<
            '_,
            crate::proto::payday::GrantWatchRequest,
        >,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            ::connectrpc::ServiceStream<
                impl ::connectrpc::Encodable<
                    crate::proto::payday::GrantWatchResponse,
                > + Send + use<N>,
            >,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/payday.GrantService/Watch", ctx)?;
            call.receive::<
                    crate::proto::r#payday::r#GrantWatchRequest,
                >(request.bytes())?;
            let reply = next.watch(call.ctx.clone(), request).await;
            call.stream::<crate::proto::r#payday::r#GrantWatchResponse, _>(reply)
        }
    }
    fn list<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::payday::GrantListRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::payday::GrantListResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/payday.GrantService/List", ctx)?;
            call.receive::<crate::proto::r#payday::r#GrantListRequest>(request.bytes())?;
            let reply = next.list(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#payday::r#GrantListResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#payday::ResourceService,
> crate::services::r#payday::ResourceServiceLayer<N>
for crate::storage::intercept::Layer {
    fn watch(
        &self,
        next: &N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::payday::WatchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            ::connectrpc::ServiceStream<
                impl ::connectrpc::Encodable<
                    crate::proto::payday::WatchEvent,
                > + Send + use<N>,
            >,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/payday.ResourceService/Watch", ctx)?;
            call.receive::<crate::proto::r#payday::r#WatchRequest>(request.bytes())?;
            let reply = next.watch(call.ctx.clone(), request).await;
            call.stream::<crate::proto::r#payday::r#WatchEvent, _>(reply)
        }
    }
    fn search<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<'_, crate::proto::payday::SearchRequest>,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::payday::SearchResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/payday.ResourceService/Search", ctx)?;
            call.receive::<crate::proto::r#payday::r#SearchRequest>(request.bytes())?;
            let reply = next.search(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#payday::r#SearchResponse, _>(reply)
        }
    }
}
impl<
    N: crate::services::r#payday::TokenService,
> crate::services::r#payday::TokenServiceLayer<N> for crate::storage::intercept::Layer {
    fn introspect<'a>(
        &'a self,
        next: &'a N,
        ctx: ::connectrpc::RequestContext,
        request: ::connectrpc::ServiceRequest<
            '_,
            crate::proto::payday::TokenIntrospectRequest,
        >,
    ) -> impl ::std::future::Future<
        Output = ::connectrpc::ServiceResult<
            impl ::connectrpc::Encodable<
                crate::proto::payday::TokenIntrospectResponse,
            > + Send + use<'a, N>,
        >,
    > + Send {
        async move {
            let mut call = self.enter("/payday.TokenService/Introspect", ctx)?;
            call.receive::<
                    crate::proto::r#payday::r#TokenIntrospectRequest,
                >(request.bytes())?;
            let reply = next.introspect(call.ctx.clone(), request).await;
            call.unary::<crate::proto::r#payday::r#TokenIntrospectResponse, _>(reply)
        }
    }
}
mod sink_app_access {
    use super::*;
    #[allow(dead_code)]
    const ASSETS: &[::paydirt::asset::gate::Field] = &[];
    pub struct Sink(pub Database);
    #[allow(refining_impl_trait)]
    impl<
        N: crate::services::r#app::AccessService,
    > crate::services::r#app::AccessServiceLayer<N> for Sink {
        async fn get(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#AccessGetRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Access> {
            Response::ok(
                self.0.rpc(&ctx, "app.Access", "Get", &request.to_owned_message()).await?,
            )
        }
        async fn list(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#AccessListRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#AccessListResponse> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Access", "List", &request.to_owned_message())
                    .await?,
            )
        }
    }
    impl<
        N: crate::services::r#app::AccessService,
    > crate::services::r#app::AccessServiceLayer<N> for Gate {
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::AccessGetRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Access,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.AccessGetRequest",
                    "app.Access",
                    "/app.AccessService/Get",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Access",
                        "Get",
                        self.public.contains(&"/app.AccessService/Get"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.get(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Access, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::AccessListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::AccessListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.AccessListRequest",
                    "app.AccessListResponse",
                    "/app.AccessService/List",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Access",
                        "List",
                        self.public.contains(&"/app.AccessService/List"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.list(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#AccessListResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
    }
    impl<
        N: crate::services::r#app::AccessService,
    > crate::services::r#app::AccessServiceLayer<N> for Audit {
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::AccessGetRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Access,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Access",
                        "Get",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.get(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::AccessListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::AccessListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Access",
                        "List",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.list(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
    }
}
mod sink_app_audit {
    use super::*;
    #[allow(dead_code)]
    const ASSETS: &[::paydirt::asset::gate::Field] = &[];
    pub struct Sink(pub Database);
    #[allow(refining_impl_trait)]
    impl<
        N: crate::services::r#app::AuditService,
    > crate::services::r#app::AuditServiceLayer<N> for Sink {
        async fn get(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#AuditGetRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Audit> {
            Response::ok(
                self.0.rpc(&ctx, "app.Audit", "Get", &request.to_owned_message()).await?,
            )
        }
        async fn list(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#AuditListRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#AuditListResponse> {
            Response::ok(
                self.0.rpc(&ctx, "app.Audit", "List", &request.to_owned_message()).await?,
            )
        }
    }
    impl<
        N: crate::services::r#app::AuditService,
    > crate::services::r#app::AuditServiceLayer<N> for Gate {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditAddRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Audit,
                > + Send + use<'a, N>,
            >,
        > + Send {
            let _ = next;
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.AuditAddRequest",
                    "app.Audit",
                    "/app.AuditService/Add",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Audit",
                        "Add",
                        self.public.contains(&"/app.AuditService/Add"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                match crate::services::r#app::AuditService::add(
                        &crate::services::r#app::AuditServiceUnimplemented,
                        ctx,
                        request,
                    )
                    .await
                {
                    Err(e) => Err(attempt.failed(&self.db, e).await),
                    v => v,
                }
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditGetRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Audit,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.AuditGetRequest",
                    "app.Audit",
                    "/app.AuditService/Get",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Audit",
                        "Get",
                        self.public.contains(&"/app.AuditService/Get"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.get(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Audit, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::AuditListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::AuditListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.AuditListRequest",
                    "app.AuditListResponse",
                    "/app.AuditService/List",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Audit",
                        "List",
                        self.public.contains(&"/app.AuditService/List"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.list(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#AuditListResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
    }
    impl<
        N: crate::services::r#app::AuditService,
    > crate::services::r#app::AuditServiceLayer<N> for Audit {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditAddRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Audit,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Audit",
                        "Add",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.add(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::AuditGetRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Audit,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Audit",
                        "Get",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.get(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::AuditListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::AuditListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Audit",
                        "List",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.list(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
    }
}
mod sink_app_cell {
    use super::*;
    #[allow(dead_code)]
    const ASSETS: &[::paydirt::asset::gate::Field] = &[];
    pub struct Sink(pub Database);
    #[allow(refining_impl_trait)]
    impl<
        N: crate::services::r#app::CellService,
    > crate::services::r#app::CellServiceLayer<N> for Sink {
        async fn add(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#CellAddRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Cell> {
            Response::ok(
                self.0.rpc(&ctx, "app.Cell", "Add", &request.to_owned_message()).await?,
            )
        }
        async fn apply(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#CellApplyRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Cell> {
            Response::ok(
                self.0.rpc(&ctx, "app.Cell", "Apply", &request.to_owned_message()).await?,
            )
        }
        async fn erase(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#CellRef>,
        ) -> ServiceResult<crate::proto::r#app::r#CellEraseResponse> {
            Response::ok(
                self.0.rpc(&ctx, "app.Cell", "Erase", &request.to_owned_message()).await?,
            )
        }
        async fn get(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#CellGetRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Cell> {
            Response::ok(
                self.0.rpc(&ctx, "app.Cell", "Get", &request.to_owned_message()).await?,
            )
        }
        async fn patch(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#CellPatchRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Cell> {
            Response::ok(
                self.0.rpc(&ctx, "app.Cell", "Patch", &request.to_owned_message()).await?,
            )
        }
    }
    impl<
        N: crate::services::r#app::CellService,
    > crate::services::r#app::CellServiceLayer<N> for Gate {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellAddRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.CellAddRequest",
                    "app.Cell",
                    "/app.CellService/Add",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Cell",
                        "Add",
                        self.public.contains(&"/app.CellService/Add"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.add(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Cell, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellGetRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.CellGetRequest",
                    "app.Cell",
                    "/app.CellService/Get",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Cell",
                        "Get",
                        self.public.contains(&"/app.CellService/Get"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.get(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Cell, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::CellPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.CellPatchRequest",
                    "app.Cell",
                    "/app.CellService/Patch",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Cell",
                        "Patch",
                        self.public.contains(&"/app.CellService/Patch"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.patch(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Cell, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn apply<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::CellApplyRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.CellApplyRequest",
                    "app.Cell",
                    "/app.CellService/Apply",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Cell",
                        "Apply",
                        self.public.contains(&"/app.CellService/Apply"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.apply(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Cell, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::CellEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.CellRef",
                    "app.CellEraseResponse",
                    "/app.CellService/Erase",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Cell",
                        "Erase",
                        self.public.contains(&"/app.CellService/Erase"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.erase(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#CellEraseResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
    }
    impl<
        N: crate::services::r#app::CellService,
    > crate::services::r#app::CellServiceLayer<N> for Audit {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellAddRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Cell",
                        "Add",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.add(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellGetRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Cell",
                        "Get",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.get(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::CellPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Cell",
                        "Patch",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.patch(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn apply<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::CellApplyRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<crate::proto::app::Cell> + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Cell",
                        "Apply",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.apply(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::CellRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::CellEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Cell",
                        "Erase",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.erase(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
    }
}
mod sink_app_holder {
    use super::*;
    #[allow(dead_code)]
    const ASSETS: &[::paydirt::asset::gate::Field] = &[];
    pub struct Sink(pub Database);
    #[allow(refining_impl_trait)]
    impl<
        N: crate::services::r#app::HolderService,
    > crate::services::r#app::HolderServiceLayer<N> for Sink {
        async fn add(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#HolderAddRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Holder> {
            Response::ok(
                self.0.rpc(&ctx, "app.Holder", "Add", &request.to_owned_message()).await?,
            )
        }
        async fn erase(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#HolderRef>,
        ) -> ServiceResult<crate::proto::r#app::r#HolderEraseResponse> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Holder", "Erase", &request.to_owned_message())
                    .await?,
            )
        }
        async fn get(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#HolderGetRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Holder> {
            Response::ok(
                self.0.rpc(&ctx, "app.Holder", "Get", &request.to_owned_message()).await?,
            )
        }
        async fn list(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#HolderListRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#HolderListResponse> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Holder", "List", &request.to_owned_message())
                    .await?,
            )
        }
        async fn patch(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#HolderPatchRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Holder> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Holder", "Patch", &request.to_owned_message())
                    .await?,
            )
        }
        async fn watch(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#HolderWatchRequest>,
        ) -> ServiceResult<
            ::connectrpc::ServiceStream<crate::proto::r#app::r#HolderWatchResponse>,
        > {
            self.0.watch(ctx, "app.Holder", &request.to_owned_message()).await
        }
    }
    impl<
        N: crate::services::r#app::HolderService,
    > crate::services::r#app::HolderServiceLayer<N> for Gate {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderAddRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Holder,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.HolderAddRequest",
                    "app.Holder",
                    "/app.HolderService/Add",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Holder",
                        "Add",
                        self.public.contains(&"/app.HolderService/Add"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.add(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Holder, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderGetRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Holder,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.HolderGetRequest",
                    "app.Holder",
                    "/app.HolderService/Get",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Holder",
                        "Get",
                        self.public.contains(&"/app.HolderService/Get"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.get(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Holder, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Holder,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.HolderPatchRequest",
                    "app.Holder",
                    "/app.HolderService/Patch",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Holder",
                        "Patch",
                        self.public.contains(&"/app.HolderService/Patch"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.patch(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Holder, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::HolderEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.HolderRef",
                    "app.HolderEraseResponse",
                    "/app.HolderService/Erase",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Holder",
                        "Erase",
                        self.public.contains(&"/app.HolderService/Erase"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.erase(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#HolderEraseResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::HolderListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.HolderListRequest",
                    "app.HolderListResponse",
                    "/app.HolderService/List",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Holder",
                        "List",
                        self.public.contains(&"/app.HolderService/List"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.list(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#HolderListResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn watch(
            &self,
            next: &N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderWatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                ::connectrpc::ServiceStream<
                    impl ::connectrpc::Encodable<
                        crate::proto::app::HolderWatchResponse,
                    > + Send + use<N>,
                >,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.HolderWatchRequest",
                    "app.HolderWatchResponse",
                    "/app.HolderService/Watch",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Holder",
                        "Watch",
                        self.public.contains(&"/app.HolderService/Watch"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.watch(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                Ok(
                    response
                        .map_body(|body| {
                            attempt
                                .stream::<
                                    crate::proto::r#app::r#HolderWatchResponse,
                                    _,
                                >(self.db.clone(), Database::enforce_presence(&ctx, body))
                        }),
                )
            }
        }
    }
    impl<
        N: crate::services::r#app::HolderService,
    > crate::services::r#app::HolderServiceLayer<N> for Audit {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderAddRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Holder,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Holder",
                        "Add",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.add(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderGetRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Holder,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Holder",
                        "Get",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.get(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Holder,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Holder",
                        "Patch",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.patch(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::HolderRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::HolderEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Holder",
                        "Erase",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.erase(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::HolderListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::HolderListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Holder",
                        "List",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.list(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
    }
}
mod sink_app_robot {
    use super::*;
    #[allow(dead_code)]
    const ASSETS: &[::paydirt::asset::gate::Field] = &[];
    pub struct Sink(pub Database);
    #[allow(refining_impl_trait)]
    impl<
        N: crate::services::r#app::RobotService,
    > crate::services::r#app::RobotServiceLayer<N> for Sink {
        async fn add(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotAddRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Robot> {
            Response::ok(
                self.0.rpc(&ctx, "app.Robot", "Add", &request.to_owned_message()).await?,
            )
        }
        async fn add_many(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotAddManyRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#RobotAddManyResponse> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Robot", "AddMany", &request.to_owned_message())
                    .await?,
            )
        }
        async fn apply(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotApplyRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Robot> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Robot", "Apply", &request.to_owned_message())
                    .await?,
            )
        }
        async fn erase(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotRef>,
        ) -> ServiceResult<crate::proto::r#app::r#RobotEraseResponse> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Robot", "Erase", &request.to_owned_message())
                    .await?,
            )
        }
        async fn get(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotGetRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Robot> {
            Response::ok(
                self.0.rpc(&ctx, "app.Robot", "Get", &request.to_owned_message()).await?,
            )
        }
        async fn list(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotListRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#RobotListResponse> {
            Response::ok(
                self.0.rpc(&ctx, "app.Robot", "List", &request.to_owned_message()).await?,
            )
        }
        async fn patch(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotPatchRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Robot> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Robot", "Patch", &request.to_owned_message())
                    .await?,
            )
        }
        async fn watch(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#RobotWatchRequest>,
        ) -> ServiceResult<
            ::connectrpc::ServiceStream<crate::proto::r#app::r#RobotWatchResponse>,
        > {
            self.0.watch(ctx, "app.Robot", &request.to_owned_message()).await
        }
    }
    impl<
        N: crate::services::r#app::RobotService,
    > crate::services::r#app::RobotServiceLayer<N> for Gate {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotAddRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotAddRequest",
                    "app.Robot",
                    "/app.RobotService/Add",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Add",
                        self.public.contains(&"/app.RobotService/Add"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.add(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Robot, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn add_many<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotAddManyRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotAddManyResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotAddManyRequest",
                    "app.RobotAddManyResponse",
                    "/app.RobotService/AddMany",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize_cost(
                        ctx,
                        "app.Robot",
                        "AddMany",
                        self.public.contains(&"/app.RobotService/AddMany"),
                        false,
                        false,
                        request.items.len(),
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.add_many(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#RobotAddManyResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotGetRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotGetRequest",
                    "app.Robot",
                    "/app.RobotService/Get",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Get",
                        self.public.contains(&"/app.RobotService/Get"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.get(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Robot, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotPatchRequest",
                    "app.Robot",
                    "/app.RobotService/Patch",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Patch",
                        self.public.contains(&"/app.RobotService/Patch"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.patch(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Robot, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn apply<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotApplyRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotApplyRequest",
                    "app.Robot",
                    "/app.RobotService/Apply",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Apply",
                        self.public.contains(&"/app.RobotService/Apply"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.apply(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Robot, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotRef",
                    "app.RobotEraseResponse",
                    "/app.RobotService/Erase",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Erase",
                        self.public.contains(&"/app.RobotService/Erase"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.erase(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#RobotEraseResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotListRequest",
                    "app.RobotListResponse",
                    "/app.RobotService/List",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "List",
                        self.public.contains(&"/app.RobotService/List"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.list(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#RobotListResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn watch(
            &self,
            next: &N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotWatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                ::connectrpc::ServiceStream<
                    impl ::connectrpc::Encodable<
                        crate::proto::app::RobotWatchResponse,
                    > + Send + use<N>,
                >,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotWatchRequest",
                    "app.RobotWatchResponse",
                    "/app.RobotService/Watch",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Watch",
                        self.public.contains(&"/app.RobotService/Watch"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.watch(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                Ok(
                    response
                        .map_body(|body| {
                            attempt
                                .stream::<
                                    crate::proto::r#app::r#RobotWatchResponse,
                                    _,
                                >(self.db.clone(), Database::enforce_presence(&ctx, body))
                        }),
                )
            }
        }
        fn r#move<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotMoveRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.RobotMoveRequest",
                    "app.Robot",
                    "/app.RobotService/Move",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Robot",
                        "Move",
                        self.public.contains(&"/app.RobotService/Move"),
                        true,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.r#move(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Robot, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
    }
    impl<
        N: crate::services::r#app::RobotService,
    > crate::services::r#app::RobotServiceLayer<N> for Audit {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotAddRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "Add",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.add(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn add_many<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotAddManyRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotAddManyResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "AddMany",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.add_many(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotGetRequest>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "Get",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.get(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "Patch",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.patch(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn apply<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotApplyRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "Apply",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.apply(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::RobotRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "Erase",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.erase(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::RobotListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "List",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.list(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn r#move<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::RobotMoveRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Robot,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Robot",
                        "Move",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.r#move(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
    }
}
mod sink_app_tenant {
    use super::*;
    #[allow(dead_code)]
    const ASSETS: &[::paydirt::asset::gate::Field] = &[];
    pub struct Sink(pub Database);
    #[allow(refining_impl_trait)]
    impl<
        N: crate::services::r#app::TenantService,
    > crate::services::r#app::TenantServiceLayer<N> for Sink {
        async fn get(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#TenantGetRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Tenant> {
            Response::ok(
                self.0.rpc(&ctx, "app.Tenant", "Get", &request.to_owned_message()).await?,
            )
        }
        async fn list(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#TenantListRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#TenantListResponse> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Tenant", "List", &request.to_owned_message())
                    .await?,
            )
        }
        async fn patch(
            &self,
            _: &N,
            ctx: RequestContext,
            request: ServiceRequest<'_, crate::proto::r#app::r#TenantPatchRequest>,
        ) -> ServiceResult<crate::proto::r#app::r#Tenant> {
            Response::ok(
                self
                    .0
                    .rpc(&ctx, "app.Tenant", "Patch", &request.to_owned_message())
                    .await?,
            )
        }
    }
    impl<
        N: crate::services::r#app::TenantService,
    > crate::services::r#app::TenantServiceLayer<N> for Gate {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantAddRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Tenant,
                > + Send + use<'a, N>,
            >,
        > + Send {
            let _ = next;
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.TenantAddRequest",
                    "app.Tenant",
                    "/app.TenantService/Add",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Tenant",
                        "Add",
                        self.public.contains(&"/app.TenantService/Add"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                match crate::services::r#app::TenantService::add(
                        &crate::services::r#app::TenantServiceUnimplemented,
                        ctx,
                        request,
                    )
                    .await
                {
                    Err(e) => Err(attempt.failed(&self.db, e).await),
                    v => v,
                }
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantGetRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Tenant,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.TenantGetRequest",
                    "app.Tenant",
                    "/app.TenantService/Get",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Tenant",
                        "Get",
                        self.public.contains(&"/app.TenantService/Get"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.get(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Tenant, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Tenant,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.TenantPatchRequest",
                    "app.Tenant",
                    "/app.TenantService/Patch",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Tenant",
                        "Patch",
                        self.public.contains(&"/app.TenantService/Patch"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.patch(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<crate::proto::r#app::r#Tenant, _>(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::TenantEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            let _ = next;
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.TenantRef",
                    "app.TenantEraseResponse",
                    "/app.TenantService/Erase",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Tenant",
                        "Erase",
                        self.public.contains(&"/app.TenantService/Erase"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                match crate::services::r#app::TenantService::erase(
                        &crate::services::r#app::TenantServiceUnimplemented,
                        ctx,
                        request,
                    )
                    .await
                {
                    Err(e) => Err(attempt.failed(&self.db, e).await),
                    v => v,
                }
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::TenantListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let ctx = Database::presence_request(
                    ctx,
                    || request.to_owned_message(),
                )?;
                let mut ctx = ctx;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "app.TenantListRequest",
                    "app.TenantListResponse",
                    "/app.TenantService/List",
                    false,
                    || ::paydirt::refusal::request(&request.to_owned_message()),
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "app.Tenant",
                        "List",
                        self.public.contains(&"/app.TenantService/List"),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let reply = next.list(ctx.clone(), request).await;
                let response = match reply {
                    Ok(v) => v,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                attempt
                    .output::<
                        crate::proto::r#app::r#TenantListResponse,
                        _,
                    >(&self.db, &response.body)
                    .await?;
                Ok(response)
            }
        }
    }
    impl<
        N: crate::services::r#app::TenantService,
    > crate::services::r#app::TenantServiceLayer<N> for Audit {
        fn add<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantAddRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Tenant,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Tenant",
                        "Add",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.add(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn get<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantGetRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Tenant,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Tenant",
                        "Get",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.get(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn patch<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantPatchRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::Tenant,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Tenant",
                        "Patch",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.patch(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn erase<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<'_, crate::proto::app::TenantRef>,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::TenantEraseResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Tenant",
                        "Erase",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.erase(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
        fn list<'a>(
            &'a self,
            next: &'a N,
            ctx: ::connectrpc::RequestContext,
            request: ::connectrpc::ServiceRequest<
                '_,
                crate::proto::app::TenantListRequest,
            >,
        ) -> impl ::std::future::Future<
            Output = ::connectrpc::ServiceResult<
                impl ::connectrpc::Encodable<
                    crate::proto::app::TenantListResponse,
                > + Send + use<'a, N>,
            >,
        > + Send {
            async move {
                let mut ctx = ctx;
                let guard = self
                    .0
                    .begin_request(
                        &mut ctx,
                        "app.Tenant",
                        "List",
                        || request.to_owned_message(),
                    )
                    .await?;
                let result = next.list(ctx, request).await;
                if let Some(guard) = guard {
                    guard.finish(result.is_ok()).await?;
                }
                result
            }
        }
    }
}
/// Every file the gate claims, by its field's full name.
pub const ASSET_FIELDS: &[&str] = &[];
/// Refuses to serve a schema with a file with no store to claim it in:
/// a gate with nowhere to claim one could only refuse it, or store it
/// unclaimed.
pub fn check_assets(store: Option<&::paydirt::asset::Store>) -> Result<(), String> {
    let _ = store;
    Ok(())
}
#[derive(Clone)]
pub struct Gate {
    db: Database,
    public: &'static [&'static str],
}
impl Gate {
    pub fn new(db: Database, public: &'static [&'static str]) -> Self {
        Self { db, public }
    }
}
#[derive(Clone)]
pub struct Audit(pub Database);
#[derive(Clone)]
pub struct Sink(pub Database);
#[derive(Clone)]
pub struct Next(pub Database);
impl Next {
    pub fn app_access(&self) -> impl crate::services::r#app::AccessService + use<> {
        crate::services::r#app::AccessServiceOverlay {
            next: crate::services::r#app::AccessServiceUnimplemented,
            layer: sink_app_access::Sink(self.0.clone()),
        }
    }
    pub fn app_audit(&self) -> impl crate::services::r#app::AuditService + use<> {
        crate::services::r#app::AuditServiceOverlay {
            next: crate::services::r#app::AuditServiceUnimplemented,
            layer: sink_app_audit::Sink(self.0.clone()),
        }
    }
    pub fn app_cell(&self) -> impl crate::services::r#app::CellService + use<> {
        crate::services::r#app::CellServiceOverlay {
            next: crate::services::r#app::CellServiceUnimplemented,
            layer: sink_app_cell::Sink(self.0.clone()),
        }
    }
    pub fn app_holder(&self) -> impl crate::services::r#app::HolderService + use<> {
        crate::services::r#app::HolderServiceOverlay {
            next: crate::services::r#app::HolderServiceUnimplemented,
            layer: sink_app_holder::Sink(self.0.clone()),
        }
    }
    pub fn app_robot(&self) -> impl crate::services::r#app::RobotService + use<> {
        crate::services::r#app::RobotServiceOverlay {
            next: crate::services::r#app::RobotServiceUnimplemented,
            layer: sink_app_robot::Sink(self.0.clone()),
        }
    }
    pub fn app_tenant(&self) -> impl crate::services::r#app::TenantService + use<> {
        crate::services::r#app::TenantServiceOverlay {
            next: crate::services::r#app::TenantServiceUnimplemented,
            layer: sink_app_tenant::Sink(self.0.clone()),
        }
    }
}
#[allow(async_fn_in_trait)]
pub trait AccessCalls: crate::services::r#app::AccessService {
    async fn get_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#AccessGetRequest,
    ) -> Result<crate::proto::r#app::r#Access, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#AccessGetRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .get(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Access::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    fn list_all<'a>(
        &'a self,
        ctx: &'a RequestContext,
        request: &crate::proto::r#app::r#AccessListRequest,
    ) -> impl ::paydirt::page::Stream<
        Item = Result<crate::proto::r#app::Access, ::connectrpc::ConnectError>,
    > + 'a {
        ::paydirt::page::all(
            request,
            |q| &mut q.after,
            move |q| async move {
                let page = self.list_owned(ctx, q).await?;
                Ok((page.items, page.next))
            },
            || ::connectrpc::ConnectError::internal("repeated continuation token"),
        )
    }
    async fn list_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#AccessListRequest,
    ) -> Result<crate::proto::r#app::r#AccessListResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#AccessListRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .list(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#AccessListResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
}
impl<N: crate::services::r#app::AccessService> AccessCalls for N {}
#[allow(async_fn_in_trait)]
pub trait AuditCalls: crate::services::r#app::AuditService {
    async fn add_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#AuditAddRequest,
    ) -> Result<crate::proto::r#app::r#Audit, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#AuditAddRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .add(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Audit::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn get_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#AuditGetRequest,
    ) -> Result<crate::proto::r#app::r#Audit, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#AuditGetRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .get(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Audit::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    fn list_all<'a>(
        &'a self,
        ctx: &'a RequestContext,
        request: &crate::proto::r#app::r#AuditListRequest,
    ) -> impl ::paydirt::page::Stream<
        Item = Result<crate::proto::r#app::Audit, ::connectrpc::ConnectError>,
    > + 'a {
        ::paydirt::page::all(
            request,
            |q| &mut q.after,
            move |q| async move {
                let page = self.list_owned(ctx, q).await?;
                Ok((page.items, page.next))
            },
            || ::connectrpc::ConnectError::internal("repeated continuation token"),
        )
    }
    async fn list_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#AuditListRequest,
    ) -> Result<crate::proto::r#app::r#AuditListResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#AuditListRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .list(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#AuditListResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
}
impl<N: crate::services::r#app::AuditService> AuditCalls for N {}
#[allow(async_fn_in_trait)]
pub trait CellCalls: crate::services::r#app::CellService {
    async fn add_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#CellAddRequest,
    ) -> Result<crate::proto::r#app::r#Cell, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#CellAddRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .add(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Cell::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn get_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#CellGetRequest,
    ) -> Result<crate::proto::r#app::r#Cell, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#CellGetRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .get(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Cell::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn patch_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#CellPatchRequest,
    ) -> Result<crate::proto::r#app::r#Cell, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#CellPatchRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .patch(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Cell::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn apply_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#CellApplyRequest,
    ) -> Result<crate::proto::r#app::r#Cell, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#CellApplyRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .apply(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Cell::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn erase_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#CellRef,
    ) -> Result<crate::proto::r#app::r#CellEraseResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#CellRef::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .erase(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#CellEraseResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
}
impl<N: crate::services::r#app::CellService> CellCalls for N {}
#[allow(async_fn_in_trait)]
pub trait HolderCalls: crate::services::r#app::HolderService {
    async fn add_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#HolderAddRequest,
    ) -> Result<crate::proto::r#app::r#Holder, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#HolderAddRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .add(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Holder::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn get_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#HolderGetRequest,
    ) -> Result<crate::proto::r#app::r#Holder, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#HolderGetRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .get(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Holder::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn patch_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#HolderPatchRequest,
    ) -> Result<crate::proto::r#app::r#Holder, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#HolderPatchRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .patch(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Holder::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn erase_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#HolderRef,
    ) -> Result<crate::proto::r#app::r#HolderEraseResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#HolderRef::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .erase(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#HolderEraseResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    fn list_all<'a>(
        &'a self,
        ctx: &'a RequestContext,
        request: &crate::proto::r#app::r#HolderListRequest,
    ) -> impl ::paydirt::page::Stream<
        Item = Result<crate::proto::r#app::Holder, ::connectrpc::ConnectError>,
    > + 'a {
        ::paydirt::page::all(
            request,
            |q| &mut q.after,
            move |q| async move {
                let page = self.list_owned(ctx, q).await?;
                Ok((page.items, page.next))
            },
            || ::connectrpc::ConnectError::internal("repeated continuation token"),
        )
    }
    async fn list_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#HolderListRequest,
    ) -> Result<crate::proto::r#app::r#HolderListResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#HolderListRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .list(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#HolderListResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
}
impl<N: crate::services::r#app::HolderService> HolderCalls for N {}
#[allow(async_fn_in_trait)]
pub trait RobotCalls: crate::services::r#app::RobotService {
    async fn add_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotAddRequest,
    ) -> Result<crate::proto::r#app::r#Robot, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotAddRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .add(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Robot::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn add_many_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotAddManyRequest,
    ) -> Result<
        crate::proto::r#app::r#RobotAddManyResponse,
        ::connectrpc::ConnectError,
    > {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotAddManyRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .add_many(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#RobotAddManyResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn get_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotGetRequest,
    ) -> Result<crate::proto::r#app::r#Robot, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotGetRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .get(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Robot::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn patch_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotPatchRequest,
    ) -> Result<crate::proto::r#app::r#Robot, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotPatchRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .patch(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Robot::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn apply_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotApplyRequest,
    ) -> Result<crate::proto::r#app::r#Robot, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotApplyRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .apply(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Robot::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn erase_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotRef,
    ) -> Result<crate::proto::r#app::r#RobotEraseResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotRef::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .erase(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#RobotEraseResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    fn list_all<'a>(
        &'a self,
        ctx: &'a RequestContext,
        request: &crate::proto::r#app::r#RobotListRequest,
    ) -> impl ::paydirt::page::Stream<
        Item = Result<crate::proto::r#app::Robot, ::connectrpc::ConnectError>,
    > + 'a {
        ::paydirt::page::all(
            request,
            |q| &mut q.after,
            move |q| async move {
                let page = self.list_owned(ctx, q).await?;
                Ok((page.items, page.next))
            },
            || ::connectrpc::ConnectError::internal("repeated continuation token"),
        )
    }
    async fn list_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotListRequest,
    ) -> Result<crate::proto::r#app::r#RobotListResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotListRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .list(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#RobotListResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn move_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#RobotMoveRequest,
    ) -> Result<crate::proto::r#app::r#Robot, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#RobotMoveRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .r#move(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Robot::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
}
impl<N: crate::services::r#app::RobotService> RobotCalls for N {}
#[allow(async_fn_in_trait)]
pub trait TenantCalls: crate::services::r#app::TenantService {
    async fn add_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#TenantAddRequest,
    ) -> Result<crate::proto::r#app::r#Tenant, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#TenantAddRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .add(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Tenant::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn get_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#TenantGetRequest,
    ) -> Result<crate::proto::r#app::r#Tenant, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#TenantGetRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .get(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Tenant::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn patch_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#TenantPatchRequest,
    ) -> Result<crate::proto::r#app::r#Tenant, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#TenantPatchRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .patch(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#Tenant::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    async fn erase_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#TenantRef,
    ) -> Result<crate::proto::r#app::r#TenantEraseResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#TenantRef::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .erase(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#TenantEraseResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
    fn list_all<'a>(
        &'a self,
        ctx: &'a RequestContext,
        request: &crate::proto::r#app::r#TenantListRequest,
    ) -> impl ::paydirt::page::Stream<
        Item = Result<crate::proto::r#app::Tenant, ::connectrpc::ConnectError>,
    > + 'a {
        ::paydirt::page::all(
            request,
            |q| &mut q.after,
            move |q| async move {
                let page = self.list_owned(ctx, q).await?;
                Ok((page.items, page.next))
            },
            || ::connectrpc::ConnectError::internal("repeated continuation token"),
        )
    }
    async fn list_owned(
        &self,
        ctx: &RequestContext,
        req: crate::proto::r#app::r#TenantListRequest,
    ) -> Result<crate::proto::r#app::r#TenantListResponse, ::connectrpc::ConnectError> {
        use buffa::{Message, HasMessageView};
        use connectrpc::Encodable;
        let bytes = req.encode_to_bytes();
        let view = crate::proto::r#app::r#TenantListRequest::decode_view(&bytes)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream request",
            ))?;
        let reply = self
            .list(ctx.clone(), ServiceRequest::from_parts(&view, &bytes))
            .await?;
        let wire = reply.body.encode(connectrpc::CodecFormat::Proto)?;
        crate::proto::r#app::r#TenantListResponse::decode_from_slice(&wire)
            .map_err(|_| connectrpc::ConnectError::internal(
                "invalid downstream response",
            ))
    }
}
impl<N: crate::services::r#app::TenantService> TenantCalls for N {}
impl<N: server::Server> server::Layer<N> for Sink {
    fn app_access(&self, _: &N) -> impl crate::services::r#app::AccessService {
        Next(self.0.clone()).app_access()
    }
    fn app_audit(&self, _: &N) -> impl crate::services::r#app::AuditService {
        Next(self.0.clone()).app_audit()
    }
    fn app_cell(&self, _: &N) -> impl crate::services::r#app::CellService {
        Next(self.0.clone()).app_cell()
    }
    fn app_holder(&self, _: &N) -> impl crate::services::r#app::HolderService {
        Next(self.0.clone()).app_holder()
    }
    fn app_robot(&self, _: &N) -> impl crate::services::r#app::RobotService {
        Next(self.0.clone()).app_robot()
    }
    fn app_tenant(&self, _: &N) -> impl crate::services::r#app::TenantService {
        Next(self.0.clone()).app_tenant()
    }
}
impl<N: server::Server> server::Layer<N> for Gate {
    fn app_access(&self, next: &N) -> impl crate::services::r#app::AccessService {
        crate::services::r#app::AccessServiceOverlay {
            next: next.app_access(),
            layer: self.clone(),
        }
    }
    fn app_audit(&self, next: &N) -> impl crate::services::r#app::AuditService {
        crate::services::r#app::AuditServiceOverlay {
            next: next.app_audit(),
            layer: self.clone(),
        }
    }
    fn app_cell(&self, next: &N) -> impl crate::services::r#app::CellService {
        crate::services::r#app::CellServiceOverlay {
            next: next.app_cell(),
            layer: self.clone(),
        }
    }
    fn app_holder(&self, next: &N) -> impl crate::services::r#app::HolderService {
        crate::services::r#app::HolderServiceOverlay {
            next: next.app_holder(),
            layer: self.clone(),
        }
    }
    fn app_robot(&self, next: &N) -> impl crate::services::r#app::RobotService {
        crate::services::r#app::RobotServiceOverlay {
            next: next.app_robot(),
            layer: self.clone(),
        }
    }
    fn app_tenant(&self, next: &N) -> impl crate::services::r#app::TenantService {
        crate::services::r#app::TenantServiceOverlay {
            next: next.app_tenant(),
            layer: self.clone(),
        }
    }
}
impl<N: server::Server> server::Layer<N> for Audit {
    fn app_access(&self, next: &N) -> impl crate::services::r#app::AccessService {
        crate::services::r#app::AccessServiceOverlay {
            next: next.app_access(),
            layer: self.clone(),
        }
    }
    fn app_audit(&self, next: &N) -> impl crate::services::r#app::AuditService {
        crate::services::r#app::AuditServiceOverlay {
            next: next.app_audit(),
            layer: self.clone(),
        }
    }
    fn app_cell(&self, next: &N) -> impl crate::services::r#app::CellService {
        crate::services::r#app::CellServiceOverlay {
            next: next.app_cell(),
            layer: self.clone(),
        }
    }
    fn app_holder(&self, next: &N) -> impl crate::services::r#app::HolderService {
        crate::services::r#app::HolderServiceOverlay {
            next: next.app_holder(),
            layer: self.clone(),
        }
    }
    fn app_robot(&self, next: &N) -> impl crate::services::r#app::RobotService {
        crate::services::r#app::RobotServiceOverlay {
            next: next.app_robot(),
            layer: self.clone(),
        }
    }
    fn app_tenant(&self, next: &N) -> impl crate::services::r#app::TenantService {
        crate::services::r#app::TenantServiceOverlay {
            next: next.app_tenant(),
            layer: self.clone(),
        }
    }
}
impl<N: server::Server> server::Layer<N> for intercept::Layer {
    fn app_access(&self, next: &N) -> impl crate::services::r#app::AccessService {
        crate::services::r#app::AccessServiceOverlay {
            next: next.app_access(),
            layer: self.clone(),
        }
    }
    fn app_audit(&self, next: &N) -> impl crate::services::r#app::AuditService {
        crate::services::r#app::AuditServiceOverlay {
            next: next.app_audit(),
            layer: self.clone(),
        }
    }
    fn app_cell(&self, next: &N) -> impl crate::services::r#app::CellService {
        crate::services::r#app::CellServiceOverlay {
            next: next.app_cell(),
            layer: self.clone(),
        }
    }
    fn app_holder(&self, next: &N) -> impl crate::services::r#app::HolderService {
        crate::services::r#app::HolderServiceOverlay {
            next: next.app_holder(),
            layer: self.clone(),
        }
    }
    fn app_robot(&self, next: &N) -> impl crate::services::r#app::RobotService {
        crate::services::r#app::RobotServiceOverlay {
            next: next.app_robot(),
            layer: self.clone(),
        }
    }
    fn app_tenant(&self, next: &N) -> impl crate::services::r#app::TenantService {
        crate::services::r#app::TenantServiceOverlay {
            next: next.app_tenant(),
            layer: self.clone(),
        }
    }
}
pub trait Layers {
    fn interceptors(&self) -> crate::storage::intercept::Layer {
        Default::default()
    }
    fn public_methods(&self) -> &'static [&'static str] {
        &[]
    }
    fn app_access(
        &self,
        next: impl crate::services::r#app::AccessService,
    ) -> impl crate::services::r#app::AccessService {
        next
    }
    fn app_audit(
        &self,
        next: impl crate::services::r#app::AuditService,
    ) -> impl crate::services::r#app::AuditService {
        next
    }
    fn app_cell(
        &self,
        next: impl crate::services::r#app::CellService,
    ) -> impl crate::services::r#app::CellService {
        next
    }
    fn app_holder(
        &self,
        next: impl crate::services::r#app::HolderService,
    ) -> impl crate::services::r#app::HolderService {
        next
    }
    fn app_robot(
        &self,
        next: impl crate::services::r#app::RobotService,
    ) -> impl crate::services::r#app::RobotService {
        next
    }
    fn app_tenant(
        &self,
        next: impl crate::services::r#app::TenantService,
    ) -> impl crate::services::r#app::TenantService {
        next
    }
}
struct Application<'a, L>(&'a L);
impl<N: server::Server, L: Layers> server::Layer<N> for Application<'_, L> {
    fn app_access(&self, next: &N) -> impl crate::services::r#app::AccessService {
        self.0.app_access(next.app_access())
    }
    fn app_audit(&self, next: &N) -> impl crate::services::r#app::AuditService {
        self.0.app_audit(next.app_audit())
    }
    fn app_cell(&self, next: &N) -> impl crate::services::r#app::CellService {
        self.0.app_cell(next.app_cell())
    }
    fn app_holder(&self, next: &N) -> impl crate::services::r#app::HolderService {
        self.0.app_holder(next.app_holder())
    }
    fn app_robot(&self, next: &N) -> impl crate::services::r#app::RobotService {
        self.0.app_robot(next.app_robot())
    }
    fn app_tenant(&self, next: &N) -> impl crate::services::r#app::TenantService {
        self.0.app_tenant(next.app_tenant())
    }
}
/// The database-backed default stack. Use server::Server::layer to choose
/// the base and layers explicitly, including a stack without a DB Sink.
/// It mounts the cross-entity ResourceService too, whose search reads each
/// type through this stack.
/// The search table (`search.json`), which the loop keeping an engine's
/// index reads rows by; none when nothing declares a search.
pub const SEARCH_TABLE: Option<&str> = None;
pub fn mount(router: Router, db: Database, layers: &impl Layers) -> Router {
    mount_with(router, db, layers, layers.interceptors())
}
/// [mount], with the interceptors `layers` makes made once already:
/// the same ones the file route is served through ([asset_handler]).
pub fn mount_with(
    router: Router,
    db: Database,
    layers: &impl Layers,
    interceptors: crate::storage::intercept::Layer,
) -> Router {
    use server::Server;
    let search = None;
    let stack = server::Unimplemented
        .layer(Sink(db.clone()))
        .layer(Application(layers))
        .layer(interceptors)
        .layer(Audit(db.clone()))
        .layer(Gate::new(db.clone(), layers.public_methods()));
    let router = server::mount_if(
        router,
        &stack,
        |service| match service {
            "app.AccessService" => crate::transport::access::OPTIONS.reads,
            "app.AuditService" => crate::transport::access::OPTIONS.reads,
            "app.CellService" => true,
            "app.HolderService" => true,
            "app.RobotService" => true,
            "app.TenantService" => true,
            _ => false,
        },
    );
    crate::resource::mount(router, db, layers.public_methods(), search)
}
/// Tells this process every message of the schema, so that in JSON what an
/// `Any` holds is written and read as its fields ([paydirt::any]). Once is
/// enough, and more does nothing.
#[allow(dead_code)]
pub fn register_types() {
    static ONCE: ::std::sync::Once = ::std::sync::Once::new();
    ONCE.call_once(|| {
        ::paydirt::any::Types::default()
            .message::<crate::proto::r#orm::Ref>()
            .message::<crate::proto::r#orm::Index>()
            .message::<crate::proto::r#orm::RpcAdd>()
            .message::<crate::proto::r#orm::RpcAddMany>()
            .message::<crate::proto::r#orm::RpcGet>()
            .message::<crate::proto::r#orm::RpcPatch>()
            .message::<crate::proto::r#orm::RpcApply>()
            .message::<crate::proto::r#orm::RpcErase>()
            .message::<crate::proto::r#orm::RpcOptions>()
            .message::<crate::proto::r#orm::MessageOptions>()
            .message::<crate::proto::r#orm::FieldOptions>()
            .message::<crate::proto::r#orm::EdgeOptions>()
            .message::<crate::proto::r#orm::VersionOptions>()
            .message::<crate::proto::r#orm::ErasedOptions>()
            .message::<crate::proto::r#payday::Entity>()
            .message::<crate::proto::r#payday::entity::Tenant>()
            .message::<crate::proto::r#payday::entity::Tenanted>()
            .message::<crate::proto::r#payday::entity::Trail>()
            .message::<crate::proto::r#payday::entity::trail::Recorded>()
            .message::<crate::proto::r#payday::entity::trail::Off>()
            .message::<crate::proto::r#payday::entity::Closed>()
            .message::<crate::proto::r#payday::entity::closed::Verb>()
            .message::<crate::proto::r#payday::entity::Search>()
            .message::<crate::proto::r#payday::entity::Column>()
            .message::<crate::proto::r#payday::entity::Former>()
            .message::<crate::proto::r#payday::entity::Global>()
            .message::<crate::proto::r#payday::entity::global::Writes>()
            .message::<crate::proto::r#payday::entity::Erase>()
            .message::<crate::proto::r#payday::entity::Hard>()
            .message::<crate::proto::r#payday::entity::List>()
            .message::<crate::proto::r#payday::entity::NamedOrder>()
            .message::<crate::proto::r#payday::entity::Watch>()
            .message::<crate::proto::r#payday::entity::Order>()
            .message::<crate::proto::r#payday::Field>()
            .message::<crate::proto::r#payday::Meter>()
            .message::<crate::proto::r#payday::meter::Count>()
            .message::<crate::proto::r#payday::meter::Sum>()
            .message::<crate::proto::r#payday::meter::Where>()
            .message::<crate::proto::r#payday::App>()
            .message::<crate::proto::r#payday::Search>()
            .message::<crate::proto::r#payday::Accounts>()
            .message::<crate::proto::r#payday::Past>()
            .message::<crate::proto::r#payday::Domains>()
            .message::<crate::proto::r#payday::Notify>()
            .message::<crate::proto::r#payday::notify::Accounts>()
            .message::<crate::proto::r#payday::notify::Keep>()
            .message::<crate::proto::r#payday::notify::keep::Forever>()
            .message::<crate::proto::r#payday::Entitlements>()
            .message::<crate::proto::r#payday::Method>()
            .message::<crate::proto::r#payday::method::Direct>()
            .message::<crate::proto::r#payday::method::Account>()
            .message::<crate::proto::r#payday::NotificationPayload>()
            .message::<crate::proto::r#payday::EventMessage>()
            .message::<crate::proto::r#payday::ReadResource>()
            .message::<crate::proto::r#app::Access>()
            .message::<crate::proto::r#app::AccessGetRequest>()
            .message::<crate::proto::r#app::AccessRef>()
            .message::<crate::proto::r#app::AccessSelect>()
            .message::<crate::proto::r#app::AccessListRequest>()
            .message::<crate::proto::r#app::AccessListResponse>()
            .message::<crate::proto::r#app::AccessFilter>()
            .message::<crate::proto::r#app::Archived>()
            .message::<crate::proto::r#app::Audit>()
            .message::<crate::proto::r#app::AuditAddRequest>()
            .message::<crate::proto::r#app::AuditGetRequest>()
            .message::<crate::proto::r#app::AuditRef>()
            .message::<crate::proto::r#app::AuditSelect>()
            .message::<crate::proto::r#app::AuditListRequest>()
            .message::<crate::proto::r#app::AuditListResponse>()
            .message::<crate::proto::r#app::AuditFilter>()
            .message::<crate::proto::r#app::Tenant>()
            .message::<crate::proto::r#app::Holder>()
            .message::<crate::proto::r#app::TenantAddRequest>()
            .message::<crate::proto::r#app::TenantGetRequest>()
            .message::<crate::proto::r#app::TenantRef>()
            .message::<crate::proto::r#app::TenantSelect>()
            .message::<crate::proto::r#app::TenantPatchRequest>()
            .message::<crate::proto::r#app::TenantEraseResponse>()
            .message::<crate::proto::r#app::TenantListRequest>()
            .message::<crate::proto::r#app::TenantListResponse>()
            .message::<crate::proto::r#app::TenantFilter>()
            .message::<crate::proto::r#app::HolderAddRequest>()
            .message::<crate::proto::r#app::HolderGetRequest>()
            .message::<crate::proto::r#app::HolderRef>()
            .message::<crate::proto::r#app::HolderRefBySlug>()
            .message::<crate::proto::r#app::HolderSelect>()
            .message::<crate::proto::r#app::HolderPatchRequest>()
            .message::<crate::proto::r#app::HolderEraseResponse>()
            .message::<crate::proto::r#app::HolderListRequest>()
            .message::<crate::proto::r#app::HolderListResponse>()
            .message::<crate::proto::r#app::HolderFilter>()
            .message::<crate::proto::r#app::HolderWatchRequest>()
            .message::<crate::proto::r#app::HolderWatchResponse>()
            .message::<crate::proto::r#app::HolderWatchItem>()
            .message::<crate::proto::r#app::Outbox>()
            .message::<crate::proto::r#app::Owed>()
            .message::<crate::proto::r#app::RowSeal>()
            .message::<crate::proto::r#app::StoreMark>()
            .message::<crate::proto::r#app::Cell>()
            .message::<crate::proto::r#app::Robot>()
            .message::<crate::proto::r#patch::Key>()
            .message::<crate::proto::r#patch::Field>()
            .message::<crate::proto::r#patch::MapKey>()
            .message::<crate::proto::r#patch::Path>()
            .message::<crate::proto::r#patch::Selector>()
            .message::<crate::proto::r#patch::EveryEntry>()
            .message::<crate::proto::r#patch::Oneof>()
            .message::<crate::proto::r#patch::Range>()
            .message::<crate::proto::r#patch::Append>()
            .message::<crate::proto::r#patch::Location>()
            .message::<crate::proto::r#patch::SameContainer>()
            .message::<crate::proto::r#patch::Value>()
            .message::<crate::proto::r#patch::MessageValue>()
            .message::<crate::proto::r#patch::FieldValue>()
            .message::<crate::proto::r#patch::ListValue>()
            .message::<crate::proto::r#patch::MapValue>()
            .message::<crate::proto::r#patch::MapEntry>()
            .message::<crate::proto::r#patch::Patch>()
            .message::<crate::proto::r#patch::Delta>()
            .message::<crate::proto::r#patch::Entry>()
            .message::<crate::proto::r#patch::Targets>()
            .message::<crate::proto::r#patch::Container>()
            .message::<crate::proto::r#patch::Remove>()
            .message::<crate::proto::r#patch::Test>()
            .message::<crate::proto::r#patch::Insert>()
            .message::<crate::proto::r#patch::Assign>()
            .message::<crate::proto::r#patch::Move>()
            .message::<crate::proto::r#patch::Copy>()
            .message::<crate::proto::r#patch::Nest>()
            .message::<crate::proto::r#app::CellAddRequest>()
            .message::<crate::proto::r#app::CellGetRequest>()
            .message::<crate::proto::r#app::CellRef>()
            .message::<crate::proto::r#app::CellSelect>()
            .message::<crate::proto::r#app::CellPatchRequest>()
            .message::<crate::proto::r#app::CellApplyRequest>()
            .message::<crate::proto::r#app::CellEraseResponse>()
            .message::<crate::proto::r#app::RobotAddRequest>()
            .message::<crate::proto::r#app::RobotAddManyRequest>()
            .message::<crate::proto::r#app::RobotAddManyResponse>()
            .message::<crate::proto::r#app::RobotGetRequest>()
            .message::<crate::proto::r#app::RobotRef>()
            .message::<crate::proto::r#app::RobotRefBySlug>()
            .message::<crate::proto::r#app::RobotSelect>()
            .message::<crate::proto::r#app::RobotPatchRequest>()
            .message::<crate::proto::r#app::RobotApplyRequest>()
            .message::<crate::proto::r#app::RobotEraseResponse>()
            .message::<crate::proto::r#app::RobotListRequest>()
            .message::<crate::proto::r#app::RobotListResponse>()
            .message::<crate::proto::r#app::RobotFilter>()
            .message::<crate::proto::r#app::RobotWatchRequest>()
            .message::<crate::proto::r#app::RobotWatchResponse>()
            .message::<crate::proto::r#app::RobotWatchItem>()
            .message::<crate::proto::r#app::RobotMoveRequest>()
            .message::<crate::proto::r#payday::AccessDetail>()
            .message::<crate::proto::r#payday::Asset>()
            .message::<crate::proto::r#payday::asset::Ref>()
            .message::<crate::proto::r#payday::EntitlementGrant>()
            .message::<crate::proto::r#payday::entitlement_grant::Unlimited>()
            .message::<crate::proto::r#payday::GrantWatchRequest>()
            .message::<crate::proto::r#payday::GrantWatchResponse>()
            .message::<crate::proto::r#payday::GrantWatchReady>()
            .message::<crate::proto::r#payday::GrantListRequest>()
            .message::<crate::proto::r#payday::GrantListResponse>()
            .message::<crate::proto::r#payday::EditableImage>()
            .message::<crate::proto::r#payday::Image>()
            .message::<crate::proto::r#payday::ImageCrop>()
            .message::<crate::proto::r#payday::WatchRequest>()
            .message::<crate::proto::r#payday::WatchEvent>()
            .message::<crate::proto::r#payday::SearchRequest>()
            .message::<crate::proto::r#payday::SearchResponse>()
            .message::<crate::proto::r#payday::SearchHit>()
            .message::<crate::proto::r#payday::SearchIncomplete>()
            .message::<crate::proto::r#payday::TokenIntrospectRequest>()
            .message::<crate::proto::r#payday::TokenIntrospectResponse>()
            .message::<crate::proto::r#payday::Grant>()
            .register()
    });
}
/// A generated write `closed` names (payday's `grpcx.ErrClosed`): what writes
/// the row is an operation of the app's own, beneath the gate, and `why` says it.
#[allow(dead_code)]
fn closed_to_callers(action: &str, why: &str) -> ::connectrpc::ConnectError {
    let why = if why.is_empty() { String::new() } else { format!(": {why}") };
    ::paydirt::refusal::refuse(
        ::paydirt::refusal::Reason::MethodClosed,
        format!(
            "{action} is not served; it is how the servers write, not how a caller asks{why}"
        ),
    )
}
/// A generated write of an entity in no tenant, which nothing narrows, that
/// `global: {writes: {}}` does not open (payday's `gate.ErrGlobal`).
#[allow(dead_code)]
fn global_to_callers(action: &str) -> ::connectrpc::ConnectError {
    ::connectrpc::ConnectError::permission_denied(
        format!(
            "{action}: this entity is global, its rows in no tenant, and its writes are not open to callers"
        ),
    )
}
/// The gate a request of the file route is run through as the call
/// `/payday.AssetService/Upload` or `/Download` (payday's `webcall`): the
/// credential, the grants, the rate limit, the roles, the tenant policy, the
/// access record and the app's interceptors, as a call of the method is.
#[derive(Clone)]
pub struct AssetDoor {
    db: Database,
    interceptors: crate::storage::intercept::Layer,
    public: &'static [&'static str],
}
impl ::paydirt::asset::handler::Door for AssetDoor {
    fn call<'a>(
        &'a self,
        call: ::paydirt::asset::handler::Call<'a>,
        next: ::paydirt::asset::handler::Next<'a>,
    ) -> ::paydirt::asset::flob::BoxFuture<
        'a,
        (
            Result<::paydirt::asset::Asset, ::connectrpc::ConnectError>,
            ::paydirt::asset::handler::Said,
        ),
    > {
        Box::pin(async move {
            let method = call.method;
            let rpc = if method == ::paydirt::asset::handler::METHOD_UPLOAD {
                "Upload"
            } else {
                "Download"
            };
            let message: crate::proto::payday::Asset = ::serde_json::from_value(
                    call.request.to_json(),
                )
                .unwrap_or_default();
            let mut extensions = ::paydirt::asset::handler::http::Extensions::new();
            if let Some(peer) = call.peer {
                extensions.insert(peer);
            }
            #[allow(unused_mut)]
            let mut ctx = RequestContext::new(call.headers.clone())
                .with_extensions(extensions);
            #[cfg(not(target_arch = "wasm32"))]
            let told = ::paydirt_server::call::Told::of(&mut ctx);
            let mut said = ::paydirt::asset::handler::Said::default();
            let result: Result<::paydirt::asset::Asset, ::connectrpc::ConnectError> = async {
                let mut ctx = Database::presence_request(ctx, || message.clone())?;
                let attempt = crate::transport::access::Attempt::start(
                    &mut ctx,
                    "payday.Asset",
                    "payday.Asset",
                    method,
                    false,
                    || {
                        ::serde_json::to_value(&message)
                            .map_err(|_| ::connectrpc::ConnectError::invalid_argument(
                                "invalid access request",
                            ))
                    },
                )?;
                let ctx = match self
                    .db
                    .authorize(
                        ctx,
                        "payday.Asset",
                        rpc,
                        self.public.contains(&method),
                        false,
                        false,
                    )
                    .await
                {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let mut c = match self.interceptors.enter(method, ctx) {
                    Ok(c) => c,
                    Err(e) => return Err(attempt.failed(&self.db, e).await),
                };
                let bytes = {
                    use ::buffa::Message;
                    message.encode_to_bytes()
                };
                if let Err(e) = c.receive::<crate::proto::payday::Asset>(&bytes) {
                    return Err(attempt.failed(&self.db, e).await);
                }
                let admitted = {
                    let frame = c.ctx.extensions().get::<::paydirt_store::Frame>();
                    let id = |v: &Vec<u8>| <[u8; 16]>::try_from(v.as_slice()).ok();
                    let tenant = frame.and_then(|f| id(&f.tenant));
                    let scope = match (tenant, frame.and_then(|f| f.tenants.as_ref())) {
                        (None, _) => ::std::vec::Vec::new(),
                        (Some(own), None) => ::std::vec![own],
                        (Some(_), Some(seen)) => seen.iter().filter_map(id).collect(),
                    };
                    ::paydirt::asset::handler::Admitted {
                        tenant,
                        scope,
                        nobody: frame.is_none_or(|f| f.is_nobody()),
                    }
                };
                let answer = next(admitted, call.request).await;
                let reply = answer
                    .clone()
                    .map(|a| Response::new(
                        ::serde_json::from_value::<
                            crate::proto::payday::Asset,
                        >(a.to_json())
                            .unwrap_or_default(),
                    ));
                match c.unary::<crate::proto::payday::Asset, _>(reply) {
                    Ok(res) => {
                        attempt
                            .output::<
                                crate::proto::payday::Asset,
                                _,
                            >(&self.db, &res.body)
                            .await?;
                        said = ::paydirt::asset::handler::Said {
                            headers: res.headers,
                            trailers: res.trailers,
                        };
                        answer
                    }
                    Err(e) => Err(attempt.failed(&self.db, e).await),
                }
            }
                .await;
            #[cfg(not(target_arch = "wasm32"))] told.before(&mut said.headers);
            (result, said)
        })
    }
}
/// The handler of the files `store` keeps, through [AssetDoor] with
/// `interceptors`: the ones the calls are mounted with ([mount_with]).
#[allow(dead_code)]
pub fn asset_handler(
    db: Database,
    layers: &impl Layers,
    interceptors: crate::storage::intercept::Layer,
    store: ::std::sync::Arc<::paydirt::asset::Store>,
) -> ::paydirt::asset::handler::Handler {
    ::paydirt::asset::handler::Handler::new(
        store,
        ::std::sync::Arc::new(AssetDoor {
            db,
            interceptors,
            public: layers.public_methods(),
        }),
    )
}
/// The routes `handler` is served at on the native server: the store's path,
/// and the path without its last slash.
#[cfg(not(target_arch = "wasm32"))]
#[allow(dead_code)]
pub fn asset_routes(
    handler: ::paydirt::asset::handler::Handler,
) -> ::paydirt_server::axum::Router {
    ::paydirt_server::assets::router(handler)
}

/// Every table of this schema, payday's own among them, each with whose its rows
/// are: a table before every table it refers to, but for ones that refer to each
/// other. Delete rows in this order and write them in the other. A table made
/// beside the schema is not here.
pub const TABLES: &[::paydirt_store::paydirt_model::Table] = {
    use ::paydirt_store::paydirt_model::{Of, Table};
    &[
        Table { name: "pd_app__Access", entity: "app.Access", domain: 6, of: Of::Payday },
        Table { name: "pd_app__Archived", entity: "app.Archived", domain: 5, of: Of::Payday },
        Table { name: "pd_app__Audit", entity: "app.Audit", domain: 3, of: Of::Payday },
        Table { name: "pd_app__Holder", entity: "app.Holder", domain: 2, of: Of::Tenant },
        Table { name: "pd_app__Outbox", entity: "app.Outbox", domain: 4, of: Of::Payday },
        Table { name: "pd_app__Owed", entity: "app.Owed", domain: 254, of: Of::Payday },
        Table { name: "pd_app__Robot", entity: "app.Robot", domain: 7, of: Of::Tenant },
        Table { name: "pd_app__Cell", entity: "app.Cell", domain: 10, of: Of::Tenant },
        Table { name: "pd_app__RowSeal", entity: "app.RowSeal", domain: 255, of: Of::Payday },
        Table { name: "pd_app__StoreMark", entity: "app.StoreMark", domain: 253, of: Of::Payday },
        Table { name: "pd_app__Tenant", entity: "app.Tenant", domain: 1, of: Of::Tenant },
    ]
};
