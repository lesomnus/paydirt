use crate::{
    proto::app::*,
    services::app::{RobotService, RobotServiceLayer},
    storage::{CellCalls, Next, RobotCalls},
};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};

pub struct Fleet(pub Next);

/// Whether the call asks for payday's `keeperHidden`: the guide's wrapper that
/// hides a robot's keeper from a caller, asked for by a header so that one
/// served stack is both.
fn keeper_hidden(ctx: &RequestContext) -> bool {
    ctx.headers().contains_key("x-keeper-hidden")
}

/// The robots payday's `robotsHiddenByLayer` (`search_unread_test.go`) hides
/// whole from every read -- a List leaves them out, a Get is NotFound -- named
/// in hex by a header, so that one served stack is both: what the search guide
/// says not to do, held as the documented limit it is.
fn hidden_robots(ctx: &RequestContext) -> Vec<Vec<u8>> {
    ctx.headers()
        .get("x-robots-hidden")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(',').filter_map(|h| hex::decode(h).ok()).collect())
        .unwrap_or_default()
}

#[allow(refining_impl_trait)]
impl<N: RobotService> RobotServiceLayer<N> for Fleet {
    async fn get(
        &self,
        next: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotGetRequest>,
    ) -> ServiceResult<Robot> {
        let mut robot = next.get_owned(&ctx, request.to_owned_message()).await?;
        if hidden_robots(&ctx).contains(&robot.id) {
            return Err(ConnectError::not_found("no such robot"));
        }
        if keeper_hidden(&ctx) {
            robot.keeper.clear();
        }
        Response::ok(robot)
    }
    async fn list(
        &self,
        next: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotListRequest>,
    ) -> ServiceResult<RobotListResponse> {
        let mut page = next.list_owned(&ctx, request.to_owned_message()).await?;
        let hidden = hidden_robots(&ctx);
        page.items.retain(|r| !hidden.contains(&r.id));
        if keeper_hidden(&ctx) {
            for robot in &mut page.items {
                robot.keeper.clear();
            }
        }
        Response::ok(page)
    }
    /// payday's `explaining` layer (`reason_test.go`): one that knows why a
    /// write is made says it over what the caller said, and with nothing takes
    /// out what the caller said. Asked for by a header, so that one served
    /// stack is both.
    async fn patch(
        &self,
        next: &N,
        mut ctx: RequestContext,
        request: ServiceRequest<'_, RobotPatchRequest>,
    ) -> ServiceResult<Robot> {
        if let Some(say) = ctx.headers().get("x-because").cloned() {
            let say = say
                .to_str()
                .map_err(|_| ConnectError::invalid_argument("x-because: not text"))?;
            self.0.0.because(&mut ctx, say).await?;
        }
        Response::ok(next.patch_owned(&ctx, request.to_owned_message()).await?)
    }
    async fn reveal(
        &self,
        _: &N,
        _: RequestContext,
        _: ServiceRequest<'_, StreamNumber>,
    ) -> ServiceResult<Robot> {
        Response::ok(crate::interceptors::row())
    }
    async fn reveal_stream(
        &self,
        _: &N,
        _: RequestContext,
        _: ServiceRequest<'_, StreamNumber>,
    ) -> ServiceResult<connectrpc::ServiceStream<Robot>> {
        Response::ok(Box::pin(futures_util::stream::iter([
            Ok(crate::interceptors::row()),
            Ok(crate::interceptors::row()),
        ])))
    }
    async fn r#move(
        &self,
        next: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotMoveRequest>,
    ) -> ServiceResult<Robot> {
        let request = request.to_owned_message();
        let robot = next
            .get_owned(
                &ctx,
                RobotGetRequest {
                    r#ref: request.r#ref.clone(),
                    ..Default::default()
                },
            )
            .await?;
        let mut patch = RobotPatchRequest {
            r#ref: request.r#ref,
            date_updated: robot.date_updated.clone(),
            ..Default::default()
        };
        if let Some(dest) = request.to.into_option() {
            let cell = self
                .0
                .app_cell()
                .get_owned(
                    &ctx,
                    CellGetRequest {
                        r#ref: dest.clone().into(),
                        ..Default::default()
                    },
                )
                .await?;
            if robot.cell.as_option().is_some_and(|old| old.id == cell.id) {
                return Err(ConnectError::invalid_argument(
                    "the robot is already in that cell",
                ));
            }
            patch.cell = dest.into();
        } else {
            patch.cell_null = Some(true);
        }
        let moved = next.patch_owned(&ctx, patch).await?;
        let payload = RobotMoved {
            robot: robot.id.clone(),
            from: robot
                .cell
                .as_option()
                .map(|v| v.id.clone())
                .unwrap_or_default(),
            to: moved
                .cell
                .as_option()
                .map(|v| v.id.clone())
                .unwrap_or_default(),
            ..Default::default()
        };
        self.0
            .0
            .event(&ctx, "app.Robot", "robot.move", &payload, &robot, &moved)
            .await?;
        Response::ok(moved)
    }
    // payday's namesakes: Seal, Reading, Job and Joint are called what an entity
    // of the app is called, one of each shape a method has. Each reads the robot
    // named through the wall and answers it as a handler that read the row below
    // the layer would hold it, its secret included; Survey answers it inside an
    // answer of its own, in each way a message holds another.
    async fn seal(
        &self,
        _: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotRef>,
    ) -> ServiceResult<Robot> {
        Response::ok(held(&self.0, &ctx, request.to_owned_message()).await?)
    }
    async fn reading(
        &self,
        _: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotRef>,
    ) -> ServiceResult<connectrpc::ServiceStream<Robot>> {
        let robot = held(&self.0, &ctx, request.to_owned_message()).await?;
        Response::ok(Box::pin(futures_util::stream::iter([Ok(robot)])))
    }
    async fn job(
        &self,
        _: &N,
        ctx: RequestContext,
        mut input: connectrpc::InboundStream<RobotRef>,
    ) -> ServiceResult<RobotJobResponse> {
        use futures_util::StreamExt;
        let mut items = Vec::new();
        while let Some(v) = input.next().await {
            items.push(held(&self.0, &ctx, v?.to_owned_message()).await?);
        }
        Response::ok(RobotJobResponse {
            items,
            ..Default::default()
        })
    }
    async fn joint(
        &self,
        _: &N,
        ctx: RequestContext,
        mut input: connectrpc::InboundStream<RobotRef>,
    ) -> ServiceResult<connectrpc::ServiceStream<Robot>> {
        use futures_util::StreamExt;
        let next = self.0.clone();
        let stream = async_stream::try_stream! {
            while let Some(v) = input.next().await {
                yield held(&next, &ctx, v?.to_owned_message()).await?;
            }
        };
        Response::ok(Box::pin(stream))
    }
    // payday's foreign_test: Stamp takes and answers protobuf's own messages,
    // not this app's, and answers the time it was served at.
    async fn stamp(
        &self,
        _: &N,
        _: RequestContext,
        _: ServiceRequest<'_, buffa_types::google::protobuf::Empty>,
    ) -> ServiceResult<buffa_types::google::protobuf::Timestamp> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| ConnectError::internal(e.to_string()))?;
        Response::ok(buffa_types::google::protobuf::Timestamp {
            seconds: now.as_secs() as i64,
            nanos: now.subsec_nanos() as i32,
            ..Default::default()
        })
    }
    /// The scope of the token the call came with, as the frame carries it,
    /// once the robot named is read through the wall.
    async fn token_scope(
        &self,
        _: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotRef>,
    ) -> ServiceResult<RobotTokenScope> {
        held(&self.0, &ctx, request.to_owned_message()).await?;
        let scope = ctx
            .extensions()
            .get::<paydirt_store::Frame>()
            .map(|f| f.token_scope.clone())
            .unwrap_or_default();
        Response::ok(RobotTokenScope {
            scope: Some(scope),
            ..Default::default()
        })
    }
    async fn survey(
        &self,
        _: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotRef>,
    ) -> ServiceResult<RobotSurvey> {
        use crate::proto::app::__buffa::oneof::robot_survey::Found;
        let robot = held(&self.0, &ctx, request.to_owned_message()).await?;
        let alias = robot.alias.clone();
        let holding = || RobotSurveyCell {
            robot: robot.clone().into(),
            ..Default::default()
        };
        let cell = RobotSurveyCell {
            robots: vec![robot.clone()],
            within: vec![holding()],
            ..Default::default()
        };
        Response::ok(RobotSurvey {
            cell: cell.into(),
            cells: vec![holding()],
            by_alias: [(alias, holding())].into_iter().collect(),
            found: Some(Found::First(Box::new(holding()))),
            ..Default::default()
        })
    }
}

/// The robot `named`, read through the wall, as a handler that read its row
/// below the layer holds it: with its secret. A stream has no transaction of
/// its own, so each read of one is made in a transaction begun for it.
async fn held(next: &Next, ctx: &RequestContext, named: RobotRef) -> Result<Robot, ConnectError> {
    let mut ctx = ctx.clone();
    let guard = next.0.begin(&mut ctx).await?;
    let read = next
        .app_robot()
        .get_owned(
            &ctx,
            RobotGetRequest {
                r#ref: named.into(),
                ..Default::default()
            },
        )
        .await;
    if let Some(guard) = guard {
        guard.finish(read.is_ok()).await?;
    }
    let mut robot = read?;
    robot.secret = b"read-below-the-layer".to_vec();
    Ok(robot)
}
