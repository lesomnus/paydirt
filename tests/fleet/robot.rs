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

#[allow(refining_impl_trait)]
impl<N: RobotService> RobotServiceLayer<N> for Fleet {
    async fn get(
        &self,
        next: &N,
        ctx: RequestContext,
        request: ServiceRequest<'_, RobotGetRequest>,
    ) -> ServiceResult<Robot> {
        let mut robot = next.get_owned(&ctx, request.to_owned_message()).await?;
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
}
