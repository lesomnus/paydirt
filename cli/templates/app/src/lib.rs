mod core;
pub mod resource;
#[path = "../generated/messages/mod.rs"]
pub mod proto;
#[path = "../generated/services/mod.rs"]
pub mod services;
mod sink;
pub mod transport;
pub mod storage {
    include!("../generated/storage/sinks.rs");
}

pub fn router(database: transport::Database, name: String) -> connectrpc::Router {
    serve(database, name).0
}

/// The calls, and the handler of the files rows refer to where the server
/// keeps any: one gate and one set of interceptors for both.
pub fn serve(
    database: transport::Database,
    name: String,
) -> (connectrpc::Router, Option<paydirt::asset::handler::Handler>) {
    struct App(String);
    impl storage::Layers for App {
        fn public_methods(&self) -> &'static [&'static str] {
            &["/app.SettingService/Get"]
        }
        fn app_setting(
            &self,
            next: impl services::app::SettingService,
        ) -> impl services::app::SettingService {
            let settings = services::app::SettingServiceOverlay {
                next,
                layer: sink::Settings {
                    name: self.0.clone(),
                },
            };
            services::app::SettingServiceOverlay {
                next: settings,
                layer: core::Core,
            }
        }
    }
    let app = App(name);
    let interceptors = storage::Layers::interceptors(&app);
    let files = database.assets().cloned().map(|store| {
        let db = database.clone();
        storage::asset_handler(database.clone(), &app, interceptors.clone(), store).with_aliases(
            std::sync::Arc::new(move |alias| {
                let db = db.clone();
                Box::pin(async move { db.tenant_by_alias(alias).await })
            }),
        )
    });
    (
        storage::mount_with(connectrpc::Router::new(), database, &app, interceptors),
        files,
    )
}

#[cfg(target_arch = "wasm32")]
mod worker;

/// Register application background work before starting the native listener.
#[cfg(not(target_arch = "wasm32"))]
pub fn workers(_database: &transport::Database) -> Result<paydirt::spin::Workers, String> {
    Ok(paydirt::spin::Workers::default())
}
