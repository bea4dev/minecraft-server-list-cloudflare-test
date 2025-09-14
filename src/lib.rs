pub mod config;
pub mod log;
pub mod minecraft;
pub mod server;
pub mod service;

use tower_service::Service;
use worker::*;

use crate::server::ApiServer;

#[event(start)]
fn start() {
    std::panic::set_hook(Box::new(console_error_panic_hook::hook));
}

#[event(fetch)]
async fn fetch(
    req: HttpRequest,
    env: Env,
    _ctx: Context,
) -> Result<axum::http::Response<axum::body::Body>> {
    console_error_panic_hook::set_once();
    Ok(
        ApiServer::new(crate::service::Service::read_from_kv(&env).await)
            .serve()
            .await
            .call(req)
            .await?,
    )
}

#[event(scheduled)]
pub async fn scheduled(_: ScheduledEvent, env: Env, _: ScheduleContext) {
    crate::service::Service::update_kv(&env).await;
}
