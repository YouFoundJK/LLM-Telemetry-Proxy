pub mod allocator;
pub mod auth;
pub mod budget;
pub mod circuit;
pub mod dash_gate;
pub mod db_writer;
pub mod forwarder;
pub mod inspector;
pub mod limiter;
pub mod load_monitor;
pub mod rewriter;
pub mod router;
pub mod secrets;
pub mod state;
pub mod stream;

use axum::middleware;
use axum::routing::{any, get, post};
use axum::Router;
use state::AppState;
use std::sync::Arc;

pub fn build_proxy_router(state: Arc<AppState>) -> Router {
    let protected = Router::new()
        .route("/v1/routes", get(inspector::handle_routes_get).post(inspector::handle_routes_save))
        .route("/routes", get(inspector::handle_routes_get).post(inspector::handle_routes_save))
        .route("/v1/routes/test", post(inspector::handle_routes_test))
        .route("/routes/test", post(inspector::handle_routes_test))
        .route("/v1/routes/{id}/reset-cooldown", post(inspector::handle_route_reset_cooldown))
        .route("/routes/{id}/reset-cooldown", post(inspector::handle_route_reset_cooldown))
        .route("/v1/raw-log/status", get(inspector::handle_raw_log_status))
        .route("/raw-log/status", get(inspector::handle_raw_log_status))
        .route("/v1/raw-log/toggle", post(inspector::handle_raw_log_toggle))
        .route("/raw-log/toggle", post(inspector::handle_raw_log_toggle))
        .route("/v1/raw-log/recent", get(inspector::handle_raw_log_recent))
        .route("/raw-log/recent", get(inspector::handle_raw_log_recent))
        .route("/v1/raw-log/clear", post(inspector::handle_raw_log_clear))
        .route("/raw-log/clear", post(inspector::handle_raw_log_clear))
        .route("/v1/raw-log/stream", get(inspector::handle_raw_log_stream))
        .route("/raw-log/stream", get(inspector::handle_raw_log_stream))
        .route(
            "/v1/token-budget",
            get(inspector::handle_token_budget_get).post(inspector::handle_token_budget_save),
        )
        .route(
            "/token-budget",
            get(inspector::handle_token_budget_get).post(inspector::handle_token_budget_save),
        )
        .route("/v1/{*tail}", any(forwarder::handle_proxy))
        .route("/api/info", any(forwarder::handle_proxy))
        .route("/systemone", post(forwarder::handle_proxy))
        .route("/systemone/batch", post(forwarder::handle_proxy))
        .route("/systemduo", post(forwarder::handle_proxy))
        .route("/decisions", post(forwarder::handle_proxy))
        .route("/decisions/batch", post(forwarder::handle_proxy))
        .route("/health", get(inspector::handle_health))
        .route("/", get(inspector::handle_health))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            inspector::auth_middleware,
        ))
        .layer(middleware::from_fn(inspector::cors_middleware));

    protected.with_state(state)
}
