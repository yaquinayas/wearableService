use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, FromRef},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::Serialize;

use crate::{
    application::{
        auth::TokenValidator,
        health::{HealthDataReadRepository, HealthDataRepository},
    },
    interfaces::http::{
        apple_health::post_apple_health_batch,
        health::{get_health_data, post_batch},
    },
};

#[derive(Clone)]
pub struct AppState {
    pub token_validator: Arc<dyn TokenValidator>,
    pub health_repository: Arc<dyn HealthDataRepository>,
    pub health_read_repository: Arc<dyn HealthDataReadRepository>,
    pub teacher_permission_id: String,
    pub admin_permission_id: String,
}

impl FromRef<AppState> for Arc<dyn TokenValidator> {
    fn from_ref(state: &AppState) -> Self {
        state.token_validator.clone()
    }
}

#[derive(Serialize)]
struct ErrorResponse {
    code: &'static str,
    error: &'static str,
}

pub fn create_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route(
            "/health-data/batch",
            post(post_batch).layer(DefaultBodyLimit::max(10 * 1024 * 1024)),
        )
        .route("/health-data", get(get_health_data))
        .route(
            "/health-data/apple-health/batch",
            post(post_apple_health_batch).layer(DefaultBodyLimit::max(10 * 1024 * 1024)),
        )
        .fallback(not_found)
        .with_state(state)
}

async fn health() -> StatusCode {
    StatusCode::OK
}

async fn not_found() -> impl IntoResponse {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            code: "NOT_FOUND",
            error: "Route not found.",
        }),
    )
}
