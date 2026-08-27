use std::sync::Arc;

use axum::{
    extract::FromRef, http::StatusCode, response::IntoResponse, routing::get, Json, Router,
};
use serde::Serialize;

use crate::application::auth::TokenValidator;

#[derive(Clone)]
pub struct AppState {
    pub token_validator: Arc<dyn TokenValidator>,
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
