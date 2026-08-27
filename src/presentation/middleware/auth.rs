use std::sync::Arc;

use axum::{
    extract::{FromRef, FromRequestParts},
    http::{request::Parts, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;

use crate::{application::auth::TokenValidator, domain::auth::AuthUser};

pub struct AuthExtractor(pub AuthUser);

#[derive(Debug)]
pub enum AuthRejection {
    Unauthorized,
}

#[derive(Serialize)]
struct AuthErrorResponse {
    code: &'static str,
    error: &'static str,
}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        let (code, error) = match self {
            Self::Unauthorized => ("UNAUTHORIZED", "Token ausente, inválido o expirado."),
        };
        (
            StatusCode::UNAUTHORIZED,
            Json(AuthErrorResponse { code, error }),
        )
            .into_response()
    }
}

impl<S> FromRequestParts<S> for AuthExtractor
where
    S: Send + Sync,
    Arc<dyn TokenValidator>: FromRef<S>,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let authorization = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .ok_or(AuthRejection::Unauthorized)?;
        let token = authorization
            .strip_prefix("Bearer ")
            .filter(|token| !token.is_empty())
            .ok_or(AuthRejection::Unauthorized)?;
        let validator = Arc::<dyn TokenValidator>::from_ref(state);
        let user = validator
            .validate(token)
            .await
            .map_err(|_| AuthRejection::Unauthorized)?;

        Ok(Self(user))
    }
}
