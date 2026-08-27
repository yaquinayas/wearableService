use async_trait::async_trait;
use thiserror::Error;

use crate::domain::auth::AuthUser;

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("Token inválido")]
    InvalidToken,
    #[error("Token expirado")]
    Expired,
    #[error("Permiso insuficiente")]
    Forbidden,
}

#[async_trait]
pub trait TokenValidator: Send + Sync {
    async fn validate(&self, token: &str) -> Result<AuthUser, AuthError>;
}
