use async_trait::async_trait;
use jsonwebtoken::{decode, errors::ErrorKind, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    application::auth::{AuthError, TokenValidator},
    domain::auth::AuthUser,
};

const EXPECTED_AUDIENCE: &str = "authClients";
const EXPECTED_ISSUER: &str = "authService";

pub struct JwtRs256Validator {
    decoding_key: DecodingKey,
    validation: Validation,
}

#[derive(Debug, Deserialize)]
struct Claims {
    sub: Uuid,
    email: String,
    perms: Vec<String>,
    #[serde(rename = "exp")]
    _exp: usize,
    #[serde(rename = "iat")]
    _iat: usize,
}

impl JwtRs256Validator {
    pub fn new(public_key_pem: &[u8]) -> Result<Self, AuthError> {
        let decoding_key =
            DecodingKey::from_rsa_pem(public_key_pem).map_err(|_| AuthError::InvalidToken)?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_audience(&[EXPECTED_AUDIENCE]);
        validation.set_issuer(&[EXPECTED_ISSUER]);
        validation.set_required_spec_claims(&["exp", "iat", "sub"]);
        validation.leeway = 60;

        Ok(Self {
            decoding_key,
            validation,
        })
    }
}

#[async_trait]
impl TokenValidator for JwtRs256Validator {
    async fn validate(&self, token: &str) -> Result<AuthUser, AuthError> {
        let token_data =
            decode::<Claims>(token, &self.decoding_key, &self.validation).map_err(|error| {
                match error.kind() {
                    ErrorKind::ExpiredSignature => AuthError::Expired,
                    _ => AuthError::InvalidToken,
                }
            })?;

        let Claims {
            sub,
            email,
            perms,
            _exp: _,
            _iat: _,
        } = token_data.claims;

        Ok(AuthUser {
            user_id: sub,
            email,
            perms,
        })
    }
}
