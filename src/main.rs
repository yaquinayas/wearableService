use std::{env, fs, sync::Arc};

use axum::http::HeaderValue;

use wearable_data_service::{
    infrastructure::{
        auth::jwt::JwtRs256Validator, persistence::postgres::PostgresHealthDataRepository,
    },
    interfaces::http::router::{create_router, AppState},
};

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    let teacher_permission_id = required_env("TEACHER_PERMISSION_ID");
    let admin_permission_id = required_env("ADMIN_PERMISSION_ID");
    let cors_allowed_origin = required_env("CORS_ALLOWED_ORIGIN")
        .parse::<HeaderValue>()
        .expect("CORS_ALLOWED_ORIGIN no contiene un origen HTTP válido");
    let public_key_path = required_env("JWT_PUBLIC_PEM_PATH");
    let public_key = fs::read(&public_key_path).unwrap_or_else(|error| {
        panic!("No fue posible leer la clave pública JWT en {public_key_path}: {error}")
    });
    let token_validator =
        JwtRs256Validator::new(&public_key).expect("La clave pública JWT configurada no es válida");
    let database_url = required_env("DATABASE_URL");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(10)
        .connect(&database_url)
        .await
        .expect("No fue posible conectar con PostgreSQL");
    PostgresHealthDataRepository::apply_schema(&pool)
        .await
        .expect("No fue posible aplicar el esquema PostgreSQL");

    let repository = Arc::new(PostgresHealthDataRepository::new(pool));
    let state = AppState {
        token_validator: Arc::new(token_validator),
        health_repository: repository.clone(),
        health_read_repository: repository,
        teacher_permission_id,
        admin_permission_id,
        cors_allowed_origin,
    };
    let address = server_address();
    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .unwrap_or_else(|error| panic!("No fue posible escuchar en {address}: {error}"));

    axum::serve(listener, create_router(state))
        .await
        .expect("El servidor HTTP finalizó con un error");
}

fn required_env(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("Falta la variable de ambiente {name}"))
}

fn server_address() -> String {
    let host = env::var("APP_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = env::var("APP_PORT").unwrap_or_else(|_| "8080".to_string());
    let gcp_port = env::var("PORT").ok();
    configured_address(&host, &port, gcp_port.as_deref())
}

fn configured_address(host: &str, port: &str, gcp_port: Option<&str>) -> String {
    match gcp_port {
        Some(port) => format!("0.0.0.0:{port}"),
        None => format!("{host}:{port}"),
    }
}

#[cfg(test)]
mod tests {
    use super::configured_address;

    #[test]
    fn uses_local_app_host_and_port() {
        assert_eq!(configured_address("0.0.0.0", "8080", None), "0.0.0.0:8080");
        assert_eq!(
            configured_address("127.0.0.1", "8084", None),
            "127.0.0.1:8084"
        );
    }

    #[test]
    fn gcp_port_overrides_local_configuration_and_binds_all_interfaces() {
        assert_eq!(
            configured_address("127.0.0.1", "8080", Some("9090")),
            "0.0.0.0:9090"
        );
    }
}
