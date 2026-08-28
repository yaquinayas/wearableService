use std::{env, fs, sync::Arc};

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
    let public_key = fs::read("keys/public.pem")
        .expect("No fue posible leer la clave pública JWT en keys/public.pem");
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

    let state = AppState {
        token_validator: Arc::new(token_validator),
        health_repository: Arc::new(PostgresHealthDataRepository::new(pool)),
        teacher_permission_id,
        admin_permission_id,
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
    match env::var("PORT") {
        Ok(port) => format!("0.0.0.0:{port}"),
        Err(_) => env::var("SERVER_ADDRESS").unwrap_or_else(|_| "127.0.0.1:8084".to_string()),
    }
}
