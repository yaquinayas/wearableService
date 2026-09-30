use axum::{
    extract::{
        rejection::{JsonRejection, QueryRejection},
        Query, State,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    application::health::{
        BatchOperation, BatchOperationStatus, DeleteHealthData, HealthDataQuery, ProcessBatchError,
        ProcessBatchRequest, ProcessHealthDataBatch, QueryQuality, QueryTimeBasis,
    },
    domain::health::{
        Device, HealthDataRecord, HealthDataType, HealthRecordData, HeartRateRecord,
        HeartRateSample, NewHealthDataRecord, RecordingMethod, StepsRecord,
    },
    interfaces::http::router::AppState,
    presentation::middleware::auth::AuthExtractor,
};

const MAX_METADATA_BYTES: usize = 64 * 1024;
const MAX_QUERY_DAYS: i64 = 31;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthDataQueryDto {
    data_type: DataTypeDto,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    #[serde(default)]
    teacher_id: Option<Uuid>,
    #[serde(default)]
    data_origin: Option<String>,
    #[serde(default)]
    time_basis: TimeBasisDto,
    #[serde(default)]
    quality: QualityDto,
    #[serde(default = "default_query_limit")]
    limit: u32,
    #[serde(default)]
    offset: u32,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum TimeBasisDto {
    #[default]
    Occurred,
    Recorded,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum QualityDto {
    #[default]
    All,
    Flagged,
    Unflagged,
}

#[derive(Debug, Serialize)]
pub struct HealthDataQueryResponseDto {
    #[serde(skip_serializing_if = "Option::is_none")]
    teacher_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    teacher_email: Option<String>,
    data_type: &'static str,
    items: Vec<HealthDataQueryItemDto>,
    limit: u32,
    offset: u32,
}

#[derive(Debug, Serialize)]
struct HealthDataQueryItemDto {
    id: Uuid,
    teacher_id: Uuid,
    teacher_email: String,
    recorded_at: DateTime<Utc>,
    quality_flags: Vec<String>,
    record: Value,
}

const fn default_query_limit() -> u32 {
    100
}

pub async fn get_health_data(
    State(state): State<AppState>,
    AuthExtractor(user): AuthExtractor,
    query: Result<Query<HealthDataQueryDto>, QueryRejection>,
) -> Response {
    let Query(query) = match query {
        Ok(query) => query,
        Err(rejection) => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_QUERY",
                rejection.body_text(),
                None,
            )
            .into_response()
        }
    };
    let teacher_id = match query.teacher_id {
        Some(teacher_id) if user.has_permission(&state.admin_permission_id) => Some(teacher_id),
        Some(_) => {
            return error(
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "teacher_id requiere permiso administrativo.",
                None,
            )
            .into_response()
        }
        None if user.has_permission(&state.teacher_permission_id) => Some(user.user_id),
        None if user.has_permission(&state.admin_permission_id) => None,
        None => {
            return error(
                StatusCode::FORBIDDEN,
                "FORBIDDEN",
                "Permiso insuficiente.",
                None,
            )
            .into_response()
        }
    };
    if query.from >= query.to || query.to - query.from > chrono::Duration::days(MAX_QUERY_DAYS) {
        return error(
            StatusCode::BAD_REQUEST,
            "INVALID_TIME_RANGE",
            "El rango debe ser [from, to), positivo y no superar 31 días.",
            None,
        )
        .into_response();
    }
    if query.limit == 0 || query.limit > 1_000 {
        return error(
            StatusCode::BAD_REQUEST,
            "INVALID_LIMIT",
            "limit debe estar entre 1 y 1000.",
            None,
        )
        .into_response();
    }
    if query
        .data_origin
        .as_ref()
        .is_some_and(|value| value.trim().is_empty())
    {
        return error(
            StatusCode::BAD_REQUEST,
            "INVALID_DATA_ORIGIN",
            "data_origin no puede estar vacío.",
            None,
        )
        .into_response();
    }

    let data_type = query.data_type.into();
    let repository_query = HealthDataQuery {
        teacher_id,
        data_type,
        from: query.from,
        to: query.to,
        data_origin: query.data_origin,
        time_basis: match query.time_basis {
            TimeBasisDto::Occurred => QueryTimeBasis::Occurred,
            TimeBasisDto::Recorded => QueryTimeBasis::Recorded,
        },
        quality: match query.quality {
            QualityDto::All => QueryQuality::All,
            QualityDto::Flagged => QueryQuality::Flagged,
            QualityDto::Unflagged => QueryQuality::Unflagged,
        },
        limit: query.limit,
        offset: query.offset,
    };
    match state.health_read_repository.query(repository_query).await {
        Ok(result) => Json(HealthDataQueryResponseDto {
            teacher_id,
            teacher_email: result.teacher_email,
            data_type: data_type_code(data_type),
            items: result
                .items
                .into_iter()
                .map(|item| HealthDataQueryItemDto {
                    id: item.id,
                    teacher_id: item.teacher_id,
                    teacher_email: item.teacher_email,
                    recorded_at: item.recorded_at,
                    quality_flags: item.quality_flags,
                    record: item.record,
                })
                .collect(),
            limit: query.limit,
            offset: query.offset,
        })
        .into_response(),
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "No fue posible consultar los datos de salud.",
            None,
        )
        .into_response(),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchRequestDto {
    operations: Vec<OperationDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationDto {
    operation: OperationKindDto,
    data_type: DataTypeDto,
    #[serde(default)]
    health_connect_record_id: Option<String>,
    #[serde(default)]
    record: Option<Value>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum OperationKindDto {
    Upsert,
    Delete,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum DataTypeDto {
    HeartRate,
    Steps,
}

impl From<DataTypeDto> for HealthDataType {
    fn from(value: DataTypeDto) -> Self {
        match value {
            DataTypeDto::HeartRate => Self::HeartRate,
            DataTypeDto::Steps => Self::Steps,
        }
    }
}

#[derive(Debug, Deserialize)]
struct CommonRecordDto {
    health_connect_record_id: String,
    last_modified_at: DateTime<Utc>,
    #[serde(default)]
    client_record_id: Option<String>,
    #[serde(default)]
    client_record_version: Option<i64>,
    start_at: DateTime<Utc>,
    end_at: DateTime<Utc>,
    #[serde(default)]
    start_zone_offset_seconds: Option<i32>,
    #[serde(default)]
    end_zone_offset_seconds: Option<i32>,
    data_origin: String,
    recording_method: RecordingMethodDto,
    #[serde(default)]
    device: Option<DeviceDto>,
    #[serde(default = "empty_object")]
    additional_metadata: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeartRateRecordDto {
    #[serde(flatten)]
    common: CommonRecordDto,
    samples: Vec<HeartRateSampleDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StepsRecordDto {
    #[serde(flatten)]
    common: CommonRecordDto,
    count: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeartRateSampleDto {
    occurred_at: DateTime<Utc>,
    beats_per_minute: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeviceDto {
    #[serde(default)]
    manufacturer: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(rename = "type", default)]
    device_type: Option<String>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RecordingMethodDto {
    Unknown,
    ActivelyRecorded,
    AutomaticallyRecorded,
    ManualEntry,
}

impl From<RecordingMethodDto> for RecordingMethod {
    fn from(value: RecordingMethodDto) -> Self {
        match value {
            RecordingMethodDto::Unknown => Self::Unknown,
            RecordingMethodDto::ActivelyRecorded => Self::ActivelyRecorded,
            RecordingMethodDto::AutomaticallyRecorded => Self::AutomaticallyRecorded,
            RecordingMethodDto::ManualEntry => Self::ManualEntry,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct BatchResponseDto {
    results: Vec<OperationResultDto>,
}

#[derive(Debug, Serialize)]
struct OperationResultDto {
    operation_index: usize,
    data_type: &'static str,
    health_connect_record_id: String,
    status: &'static str,
}

#[derive(Debug, Serialize)]
struct ErrorResponseDto {
    code: &'static str,
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    health_connect_record_id: Option<String>,
}

pub async fn post_batch(
    State(state): State<AppState>,
    AuthExtractor(user): AuthExtractor,
    payload: Result<Json<BatchRequestDto>, JsonRejection>,
) -> Response {
    if !user.has_permission(&state.teacher_permission_id) {
        return error(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "Permiso insuficiente.",
            None,
        )
        .into_response();
    }
    let Json(payload) = match payload {
        Ok(payload) => payload,
        Err(rejection) => {
            let (status, code) = match rejection.status() {
                StatusCode::UNSUPPORTED_MEDIA_TYPE => {
                    (StatusCode::UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE")
                }
                StatusCode::PAYLOAD_TOO_LARGE => {
                    (StatusCode::PAYLOAD_TOO_LARGE, "PAYLOAD_TOO_LARGE")
                }
                _ => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_JSON"),
            };
            return error(status, code, rejection.body_text(), None).into_response();
        }
    };
    if payload.operations.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "EMPTY_BATCH",
            "El batch debe contener al menos una operación.",
            None,
        )
        .into_response();
    }
    if payload.operations.len() > crate::application::health::MAX_BATCH_OPERATIONS {
        return error(
            StatusCode::BAD_REQUEST,
            "BATCH_LIMIT_EXCEEDED",
            "El batch supera 1000 operaciones.",
            None,
        )
        .into_response();
    }

    let server_now = Utc::now();
    let mut operations = Vec::with_capacity(payload.operations.len());
    for (index, operation) in payload.operations.into_iter().enumerate() {
        match map_operation(operation, user.user_id, server_now) {
            Ok(operation) => operations.push(operation),
            Err(mapping_error) => return mapping_error.with_index(index).into_response(),
        }
    }

    let use_case = ProcessHealthDataBatch::new(state.health_repository.clone());
    match use_case.execute(ProcessBatchRequest { operations }).await {
        Ok(response) => Json(BatchResponseDto {
            results: response
                .results
                .into_iter()
                .map(|result| OperationResultDto {
                    operation_index: result.operation_index,
                    data_type: data_type_code(result.data_type),
                    health_connect_record_id: result.source_record_id,
                    status: status_code(result.status),
                })
                .collect(),
        })
        .into_response(),
        Err(batch_error) => map_batch_error(batch_error).into_response(),
    }
}

fn map_operation(
    dto: OperationDto,
    teacher_id: Uuid,
    server_now: DateTime<Utc>,
) -> Result<BatchOperation, ErrorResponse> {
    match dto.operation {
        OperationKindDto::Delete => {
            if dto.record.is_some() {
                return Err(invalid_operation(
                    "DELETE no puede incluir record.",
                    dto.data_type,
                    dto.health_connect_record_id,
                ));
            }
            let id = dto
                .health_connect_record_id
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| {
                    invalid_operation(
                        "DELETE requiere health_connect_record_id.",
                        dto.data_type,
                        None,
                    )
                })?;
            Ok(BatchOperation::Delete(DeleteHealthData {
                teacher_id,
                source: crate::domain::health::HealthDataSource::HealthConnect,
                data_type: dto.data_type.into(),
                source_record_id: id,
                deleted_at: server_now,
            }))
        }
        OperationKindDto::Upsert => {
            if dto.health_connect_record_id.is_some() {
                return Err(invalid_operation(
                    "UPSERT debe incluir la identidad dentro de record.",
                    dto.data_type,
                    dto.health_connect_record_id,
                ));
            }
            let raw = dto
                .record
                .ok_or_else(|| invalid_operation("UPSERT requiere record.", dto.data_type, None))?;
            let record = match dto.data_type {
                DataTypeDto::HeartRate => {
                    let parsed: HeartRateRecordDto =
                        serde_json::from_value(raw.clone()).map_err(|error| {
                            invalid_json(error.to_string(), dto.data_type, record_id(&raw))
                        })?;
                    build_record(
                        teacher_id,
                        server_now,
                        raw,
                        parsed.common,
                        HealthRecordData::HeartRate(HeartRateRecord {
                            samples: parsed
                                .samples
                                .into_iter()
                                .map(|sample| HeartRateSample {
                                    occurred_at: sample.occurred_at,
                                    beats_per_minute: Decimal::from(sample.beats_per_minute),
                                })
                                .collect(),
                        }),
                    )?
                }
                DataTypeDto::Steps => {
                    let parsed: StepsRecordDto =
                        serde_json::from_value(raw.clone()).map_err(|error| {
                            invalid_json(error.to_string(), dto.data_type, record_id(&raw))
                        })?;
                    build_record(
                        teacher_id,
                        server_now,
                        raw,
                        parsed.common,
                        HealthRecordData::Steps(StepsRecord {
                            count: Decimal::from(parsed.count),
                        }),
                    )?
                }
            };
            Ok(BatchOperation::Upsert(record))
        }
    }
}

fn build_record(
    teacher_id: Uuid,
    server_now: DateTime<Utc>,
    raw: Value,
    common: CommonRecordDto,
    data: HealthRecordData,
) -> Result<HealthDataRecord, ErrorResponse> {
    let data_type = data.data_type();
    if serde_json::to_vec(&common.additional_metadata)
        .map_or(true, |encoded| encoded.len() > MAX_METADATA_BYTES)
    {
        return Err(ErrorResponse {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            body: ErrorResponseDto {
                code: "PAYLOAD_TOO_LARGE",
                error: "additional_metadata supera 64 KiB.".to_string(),
                operation_index: None,
                data_type: Some(data_type_code(data_type)),
                health_connect_record_id: Some(common.health_connect_record_id),
            },
        });
    }
    let device = common.device.map(|device| Device {
        manufacturer: device.manufacturer,
        model: device.model,
        device_type: device.device_type,
    });
    HealthDataRecord::new(
        NewHealthDataRecord {
            id: Uuid::new_v4(),
            teacher_id,
            source: crate::domain::health::HealthDataSource::HealthConnect,
            source_record_id: common.health_connect_record_id,
            source_modified_at: Some(common.last_modified_at),
            source_sync_identifier: None,
            source_sync_version: None,
            client_record_id: common.client_record_id,
            client_record_version: common.client_record_version,
            start_at: common.start_at,
            end_at: common.end_at,
            start_zone_offset_seconds: common.start_zone_offset_seconds,
            end_zone_offset_seconds: common.end_zone_offset_seconds,
            data_origin: common.data_origin,
            recording_method: common.recording_method.into(),
            device,
            metadata_json: common.additional_metadata,
            raw_payload_json: raw,
            data,
        },
        server_now,
    )
    .map_err(|domain_error| ErrorResponse {
        status: StatusCode::BAD_REQUEST,
        body: ErrorResponseDto {
            code: "INVALID_OPERATION",
            error: domain_error.to_string(),
            operation_index: None,
            data_type: Some(data_type_code(data_type)),
            health_connect_record_id: None,
        },
    })
}

struct ErrorResponse {
    status: StatusCode,
    body: ErrorResponseDto,
}
impl ErrorResponse {
    fn with_index(mut self, index: usize) -> Self {
        self.body.operation_index = Some(index);
        self
    }
}
impl IntoResponse for ErrorResponse {
    fn into_response(self) -> Response {
        (self.status, Json(self.body)).into_response()
    }
}

fn error(
    status: StatusCode,
    code: &'static str,
    message: impl Into<String>,
    operation_index: Option<usize>,
) -> ErrorResponse {
    ErrorResponse {
        status,
        body: ErrorResponseDto {
            code,
            error: message.into(),
            operation_index,
            data_type: None,
            health_connect_record_id: None,
        },
    }
}
fn invalid_operation(
    message: impl Into<String>,
    data_type: DataTypeDto,
    id: Option<String>,
) -> ErrorResponse {
    ErrorResponse {
        status: StatusCode::BAD_REQUEST,
        body: ErrorResponseDto {
            code: "INVALID_OPERATION",
            error: message.into(),
            operation_index: None,
            data_type: Some(data_type_code(data_type.into())),
            health_connect_record_id: id,
        },
    }
}
fn invalid_json(message: String, data_type: DataTypeDto, id: Option<String>) -> ErrorResponse {
    ErrorResponse {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        body: ErrorResponseDto {
            code: "INVALID_JSON",
            error: message,
            operation_index: None,
            data_type: Some(data_type_code(data_type.into())),
            health_connect_record_id: id,
        },
    }
}
fn record_id(value: &Value) -> Option<String> {
    value
        .get("health_connect_record_id")?
        .as_str()
        .map(str::to_string)
}
fn empty_object() -> Value {
    serde_json::json!({})
}
fn data_type_code(value: HealthDataType) -> &'static str {
    match value {
        HealthDataType::HeartRate => "HEART_RATE",
        HealthDataType::Steps => "STEPS",
    }
}
fn status_code(value: BatchOperationStatus) -> &'static str {
    match value {
        BatchOperationStatus::Accepted => "ACCEPTED",
        BatchOperationStatus::Updated => "UPDATED",
        BatchOperationStatus::Ignored => "IGNORED",
        BatchOperationStatus::Deleted => "DELETED",
    }
}

fn map_batch_error(value: ProcessBatchError) -> ErrorResponse {
    match value {
        ProcessBatchError::EmptyBatch => error(
            StatusCode::BAD_REQUEST,
            "EMPTY_BATCH",
            value.to_string(),
            None,
        ),
        ProcessBatchError::BatchLimitExceeded { .. } => error(
            StatusCode::BAD_REQUEST,
            "BATCH_LIMIT_EXCEEDED",
            value.to_string(),
            None,
        ),
        ProcessBatchError::Persistence => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "No fue posible persistir el batch.",
            None,
        ),
        ProcessBatchError::VersionConflict {
            operation_index,
            data_type,
            source_record_id,
        } => ErrorResponse {
            status: StatusCode::CONFLICT,
            body: ErrorResponseDto {
                code: "VERSION_CONFLICT",
                error: "La misma versión contiene datos diferentes.".to_string(),
                operation_index: Some(operation_index),
                data_type: Some(data_type_code(data_type)),
                health_connect_record_id: Some(source_record_id),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
    };
    use serde_json::{json, Value};
    use tower::ServiceExt;

    use super::*;
    use crate::{
        application::{
            auth::{AuthError, TokenValidator},
            health::InMemoryHealthDataRepository,
        },
        domain::auth::AuthUser,
        interfaces::http::router::{create_router, AppState},
    };

    struct TestTokenValidator {
        teacher_id: Uuid,
        permissions: Vec<String>,
    }

    #[async_trait]
    impl TokenValidator for TestTokenValidator {
        async fn validate(&self, _token: &str) -> Result<AuthUser, AuthError> {
            Ok(AuthUser {
                user_id: self.teacher_id,
                email: "teacher@example.test".to_string(),
                perms: self.permissions.clone(),
            })
        }
    }

    fn app(permissions: Vec<String>) -> axum::Router {
        let repository = Arc::new(InMemoryHealthDataRepository::default());
        create_router(AppState {
            token_validator: Arc::new(TestTokenValidator {
                teacher_id: Uuid::new_v4(),
                permissions,
            }),
            health_repository: repository.clone(),
            health_read_repository: repository,
            teacher_permission_id: "teacher".to_string(),
            admin_permission_id: "admin".to_string(),
            cors_allowed_origin: "http://localhost:5173".parse().unwrap(),
        })
    }

    async fn post(router: axum::Router, body: Value) -> (StatusCode, Value) {
        let response = router
            .oneshot(
                Request::post("/health-data/batch")
                    .header("authorization", "Bearer valid-token")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    async fn get(router: axum::Router, query: &str) -> (StatusCode, Value) {
        let response = router
            .oneshot(
                Request::get(format!("/health-data?{query}"))
                    .header("authorization", "Bearer valid-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn teacher_can_query_own_health_data_with_email() {
        let (status, response) = get(
            app(vec!["teacher".to_string()]),
            "data_type=HEART_RATE&from=2026-08-01T00%3A00%3A00Z&to=2026-08-02T00%3A00%3A00Z",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["teacher_email"], "teacher@example.test");
        assert_eq!(response["data_type"], "HEART_RATE");
        assert_eq!(response["limit"], 100);
        assert_eq!(response["offset"], 0);
    }

    #[tokio::test]
    async fn admin_can_query_all_teachers_without_teacher_id() {
        let (status, response) = get(
            app(vec!["admin".to_string()]),
            "data_type=STEPS&from=2026-08-01T00%3A00%3A00Z&to=2026-08-02T00%3A00%3A00Z",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(response.get("teacher_id").is_none());
        assert!(response.get("teacher_email").is_none());
        assert_eq!(response["data_type"], "STEPS");
        assert_eq!(response["items"], json!([]));
    }

    #[tokio::test]
    async fn teacher_cannot_query_an_explicit_teacher_id() {
        let query = format!(
            "data_type=STEPS&from=2026-08-01T00%3A00%3A00Z&to=2026-08-02T00%3A00%3A00Z&teacher_id={}",
            Uuid::new_v4()
        );
        let (status, response) = get(app(vec!["teacher".to_string()]), &query).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(response["code"], "FORBIDDEN");
    }

    #[tokio::test]
    async fn rejects_query_ranges_longer_than_31_days() {
        let (status, response) = get(
            app(vec!["teacher".to_string()]),
            "data_type=STEPS&from=2026-08-01T00%3A00%3A00Z&to=2026-09-02T00%3A00%3A00Z",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(response["code"], "INVALID_TIME_RANGE");
    }

    #[tokio::test]
    async fn accepts_admin_panel_cors_preflight() {
        let response = app(vec!["admin".to_string()])
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/health-data")
                    .header("origin", "http://localhost:5173")
                    .header("access-control-request-method", "GET")
                    .header("access-control-request-headers", "authorization")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["access-control-allow-origin"],
            "http://localhost:5173"
        );
        assert!(response.headers()["access-control-allow-methods"]
            .to_str()
            .unwrap()
            .contains("GET"));
        assert!(response.headers()["access-control-allow-headers"]
            .to_str()
            .unwrap()
            .contains("authorization"));
    }

    #[tokio::test]
    async fn accepts_a_mixed_batch_and_preserves_result_order() {
        let body = json!({"operations": [
            {
                "operation": "UPSERT", "data_type": "HEART_RATE",
                "record": {
                    "health_connect_record_id": "hr-1", "last_modified_at": "2026-08-26T14:10:00Z",
                    "start_at": "2026-08-26T14:00:00Z", "end_at": "2026-08-26T14:05:00Z",
                    "data_origin": "test.origin", "recording_method": "AUTOMATICALLY_RECORDED",
                    "samples": [{"occurred_at": "2026-08-26T14:01:00Z", "beats_per_minute": 78}]
                }
            },
            {
                "operation": "UPSERT", "data_type": "STEPS",
                "record": {
                    "health_connect_record_id": "steps-1", "last_modified_at": "2026-08-26T14:10:00Z",
                    "start_at": "2026-08-26T13:00:00Z", "end_at": "2026-08-26T14:00:00Z",
                    "data_origin": "test.origin", "recording_method": "AUTOMATICALLY_RECORDED", "count": 842
                }
            }
        ]});
        let (status, response) = post(app(vec!["teacher".to_string()]), body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["results"][0]["data_type"], "HEART_RATE");
        assert_eq!(response["results"][1]["data_type"], "STEPS");
        assert_eq!(response["results"][0]["status"], "ACCEPTED");
    }

    #[tokio::test]
    async fn rejects_teacher_id_in_the_request_body() {
        let body = json!({"operations": [{
            "operation": "UPSERT", "data_type": "STEPS",
            "record": {
                "teacher_id": Uuid::new_v4(), "health_connect_record_id": "steps-1",
                "last_modified_at": "2026-08-26T14:10:00Z", "start_at": "2026-08-26T13:00:00Z",
                "end_at": "2026-08-26T14:00:00Z", "data_origin": "test.origin",
                "recording_method": "UNKNOWN", "count": 1
            }
        }]});
        let (status, response) = post(app(vec!["teacher".to_string()]), body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(response["code"], "INVALID_JSON");
    }

    #[tokio::test]
    async fn rejects_a_user_without_teacher_permission() {
        let (status, response) = post(app(vec![]), json!({"operations": []})).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(response["code"], "FORBIDDEN");
    }

    #[tokio::test]
    async fn rejects_an_unknown_data_type() {
        let body = json!({"operations": [{
            "operation": "UPSERT", "data_type": "SLEEP", "record": {}
        }]});
        let (status, response) = post(app(vec!["teacher".to_string()]), body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(response["code"], "INVALID_JSON");
    }

    #[tokio::test]
    async fn repeated_request_is_idempotent() {
        let router = app(vec!["teacher".to_string()]);
        let body = json!({"operations": [{
            "operation": "UPSERT", "data_type": "STEPS",
            "record": {
                "health_connect_record_id": "steps-idempotent",
                "last_modified_at": "2026-08-26T14:10:00Z",
                "start_at": "2026-08-26T13:00:00Z", "end_at": "2026-08-26T14:00:00Z",
                "data_origin": "test.origin", "recording_method": "UNKNOWN", "count": 1
            }
        }]});
        let (_, first) = post(router.clone(), body.clone()).await;
        let (_, second) = post(router, body).await;
        assert_eq!(first["results"][0]["status"], "ACCEPTED");
        assert_eq!(second["results"][0]["status"], "IGNORED");
    }

    #[tokio::test]
    async fn version_conflict_rolls_back_the_complete_http_batch() {
        let router = app(vec!["teacher".to_string()]);
        let original = json!({"operations": [{
            "operation": "UPSERT", "data_type": "STEPS", "record": {
                "health_connect_record_id": "steps-conflict", "last_modified_at": "2026-08-26T14:10:00Z",
                "start_at": "2026-08-26T13:00:00Z", "end_at": "2026-08-26T14:00:00Z",
                "data_origin": "test.origin", "recording_method": "UNKNOWN", "count": 1
            }
        }]});
        assert_eq!(post(router.clone(), original).await.0, StatusCode::OK);
        let transient_record = json!({
            "health_connect_record_id": "steps-transient", "last_modified_at": "2026-08-26T14:10:00Z",
            "start_at": "2026-08-26T13:00:00Z", "end_at": "2026-08-26T14:00:00Z",
            "data_origin": "test.origin", "recording_method": "UNKNOWN", "count": 2
        });
        let conflict = json!({"operations": [
            {"operation": "UPSERT", "data_type": "STEPS", "record": transient_record.clone()},
            {"operation": "UPSERT", "data_type": "STEPS", "record": {
                "health_connect_record_id": "steps-conflict", "last_modified_at": "2026-08-26T14:10:00Z",
                "start_at": "2026-08-26T13:00:00Z", "end_at": "2026-08-26T14:00:00Z",
                "data_origin": "test.origin", "recording_method": "UNKNOWN", "count": 99
            }}
        ]});
        assert_eq!(post(router.clone(), conflict).await.0, StatusCode::CONFLICT);
        let (_, retry) = post(
            router,
            json!({"operations": [
                {"operation": "UPSERT", "data_type": "STEPS", "record": transient_record}
            ]}),
        )
        .await;
        assert_eq!(retry["results"][0]["status"], "ACCEPTED");
    }

    #[tokio::test]
    async fn activity_events_batch_keeps_the_existing_not_found_behavior() {
        let response = app(vec!["teacher".to_string()])
            .oneshot(
                Request::post("/activity-events/batch")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
