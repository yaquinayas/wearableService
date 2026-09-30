use axum::{
    extract::{rejection::JsonRejection, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    application::health::{
        BatchOperation, BatchOperationStatus, DeleteHealthData, ProcessBatchError,
        ProcessBatchRequest, ProcessHealthDataBatch,
    },
    domain::health::{
        Device, HealthDataRecord, HealthDataSource, HealthDataType, HealthRecordData,
        HeartRateRecord, HeartRateSample, NewHealthDataRecord, RecordingMethod, StepsRecord,
    },
    interfaces::http::router::AppState,
    presentation::middleware::auth::AuthExtractor,
};

const MAX_METADATA_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppleHealthBatchRequestDto {
    operations: Vec<AppleHealthOperationDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AppleHealthOperationDto {
    operation: OperationKindDto,
    data_type: DataTypeDto,
    #[serde(default)]
    apple_health_sample_id: Option<String>,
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
#[serde(deny_unknown_fields)]
struct AppleHealthRecordDto {
    apple_health_sample_id: String,
    start_at: DateTime<Utc>,
    end_at: DateTime<Utc>,
    data_origin: String,
    value: Decimal,
    unit: String,
    #[serde(default)]
    sync_identifier: Option<String>,
    #[serde(default)]
    sync_version: Option<i64>,
    #[serde(default)]
    was_user_entered: Option<bool>,
    #[serde(default, rename = "source_revision")]
    _source_revision: Option<SourceRevisionDto>,
    #[serde(default)]
    device: Option<DeviceDto>,
    #[serde(default, rename = "time_zone")]
    _time_zone: Option<String>,
    #[serde(default = "empty_object")]
    additional_metadata: Value,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SourceRevisionDto {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    bundle_identifier: Option<String>,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    product_type: Option<String>,
    #[serde(default)]
    operating_system_version: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DeviceDto {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    manufacturer: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    hardware_version: Option<String>,
    #[serde(default)]
    firmware_version: Option<String>,
    #[serde(default)]
    software_version: Option<String>,
    #[serde(default)]
    local_identifier: Option<String>,
    #[serde(default)]
    udi_device_identifier: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AppleHealthBatchResponseDto {
    results: Vec<AppleHealthOperationResultDto>,
}

#[derive(Debug, Serialize)]
struct AppleHealthOperationResultDto {
    operation_index: usize,
    data_type: &'static str,
    apple_health_sample_id: String,
    status: &'static str,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    code: &'static str,
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    apple_health_sample_id: Option<String>,
}

struct AppleHealthError {
    status: StatusCode,
    body: ErrorBody,
}

impl AppleHealthError {
    fn with_index(mut self, operation_index: usize) -> Self {
        self.body.operation_index = Some(operation_index);
        self
    }
}

impl IntoResponse for AppleHealthError {
    fn into_response(self) -> Response {
        (self.status, Json(self.body)).into_response()
    }
}

pub async fn post_apple_health_batch(
    State(state): State<AppState>,
    AuthExtractor(user): AuthExtractor,
    payload: Result<Json<AppleHealthBatchRequestDto>, JsonRejection>,
) -> Response {
    if !user.has_permission(&state.teacher_permission_id) {
        return simple_error(StatusCode::FORBIDDEN, "FORBIDDEN", "Permiso insuficiente.")
            .into_response();
    }
    let Json(payload) = match payload {
        Ok(payload) => payload,
        Err(rejection) => return map_json_rejection(rejection).into_response(),
    };
    if payload.operations.is_empty() {
        return simple_error(
            StatusCode::BAD_REQUEST,
            "EMPTY_BATCH",
            "El batch debe contener al menos una operación.",
        )
        .into_response();
    }
    if payload.operations.len() > crate::application::health::MAX_BATCH_OPERATIONS {
        return simple_error(
            StatusCode::BAD_REQUEST,
            "BATCH_LIMIT_EXCEEDED",
            "El batch supera 1000 operaciones.",
        )
        .into_response();
    }

    let server_now = Utc::now();
    let mut operations = Vec::with_capacity(payload.operations.len());
    for (operation_index, dto) in payload.operations.into_iter().enumerate() {
        match map_operation(dto, user.user_id, server_now) {
            Ok(operation) => operations.push(operation),
            Err(error) => return error.with_index(operation_index).into_response(),
        }
    }

    let use_case = ProcessHealthDataBatch::new(state.health_repository.clone());
    match use_case.execute(ProcessBatchRequest { operations }).await {
        Ok(response) => Json(AppleHealthBatchResponseDto {
            results: response
                .results
                .into_iter()
                .map(|result| AppleHealthOperationResultDto {
                    operation_index: result.operation_index,
                    data_type: data_type_code(result.data_type),
                    apple_health_sample_id: result.source_record_id,
                    status: status_code(result.status),
                })
                .collect(),
        })
        .into_response(),
        Err(error) => map_batch_error(error).into_response(),
    }
}

fn map_operation(
    dto: AppleHealthOperationDto,
    teacher_id: Uuid,
    server_now: DateTime<Utc>,
) -> Result<BatchOperation, AppleHealthError> {
    match dto.operation {
        OperationKindDto::Delete => {
            if dto.record.is_some() {
                return Err(operation_error(
                    "DELETE no puede incluir record.",
                    dto.data_type,
                    dto.apple_health_sample_id,
                ));
            }
            let source_record_id = dto.apple_health_sample_id.ok_or_else(|| {
                operation_error(
                    "DELETE requiere apple_health_sample_id.",
                    dto.data_type,
                    None,
                )
            })?;
            validate_uuid(&source_record_id, dto.data_type)?;
            Ok(BatchOperation::Delete(DeleteHealthData {
                teacher_id,
                source: HealthDataSource::AppleHealth,
                data_type: dto.data_type.into(),
                source_record_id,
                deleted_at: server_now,
            }))
        }
        OperationKindDto::Upsert => {
            if dto.apple_health_sample_id.is_some() {
                return Err(operation_error(
                    "UPSERT debe incluir la identidad dentro de record.",
                    dto.data_type,
                    dto.apple_health_sample_id,
                ));
            }
            let raw = dto
                .record
                .ok_or_else(|| operation_error("UPSERT requiere record.", dto.data_type, None))?;
            let record_id = raw
                .get("apple_health_sample_id")
                .and_then(Value::as_str)
                .map(str::to_string);
            let parsed: AppleHealthRecordDto = serde_json::from_value(raw.clone())
                .map_err(|error| json_error(error.to_string(), dto.data_type, record_id))?;
            build_record(teacher_id, dto.data_type, raw, parsed, server_now)
                .map(BatchOperation::Upsert)
        }
    }
}

fn build_record(
    teacher_id: Uuid,
    data_type: DataTypeDto,
    raw: Value,
    dto: AppleHealthRecordDto,
    server_now: DateTime<Utc>,
) -> Result<HealthDataRecord, AppleHealthError> {
    validate_uuid(&dto.apple_health_sample_id, data_type)?;
    let expected_unit = match data_type {
        DataTypeDto::HeartRate => "count/min",
        DataTypeDto::Steps => "count",
    };
    if dto.unit != expected_unit {
        return Err(operation_error(
            format!(
                "unit debe ser {expected_unit} para {}.",
                data_type_code(data_type.into())
            ),
            data_type,
            Some(dto.apple_health_sample_id),
        ));
    }
    if !dto.additional_metadata.is_object() {
        return Err(json_error(
            "additional_metadata debe ser un objeto JSON.".to_string(),
            data_type,
            Some(dto.apple_health_sample_id),
        ));
    }
    if serde_json::to_vec(&dto.additional_metadata)
        .map_or(true, |encoded| encoded.len() > MAX_METADATA_BYTES)
    {
        return Err(AppleHealthError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            body: error_body(
                "PAYLOAD_TOO_LARGE",
                "additional_metadata supera 64 KiB.",
                data_type,
                Some(dto.apple_health_sample_id),
            ),
        });
    }

    let domain_device = dto.device.as_ref().map(|device| Device {
        manufacturer: device.manufacturer.clone(),
        model: device.model.clone(),
        device_type: device.name.clone(),
    });
    let metadata_json = dto.additional_metadata;
    let data = match data_type {
        DataTypeDto::HeartRate => HealthRecordData::HeartRate(HeartRateRecord {
            samples: vec![HeartRateSample {
                occurred_at: dto.start_at,
                beats_per_minute: dto.value,
            }],
        }),
        DataTypeDto::Steps => HealthRecordData::Steps(StepsRecord { count: dto.value }),
    };
    HealthDataRecord::new(
        NewHealthDataRecord {
            id: Uuid::new_v4(),
            teacher_id,
            source: HealthDataSource::AppleHealth,
            source_record_id: dto.apple_health_sample_id,
            source_modified_at: None,
            source_sync_identifier: dto.sync_identifier,
            source_sync_version: dto.sync_version,
            client_record_id: None,
            client_record_version: None,
            start_at: dto.start_at,
            end_at: dto.end_at,
            start_zone_offset_seconds: None,
            end_zone_offset_seconds: None,
            data_origin: dto.data_origin,
            recording_method: if dto.was_user_entered == Some(true) {
                RecordingMethod::ManualEntry
            } else {
                RecordingMethod::Unknown
            },
            device: domain_device,
            metadata_json,
            raw_payload_json: raw,
            data,
        },
        server_now,
    )
    .map_err(|error| operation_error(error.to_string(), data_type, None))
}

fn validate_uuid(value: &str, data_type: DataTypeDto) -> Result<(), AppleHealthError> {
    Uuid::parse_str(value).map(|_| ()).map_err(|_| {
        operation_error(
            "apple_health_sample_id debe ser UUID.",
            data_type,
            Some(value.to_string()),
        )
    })
}

fn map_json_rejection(rejection: JsonRejection) -> AppleHealthError {
    let (status, code) = match rejection.status() {
        StatusCode::UNSUPPORTED_MEDIA_TYPE => {
            (StatusCode::UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE")
        }
        StatusCode::PAYLOAD_TOO_LARGE => (StatusCode::PAYLOAD_TOO_LARGE, "PAYLOAD_TOO_LARGE"),
        _ => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_JSON"),
    };
    simple_error(status, code, rejection.body_text())
}

fn map_batch_error(error: ProcessBatchError) -> AppleHealthError {
    match error {
        ProcessBatchError::EmptyBatch => {
            simple_error(StatusCode::BAD_REQUEST, "EMPTY_BATCH", error.to_string())
        }
        ProcessBatchError::BatchLimitExceeded { .. } => simple_error(
            StatusCode::BAD_REQUEST,
            "BATCH_LIMIT_EXCEEDED",
            error.to_string(),
        ),
        ProcessBatchError::Persistence => simple_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "No fue posible persistir el batch.",
        ),
        ProcessBatchError::VersionConflict {
            operation_index,
            data_type,
            source_record_id,
        } => AppleHealthError {
            status: StatusCode::CONFLICT,
            body: ErrorBody {
                code: "VERSION_CONFLICT",
                error: "La misma identidad contiene datos diferentes.".to_string(),
                operation_index: Some(operation_index),
                data_type: Some(data_type_code(data_type)),
                apple_health_sample_id: Some(source_record_id),
            },
        },
    }
}

fn simple_error(
    status: StatusCode,
    code: &'static str,
    error: impl Into<String>,
) -> AppleHealthError {
    AppleHealthError {
        status,
        body: ErrorBody {
            code,
            error: error.into(),
            operation_index: None,
            data_type: None,
            apple_health_sample_id: None,
        },
    }
}

fn operation_error(
    error: impl Into<String>,
    data_type: DataTypeDto,
    id: Option<String>,
) -> AppleHealthError {
    AppleHealthError {
        status: StatusCode::BAD_REQUEST,
        body: error_body("INVALID_OPERATION", error, data_type, id),
    }
}

fn json_error(error: String, data_type: DataTypeDto, id: Option<String>) -> AppleHealthError {
    AppleHealthError {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        body: error_body("INVALID_JSON", error, data_type, id),
    }
}

fn error_body(
    code: &'static str,
    error: impl Into<String>,
    data_type: DataTypeDto,
    id: Option<String>,
) -> ErrorBody {
    ErrorBody {
        code,
        error: error.into(),
        operation_index: None,
        data_type: Some(data_type_code(data_type.into())),
        apple_health_sample_id: id,
    }
}

fn empty_object() -> Value {
    json!({})
}

fn data_type_code(data_type: HealthDataType) -> &'static str {
    match data_type {
        HealthDataType::HeartRate => "HEART_RATE",
        HealthDataType::Steps => "STEPS",
    }
}

fn status_code(status: BatchOperationStatus) -> &'static str {
    match status {
        BatchOperationStatus::Accepted => "ACCEPTED",
        BatchOperationStatus::Updated => "UPDATED",
        BatchOperationStatus::Ignored => "IGNORED",
        BatchOperationStatus::Deleted => "DELETED",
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
    }

    #[async_trait]
    impl TokenValidator for TestTokenValidator {
        async fn validate(&self, _token: &str) -> Result<AuthUser, AuthError> {
            Ok(AuthUser {
                user_id: self.teacher_id,
                email: "teacher@example.test".to_string(),
                perms: vec!["teacher".to_string()],
            })
        }
    }

    fn app() -> axum::Router {
        let repository = Arc::new(InMemoryHealthDataRepository::default());
        create_router(AppState {
            token_validator: Arc::new(TestTokenValidator {
                teacher_id: Uuid::new_v4(),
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
                Request::post("/health-data/apple-health/batch")
                    .header("authorization", "Bearer valid-token")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn heart_rate(id: Uuid, value: Value) -> Value {
        json!({
            "apple_health_sample_id": id,
            "start_at": "2026-09-12T14:00:00Z",
            "end_at": "2026-09-12T14:00:00Z",
            "data_origin": "com.apple.health.test",
            "value": value,
            "unit": "count/min",
            "was_user_entered": false,
            "additional_metadata": {}
        })
    }

    fn steps(id: Uuid, value: Value) -> Value {
        json!({
            "apple_health_sample_id": id,
            "start_at": "2026-09-12T13:00:00Z",
            "end_at": "2026-09-12T14:00:00Z",
            "data_origin": "com.huami.midong",
            "value": value,
            "unit": "count",
            "additional_metadata": {}
        })
    }

    #[test]
    fn apple_health_metadata_only_contains_additional_metadata() {
        let iphone_payload = json!({
            "apple_health_sample_id": "35671EB9-D880-4859-A882-8B36296F0EE9",
            "start_at": "2026-09-13T15:36:21.497Z",
            "end_at": "2026-09-13T15:36:26.610Z",
            "data_origin": "com.apple.health.test",
            "value": 13,
            "unit": "count",
            "source_revision": {
                "name": "Apple Health User",
                "version": "26.5.2",
                "product_type": "iPhone16,1",
                "bundle_identifier": "com.apple.health.test",
                "operating_system_version": "26.5.2"
            },
            "device": {
                "name": "iPhone",
                "model": "iPhone",
                "manufacturer": "Apple Inc.",
                "hardware_version": "iPhone16,1",
                "software_version": "26.5.2"
            },
            "additional_metadata": {}
        });
        let zepp_payload = json!({
            "apple_health_sample_id": "81F78D96-8E07-4CEE-8D15-FC1B56C1432F",
            "start_at": "2026-09-13T18:42:00.000Z",
            "end_at": "2026-09-13T18:42:59.000Z",
            "data_origin": "com.huami.watch",
            "value": 83,
            "unit": "count/min",
            "source_revision": {
                "name": "Zepp",
                "version": "202608311627",
                "product_type": "iPhone16,1",
                "bundle_identifier": "com.huami.watch",
                "operating_system_version": "26.5.2"
            },
            "additional_metadata": {"external_uuid": "research-id"}
        });

        let iphone_dto = serde_json::from_value(iphone_payload.clone()).unwrap();
        let iphone = match build_record(
            Uuid::new_v4(),
            DataTypeDto::Steps,
            iphone_payload.clone(),
            iphone_dto,
            Utc::now(),
        ) {
            Ok(record) => record,
            Err(_) => panic!("el payload real de iPhone debe ser válido"),
        };
        assert_eq!(iphone.metadata_json, json!({}));
        assert_eq!(iphone.raw_payload_json, iphone_payload);
        assert_eq!(
            iphone.device,
            Some(Device {
                manufacturer: Some("Apple Inc.".to_string()),
                model: Some("iPhone".to_string()),
                device_type: Some("iPhone".to_string()),
            })
        );

        let zepp_dto = serde_json::from_value(zepp_payload.clone()).unwrap();
        let zepp = match build_record(
            Uuid::new_v4(),
            DataTypeDto::HeartRate,
            zepp_payload.clone(),
            zepp_dto,
            Utc::now(),
        ) {
            Ok(record) => record,
            Err(_) => panic!("el payload real de Zepp debe ser válido"),
        };
        assert_eq!(zepp.metadata_json, json!({"external_uuid": "research-id"}));
        assert_eq!(zepp.raw_payload_json, zepp_payload);
        assert_eq!(zepp.device, None);
    }

    #[tokio::test]
    async fn accepts_mixed_decimal_batch_and_repeated_request() {
        let router = app();
        let body = json!({"operations": [
            {"operation": "UPSERT", "data_type": "HEART_RATE", "record": heart_rate(Uuid::new_v4(), json!(78.25))},
            {"operation": "UPSERT", "data_type": "STEPS", "record": steps(Uuid::new_v4(), json!(842.5))}
        ]});
        let (status, first) = post(router.clone(), body.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["results"][0]["status"], "ACCEPTED");
        assert_eq!(first["results"][1]["status"], "ACCEPTED");
        assert!(first["results"][0].get("apple_health_sample_id").is_some());

        let (_, repeated) = post(router, body).await;
        assert_eq!(repeated["results"][0]["status"], "IGNORED");
        assert_eq!(repeated["results"][1]["status"], "IGNORED");
    }

    #[tokio::test]
    async fn supports_delete_and_repeated_delete() {
        let router = app();
        let id = Uuid::new_v4();
        let body = json!({"operations": [{
            "operation": "DELETE", "data_type": "HEART_RATE",
            "apple_health_sample_id": id
        }]});
        let (_, first) = post(router.clone(), body.clone()).await;
        let (_, repeated) = post(router, body).await;
        assert_eq!(first["results"][0]["status"], "DELETED");
        assert_eq!(repeated["results"][0]["status"], "IGNORED");
    }

    #[tokio::test]
    async fn rejects_invalid_unit_uuid_and_teacher_id() {
        let invalid_unit = json!({"operations": [{
            "operation": "UPSERT", "data_type": "HEART_RATE",
            "record": heart_rate(Uuid::new_v4(), json!(78)).as_object().unwrap().iter()
                .map(|(key, value)| (key.clone(), value.clone())).collect::<serde_json::Map<_, _>>()
        }]});
        let mut invalid_unit = invalid_unit;
        invalid_unit["operations"][0]["record"]["unit"] = json!("bpm");
        assert_eq!(post(app(), invalid_unit).await.0, StatusCode::BAD_REQUEST);

        let mut invalid_uuid = heart_rate(Uuid::new_v4(), json!(78));
        invalid_uuid["apple_health_sample_id"] = json!("not-a-uuid");
        assert_eq!(
            post(app(), json!({"operations": [{"operation": "UPSERT", "data_type": "HEART_RATE", "record": invalid_uuid}]})).await.0,
            StatusCode::BAD_REQUEST
        );

        let mut spoofed = steps(Uuid::new_v4(), json!(10));
        spoofed["teacher_id"] = json!(Uuid::new_v4());
        assert_eq!(
            post(app(), json!({"operations": [{"operation": "UPSERT", "data_type": "STEPS", "record": spoofed}]})).await.0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[tokio::test]
    async fn version_conflict_rolls_back_complete_batch() {
        let router = app();
        let existing_id = Uuid::new_v4();
        let transient_id = Uuid::new_v4();
        let initial = json!({"operations": [{"operation": "UPSERT", "data_type": "STEPS", "record": steps(existing_id, json!(10))}]});
        assert_eq!(post(router.clone(), initial).await.0, StatusCode::OK);

        let transient = steps(transient_id, json!(1));
        let conflict = json!({"operations": [
            {"operation": "UPSERT", "data_type": "STEPS", "record": transient.clone()},
            {"operation": "UPSERT", "data_type": "STEPS", "record": steps(existing_id, json!(99))}
        ]});
        assert_eq!(post(router.clone(), conflict).await.0, StatusCode::CONFLICT);

        let (_, retry) = post(router, json!({"operations": [{"operation": "UPSERT", "data_type": "STEPS", "record": transient}]})).await;
        assert_eq!(retry["results"][0]["status"], "ACCEPTED");
    }

    #[tokio::test]
    async fn android_endpoint_contract_remains_available() {
        let response = app()
            .oneshot(
                Request::post("/health-data/batch")
                    .header("authorization", "Bearer valid-token")
                    .header("content-type", "application/json")
                    .body(Body::from("{\"operations\":[]}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
