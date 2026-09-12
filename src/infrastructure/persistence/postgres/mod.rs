use async_trait::async_trait;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::{
    application::health::{
        BatchOperation, BatchOperationResult, BatchOperationStatus, DeleteHealthData,
        HealthDataRepository, ProcessBatchError,
    },
    domain::health::{
        HealthDataRecord, HealthDataSource, HealthDataType, HealthRecordData, RecordingMethod,
    },
};

pub struct PostgresHealthDataRepository {
    pool: PgPool,
}

impl PostgresHealthDataRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn apply_schema(pool: &PgPool) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(include_str!("../../../../docs/database/schema.sql"))
            .execute(pool)
            .await?;
        Ok(())
    }
}

#[async_trait]
impl HealthDataRepository for PostgresHealthDataRepository {
    async fn process_batch(
        &self,
        operations: Vec<BatchOperation>,
    ) -> Result<Vec<BatchOperationResult>, ProcessBatchError> {
        let mut transaction = self.pool.begin().await.map_err(persistence_error)?;
        let mut results = Vec::with_capacity(operations.len());

        for (operation_index, operation) in operations.into_iter().enumerate() {
            let data_type = operation.data_type();
            let source_record_id = operation.source_record_id().to_string();
            let status = match operation {
                BatchOperation::Upsert(record) => {
                    process_upsert(&mut transaction, record, operation_index).await?
                }
                BatchOperation::Delete(deletion) => {
                    process_delete(&mut transaction, deletion).await?
                }
            };
            results.push(BatchOperationResult {
                operation_index,
                data_type,
                source_record_id,
                status,
            });
        }

        transaction.commit().await.map_err(persistence_error)?;
        Ok(results)
    }
}

async fn process_upsert(
    transaction: &mut Transaction<'_, Postgres>,
    mut incoming: HealthDataRecord,
    operation_index: usize,
) -> Result<BatchOperationStatus, ProcessBatchError> {
    let data_type = data_type_code(incoming.data_type());
    let tombstone_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM health_data_deletions WHERE teacher_id = $1 AND data_type = $2 AND health_connect_record_id = $3)",
    )
    .bind(incoming.teacher_id)
    .bind(data_type)
    .bind(&incoming.source_record_id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(persistence_error)?;
    if tombstone_exists {
        return Ok(BatchOperationStatus::Ignored);
    }

    let existing = sqlx::query(
        "SELECT id, health_connect_last_modified_at, raw_payload_json FROM health_data_records WHERE teacher_id = $1 AND data_type = $2 AND health_connect_record_id = $3 FOR UPDATE",
    )
    .bind(incoming.teacher_id)
    .bind(data_type)
    .bind(&incoming.source_record_id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(persistence_error)?;

    if let Some(existing) = existing {
        let existing_id = existing.try_get("id").map_err(persistence_error)?;
        let existing_modified = existing
            .try_get("health_connect_last_modified_at")
            .map_err(persistence_error)?;
        let existing_payload: Value = existing
            .try_get("raw_payload_json")
            .map_err(persistence_error)?;
        use std::cmp::Ordering;
        let version_order = match incoming.source {
            HealthDataSource::HealthConnect => incoming
                .source_modified_at
                .expect("Health Connect records require source_modified_at")
                .cmp(&existing_modified),
            HealthDataSource::AppleHealth => Ordering::Equal,
        };
        match version_order {
            Ordering::Less => return Ok(BatchOperationStatus::Ignored),
            Ordering::Equal if incoming.raw_payload_json == existing_payload => {
                return Ok(BatchOperationStatus::Ignored)
            }
            Ordering::Equal => {
                return Err(ProcessBatchError::VersionConflict {
                    operation_index,
                    data_type: incoming.data_type(),
                    source_record_id: incoming.source_record_id,
                })
            }
            Ordering::Greater => {
                incoming.id = existing_id;
                update_record(transaction, &incoming).await?;
                replace_specialized_data(transaction, &incoming).await?;
                return Ok(BatchOperationStatus::Updated);
            }
        }
    }

    insert_record(transaction, &incoming).await?;
    insert_specialized_data(transaction, &incoming).await?;
    Ok(BatchOperationStatus::Accepted)
}

async fn process_delete(
    transaction: &mut Transaction<'_, Postgres>,
    deletion: DeleteHealthData,
) -> Result<BatchOperationStatus, ProcessBatchError> {
    let inserted = sqlx::query(
        "INSERT INTO health_data_deletions (teacher_id, data_type, health_connect_record_id, deleted_at) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
    )
    .bind(deletion.teacher_id)
    .bind(data_type_code(deletion.data_type))
    .bind(&deletion.source_record_id)
    .bind(deletion.deleted_at)
    .execute(&mut **transaction)
    .await
    .map_err(persistence_error)?
    .rows_affected();

    if inserted == 0 {
        return Ok(BatchOperationStatus::Ignored);
    }
    sqlx::query(
        "DELETE FROM health_data_records WHERE teacher_id = $1 AND data_type = $2 AND health_connect_record_id = $3",
    )
    .bind(deletion.teacher_id)
    .bind(data_type_code(deletion.data_type))
    .bind(&deletion.source_record_id)
    .execute(&mut **transaction)
    .await
    .map_err(persistence_error)?;
    Ok(BatchOperationStatus::Deleted)
}

async fn insert_record(
    transaction: &mut Transaction<'_, Postgres>,
    record: &HealthDataRecord,
) -> Result<(), ProcessBatchError> {
    sqlx::query("INSERT INTO health_data_records (id, teacher_id, data_type, health_connect_record_id, health_connect_last_modified_at, client_record_id, client_record_version, start_at, end_at, start_zone_offset_seconds, end_zone_offset_seconds, source, data_origin, recording_method, device, metadata_json, raw_payload_json, quality_flags) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'HEALTH_CONNECT',$12,$13,$14,$15,$16,$17)")
        .bind(record.id).bind(record.teacher_id).bind(data_type_code(record.data_type()))
        .bind(&record.source_record_id).bind(record.source_modified_at)
        .bind(&record.client_record_id).bind(record.client_record_version).bind(record.start_at)
        .bind(record.end_at).bind(record.start_zone_offset_seconds).bind(record.end_zone_offset_seconds)
        .bind(&record.data_origin).bind(recording_method_code(record.recording_method))
        .bind(device_json(record)).bind(&record.metadata_json).bind(&record.raw_payload_json)
        .bind(quality_flag_codes(record)).execute(&mut **transaction).await.map_err(persistence_error)?;
    Ok(())
}

async fn update_record(
    transaction: &mut Transaction<'_, Postgres>,
    record: &HealthDataRecord,
) -> Result<(), ProcessBatchError> {
    sqlx::query("UPDATE health_data_records SET health_connect_last_modified_at=$2, client_record_id=$3, client_record_version=$4, start_at=$5, end_at=$6, start_zone_offset_seconds=$7, end_zone_offset_seconds=$8, data_origin=$9, recording_method=$10, device=$11, metadata_json=$12, raw_payload_json=$13, quality_flags=$14, updated_at=NOW() WHERE id=$1")
        .bind(record.id).bind(record.source_modified_at).bind(&record.client_record_id)
        .bind(record.client_record_version).bind(record.start_at).bind(record.end_at)
        .bind(record.start_zone_offset_seconds).bind(record.end_zone_offset_seconds)
        .bind(&record.data_origin).bind(recording_method_code(record.recording_method))
        .bind(device_json(record)).bind(&record.metadata_json).bind(&record.raw_payload_json)
        .bind(quality_flag_codes(record)).execute(&mut **transaction).await.map_err(persistence_error)?;
    Ok(())
}

async fn replace_specialized_data(
    transaction: &mut Transaction<'_, Postgres>,
    record: &HealthDataRecord,
) -> Result<(), ProcessBatchError> {
    sqlx::query("DELETE FROM heart_rate_samples WHERE health_data_record_id = $1")
        .bind(record.id)
        .execute(&mut **transaction)
        .await
        .map_err(persistence_error)?;
    sqlx::query("DELETE FROM step_records WHERE health_data_record_id = $1")
        .bind(record.id)
        .execute(&mut **transaction)
        .await
        .map_err(persistence_error)?;
    insert_specialized_data(transaction, record).await
}

async fn insert_specialized_data(
    transaction: &mut Transaction<'_, Postgres>,
    record: &HealthDataRecord,
) -> Result<(), ProcessBatchError> {
    match &record.data {
        HealthRecordData::HeartRate(heart_rate) => {
            for (sample_index, sample) in heart_rate.samples.iter().enumerate() {
                let sample_index =
                    i32::try_from(sample_index).map_err(|_| ProcessBatchError::Persistence)?;
                sqlx::query("INSERT INTO heart_rate_samples (health_data_record_id, sample_index, occurred_at, beats_per_minute) VALUES ($1,$2,$3,$4)")
                    .bind(record.id).bind(sample_index).bind(sample.occurred_at).bind(sample.beats_per_minute)
                    .execute(&mut **transaction).await.map_err(persistence_error)?;
            }
        }
        HealthRecordData::Steps(steps) => {
            sqlx::query("INSERT INTO step_records (health_data_record_id, count) VALUES ($1,$2)")
                .bind(record.id)
                .bind(steps.count)
                .execute(&mut **transaction)
                .await
                .map_err(persistence_error)?;
        }
    }
    Ok(())
}

fn data_type_code(data_type: HealthDataType) -> &'static str {
    match data_type {
        HealthDataType::HeartRate => "HEART_RATE",
        HealthDataType::Steps => "STEPS",
    }
}

fn recording_method_code(method: RecordingMethod) -> &'static str {
    match method {
        RecordingMethod::Unknown => "UNKNOWN",
        RecordingMethod::ActivelyRecorded => "ACTIVELY_RECORDED",
        RecordingMethod::AutomaticallyRecorded => "AUTOMATICALLY_RECORDED",
        RecordingMethod::ManualEntry => "MANUAL_ENTRY",
    }
}

fn device_json(record: &HealthDataRecord) -> Option<Value> {
    record.device.as_ref().map(|device| {
        json!({
            "manufacturer": device.manufacturer,
            "model": device.model,
            "type": device.device_type,
        })
    })
}

fn quality_flag_codes(record: &HealthDataRecord) -> Vec<&'static str> {
    record
        .quality_flags
        .iter()
        .map(|flag| flag.as_str())
        .collect()
}

fn persistence_error<E>(_error: E) -> ProcessBatchError {
    ProcessBatchError::Persistence
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;
    use uuid::Uuid;

    use super::*;
    use crate::{
        application::health::ProcessBatchError,
        domain::health::{HeartRateRecord, HeartRateSample, NewHealthDataRecord, StepsRecord},
    };

    async fn repository() -> Option<(PgPool, PostgresHealthDataRepository)> {
        dotenvy::dotenv().ok();
        let url = std::env::var("TEST_DATABASE_URL").ok()?;
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("No fue posible conectar con TEST_DATABASE_URL");
        PostgresHealthDataRepository::apply_schema(&pool)
            .await
            .expect("No fue posible aplicar el esquema de pruebas");
        let origin_constraint: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conname = 'uq_health_data_records_origin')",
        )
        .fetch_one(&pool)
        .await
        .expect("No fue posible verificar constraints");
        let occurred_index: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname = 'idx_health_data_records_teacher_type_occurred')",
        )
        .fetch_one(&pool)
        .await
        .expect("No fue posible verificar índices");
        assert!(origin_constraint);
        assert!(occurred_index);
        Some((pool.clone(), PostgresHealthDataRepository::new(pool)))
    }

    fn timestamp(minute: u32) -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 8, 27, 14, minute, 0).unwrap()
    }

    fn record(
        teacher_id: Uuid,
        external_id: &str,
        modified_minute: u32,
        data: HealthRecordData,
    ) -> HealthDataRecord {
        let payload = match &data {
            HealthRecordData::HeartRate(value) => json!({"samples": value.samples.len()}),
            HealthRecordData::Steps(value) => json!({"count": value.count.to_string()}),
        };
        HealthDataRecord::new(
            NewHealthDataRecord {
                id: Uuid::new_v4(),
                teacher_id,
                source: HealthDataSource::HealthConnect,
                source_record_id: external_id.to_string(),
                source_modified_at: Some(timestamp(modified_minute)),
                source_sync_identifier: None,
                source_sync_version: None,
                client_record_id: None,
                client_record_version: None,
                start_at: timestamp(0),
                end_at: timestamp(5),
                start_zone_offset_seconds: None,
                end_zone_offset_seconds: None,
                data_origin: "integration.test".to_string(),
                recording_method: RecordingMethod::AutomaticallyRecorded,
                device: None,
                metadata_json: json!({}),
                raw_payload_json: payload,
                data,
            },
            timestamp(20),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn persists_versions_deletions_and_complete_heart_rate_samples() {
        let Some((pool, repository)) = repository().await else {
            return;
        };
        let teacher_id = Uuid::new_v4();
        let external_id = format!("hr-{}", Uuid::new_v4());
        let samples = vec![
            HeartRateSample {
                occurred_at: timestamp(1),
                beats_per_minute: 70.into(),
            },
            HeartRateSample {
                occurred_at: timestamp(1),
                beats_per_minute: 70.into(),
            },
        ];
        let original = record(
            teacher_id,
            &external_id,
            10,
            HealthRecordData::HeartRate(HeartRateRecord { samples }),
        );
        let accepted = repository
            .process_batch(vec![BatchOperation::Upsert(original.clone())])
            .await
            .unwrap();
        assert_eq!(accepted[0].status, BatchOperationStatus::Accepted);
        let sample_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM heart_rate_samples WHERE health_data_record_id = $1",
        )
        .bind(original.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sample_count, 2);

        let duplicate = repository
            .process_batch(vec![BatchOperation::Upsert(original.clone())])
            .await
            .unwrap();
        assert_eq!(duplicate[0].status, BatchOperationStatus::Ignored);

        let updated = record(
            teacher_id,
            &external_id,
            11,
            HealthRecordData::HeartRate(HeartRateRecord {
                samples: vec![HeartRateSample {
                    occurred_at: timestamp(2),
                    beats_per_minute: 75.into(),
                }],
            }),
        );
        assert_eq!(
            repository
                .process_batch(vec![BatchOperation::Upsert(updated)])
                .await
                .unwrap()[0]
                .status,
            BatchOperationStatus::Updated
        );
        let sample_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM heart_rate_samples WHERE health_data_record_id = $1",
        )
        .bind(original.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sample_count, 1);

        let deletion = DeleteHealthData {
            teacher_id,
            source: HealthDataSource::HealthConnect,
            data_type: HealthDataType::HeartRate,
            source_record_id: external_id,
            deleted_at: timestamp(20),
        };
        assert_eq!(
            repository
                .process_batch(vec![BatchOperation::Delete(deletion.clone())])
                .await
                .unwrap()[0]
                .status,
            BatchOperationStatus::Deleted
        );
        assert_eq!(
            repository
                .process_batch(vec![BatchOperation::Delete(deletion)])
                .await
                .unwrap()[0]
                .status,
            BatchOperationStatus::Ignored
        );
    }

    #[tokio::test]
    async fn rolls_back_a_batch_and_isolates_teachers() {
        let Some((pool, repository)) = repository().await else {
            return;
        };
        let teacher_one = Uuid::new_v4();
        let teacher_two = Uuid::new_v4();
        let external_id = format!("steps-{}", Uuid::new_v4());
        let first = record(
            teacher_one,
            &external_id,
            10,
            HealthRecordData::Steps(StepsRecord { count: 10.into() }),
        );
        let second = record(
            teacher_two,
            &external_id,
            10,
            HealthRecordData::Steps(StepsRecord { count: 20.into() }),
        );
        repository
            .process_batch(vec![
                BatchOperation::Upsert(first.clone()),
                BatchOperation::Upsert(second),
            ])
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM health_data_records WHERE health_connect_record_id = $1",
        )
        .bind(&external_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 2);
        let mut persisted_counts: Vec<rust_decimal::Decimal> = sqlx::query_scalar(
            "SELECT steps.count FROM step_records steps JOIN health_data_records records ON records.id = steps.health_data_record_id WHERE records.health_connect_record_id = $1 ORDER BY steps.count",
        )
        .bind(&external_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        persisted_counts.sort_unstable();
        assert_eq!(persisted_counts, vec![10.into(), 20.into()]);

        let transient_id = format!("steps-{}", Uuid::new_v4());
        let conflicting = record(
            teacher_one,
            &external_id,
            10,
            HealthRecordData::Steps(StepsRecord { count: 99.into() }),
        );
        let result = repository
            .process_batch(vec![
                BatchOperation::Upsert(record(
                    teacher_one,
                    &transient_id,
                    10,
                    HealthRecordData::Steps(StepsRecord { count: 1.into() }),
                )),
                BatchOperation::Upsert(conflicting),
            ])
            .await;
        assert!(matches!(
            result,
            Err(ProcessBatchError::VersionConflict {
                operation_index: 1,
                ..
            })
        ));
        let transient_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM health_data_records WHERE teacher_id = $1 AND health_connect_record_id = $2",
        )
        .bind(teacher_one)
        .bind(transient_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(transient_count, 0);
    }
}
