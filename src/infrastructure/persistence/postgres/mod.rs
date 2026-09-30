use async_trait::async_trait;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, QueryBuilder, Row, Transaction};

use crate::{
    application::health::{
        BatchOperation, BatchOperationResult, BatchOperationStatus, DeleteHealthData,
        HealthDataQuery, HealthDataQueryItem, HealthDataQueryResult, HealthDataReadRepository,
        HealthDataRepository, ProcessBatchError, QueryQuality, QueryTimeBasis,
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

    pub async fn apply_schema(
        pool: &PgPool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let schema_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('public.health_data_records') IS NOT NULL")
                .fetch_one(pool)
                .await?;
        if schema_exists {
            sqlx::migrate!("./migrations").run(pool).await?;
            sqlx::raw_sql(include_str!("../../../../docs/database/schema.sql"))
                .execute(pool)
                .await?;
        } else {
            sqlx::raw_sql(include_str!("../../../../docs/database/schema.sql"))
                .execute(pool)
                .await?;
            sqlx::migrate!("./migrations").run(pool).await?;
        }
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

#[async_trait]
impl HealthDataReadRepository for PostgresHealthDataRepository {
    async fn query(
        &self,
        query: HealthDataQuery,
    ) -> Result<HealthDataQueryResult, ProcessBatchError> {
        let teacher_email = match query.teacher_id {
            Some(teacher_id) => Some(
                sqlx::query_scalar::<_, String>("SELECT email FROM teachers WHERE id = $1")
                    .bind(teacher_id)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(persistence_error)?,
            ),
            None => None,
        };

        let mut sql = QueryBuilder::<Postgres>::new(
            "SELECT records.id, records.teacher_id, teachers.email AS teacher_email, records.recorded_at, records.quality_flags, records.raw_payload_json FROM health_data_records records JOIN teachers ON teachers.id = records.teacher_id WHERE records.data_type = ",
        );
        sql.push_bind(data_type_code(query.data_type));
        if let Some(teacher_id) = query.teacher_id {
            sql.push(" AND records.teacher_id = ").push_bind(teacher_id);
        }
        match query.time_basis {
            QueryTimeBasis::Occurred => {
                sql.push(" AND records.start_at < ")
                    .push_bind(query.to)
                    .push(" AND records.end_at > ")
                    .push_bind(query.from);
            }
            QueryTimeBasis::Recorded => {
                sql.push(" AND records.recorded_at >= ")
                    .push_bind(query.from)
                    .push(" AND records.recorded_at < ")
                    .push_bind(query.to);
            }
        }
        if let Some(data_origin) = query.data_origin {
            sql.push(" AND records.data_origin = ")
                .push_bind(data_origin);
        }
        match query.quality {
            QueryQuality::All => {}
            QueryQuality::Flagged => {
                sql.push(" AND cardinality(records.quality_flags) > 0");
            }
            QueryQuality::Unflagged => {
                sql.push(" AND cardinality(records.quality_flags) = 0");
            }
        }
        match (query.teacher_id, query.time_basis) {
            (Some(_), QueryTimeBasis::Occurred) => {
                sql.push(" ORDER BY records.start_at, records.source_record_id")
            }
            (Some(_), QueryTimeBasis::Recorded) => {
                sql.push(" ORDER BY records.recorded_at, records.source_record_id")
            }
            (None, QueryTimeBasis::Occurred) => sql.push(
                " ORDER BY records.start_at DESC, records.source_record_id DESC, records.teacher_id",
            ),
            (None, QueryTimeBasis::Recorded) => sql.push(
                " ORDER BY records.recorded_at DESC, records.source_record_id DESC, records.teacher_id",
            ),
        };
        sql.push(" LIMIT ")
            .push_bind(i64::from(query.limit))
            .push(" OFFSET ")
            .push_bind(i64::from(query.offset));

        let rows = sql
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(persistence_error)?;
        let items = rows
            .into_iter()
            .map(|row| {
                Ok(HealthDataQueryItem {
                    id: row.try_get("id").map_err(persistence_error)?,
                    teacher_id: row.try_get("teacher_id").map_err(persistence_error)?,
                    teacher_email: row.try_get("teacher_email").map_err(persistence_error)?,
                    recorded_at: row.try_get("recorded_at").map_err(persistence_error)?,
                    quality_flags: row.try_get("quality_flags").map_err(persistence_error)?,
                    record: row.try_get("raw_payload_json").map_err(persistence_error)?,
                })
            })
            .collect::<Result<Vec<_>, ProcessBatchError>>()?;

        Ok(HealthDataQueryResult {
            teacher_email,
            items,
        })
    }
}

async fn process_upsert(
    transaction: &mut Transaction<'_, Postgres>,
    mut incoming: HealthDataRecord,
    operation_index: usize,
) -> Result<BatchOperationStatus, ProcessBatchError> {
    let data_type = data_type_code(incoming.data_type());
    let tombstone_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM health_data_deletions WHERE teacher_id = $1 AND source = $2 AND data_type = $3 AND source_record_id = $4)",
    )
    .bind(incoming.teacher_id)
    .bind(source_code(incoming.source))
    .bind(data_type)
    .bind(&incoming.source_record_id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(persistence_error)?;
    if tombstone_exists {
        return Ok(BatchOperationStatus::Ignored);
    }

    let existing = sqlx::query(
        "SELECT id, source_modified_at, raw_payload_json FROM health_data_records WHERE teacher_id = $1 AND source = $2 AND data_type = $3 AND source_record_id = $4 FOR UPDATE",
    )
    .bind(incoming.teacher_id)
    .bind(source_code(incoming.source))
    .bind(data_type)
    .bind(&incoming.source_record_id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(persistence_error)?;

    if let Some(existing) = existing {
        let existing_id = existing.try_get("id").map_err(persistence_error)?;
        let existing_modified: Option<chrono::DateTime<chrono::Utc>> = existing
            .try_get("source_modified_at")
            .map_err(persistence_error)?;
        let existing_payload: Value = existing
            .try_get("raw_payload_json")
            .map_err(persistence_error)?;
        use std::cmp::Ordering;
        let version_order = match incoming.source {
            HealthDataSource::HealthConnect => incoming
                .source_modified_at
                .expect("Health Connect records require source_modified_at")
                .cmp(
                    &existing_modified
                        .expect("Persisted Health Connect records require source_modified_at"),
                ),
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
        "INSERT INTO health_data_deletions (teacher_id, source, data_type, source_record_id, deleted_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
    )
    .bind(deletion.teacher_id)
    .bind(source_code(deletion.source))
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
        "DELETE FROM health_data_records WHERE teacher_id = $1 AND source = $2 AND data_type = $3 AND source_record_id = $4",
    )
    .bind(deletion.teacher_id)
    .bind(source_code(deletion.source))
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
    sqlx::query("INSERT INTO health_data_records (id, teacher_id, source, data_type, source_record_id, source_modified_at, source_sync_identifier, source_sync_version, client_record_id, client_record_version, start_at, end_at, start_zone_offset_seconds, end_zone_offset_seconds, data_origin, recording_method, device, metadata_json, raw_payload_json, quality_flags) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)")
        .bind(record.id).bind(record.teacher_id).bind(source_code(record.source))
        .bind(data_type_code(record.data_type())).bind(&record.source_record_id).bind(record.source_modified_at)
        .bind(&record.source_sync_identifier).bind(record.source_sync_version)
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
    sqlx::query("UPDATE health_data_records SET source_modified_at=$2, source_sync_identifier=$3, source_sync_version=$4, client_record_id=$5, client_record_version=$6, start_at=$7, end_at=$8, start_zone_offset_seconds=$9, end_zone_offset_seconds=$10, data_origin=$11, recording_method=$12, device=$13, metadata_json=$14, raw_payload_json=$15, quality_flags=$16, updated_at=NOW() WHERE id=$1")
        .bind(record.id).bind(record.source_modified_at).bind(&record.source_sync_identifier)
        .bind(record.source_sync_version).bind(&record.client_record_id)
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

fn source_code(source: HealthDataSource) -> &'static str {
    match source {
        HealthDataSource::HealthConnect => "HEALTH_CONNECT",
        HealthDataSource::AppleHealth => "APPLE_HEALTH",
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
            "SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conname = 'uq_health_data_records_source_origin')",
        )
        .fetch_one(&pool)
        .await
        .expect("No fue posible verificar constraints");
        let occurred_index: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname = 'idx_health_data_records_teacher_source_type_occurred')",
        )
        .fetch_one(&pool)
        .await
        .expect("No fue posible verificar índices");
        assert!(origin_constraint);
        assert!(occurred_index);
        let missing_backfill: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM health_data_records WHERE source_record_id IS NULL OR source IS NULL",
        )
        .fetch_one(&pool)
        .await
        .expect("No fue posible verificar el backfill");
        assert_eq!(missing_backfill, 0);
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

    fn apple_record(
        teacher_id: Uuid,
        external_id: &str,
        data: HealthRecordData,
    ) -> HealthDataRecord {
        HealthDataRecord::new(
            NewHealthDataRecord {
                id: Uuid::new_v4(),
                teacher_id,
                source: HealthDataSource::AppleHealth,
                source_record_id: external_id.to_string(),
                source_modified_at: None,
                source_sync_identifier: None,
                source_sync_version: None,
                client_record_id: None,
                client_record_version: None,
                start_at: timestamp(0),
                end_at: timestamp(5),
                start_zone_offset_seconds: None,
                end_zone_offset_seconds: None,
                data_origin: "com.apple.health".to_string(),
                recording_method: RecordingMethod::Unknown,
                device: None,
                metadata_json: json!({}),
                raw_payload_json: json!({"source": "APPLE_HEALTH", "id": external_id}),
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
            "SELECT COUNT(*) FROM health_data_records WHERE source_record_id = $1",
        )
        .bind(&external_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 2);
        let mut persisted_counts: Vec<rust_decimal::Decimal> = sqlx::query_scalar(
            "SELECT steps.count FROM step_records steps JOIN health_data_records records ON records.id = steps.health_data_record_id WHERE records.source_record_id = $1 ORDER BY steps.count",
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
            "SELECT COUNT(*) FROM health_data_records WHERE teacher_id = $1 AND source_record_id = $2",
        )
        .bind(teacher_one)
        .bind(transient_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(transient_count, 0);
    }

    #[tokio::test]
    async fn persists_apple_health_decimals_and_isolates_sources() {
        let Some((pool, repository)) = repository().await else {
            return;
        };
        let teacher_id = Uuid::new_v4();
        let external_id = format!("shared-{}", Uuid::new_v4());
        let apple_value = rust_decimal::Decimal::new(7825, 2);
        let apple = apple_record(
            teacher_id,
            &external_id,
            HealthRecordData::HeartRate(HeartRateRecord {
                samples: vec![HeartRateSample {
                    occurred_at: timestamp(1),
                    beats_per_minute: apple_value,
                }],
            }),
        );
        let android = record(
            teacher_id,
            &external_id,
            10,
            HealthRecordData::HeartRate(HeartRateRecord {
                samples: vec![HeartRateSample {
                    occurred_at: timestamp(1),
                    beats_per_minute: 78.into(),
                }],
            }),
        );

        let results = repository
            .process_batch(vec![
                BatchOperation::Upsert(apple.clone()),
                BatchOperation::Upsert(android),
            ])
            .await
            .unwrap();
        assert!(results
            .iter()
            .all(|result| result.status == BatchOperationStatus::Accepted));

        let persisted: rust_decimal::Decimal = sqlx::query_scalar(
            "SELECT samples.beats_per_minute FROM heart_rate_samples samples JOIN health_data_records records ON records.id = samples.health_data_record_id WHERE records.id = $1 AND records.source = 'APPLE_HEALTH'",
        )
        .bind(apple.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(persisted, apple_value);

        let steps_id = format!("apple-steps-{}", Uuid::new_v4());
        let steps_value = rust_decimal::Decimal::new(8425, 1);
        let steps = apple_record(
            teacher_id,
            &steps_id,
            HealthRecordData::Steps(StepsRecord { count: steps_value }),
        );
        repository
            .process_batch(vec![BatchOperation::Upsert(steps.clone())])
            .await
            .unwrap();
        let persisted_steps: rust_decimal::Decimal =
            sqlx::query_scalar("SELECT count FROM step_records WHERE health_data_record_id = $1")
                .bind(steps.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(persisted_steps, steps_value);
    }

    #[tokio::test]
    async fn queries_health_data_with_the_teacher_email() {
        let Some((pool, repository)) = repository().await else {
            return;
        };
        let teacher_id = Uuid::new_v4();
        let email = format!("{}@example.test", teacher_id);
        sqlx::query(
            "INSERT INTO teachers (id, email, created_at, updated_at) VALUES ($1, $2, NOW(), NOW())",
        )
        .bind(teacher_id)
        .bind(&email)
        .execute(&pool)
        .await
        .expect("No fue posible crear el docente de prueba");
        let external_id = format!("query-steps-{}", Uuid::new_v4());
        repository
            .process_batch(vec![BatchOperation::Upsert(record(
                teacher_id,
                &external_id,
                10,
                HealthRecordData::Steps(StepsRecord { count: 42.into() }),
            ))])
            .await
            .unwrap();

        let result = repository
            .query(HealthDataQuery {
                teacher_id: Some(teacher_id),
                data_type: HealthDataType::Steps,
                from: timestamp(0),
                to: timestamp(6),
                data_origin: Some("integration.test".to_string()),
                time_basis: QueryTimeBasis::Occurred,
                quality: QueryQuality::All,
                limit: 100,
                offset: 0,
            })
            .await
            .unwrap();

        assert_eq!(result.teacher_email.as_deref(), Some(email.as_str()));
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].teacher_id, teacher_id);
        assert_eq!(result.items[0].teacher_email, email);
        assert_eq!(result.items[0].record["count"], "42");

        let global_result = repository
            .query(HealthDataQuery {
                teacher_id: None,
                data_type: HealthDataType::Steps,
                from: timestamp(0),
                to: timestamp(6),
                data_origin: Some("integration.test".to_string()),
                time_basis: QueryTimeBasis::Occurred,
                quality: QueryQuality::All,
                limit: 1_000,
                offset: 0,
            })
            .await
            .unwrap();
        assert!(global_result.teacher_email.is_none());
        assert!(global_result.items.iter().any(|item| {
            item.teacher_id == teacher_id
                && item.teacher_email == email
                && item.record["count"] == "42"
        }));
    }
}
