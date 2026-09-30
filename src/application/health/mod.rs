use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use crate::domain::health::{HealthDataRecord, HealthDataSource, HealthDataType};

pub const MAX_BATCH_OPERATIONS: usize = 1_000;

#[derive(Debug, Clone, PartialEq)]
pub enum BatchOperation {
    Upsert(HealthDataRecord),
    Delete(DeleteHealthData),
}

impl BatchOperation {
    pub fn data_type(&self) -> HealthDataType {
        match self {
            Self::Upsert(record) => record.data_type(),
            Self::Delete(deletion) => deletion.data_type,
        }
    }

    pub fn source_record_id(&self) -> &str {
        match self {
            Self::Upsert(record) => &record.source_record_id,
            Self::Delete(deletion) => &deletion.source_record_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteHealthData {
    pub teacher_id: Uuid,
    pub source: HealthDataSource,
    pub data_type: HealthDataType,
    pub source_record_id: String,
    pub deleted_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProcessBatchRequest {
    pub operations: Vec<BatchOperation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessBatchResponse {
    pub results: Vec<BatchOperationResult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchOperationResult {
    pub operation_index: usize,
    pub data_type: HealthDataType,
    pub source_record_id: String,
    pub status: BatchOperationStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOperationStatus {
    Accepted,
    Updated,
    Ignored,
    Deleted,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProcessBatchError {
    #[error("El batch debe contener al menos una operación")]
    EmptyBatch,
    #[error("El batch supera el máximo de {max} operaciones")]
    BatchLimitExceeded { max: usize },
    #[error("Conflicto de versión en la operación {operation_index}")]
    VersionConflict {
        operation_index: usize,
        data_type: HealthDataType,
        source_record_id: String,
    },
    #[error("No fue posible persistir el batch")]
    Persistence,
}

pub struct ProcessHealthDataBatch<R> {
    repository: R,
}

impl<R> ProcessHealthDataBatch<R>
where
    R: HealthDataRepository,
{
    pub fn new(repository: R) -> Self {
        Self { repository }
    }

    pub async fn execute(
        &self,
        request: ProcessBatchRequest,
    ) -> Result<ProcessBatchResponse, ProcessBatchError> {
        if request.operations.is_empty() {
            return Err(ProcessBatchError::EmptyBatch);
        }
        if request.operations.len() > MAX_BATCH_OPERATIONS {
            return Err(ProcessBatchError::BatchLimitExceeded {
                max: MAX_BATCH_OPERATIONS,
            });
        }
        let results = self.repository.process_batch(request.operations).await?;
        Ok(ProcessBatchResponse { results })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HealthRecordIdentity {
    pub teacher_id: Uuid,
    pub source: HealthDataSource,
    pub data_type: HealthDataType,
    pub source_record_id: String,
}

impl From<&HealthDataRecord> for HealthRecordIdentity {
    fn from(record: &HealthDataRecord) -> Self {
        Self {
            teacher_id: record.teacher_id,
            source: record.source,
            data_type: record.data_type(),
            source_record_id: record.source_record_id.clone(),
        }
    }
}

impl From<&DeleteHealthData> for HealthRecordIdentity {
    fn from(deletion: &DeleteHealthData) -> Self {
        Self {
            teacher_id: deletion.teacher_id,
            source: deletion.source,
            data_type: deletion.data_type,
            source_record_id: deletion.source_record_id.clone(),
        }
    }
}

#[async_trait]
pub trait HealthDataRepository: Send + Sync {
    async fn process_batch(
        &self,
        operations: Vec<BatchOperation>,
    ) -> Result<Vec<BatchOperationResult>, ProcessBatchError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryTimeBasis {
    Occurred,
    Recorded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryQuality {
    All,
    Flagged,
    Unflagged,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthDataQuery {
    pub teacher_id: Option<Uuid>,
    pub data_type: HealthDataType,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub data_origin: Option<String>,
    pub time_basis: QueryTimeBasis,
    pub quality: QueryQuality,
    pub limit: u32,
    pub offset: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HealthDataQueryItem {
    pub id: Uuid,
    pub teacher_id: Uuid,
    pub teacher_email: String,
    pub recorded_at: DateTime<Utc>,
    pub quality_flags: Vec<String>,
    pub record: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HealthDataQueryResult {
    pub teacher_email: Option<String>,
    pub items: Vec<HealthDataQueryItem>,
}

#[async_trait]
pub trait HealthDataReadRepository: Send + Sync {
    async fn query(
        &self,
        query: HealthDataQuery,
    ) -> Result<HealthDataQueryResult, ProcessBatchError>;
}

#[async_trait]
impl<T> HealthDataReadRepository for Arc<T>
where
    T: HealthDataReadRepository + ?Sized,
{
    async fn query(
        &self,
        query: HealthDataQuery,
    ) -> Result<HealthDataQueryResult, ProcessBatchError> {
        (**self).query(query).await
    }
}

#[async_trait]
impl<T> HealthDataRepository for Arc<T>
where
    T: HealthDataRepository + ?Sized,
{
    async fn process_batch(
        &self,
        operations: Vec<BatchOperation>,
    ) -> Result<Vec<BatchOperationResult>, ProcessBatchError> {
        (**self).process_batch(operations).await
    }
}

#[derive(Default)]
struct InMemoryState {
    records: HashMap<HealthRecordIdentity, HealthDataRecord>,
    tombstones: HashSet<HealthRecordIdentity>,
}

#[derive(Default)]
pub struct InMemoryHealthDataRepository {
    state: Mutex<InMemoryState>,
}

impl InMemoryHealthDataRepository {
    pub fn record(&self, identity: &HealthRecordIdentity) -> Option<HealthDataRecord> {
        self.state
            .lock()
            .expect("in-memory repository poisoned")
            .records
            .get(identity)
            .cloned()
    }
}

#[async_trait]
impl HealthDataRepository for InMemoryHealthDataRepository {
    async fn process_batch(
        &self,
        operations: Vec<BatchOperation>,
    ) -> Result<Vec<BatchOperationResult>, ProcessBatchError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| ProcessBatchError::Persistence)?;
        let mut records = state.records.clone();
        let mut tombstones = state.tombstones.clone();
        let mut results = Vec::with_capacity(operations.len());

        for (operation_index, operation) in operations.into_iter().enumerate() {
            let data_type = operation.data_type();
            let source_record_id = operation.source_record_id().to_string();
            let status = match operation {
                BatchOperation::Delete(deletion) => {
                    let identity = HealthRecordIdentity::from(&deletion);
                    if tombstones.insert(identity.clone()) {
                        records.remove(&identity);
                        BatchOperationStatus::Deleted
                    } else {
                        BatchOperationStatus::Ignored
                    }
                }
                BatchOperation::Upsert(mut incoming) => {
                    let identity = HealthRecordIdentity::from(&incoming);
                    if tombstones.contains(&identity) {
                        BatchOperationStatus::Ignored
                    } else if let Some(existing) = records.get(&identity) {
                        use std::cmp::Ordering;
                        match compare_versions(&incoming, existing) {
                            Ordering::Less => BatchOperationStatus::Ignored,
                            Ordering::Equal
                                if incoming.raw_payload_json == existing.raw_payload_json =>
                            {
                                BatchOperationStatus::Ignored
                            }
                            Ordering::Equal => {
                                return Err(ProcessBatchError::VersionConflict {
                                    operation_index,
                                    data_type,
                                    source_record_id,
                                })
                            }
                            Ordering::Greater => {
                                incoming.id = existing.id;
                                records.insert(identity, incoming);
                                BatchOperationStatus::Updated
                            }
                        }
                    } else {
                        records.insert(identity, incoming);
                        BatchOperationStatus::Accepted
                    }
                }
            };
            results.push(BatchOperationResult {
                operation_index,
                data_type,
                source_record_id,
                status,
            });
        }

        state.records = records;
        state.tombstones = tombstones;
        Ok(results)
    }
}

#[async_trait]
impl HealthDataReadRepository for InMemoryHealthDataRepository {
    async fn query(
        &self,
        _query: HealthDataQuery,
    ) -> Result<HealthDataQueryResult, ProcessBatchError> {
        Ok(HealthDataQueryResult {
            teacher_email: _query
                .teacher_id
                .map(|_| "teacher@example.test".to_string()),
            items: Vec::new(),
        })
    }
}

fn compare_versions(
    incoming: &HealthDataRecord,
    existing: &HealthDataRecord,
) -> std::cmp::Ordering {
    match incoming.source {
        HealthDataSource::HealthConnect => incoming
            .source_modified_at
            .expect("Health Connect records require source_modified_at")
            .cmp(
                &existing
                    .source_modified_at
                    .expect("Health Connect records require source_modified_at"),
            ),
        HealthDataSource::AppleHealth => std::cmp::Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::json;

    use super::*;
    use crate::domain::health::{
        HealthDataRecord, HealthRecordData, NewHealthDataRecord, RecordingMethod, StepsRecord,
    };

    fn timestamp(minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 8, 26, 14, minute, 0).unwrap()
    }

    fn record(teacher_id: Uuid, id: &str, modified_minute: u32, count: i64) -> HealthDataRecord {
        HealthDataRecord::new(
            NewHealthDataRecord {
                id: Uuid::new_v4(),
                teacher_id,
                source: HealthDataSource::HealthConnect,
                source_record_id: id.to_string(),
                source_modified_at: Some(timestamp(modified_minute)),
                source_sync_identifier: None,
                source_sync_version: None,
                client_record_id: None,
                client_record_version: None,
                start_at: timestamp(0),
                end_at: timestamp(5),
                start_zone_offset_seconds: None,
                end_zone_offset_seconds: None,
                data_origin: "test.origin".to_string(),
                recording_method: RecordingMethod::Unknown,
                device: None,
                metadata_json: json!({}),
                raw_payload_json: json!({"count": count}),
                data: HealthRecordData::Steps(StepsRecord {
                    count: count.into(),
                }),
            },
            timestamp(20),
        )
        .unwrap()
    }

    fn apple_record(teacher_id: Uuid, id: &str, count: i64) -> HealthDataRecord {
        HealthDataRecord::new(
            NewHealthDataRecord {
                id: Uuid::new_v4(),
                teacher_id,
                source: HealthDataSource::AppleHealth,
                source_record_id: id.to_string(),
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
                raw_payload_json: json!({"value": count}),
                data: HealthRecordData::Steps(StepsRecord {
                    count: count.into(),
                }),
            },
            timestamp(20),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn rejects_empty_and_oversized_batches() {
        let use_case = ProcessHealthDataBatch::new(InMemoryHealthDataRepository::default());
        assert_eq!(
            use_case
                .execute(ProcessBatchRequest { operations: vec![] })
                .await,
            Err(ProcessBatchError::EmptyBatch)
        );
        let teacher_id = Uuid::new_v4();
        let operations = (0..=MAX_BATCH_OPERATIONS)
            .map(|index| BatchOperation::Upsert(record(teacher_id, &index.to_string(), 10, 1)))
            .collect();
        assert_eq!(
            use_case.execute(ProcessBatchRequest { operations }).await,
            Err(ProcessBatchError::BatchLimitExceeded {
                max: MAX_BATCH_OPERATIONS
            })
        );
    }

    #[tokio::test]
    async fn handles_duplicates_newer_versions_and_stale_versions() {
        let repository = InMemoryHealthDataRepository::default();
        let teacher_id = Uuid::new_v4();
        let original = record(teacher_id, "steps-1", 10, 10);
        let identity = HealthRecordIdentity::from(&original);
        let statuses = repository
            .process_batch(vec![
                BatchOperation::Upsert(original.clone()),
                BatchOperation::Upsert(original),
                BatchOperation::Upsert(record(teacher_id, "steps-1", 11, 20)),
                BatchOperation::Upsert(record(teacher_id, "steps-1", 9, 5)),
            ])
            .await
            .unwrap()
            .into_iter()
            .map(|result| result.status)
            .collect::<Vec<_>>();
        assert_eq!(
            statuses,
            vec![
                BatchOperationStatus::Accepted,
                BatchOperationStatus::Ignored,
                BatchOperationStatus::Updated,
                BatchOperationStatus::Ignored
            ]
        );
        assert_eq!(
            repository.record(&identity).unwrap().data,
            HealthRecordData::Steps(StepsRecord { count: 20.into() })
        );
    }

    #[tokio::test]
    async fn rolls_back_the_complete_batch_on_version_conflict() {
        let repository = InMemoryHealthDataRepository::default();
        let teacher_id = Uuid::new_v4();
        let original = record(teacher_id, "steps-1", 10, 10);
        repository
            .process_batch(vec![BatchOperation::Upsert(original.clone())])
            .await
            .unwrap();
        let second_identity = HealthRecordIdentity::from(&record(teacher_id, "steps-2", 10, 1));
        let result = repository
            .process_batch(vec![
                BatchOperation::Upsert(record(teacher_id, "steps-2", 10, 1)),
                BatchOperation::Upsert(record(teacher_id, "steps-1", 10, 99)),
            ])
            .await;
        assert!(matches!(
            result,
            Err(ProcessBatchError::VersionConflict {
                operation_index: 1,
                ..
            })
        ));
        assert!(repository.record(&second_identity).is_none());
        assert_eq!(
            repository
                .record(&HealthRecordIdentity::from(&original))
                .unwrap()
                .raw_payload_json,
            json!({"count": 10})
        );
    }

    #[tokio::test]
    async fn deletion_is_idempotent_and_tombstone_blocks_stale_upsert() {
        let repository = InMemoryHealthDataRepository::default();
        let teacher_id = Uuid::new_v4();
        let deletion = DeleteHealthData {
            teacher_id,
            source: HealthDataSource::HealthConnect,
            data_type: HealthDataType::Steps,
            source_record_id: "steps-1".to_string(),
            deleted_at: timestamp(20),
        };
        let statuses = repository
            .process_batch(vec![
                BatchOperation::Delete(deletion.clone()),
                BatchOperation::Delete(deletion),
                BatchOperation::Upsert(record(teacher_id, "steps-1", 10, 1)),
            ])
            .await
            .unwrap()
            .into_iter()
            .map(|result| result.status)
            .collect::<Vec<_>>();
        assert_eq!(
            statuses,
            vec![
                BatchOperationStatus::Deleted,
                BatchOperationStatus::Ignored,
                BatchOperationStatus::Ignored
            ]
        );
    }

    #[tokio::test]
    async fn isolates_the_same_source_id_between_health_ecosystems() {
        let repository = InMemoryHealthDataRepository::default();
        let teacher_id = Uuid::new_v4();
        let health_connect = record(teacher_id, "shared-id", 10, 10);
        let apple_health = apple_record(teacher_id, "shared-id", 20);

        let results = repository
            .process_batch(vec![
                BatchOperation::Upsert(health_connect),
                BatchOperation::Upsert(apple_health),
            ])
            .await
            .unwrap();

        assert!(results
            .iter()
            .all(|result| result.status == BatchOperationStatus::Accepted));
    }

    #[tokio::test]
    async fn apple_health_uuid_is_immutable_and_tombstone_is_source_scoped() {
        let repository = InMemoryHealthDataRepository::default();
        let teacher_id = Uuid::new_v4();
        let original = apple_record(teacher_id, "apple-id", 10);
        repository
            .process_batch(vec![BatchOperation::Upsert(original.clone())])
            .await
            .unwrap();

        assert_eq!(
            repository
                .process_batch(vec![BatchOperation::Upsert(original)])
                .await
                .unwrap()[0]
                .status,
            BatchOperationStatus::Ignored
        );
        assert!(matches!(
            repository
                .process_batch(vec![BatchOperation::Upsert(apple_record(
                    teacher_id, "apple-id", 11
                ))])
                .await,
            Err(ProcessBatchError::VersionConflict { .. })
        ));

        let deletion = DeleteHealthData {
            teacher_id,
            source: HealthDataSource::AppleHealth,
            data_type: HealthDataType::Steps,
            source_record_id: "apple-id".to_string(),
            deleted_at: timestamp(20),
        };
        repository
            .process_batch(vec![BatchOperation::Delete(deletion)])
            .await
            .unwrap();
        assert_eq!(
            repository
                .process_batch(vec![BatchOperation::Upsert(apple_record(
                    teacher_id, "apple-id", 10
                ))])
                .await
                .unwrap()[0]
                .status,
            BatchOperationStatus::Ignored
        );
    }
}
