use std::collections::BTreeSet;

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

const MAX_ZONE_OFFSET_SECONDS: i32 = 18 * 60 * 60;
const FUTURE_TOLERANCE_MINUTES: i64 = 5;
const MIN_HEART_RATE_BPM: Decimal = Decimal::ONE;
const MAX_HEART_RATE_BPM: Decimal = Decimal::from_parts(300, 0, 0, false, 0);
const MIN_STEPS_COUNT: Decimal = Decimal::ONE;
const MAX_STEPS_COUNT: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthDataType {
    HeartRate,
    Steps,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthDataSource {
    HealthConnect,
    AppleHealth,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthDataUnit {
    BeatsPerMinute,
    Count,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingMethod {
    Unknown,
    ActivelyRecorded,
    AutomaticallyRecorded,
    ManualEntry,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Device {
    pub manufacturer: Option<String>,
    pub model: Option<String>,
    pub device_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct HeartRateSample {
    pub occurred_at: DateTime<Utc>,
    pub beats_per_minute: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartRateRecord {
    pub samples: Vec<HeartRateSample>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepsRecord {
    pub count: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthRecordData {
    HeartRate(HeartRateRecord),
    Steps(StepsRecord),
}

impl HealthRecordData {
    pub fn data_type(&self) -> HealthDataType {
        match self {
            Self::HeartRate(_) => HealthDataType::HeartRate,
            Self::Steps(_) => HealthDataType::Steps,
        }
    }

    pub fn unit(&self) -> HealthDataUnit {
        match self {
            Self::HeartRate(_) => HealthDataUnit::BeatsPerMinute,
            Self::Steps(_) => HealthDataUnit::Count,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HealthDataRecord {
    pub id: Uuid,
    pub teacher_id: Uuid,
    pub source_record_id: String,
    pub source_modified_at: Option<DateTime<Utc>>,
    pub source_sync_identifier: Option<String>,
    pub source_sync_version: Option<i64>,
    pub client_record_id: Option<String>,
    pub client_record_version: Option<i64>,
    pub start_at: DateTime<Utc>,
    pub end_at: DateTime<Utc>,
    pub start_zone_offset_seconds: Option<i32>,
    pub end_zone_offset_seconds: Option<i32>,
    pub source: HealthDataSource,
    pub data_origin: String,
    pub recording_method: RecordingMethod,
    pub device: Option<Device>,
    pub metadata_json: Value,
    pub raw_payload_json: Value,
    pub quality_flags: Vec<QualityFlag>,
    pub data: HealthRecordData,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewHealthDataRecord {
    pub id: Uuid,
    pub teacher_id: Uuid,
    pub source: HealthDataSource,
    pub source_record_id: String,
    pub source_modified_at: Option<DateTime<Utc>>,
    pub source_sync_identifier: Option<String>,
    pub source_sync_version: Option<i64>,
    pub client_record_id: Option<String>,
    pub client_record_version: Option<i64>,
    pub start_at: DateTime<Utc>,
    pub end_at: DateTime<Utc>,
    pub start_zone_offset_seconds: Option<i32>,
    pub end_zone_offset_seconds: Option<i32>,
    pub data_origin: String,
    pub recording_method: RecordingMethod,
    pub device: Option<Device>,
    pub metadata_json: Value,
    pub raw_payload_json: Value,
    pub data: HealthRecordData,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum QualityFlag {
    DuplicateSample,
    HeartRateOutsideHealthConnectRange,
    InvalidSourceInterval,
    InvalidZoneOffset,
    SampleOutsideRecordInterval,
    SamplesNotOrdered,
    StepsOutsideHealthConnectRange,
    TimestampInFuture,
}

impl QualityFlag {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DuplicateSample => "DUPLICATE_SAMPLE",
            Self::HeartRateOutsideHealthConnectRange => "HEART_RATE_OUTSIDE_HEALTH_CONNECT_RANGE",
            Self::InvalidSourceInterval => "INVALID_SOURCE_INTERVAL",
            Self::InvalidZoneOffset => "INVALID_ZONE_OFFSET",
            Self::SampleOutsideRecordInterval => "SAMPLE_OUTSIDE_RECORD_INTERVAL",
            Self::SamplesNotOrdered => "SAMPLES_NOT_ORDERED",
            Self::StepsOutsideHealthConnectRange => "STEPS_OUTSIDE_HEALTH_CONNECT_RANGE",
            Self::TimestampInFuture => "TIMESTAMP_IN_FUTURE",
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum HealthValidationError {
    #[error("source_record_id no puede estar vacío")]
    MissingSourceRecordId,
    #[error("data_origin no puede estar vacío")]
    MissingDataOrigin,
    #[error("source_modified_at es obligatorio para HEALTH_CONNECT")]
    MissingSourceModifiedAt,
    #[error("metadata_json debe ser un objeto JSON")]
    InvalidMetadata,
    #[error("raw_payload_json debe ser un objeto JSON")]
    InvalidRawPayload,
}

impl HealthDataRecord {
    pub fn new(
        candidate: NewHealthDataRecord,
        server_now: DateTime<Utc>,
    ) -> Result<Self, HealthValidationError> {
        if candidate.source_record_id.trim().is_empty() {
            return Err(HealthValidationError::MissingSourceRecordId);
        }
        if candidate.data_origin.trim().is_empty() {
            return Err(HealthValidationError::MissingDataOrigin);
        }
        if candidate.source == HealthDataSource::HealthConnect
            && candidate.source_modified_at.is_none()
        {
            return Err(HealthValidationError::MissingSourceModifiedAt);
        }
        if !candidate.metadata_json.is_object() {
            return Err(HealthValidationError::InvalidMetadata);
        }
        if !candidate.raw_payload_json.is_object() {
            return Err(HealthValidationError::InvalidRawPayload);
        }
        let quality_flags = calculate_quality_flags(&candidate, server_now);
        Ok(Self {
            id: candidate.id,
            teacher_id: candidate.teacher_id,
            source_record_id: candidate.source_record_id,
            source_modified_at: candidate.source_modified_at,
            source_sync_identifier: candidate.source_sync_identifier,
            source_sync_version: candidate.source_sync_version,
            client_record_id: candidate.client_record_id,
            client_record_version: candidate.client_record_version,
            start_at: candidate.start_at,
            end_at: candidate.end_at,
            start_zone_offset_seconds: candidate.start_zone_offset_seconds,
            end_zone_offset_seconds: candidate.end_zone_offset_seconds,
            source: candidate.source,
            data_origin: candidate.data_origin,
            recording_method: candidate.recording_method,
            device: candidate.device,
            metadata_json: candidate.metadata_json,
            raw_payload_json: candidate.raw_payload_json,
            quality_flags,
            data: candidate.data,
        })
    }

    pub fn data_type(&self) -> HealthDataType {
        self.data.data_type()
    }
    pub fn unit(&self) -> HealthDataUnit {
        self.data.unit()
    }
}

fn calculate_quality_flags(
    record: &NewHealthDataRecord,
    server_now: DateTime<Utc>,
) -> Vec<QualityFlag> {
    let mut flags = BTreeSet::new();
    let future_limit = server_now + Duration::minutes(FUTURE_TOLERANCE_MINUTES);
    let apple_heart_rate_instant = record.source == HealthDataSource::AppleHealth
        && matches!(record.data, HealthRecordData::HeartRate(_))
        && record.start_at == record.end_at;
    if record.start_at > record.end_at
        || (record.start_at == record.end_at && !apple_heart_rate_instant)
    {
        flags.insert(QualityFlag::InvalidSourceInterval);
    }
    if [
        record.start_zone_offset_seconds,
        record.end_zone_offset_seconds,
    ]
    .into_iter()
    .flatten()
    .any(|offset| !(-MAX_ZONE_OFFSET_SECONDS..=MAX_ZONE_OFFSET_SECONDS).contains(&offset))
    {
        flags.insert(QualityFlag::InvalidZoneOffset);
    }
    if record.start_at > future_limit
        || record.end_at > future_limit
        || record
            .source_modified_at
            .is_some_and(|modified_at| modified_at > future_limit)
    {
        flags.insert(QualityFlag::TimestampInFuture);
    }
    match &record.data {
        HealthRecordData::HeartRate(heart_rate) => {
            let mut previous_timestamp = None;
            let mut samples = BTreeSet::new();
            for sample in &heart_rate.samples {
                if !(MIN_HEART_RATE_BPM..=MAX_HEART_RATE_BPM).contains(&sample.beats_per_minute) {
                    flags.insert(QualityFlag::HeartRateOutsideHealthConnectRange);
                }
                if sample.occurred_at < record.start_at || sample.occurred_at > record.end_at {
                    flags.insert(QualityFlag::SampleOutsideRecordInterval);
                }
                if previous_timestamp.is_some_and(|previous| sample.occurred_at < previous) {
                    flags.insert(QualityFlag::SamplesNotOrdered);
                }
                if !samples.insert(sample.clone()) {
                    flags.insert(QualityFlag::DuplicateSample);
                }
                if sample.occurred_at > future_limit {
                    flags.insert(QualityFlag::TimestampInFuture);
                }
                previous_timestamp = Some(sample.occurred_at);
            }
        }
        HealthRecordData::Steps(steps) => {
            if !(MIN_STEPS_COUNT..=MAX_STEPS_COUNT).contains(&steps.count) {
                flags.insert(QualityFlag::StepsOutsideHealthConnectRange);
            }
        }
    }
    flags.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn timestamp(hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 8, 26, hour, minute, 0).unwrap()
    }

    fn base_record(data: HealthRecordData) -> NewHealthDataRecord {
        NewHealthDataRecord {
            id: Uuid::new_v4(),
            teacher_id: Uuid::new_v4(),
            source: HealthDataSource::HealthConnect,
            source_record_id: "hc-record-001".to_string(),
            source_modified_at: Some(timestamp(14, 10)),
            source_sync_identifier: None,
            source_sync_version: None,
            client_record_id: None,
            client_record_version: None,
            start_at: timestamp(14, 0),
            end_at: timestamp(14, 5),
            start_zone_offset_seconds: Some(-18_000),
            end_zone_offset_seconds: Some(-18_000),
            data_origin: "com.huami.watch.hmwatchmanager".to_string(),
            recording_method: RecordingMethod::AutomaticallyRecorded,
            device: None,
            metadata_json: json!({}),
            raw_payload_json: json!({"health_connect_record_id": "hc-record-001"}),
            data,
        }
    }

    #[test]
    fn derives_type_source_and_unit_from_heart_rate_data() {
        let record = HealthDataRecord::new(
            base_record(HealthRecordData::HeartRate(HeartRateRecord {
                samples: vec![],
            })),
            timestamp(14, 10),
        )
        .unwrap();
        assert_eq!(record.data_type(), HealthDataType::HeartRate);
        assert_eq!(record.source, HealthDataSource::HealthConnect);
        assert_eq!(record.unit(), HealthDataUnit::BeatsPerMinute);
    }

    #[test]
    fn accepts_heart_rate_anomalies_and_returns_sorted_unique_flags() {
        let samples = vec![
            HeartRateSample {
                occurred_at: timestamp(14, 6),
                beats_per_minute: Decimal::NEGATIVE_ONE,
            },
            HeartRateSample {
                occurred_at: timestamp(13, 59),
                beats_per_minute: Decimal::from(80),
            },
            HeartRateSample {
                occurred_at: timestamp(13, 59),
                beats_per_minute: Decimal::from(80),
            },
        ];
        let mut candidate = base_record(HealthRecordData::HeartRate(HeartRateRecord { samples }));
        candidate.end_at = candidate.start_at;
        candidate.start_zone_offset_seconds = Some(64_801);
        let record = HealthDataRecord::new(candidate, timestamp(13, 50)).unwrap();
        assert_eq!(
            record.quality_flags,
            vec![
                QualityFlag::DuplicateSample,
                QualityFlag::HeartRateOutsideHealthConnectRange,
                QualityFlag::InvalidSourceInterval,
                QualityFlag::InvalidZoneOffset,
                QualityFlag::SampleOutsideRecordInterval,
                QualityFlag::SamplesNotOrdered,
                QualityFlag::TimestampInFuture,
            ]
        );
    }

    #[test]
    fn accepts_anomalous_steps_without_changing_the_original_value() {
        let mut candidate = base_record(HealthRecordData::Steps(StepsRecord {
            count: Decimal::from(-42),
        }));
        candidate.start_at = timestamp(14, 5);
        candidate.end_at = timestamp(14, 0);
        let record = HealthDataRecord::new(candidate, timestamp(14, 10)).unwrap();
        assert_eq!(
            record.quality_flags,
            vec![
                QualityFlag::InvalidSourceInterval,
                QualityFlag::StepsOutsideHealthConnectRange
            ]
        );
        assert_eq!(
            record.data,
            HealthRecordData::Steps(StepsRecord {
                count: Decimal::from(-42)
            })
        );
    }

    #[test]
    fn rejects_missing_external_identity() {
        let mut candidate = base_record(HealthRecordData::Steps(StepsRecord {
            count: Decimal::ONE,
        }));
        candidate.source_record_id = "  ".to_string();
        assert_eq!(
            HealthDataRecord::new(candidate, timestamp(14, 10)),
            Err(HealthValidationError::MissingSourceRecordId)
        );
    }

    #[test]
    fn rejects_values_that_are_not_json_objects() {
        let mut candidate = base_record(HealthRecordData::Steps(StepsRecord {
            count: Decimal::ONE,
        }));
        candidate.metadata_json = json!([]);
        assert_eq!(
            HealthDataRecord::new(candidate, timestamp(14, 10)),
            Err(HealthValidationError::InvalidMetadata)
        );
    }
}
