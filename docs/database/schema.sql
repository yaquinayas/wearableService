CREATE TABLE IF NOT EXISTS health_data_records (
    id UUID PRIMARY KEY,
    teacher_id UUID NOT NULL,
    data_type TEXT NOT NULL CHECK (data_type IN ('HEART_RATE', 'STEPS')),
    source_record_id TEXT NOT NULL,
    source_modified_at TIMESTAMPTZ NULL,
    source_sync_identifier TEXT NULL,
    source_sync_version BIGINT NULL,
    client_record_id TEXT NULL,
    client_record_version BIGINT NULL,
    start_at TIMESTAMPTZ NOT NULL,
    end_at TIMESTAMPTZ NOT NULL,
    start_zone_offset_seconds INTEGER NULL,
    end_zone_offset_seconds INTEGER NULL,
    source TEXT NOT NULL CHECK (source IN ('HEALTH_CONNECT', 'APPLE_HEALTH')),
    data_origin TEXT NOT NULL,
    recording_method TEXT NOT NULL CHECK (
        recording_method IN (
            'UNKNOWN',
            'ACTIVELY_RECORDED',
            'AUTOMATICALLY_RECORDED',
            'MANUAL_ENTRY'
        )
    ),
    device JSONB NULL,
    metadata_json JSONB NOT NULL,
    raw_payload_json JSONB NOT NULL,
    quality_flags TEXT[] NOT NULL DEFAULT '{}',
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_health_data_records_source_origin
        UNIQUE (teacher_id, source, data_type, source_record_id),
    CONSTRAINT chk_health_data_records_source_id
        CHECK (BTRIM(source_record_id) <> ''),
    CONSTRAINT chk_health_data_records_data_origin
        CHECK (BTRIM(data_origin) <> ''),
    CONSTRAINT chk_health_data_records_metadata_object
        CHECK (jsonb_typeof(metadata_json) = 'object'),
    CONSTRAINT chk_health_data_records_raw_payload_object
        CHECK (jsonb_typeof(raw_payload_json) = 'object')
);

CREATE TABLE IF NOT EXISTS heart_rate_samples (
    health_data_record_id UUID NOT NULL
        REFERENCES health_data_records(id) ON DELETE CASCADE,
    sample_index INTEGER NOT NULL CHECK (sample_index >= 0),
    occurred_at TIMESTAMPTZ NOT NULL,
    beats_per_minute NUMERIC NOT NULL,
    PRIMARY KEY (health_data_record_id, sample_index)
);

CREATE TABLE IF NOT EXISTS step_records (
    health_data_record_id UUID PRIMARY KEY
        REFERENCES health_data_records(id) ON DELETE CASCADE,
    count NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS health_data_deletions (
    teacher_id UUID NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('HEALTH_CONNECT', 'APPLE_HEALTH')),
    data_type TEXT NOT NULL CHECK (data_type IN ('HEART_RATE', 'STEPS')),
    source_record_id TEXT NOT NULL,
    deleted_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (teacher_id, source, data_type, source_record_id),
    CONSTRAINT chk_health_data_deletions_source_id
        CHECK (BTRIM(source_record_id) <> '')
);

CREATE INDEX IF NOT EXISTS idx_health_data_records_teacher_source_type_occurred
    ON health_data_records (teacher_id, source, data_type, start_at, source_record_id);

CREATE INDEX IF NOT EXISTS idx_health_data_records_teacher_source_type_recorded
    ON health_data_records (teacher_id, source, data_type, recorded_at, source_record_id);

CREATE INDEX IF NOT EXISTS idx_health_data_records_source_data_origin
    ON health_data_records (teacher_id, source, data_type, data_origin);

CREATE INDEX IF NOT EXISTS idx_heart_rate_samples_occurred
    ON heart_rate_samples (health_data_record_id, occurred_at);
