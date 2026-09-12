DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'health_data_records'
          AND column_name = 'health_connect_record_id'
    ) THEN
        ALTER TABLE health_data_records
            RENAME COLUMN health_connect_record_id TO source_record_id;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'health_data_records'
          AND column_name = 'health_connect_last_modified_at'
    ) THEN
        ALTER TABLE health_data_records
            RENAME COLUMN health_connect_last_modified_at TO source_modified_at;
    END IF;

    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'health_data_deletions'
          AND column_name = 'health_connect_record_id'
    ) THEN
        ALTER TABLE health_data_deletions
            RENAME COLUMN health_connect_record_id TO source_record_id;
    END IF;
END $$;

ALTER TABLE health_data_records
    ADD COLUMN IF NOT EXISTS source_sync_identifier TEXT NULL,
    ADD COLUMN IF NOT EXISTS source_sync_version BIGINT NULL;

ALTER TABLE health_data_records
    ALTER COLUMN source_modified_at DROP NOT NULL;

ALTER TABLE health_data_records
    DROP CONSTRAINT IF EXISTS uq_health_data_records_origin,
    DROP CONSTRAINT IF EXISTS health_data_records_source_check,
    DROP CONSTRAINT IF EXISTS chk_health_data_records_external_id,
    DROP CONSTRAINT IF EXISTS chk_health_data_records_source_id,
    DROP CONSTRAINT IF EXISTS uq_health_data_records_source_origin;

ALTER TABLE health_data_records
    ADD CONSTRAINT health_data_records_source_check
        CHECK (source IN ('HEALTH_CONNECT', 'APPLE_HEALTH')),
    ADD CONSTRAINT chk_health_data_records_source_id
        CHECK (BTRIM(source_record_id) <> ''),
    ADD CONSTRAINT uq_health_data_records_source_origin
        UNIQUE (teacher_id, source, data_type, source_record_id);

ALTER TABLE health_data_deletions
    ADD COLUMN IF NOT EXISTS source TEXT;

UPDATE health_data_deletions
SET source = 'HEALTH_CONNECT'
WHERE source IS NULL;

ALTER TABLE health_data_deletions
    ALTER COLUMN source SET NOT NULL,
    DROP CONSTRAINT IF EXISTS health_data_deletions_pkey,
    DROP CONSTRAINT IF EXISTS health_data_deletions_data_type_check,
    DROP CONSTRAINT IF EXISTS health_data_deletions_source_check,
    DROP CONSTRAINT IF EXISTS chk_health_data_deletions_external_id,
    DROP CONSTRAINT IF EXISTS chk_health_data_deletions_source_id;

ALTER TABLE health_data_deletions
    ADD CONSTRAINT health_data_deletions_data_type_check
        CHECK (data_type IN ('HEART_RATE', 'STEPS')),
    ADD CONSTRAINT health_data_deletions_source_check
        CHECK (source IN ('HEALTH_CONNECT', 'APPLE_HEALTH')),
    ADD CONSTRAINT chk_health_data_deletions_source_id
        CHECK (BTRIM(source_record_id) <> ''),
    ADD CONSTRAINT health_data_deletions_pkey
        PRIMARY KEY (teacher_id, source, data_type, source_record_id);

ALTER TABLE heart_rate_samples
    ALTER COLUMN beats_per_minute TYPE NUMERIC
    USING beats_per_minute::NUMERIC;

ALTER TABLE step_records
    ALTER COLUMN count TYPE NUMERIC
    USING count::NUMERIC;

DROP INDEX IF EXISTS idx_health_data_records_teacher_type_occurred;
DROP INDEX IF EXISTS idx_health_data_records_teacher_type_recorded;
DROP INDEX IF EXISTS idx_health_data_records_data_origin;
DROP INDEX IF EXISTS idx_health_data_records_teacher_source_type_occurred;
DROP INDEX IF EXISTS idx_health_data_records_teacher_source_type_recorded;
DROP INDEX IF EXISTS idx_health_data_records_source_data_origin;

CREATE INDEX idx_health_data_records_teacher_source_type_occurred
    ON health_data_records
       (teacher_id, source, data_type, start_at, source_record_id);

CREATE INDEX idx_health_data_records_teacher_source_type_recorded
    ON health_data_records
       (teacher_id, source, data_type, recorded_at, source_record_id);

CREATE INDEX idx_health_data_records_source_data_origin
    ON health_data_records (teacher_id, source, data_type, data_origin);
