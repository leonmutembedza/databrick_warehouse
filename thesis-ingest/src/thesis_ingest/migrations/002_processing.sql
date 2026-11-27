-- Lineage and artifact catalog for incremental silver/gold processing.
CREATE TABLE catalog.processing_run (
    processing_run_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    layer text NOT NULL CHECK (layer IN ('silver', 'gold')),
    source_ingest_run_id uuid REFERENCES catalog.ingest_run(ingest_run_id),
    processing_version text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'succeeded', 'partial', 'failed')),
    records_expected integer NOT NULL DEFAULT 0,
    records_processed integer NOT NULL DEFAULT 0,
    records_failed integer NOT NULL DEFAULT 0,
    notes text
);

CREATE TABLE catalog.silver_record (
    silver_pk bigserial PRIMARY KEY,
    processing_run_id uuid NOT NULL REFERENCES catalog.processing_run(processing_run_id),
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    source_record_id text NOT NULL,
    subject_pk bigint REFERENCES catalog.subject(subject_pk),
    bronze_uri text NOT NULL,
    silver_uri text NOT NULL,
    processing_version text NOT NULL,
    status text NOT NULL CHECK (status IN ('complete', 'failed')),
    quality_flags jsonb NOT NULL DEFAULT '{}',
    metadata jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, source_record_id, processing_version)
);

CREATE TABLE catalog.gold_artifact (
    gold_pk bigserial PRIMARY KEY,
    processing_run_id uuid NOT NULL REFERENCES catalog.processing_run(processing_run_id),
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    source_record_id text NOT NULL,
    silver_uri text NOT NULL,
    gold_uri text NOT NULL,
    feature_version text NOT NULL,
    split text CHECK (split IN ('train', 'validation', 'test')),
    labels jsonb NOT NULL DEFAULT '{}',
    feature_schema jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, source_record_id, feature_version)
);

CREATE TABLE catalog.dataset_split (
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    source_subject_id text NOT NULL,
    split text NOT NULL CHECK (split IN ('train', 'validation', 'test')),
    split_version text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_id, source_subject_id, split_version)
);

CREATE TABLE catalog.quality_metric (
    metric_pk bigserial PRIMARY KEY,
    dataset_id text NOT NULL REFERENCES catalog.dataset(dataset_id),
    source_record_id text,
    layer text NOT NULL CHECK (layer IN ('silver', 'gold')),
    metric_name text NOT NULL,
    metric_value double precision,
    metric_status text,
    details jsonb NOT NULL DEFAULT '{}',
    processing_run_id uuid REFERENCES catalog.processing_run(processing_run_id),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_processing_run_dataset ON catalog.processing_run(dataset_id, layer);
CREATE INDEX idx_silver_dataset ON catalog.silver_record(dataset_id, source_record_id);
CREATE INDEX idx_gold_dataset ON catalog.gold_artifact(dataset_id, source_record_id);
