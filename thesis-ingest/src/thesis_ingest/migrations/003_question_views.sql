-- Question-oriented views for bronze, silver, gold and ML readiness.

CREATE OR REPLACE VIEW catalog.v_processing_status AS
SELECT
    pr.dataset_id,
    pr.layer,
    pr.processing_version,
    pr.processing_run_id,
    pr.status,
    pr.started_at,
    pr.finished_at,
    pr.records_expected,
    pr.records_processed,
    pr.records_failed,
    CASE
        WHEN pr.records_expected = 0 THEN 0::double precision
        ELSE round((100.0 * pr.records_processed / pr.records_expected)::numeric, 2)::double precision
    END AS completion_pct
FROM catalog.processing_run pr;

CREATE OR REPLACE VIEW catalog.v_bronze_to_silver_lineage AS
SELECT
    s.dataset_id,
    s.source_record_id,
    sub.source_subject_id,
    s.bronze_uri,
    s.silver_uri,
    s.processing_version,
    s.status AS silver_status,
    s.quality_flags,
    s.metadata,
    s.processing_run_id,
    s.created_at
FROM catalog.silver_record s
LEFT JOIN catalog.subject sub ON sub.subject_pk = s.subject_pk;

CREATE OR REPLACE VIEW catalog.v_silver_to_gold_lineage AS
SELECT
    g.dataset_id,
    g.source_record_id,
    s.bronze_uri,
    g.silver_uri,
    g.gold_uri,
    s.processing_version AS silver_version,
    g.feature_version,
    g.split,
    g.labels,
    g.feature_schema,
    g.processing_run_id,
    g.created_at
FROM catalog.gold_artifact g
JOIN catalog.silver_record s
  ON s.dataset_id = g.dataset_id
 AND s.source_record_id = g.source_record_id
 AND s.silver_uri = g.silver_uri;

CREATE OR REPLACE VIEW catalog.v_bronze_needing_silver AS
SELECT
    r.dataset_id,
    r.source_record_id,
    s.source_subject_id,
    min(f.storage_uri) AS bronze_uri,
    count(f.file_pk) AS bronze_file_count
FROM catalog.record r
JOIN catalog.raw_file f ON f.record_pk = r.record_pk
LEFT JOIN catalog.subject s ON s.subject_pk = r.subject_pk
WHERE NOT EXISTS (
    SELECT 1
    FROM catalog.silver_record sr
    WHERE sr.dataset_id = r.dataset_id
      AND sr.source_record_id = r.source_record_id
      AND sr.status = 'complete'
)
GROUP BY r.dataset_id, r.source_record_id, s.source_subject_id;

CREATE OR REPLACE VIEW catalog.v_ml_ready_records AS
SELECT
    g.dataset_id,
    g.source_record_id,
    sub.source_subject_id,
    g.gold_uri,
    g.feature_version,
    g.split,
    g.labels,
    g.feature_schema,
    s.bronze_uri,
    s.silver_uri
FROM catalog.gold_artifact g
JOIN catalog.silver_record s
  ON s.dataset_id = g.dataset_id
 AND s.source_record_id = g.source_record_id
 AND s.silver_uri = g.silver_uri
LEFT JOIN catalog.subject sub ON sub.subject_pk = s.subject_pk
WHERE s.status = 'complete'
  AND g.split IS NOT NULL;

CREATE OR REPLACE VIEW catalog.v_quality_summary AS
SELECT
    qm.dataset_id,
    qm.layer,
    qm.metric_name,
    count(*) AS observations,
    count(*) FILTER (WHERE qm.metric_status = 'pass') AS passed,
    count(*) FILTER (WHERE qm.metric_status = 'fail') AS failed,
    avg(qm.metric_value) AS average_value,
    min(qm.metric_value) AS minimum_value,
    max(qm.metric_value) AS maximum_value
FROM catalog.quality_metric qm
GROUP BY qm.dataset_id, qm.layer, qm.metric_name;
