# Spanner KG snapshot export

Exports a consistent Cloud Spanner database snapshot to SNAPPY Avro in Google Cloud Storage (GCS) and publishes it to BigQuery.

## Overview

The pipeline runs as one Cloud Workflows execution ([kg-snapshot-workflow.yaml](workflow/kg-snapshot-workflow.yaml)) backed by a single container image built from [cloudbuild.yaml](cloudbuild.yaml):

1. **Overlap check:** Lists active executions of the same workflow and exits with `SKIPPED_CONCURRENT` if another execution is already running.
2. **Timestamp resolution:** Invokes the helper Cloud Run Job (`SnapshotHelperMain pick-time`), compares against `_LATEST_SNAPSHOT.json`, and exits with `NO_NEW_DATA` when no new `SUCCESS` ingestion completed.
3. **Three-tier Dataflow export:** Launches `SpannerExporterMain` Flex Template jobs sized per table class (`Observation`: 90 workers, `TimeSeries`: 32 workers, remaining tables: 16 workers; or one `custom` job with 32 workers when `tables` is set) using `n2-standard-4` private-IP workers. If any job fails or the 8-hour deadline expires, the workflow cancels all active sibling jobs before failing.
4. **Validation and publish:** Invokes the helper Cloud Run Job (`SnapshotHelperMain load-and-publish`) to verify `_SUCCESS` and `_TABLE_EXPORT_SUMMARY.json`, load Avro shards into `<DEST_BQ_DATASET_PREFIX>_<snapshot_id>`, update `<DEST_BQ_DATASET_PREFIX>_latest` views, write `_SNAPSHOT_SUMMARY.json`, and then update `_LATEST_SNAPSHOT.json`.

A single distroless Java 17 image powers both Dataflow and Cloud Run. Cloud Build only builds and smoke-checks the image; it never deploys live jobs or workflows automatically.

## Prerequisites and required APIs

Enable these APIs in `<PROJECT_ID>`:

- `artifactregistry.googleapis.com`
- `bigquery.googleapis.com`
- `cloudbuild.googleapis.com`
- `cloudscheduler.googleapis.com`
- `dataflow.googleapis.com`
- `logging.googleapis.com`
- `monitoring.googleapis.com`
- `run.googleapis.com`
- `spanner.googleapis.com`
- `storage.googleapis.com`
- `workflowexecutions.googleapis.com`
- `workflows.googleapis.com`

## Service accounts and IAM

Create four least-privilege service accounts in `<PROJECT_ID>`:

| Service account | Role | Scope | Purpose |
| --- | --- | --- | --- |
| `<WORKFLOW_SA>` | `roles/workflows.viewer` | Project `<PROJECT_ID>` | List active executions for overlap checks. |
| `<WORKFLOW_SA>` | `roles/run.jobsExecutorWithOverrides` | Cloud Run Job `<HELPER_JOB_NAME>` | Run `pick-time` and `load-and-publish` with container argument overrides. |
| `<WORKFLOW_SA>` | `roles/run.viewer` | Cloud Run Job `<HELPER_JOB_NAME>` | Poll Cloud Run Job executions to completion. |
| `<WORKFLOW_SA>` | `roles/dataflow.developer` | Project `<PROJECT_ID>` | Launch, poll, and cancel Dataflow jobs. |
| `<WORKFLOW_SA>` | `roles/iam.serviceAccountUser` | Service account `<WORKER_SA>` | Attach `<WORKER_SA>` to Dataflow jobs. |
| `<WORKFLOW_SA>` | `roles/storage.objectViewer` | Bucket `<SNAPSHOT_BUCKET>` | Read `_LATEST_SNAPSHOT.json` and per-run `pick.json`. |
| `<WORKFLOW_SA>` | `roles/logging.logWriter` | Project `<PROJECT_ID>` | Write workflow status and failure logs. |
| `<HELPER_SA>` | `roles/spanner.databaseReader` | Spanner DB `<SRC_SPANNER_DATABASE_ID>` | Query `IngestionLock`, `IngestionHistory`, and retention metadata. |
| `<HELPER_SA>` | `roles/storage.objectAdmin` | Bucket `<SNAPSHOT_BUCKET>` | Read export summaries and write `pick.json`, `_SNAPSHOT_SUMMARY.json`, and `_LATEST_SNAPSHOT.json`. |
| `<HELPER_SA>` | `roles/bigquery.jobUser` | Project `<DEST_BQ_PROJECT_ID>` | Submit BigQuery load jobs. |
| `<HELPER_SA>` | `roles/bigquery.dataEditor` | Project `<DEST_BQ_PROJECT_ID>` | Create timestamped datasets (`<prefix>_<snapshot_id>`) and update `<prefix>_latest` views dynamically. |
| `<WORKER_SA>` | `roles/dataflow.worker` | Project `<PROJECT_ID>` | Execute Dataflow worker tasks. |
| `<WORKER_SA>` | `roles/spanner.databaseReader` | Spanner DB `<SRC_SPANNER_DATABASE_ID>` | Read snapshot partitions from Cloud Spanner. |
| `<WORKER_SA>` | `roles/storage.objectAdmin` | Bucket `<SNAPSHOT_BUCKET>` | Write Avro shards, markers, summaries, and Dataflow temp files. |
| `<WORKER_SA>` | `roles/storage.objectViewer` | Bucket `<TEMPLATE_BUCKET>` | Read the Flex Template image/spec bucket if needed. |
| `<SCHEDULER_SA>` | `roles/workflows.invoker` | Workflow `<WORKFLOW_NAME>` | Trigger scheduled workflow executions. |

`roles/bigquery.dataEditor` must be granted at the `<DEST_BQ_PROJECT_ID>` project level (not only on an existing dataset) because each snapshot creates a brand-new timestamped dataset. Similarly, `roles/run.jobsExecutorWithOverrides` is required instead of `roles/run.invoker` because the workflow passes `--outputFile`, `--snapshotId`, and other CLI flags via `containerOverrides`, and `roles/run.viewer` is required so the Workflows connector can poll Cloud Run Job executions to completion.

## Storage and BigQuery setup

Create the snapshot bucket in the same region as Dataflow (or a compatible multi-region), configure retention rules, and disable soft delete on temp storage:

```bash
gcloud storage buckets create gs://<SNAPSHOT_BUCKET> \
  --project=<PROJECT_ID> \
  --location=<BUCKET_LOCATION> \
  --uniform-bucket-level-access \
  --soft-delete-duration=0s
```

To keep soft delete enabled on snapshot archives without paying soft-delete retention overhead on Dataflow temporary files, place `TEMP_LOCATION` in a dedicated temp bucket created with `--soft-delete-duration=0s`:

```bash
gcloud storage buckets create gs://<DATAFLOW_TMP_BUCKET> \
  --project=<PROJECT_ID> \
  --location=<BUCKET_LOCATION> \
  --uniform-bucket-level-access \
  --soft-delete-duration=0s
```

Apply a lifecycle rule on `<SNAPSHOT_BUCKET>` to expire ephemeral `_workflow_runs/` files and old snapshot directories according to your retention target:

```json
{
  "rule": [
    {
      "action": {"type": "Delete"},
      "condition": {"age": 14, "matchesPrefix": ["<BASE_PREFIX_PATH>/_workflow_runs/"]}
    },
    {
      "action": {"type": "Delete"},
      "condition": {"age": 30, "matchesPrefix": ["<BASE_PREFIX_PATH>/20"]}
    }
  ]
}
```

Apply the lifecycle file with:

```bash
gcloud storage buckets update gs://<SNAPSHOT_BUCKET> --lifecycle-file=lifecycle.json
```

BigQuery datasets are created automatically in `<DEST_BQ_LOCATION>` (default `US`). If your snapshot GCS bucket is single-region instead of `US`, set `DEST_BQ_LOCATION` to match the bucket region because BigQuery Avro loads require matching locations.

## Build and deploy

All deployment steps are manual.

1. Build the shaded JAR, Flex Template spec, container image, and run the Cloud Run reuse smoke check:

   ```bash
   gcloud builds submit \
     --project=<PROJECT_ID> \
     --config=pipeline/export/cloudbuild.yaml \
     --substitutions=_VERSION=<VERSION>,_TAG=<OPTIONAL_TAG>,_TEMPLATE_BUCKET=<TEMPLATE_BUCKET>,_IMAGE_GCR_PATH=<IMAGE_GCR_PATH> \
     .
   ```

2. Create or update the helper Cloud Run Job using the same image built in step 1:

   ```bash
   gcloud run jobs deploy <HELPER_JOB_NAME> \
     --project=<PROJECT_ID> \
     --region=<LOCATION> \
     --image=<IMAGE_GCR_PATH>:<VERSION> \
     --service-account=<HELPER_SA> \
     --command=/usr/local/bin/java \
     --args=-cp,/template/*,org.datacommons.export.SnapshotHelperMain,--help \
     --cpu=2 \
     --memory=4Gi \
     --task-timeout=14400s \
     --max-retries=0
   ```

3. Deploy the Cloud Workflow:

   ```bash
   gcloud workflows deploy <WORKFLOW_NAME> \
     --project=<PROJECT_ID> \
     --location=<LOCATION> \
     --service-account=<WORKFLOW_SA> \
     --source=pipeline/export/workflow/kg-snapshot-workflow.yaml \
     --set-env-vars="PROJECT_ID=<PROJECT_ID>,LOCATION=<LOCATION>,SRC_SPANNER_PROJECT_ID=<SRC_SPANNER_PROJECT_ID>,SRC_SPANNER_INSTANCE_ID=<SRC_SPANNER_INSTANCE_ID>,SRC_SPANNER_DATABASE_ID=<SRC_SPANNER_DATABASE_ID>,GCS_BASE_PREFIX=gs://<SNAPSHOT_BUCKET>/<BASE_PREFIX_PATH>,TEMP_LOCATION=gs://<DATAFLOW_TMP_BUCKET>/_dataflow_tmp,DEST_BQ_PROJECT_ID=<DEST_BQ_PROJECT_ID>,DEST_BQ_DATASET_PREFIX=<DEST_BQ_DATASET_PREFIX>,DEST_BQ_LOCATION=US,FLEX_TEMPLATE_GCS=gs://<TEMPLATE_BUCKET>/templates/flex/export/export-<VERSION>.json,WORKER_SERVICE_ACCOUNT=<WORKER_SA>,SUBNETWORK=<SUBNETWORK_URL>,HELPER_JOB_NAME=<HELPER_JOB_NAME>"
   ```

## Schedule

Trigger the workflow twice daily at 06:00 and 18:00 UTC:

```bash
gcloud scheduler jobs create http <SCHEDULER_JOB_NAME> \
  --project=<PROJECT_ID> \
  --location=<LOCATION> \
  --schedule="0 6,18 * * *" \
  --time-zone="UTC" \
  --uri="https://workflowexecutions.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/workflows/<WORKFLOW_NAME>/executions" \
  --http-method=POST \
  --message-body='{"argument":"{}"}' \
  --oauth-service-account-email=<SCHEDULER_SA>
```

## Monitoring and alerting

Configure three Cloud Monitoring alerts for production operations:

- **Workflow failure:** Alert when `workflows.googleapis.com/finished_execution_count` with `workflow_id="<WORKFLOW_NAME>"` and `status="FAILED"` is greater than 0 over 5 minutes.
- **Freshness dead-man's switch:** Track a log-based counter metric matching `jsonPayload.message` or `textPayload` containing `"Updated latest snapshot pointer at"` (or `Updated view`), or alert on absence of a `SUCCEEDED` workflow execution that does not return `NO_NEW_DATA` for more than 24–36 hours.
- **Stale pending ingestion:** Create log-based alerts on `SnapshotTimeResolver` messages from `<HELPER_JOB_NAME>`:
  - Warning when a log entry contains `"exceeds 24h warning"`.
  - Critical (workflow fails) when a log entry contains `"exceeds 48h ceiling"`.

## Manual runs

Pass optional JSON arguments to override workflow defaults:

| Arg | Type | Default | Behavior |
| --- | --- | --- | --- |
| `snapshotTime` | string | `""` | Explicit RFC3339 read timestamp override. |
| `force` | bool | `false` | Export even when no new `SUCCESS` ingestion exists. |
| `tables` | string | `""` | Comma-separated table subset (forces `skipPublish=true`). |
| `excludeTables` | string | `""` | Comma-separated tables to exclude (forces `skipPublish=true`). |
| `skipBqLoad` | bool | `false` | Validate GCS exports only; skip BigQuery load and views. |
| `skipPublish` | bool | `false` | Skip `_latest` views, summary receipt, and pointer update. |
| `pollIntervalSeconds` | int | `60` | Dataflow status polling interval in seconds. |
| `deadlineSeconds` | int | `28800` | Hard Dataflow polling deadline in seconds (8 hours). |

Common manual commands:

```bash
# Forced full snapshot using current Spanner state
gcloud workflows run <WORKFLOW_NAME> \
  --project=<PROJECT_ID> \
  --location=<LOCATION> \
  --data='{"force":true}'

# Partial test export (automatically forces skipPublish=true)
gcloud workflows run <WORKFLOW_NAME> \
  --project=<PROJECT_ID> \
  --location=<LOCATION> \
  --data='{"force":true,"tables":"Node,Edge","skipBqLoad":true}'

# Export at an explicit historical timestamp
gcloud workflows run <WORKFLOW_NAME> \
  --project=<PROJECT_ID> \
  --location=<LOCATION> \
  --data='{"snapshotTime":"2026-12-30T06:00:00Z"}'
```

To inspect CLI flags locally after packaging `pipeline/export`:

```bash
java -cp pipeline/export/target/export-bundled-0.1-SNAPSHOT.jar \
  org.datacommons.export.SnapshotHelperMain pick-time --help

java -cp pipeline/export/target/export-bundled-0.1-SNAPSHOT.jar \
  org.datacommons.export.SnapshotHelperMain load-and-publish --help
```
