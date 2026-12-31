// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.datacommons.export;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics;
import com.google.cloud.bigquery.LoadJobConfiguration;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.ViewDefinition;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Thin BigQuery client for snapshot dataset creation, chunked Avro loads, row counts, and views.
 */
public class BigQueryClient {

  private static final Logger LOG = LoggerFactory.getLogger(BigQueryClient.class);

  static final int MAX_SOURCE_URIS_PER_LOAD_JOB = 10_000;

  /** Outcome returned by a single BigQuery Avro load (or chunked load sequence). */
  public record LoadResult(long outputRows, long badRecords, String jobId) {}

  private final BigQuery bigQuery;

  public BigQueryClient(BigQuery bigQuery) {
    this.bigQuery = Objects.requireNonNull(bigQuery, "bigQuery");
  }

  /** Subclass constructor for in-memory test doubles. */
  protected BigQueryClient() {
    this.bigQuery = null;
  }

  public static BigQueryClient forProject(String projectId) {
    return new BigQueryClient(
        BigQueryOptions.newBuilder().setProjectId(projectId).build().getService());
  }

  public void ensureDataset(String projectId, String datasetId, String location) {
    DatasetId id = DatasetId.of(projectId, datasetId);
    Dataset existing = bigQuery.getDataset(id);
    if (existing != null) {
      verifyDatasetLocation(existing, projectId, datasetId, location);
      return;
    }
    try {
      bigQuery.create(DatasetInfo.newBuilder(id).setLocation(location).build());
    } catch (BigQueryException e) {
      if (e.getCode() != 409) {
        throw e;
      }
      Dataset raced = bigQuery.getDataset(id);
      if (raced != null) {
        verifyDatasetLocation(raced, projectId, datasetId, location);
      }
    }
  }

  public LoadResult loadAvroTable(
      String projectId, String datasetId, String tableName, String location, List<String> uris)
      throws InterruptedException {
    if (uris == null || uris.isEmpty()) {
      throw new IllegalArgumentException("sourceUris must not be empty for table " + tableName);
    }
    TableId dest = TableId.of(projectId, datasetId, tableName);
    long totalOutputRows = 0L;
    long totalBadRecords = 0L;
    List<String> jobIds = new ArrayList<>();

    int totalBatches =
        (uris.size() + MAX_SOURCE_URIS_PER_LOAD_JOB - 1) / MAX_SOURCE_URIS_PER_LOAD_JOB;
    for (int start = 0; start < uris.size(); start += MAX_SOURCE_URIS_PER_LOAD_JOB) {
      int batchNum = (start / MAX_SOURCE_URIS_PER_LOAD_JOB) + 1;
      List<String> batch =
          uris.subList(start, Math.min(start + MAX_SOURCE_URIS_PER_LOAD_JOB, uris.size()));
      JobInfo.WriteDisposition writeDisposition =
          start == 0
              ? JobInfo.WriteDisposition.WRITE_TRUNCATE
              : JobInfo.WriteDisposition.WRITE_APPEND;
      LoadJobConfiguration config =
          LoadJobConfiguration.newBuilder(dest, batch)
              .setFormatOptions(FormatOptions.avro())
              .setUseAvroLogicalTypes(true)
              .setCreateDisposition(JobInfo.CreateDisposition.CREATE_IF_NEEDED)
              .setWriteDisposition(writeDisposition)
              .build();
      JobId jobId =
          JobId.newBuilder().setProject(projectId).setLocation(location).setRandomJob().build();
      LOG.info(
          "Starting BigQuery load batch {}/{} for {}.{}.{} ({} URIs, jobId={})",
          batchNum,
          totalBatches,
          projectId,
          datasetId,
          tableName,
          batch.size(),
          jobId.getJob());
      Job done = bigQuery.create(JobInfo.newBuilder(config).setJobId(jobId).build()).waitFor();
      if (done == null || (done.getStatus() != null && done.getStatus().getError() != null)) {
        throw new IllegalStateException(
            "BigQuery load failed for "
                + tableName
                + ": "
                + (done == null ? "job disappeared" : done.getStatus().getError()));
      }
      JobStatistics.LoadStatistics stats = done.getStatistics();
      long batchOutputRows =
          stats != null && stats.getOutputRows() != null ? stats.getOutputRows() : 0L;
      long batchBadRecords =
          stats != null && stats.getBadRecords() != null ? stats.getBadRecords() : 0L;
      totalOutputRows += batchOutputRows;
      totalBadRecords += batchBadRecords;
      String completedJobId =
          done.getJobId() != null && done.getJobId().getJob() != null
              ? done.getJobId().getJob()
              : jobId.getJob();
      if (totalBatches > 1) {
        LOG.info(
            "Completed BigQuery load batch {}/{} for {}.{}.{} ({} rows, jobId={})",
            batchNum,
            totalBatches,
            projectId,
            datasetId,
            tableName,
            batchOutputRows,
            completedJobId);
      }
      if (done.getJobId() != null && done.getJobId().getJob() != null) {
        jobIds.add(done.getJobId().getJob());
      }
    }
    return new LoadResult(totalOutputRows, totalBadRecords, String.join(",", jobIds));
  }

  public long getTableRowCount(String projectId, String datasetId, String tableName) {
    Table table = bigQuery.getTable(TableId.of(projectId, datasetId, tableName));
    if (table == null || table.getNumRows() == null) {
      throw new IllegalStateException(
          "BigQuery table or numRows missing for " + projectId + "." + datasetId + "." + tableName);
    }
    return table.getNumRows().longValueExact();
  }

  public void createOrReplaceView(
      String projectId, String datasetId, String viewName, String standardSqlQuery) {
    TableId viewId = TableId.of(projectId, datasetId, viewName);
    TableInfo viewInfo =
        TableInfo.of(
            viewId, ViewDefinition.newBuilder(standardSqlQuery).setUseLegacySql(false).build());
    if (bigQuery.getTable(viewId) != null) {
      bigQuery.update(viewInfo);
    } else {
      bigQuery.create(viewInfo);
    }
  }

  private static void verifyDatasetLocation(
      Dataset dataset, String projectId, String datasetId, String expectedLocation) {
    if (dataset.getLocation() != null
        && !dataset.getLocation().equalsIgnoreCase(expectedLocation)) {
      throw new IllegalStateException(
          "Dataset "
              + projectId
              + "."
              + datasetId
              + " exists in "
              + dataset.getLocation()
              + ", expected "
              + expectedLocation);
    }
  }
}
