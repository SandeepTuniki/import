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
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Pattern;
import org.datacommons.export.SnapshotSummary.TableEntry;
import org.datacommons.export.TableExportSummary.ShardEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Validates exported Avro tables in GCS, loads them in parallel into a timestamped BigQuery dataset
 * with exact row-count parity, updates {@code <prefix>_latest} views, and writes {@code
 * _SNAPSHOT_SUMMARY.json}.
 */
public final class BigQuerySnapshotLoader {

  private static final Logger LOG = LoggerFactory.getLogger(BigQuerySnapshotLoader.class);

  public static final String DEFAULT_BQ_LOCATION = "US";
  static final int MAX_CONCURRENT_LOADS = 8;
  static final int MAX_SOURCE_URIS_PER_LOAD_JOB = 10_000;
  private static final Pattern PROJECT_ID_PATTERN =
      Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:-]*$");
  private static final Pattern IDENTIFIER_PATTERN = Pattern.compile("^[A-Za-z0-9_]+$");

  /** Minimal GCS boundary for listing table directories, checking markers, and JSON I/O. */
  public interface SnapshotStorageClient {
    List<String> listSubdirectories(String gcsPrefix);

    boolean exists(String gcsUri);

    String readUtf8(String gcsUri) throws IOException;

    void writeUtf8(String gcsUri, String contentType, String content) throws IOException;
  }

  /** Minimal BigQuery boundary for datasets, Avro load jobs, row counts, and views. */
  public interface BigQueryClient {
    void ensureDataset(String projectId, String datasetId, String location);

    LoadResult loadAvroTable(
        String projectId, String datasetId, String tableName, String location, List<String> uris)
        throws InterruptedException;

    long getTableRowCount(String projectId, String datasetId, String tableName);

    void createOrReplaceView(
        String projectId, String datasetId, String viewName, String standardSqlQuery);
  }

  /** Outcome returned by a single BigQuery Avro load (or chunked load sequence). */
  public record LoadResult(long outputRows, long badRecords, String jobId) {}

  /** Loader configuration for one snapshot publication run. */
  public record Config(
      String srcGcsPrefix,
      String snapshotId,
      String destBqProjectId,
      String destBqDatasetPrefix,
      String destBqLocation,
      List<String> explicitTables,
      boolean skipBqLoad,
      boolean skipPublish) {

    public Config {
      srcGcsPrefix = stripTrailingSlashes(requireNonBlank("srcGcsPrefix", srcGcsPrefix));
      parseGcsUri(srcGcsPrefix, false);
      snapshotId = requireMatch("snapshotId", snapshotId, IDENTIFIER_PATTERN);
      destBqLocation =
          (destBqLocation == null || destBqLocation.isBlank())
              ? DEFAULT_BQ_LOCATION
              : destBqLocation.trim();
      explicitTables = explicitTables == null ? List.of() : List.copyOf(explicitTables);
      if (!skipBqLoad) {
        destBqProjectId = requireMatch("destBqProjectId", destBqProjectId, PROJECT_ID_PATTERN);
        destBqDatasetPrefix =
            requireMatch("destBqDatasetPrefix", destBqDatasetPrefix, IDENTIFIER_PATTERN);
      } else {
        destBqProjectId =
            (destBqProjectId == null || destBqProjectId.isBlank()) ? null : destBqProjectId.trim();
        destBqDatasetPrefix =
            (destBqDatasetPrefix == null || destBqDatasetPrefix.isBlank())
                ? null
                : destBqDatasetPrefix.trim();
      }
    }
  }

  private final SnapshotStorageClient storageClient;
  private final BigQueryClient bigQueryClient;

  public BigQuerySnapshotLoader(
      SnapshotStorageClient storageClient, BigQueryClient bigQueryClient) {
    this.storageClient = Objects.requireNonNull(storageClient, "storageClient");
    this.bigQueryClient = bigQueryClient;
  }

  /** Validates exported GCS tables, loads them into BigQuery, and publishes views and summary. */
  public SnapshotSummary loadAndPublish(Config config) throws IOException, InterruptedException {
    Objects.requireNonNull(config, "config");
    if (!config.skipBqLoad()) {
      Objects.requireNonNull(bigQueryClient, "bigQueryClient is required unless --skipBqLoad");
    }

    List<TableExportSummary> summaries = discoverAndValidateExports(config);
    String snapshotTimeUtc =
        SpannerExporterMain.canonicalizeSnapshotTime(summaries.get(0).snapshotTimeUtc());

    String snapshotDataset = null;
    if (!config.skipBqLoad()) {
      snapshotDataset =
          requireMatch(
              "destBqDataset",
              config.destBqDatasetPrefix() + "_" + config.snapshotId(),
              IDENTIFIER_PATTERN);
      bigQueryClient.ensureDataset(
          config.destBqProjectId(), snapshotDataset, config.destBqLocation());
      loadAndVerifyTablesInParallel(config, snapshotDataset, summaries);
    }

    String latestDataset = null;
    if (!config.skipPublish() && !config.skipBqLoad()) {
      latestDataset =
          requireMatch(
              "destBqLatestDataset", config.destBqDatasetPrefix() + "_latest", IDENTIFIER_PATTERN);
      bigQueryClient.ensureDataset(
          config.destBqProjectId(), latestDataset, config.destBqLocation());
      for (TableExportSummary summary : summaries) {
        String viewSql =
            buildViewSql(config.destBqProjectId(), snapshotDataset, summary.tableName());
        bigQueryClient.createOrReplaceView(
            config.destBqProjectId(), latestDataset, summary.tableName(), viewSql);
      }
      LOG.info(
          "Updated {} views in {}.{}", summaries.size(), config.destBqProjectId(), latestDataset);
    }

    String bqDataset = snapshotDataset;
    String bqLatest = latestDataset;
    List<TableEntry> entries =
        summaries.stream()
            .map(
                s ->
                    new TableEntry(
                        s.tableName(),
                        s.rowCount(),
                        s.shardCount(),
                        s.totalBytes(),
                        s.avroSchemaSha256(),
                        bqDataset != null
                            ? config.destBqProjectId() + "." + bqDataset + "." + s.tableName()
                            : null,
                        bqLatest != null
                            ? config.destBqProjectId() + "." + bqLatest + "." + s.tableName()
                            : null))
            .toList();

    SnapshotSummary snapshotSummary =
        new SnapshotSummary(
            SnapshotSummary.SUMMARY_VERSION,
            config.snapshotId(),
            snapshotTimeUtc,
            config.skipBqLoad() ? null : config.destBqProjectId(),
            bqDataset,
            bqLatest,
            config.skipBqLoad() ? null : config.destBqLocation(),
            summaries.stream().mapToLong(TableExportSummary::rowCount).sum(),
            summaries.stream().mapToLong(TableExportSummary::totalBytes).sum(),
            entries.size(),
            entries);

    if (!config.skipPublish()) {
      String summaryUri = config.srcGcsPrefix() + "/" + SnapshotSummary.SUMMARY_FILENAME;
      storageClient.writeUtf8(summaryUri, "application/json", snapshotSummary.toJson() + "\n");
      LOG.info("Wrote snapshot summary receipt to {}", summaryUri);
    }
    return snapshotSummary;
  }

  private List<TableExportSummary> discoverAndValidateExports(Config config) throws IOException {
    List<String> tableNames =
        config.explicitTables().isEmpty()
            ? storageClient.listSubdirectories(config.srcGcsPrefix() + "/tables/")
            : config.explicitTables().stream()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .distinct()
                .toList();
    if (tableNames.isEmpty()) {
      throw new IllegalStateException(
          "No exported tables found under " + config.srcGcsPrefix() + "/tables/");
    }

    List<TableExportSummary> summaries = new ArrayList<>(tableNames.size());
    String expectedTimestampUtc = null;
    String firstTable = null;
    for (String tableName : tableNames) {
      requireMatch("tableName", tableName, IDENTIFIER_PATTERN);
      String tableDir = ReadAndWriteShardFn.formatTableDir(config.srcGcsPrefix(), tableName);
      String successUri = tableDir + "/" + TableExportSummary.SUCCESS_FILENAME;
      String summaryUri = tableDir + "/" + TableExportSummary.SUMMARY_FILENAME;
      if (!storageClient.exists(successUri)) {
        throw new IllegalStateException(
            "Missing _SUCCESS marker for " + tableName + ": " + successUri);
      }
      if (!storageClient.exists(summaryUri)) {
        throw new IllegalStateException(
            "Missing "
                + TableExportSummary.SUMMARY_FILENAME
                + " for "
                + tableName
                + ": "
                + summaryUri);
      }
      TableExportSummary summary = TableExportSummary.parse(storageClient.readUtf8(summaryUri));
      if (!tableName.equals(summary.tableName())) {
        throw new IllegalStateException(
            "table_name mismatch at "
                + summaryUri
                + ": expected "
                + tableName
                + ", got "
                + summary.tableName());
      }
      if (summary.shards() == null
          || summary.shards().isEmpty()
          || summary.shards().stream().anyMatch(s -> s.uri() == null || s.uri().isBlank())) {
        throw new IllegalStateException("Invalid or empty shards list for table " + tableName);
      }
      if (summary.shardCount() != summary.shards().size()) {
        throw new IllegalStateException(
            "Export summary shard_count mismatch for "
                + tableName
                + ": shard_count="
                + summary.shardCount()
                + ", shards.size()="
                + summary.shards().size());
      }
      long shardRowSum = summary.shards().stream().mapToLong(ShardEntry::rowCount).sum();
      if (shardRowSum != summary.rowCount()) {
        throw new IllegalStateException(
            "Export summary row_count mismatch for "
                + tableName
                + ": row_count="
                + summary.rowCount()
                + ", sum(shards.row_count)="
                + shardRowSum);
      }
      String canonicalTs = SpannerExporterMain.canonicalizeSnapshotTime(summary.snapshotTimeUtc());
      if (expectedTimestampUtc == null) {
        expectedTimestampUtc = canonicalTs;
        firstTable = tableName;
      } else if (!expectedTimestampUtc.equals(canonicalTs)) {
        throw new IllegalStateException(
            "Inconsistent snapshot_time_utc: "
                + firstTable
                + "="
                + expectedTimestampUtc
                + ", "
                + tableName
                + "="
                + canonicalTs);
      }
      summaries.add(summary);
    }
    return summaries;
  }

  private void loadAndVerifyTablesInParallel(
      Config config, String snapshotDataset, List<TableExportSummary> summaries)
      throws InterruptedException {
    ExecutorService executor =
        Executors.newFixedThreadPool(Math.min(summaries.size(), MAX_CONCURRENT_LOADS));
    List<Future<Void>> futures = new ArrayList<>(summaries.size());
    try {
      for (TableExportSummary summary : summaries) {
        futures.add(
            executor.submit(
                () -> {
                  loadAndVerifySingleTable(config, snapshotDataset, summary);
                  return null;
                }));
      }
      Throwable firstFailure = null;
      for (Future<Void> future : futures) {
        try {
          future.get();
        } catch (ExecutionException e) {
          Throwable cause = e.getCause() != null ? e.getCause() : e;
          if (firstFailure == null) {
            firstFailure = cause;
          } else {
            firstFailure.addSuppressed(cause);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw e;
        }
      }
      if (firstFailure != null) {
        if (firstFailure instanceof InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw interrupted;
        }
        if (firstFailure instanceof RuntimeException runtime) throw runtime;
        if (firstFailure instanceof Error error) throw error;
        throw new IllegalStateException("BigQuery snapshot load failed", firstFailure);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  private void loadAndVerifySingleTable(
      Config config, String snapshotDataset, TableExportSummary summary)
      throws InterruptedException {
    List<String> shardUris = summary.shards().stream().map(ShardEntry::uri).toList();
    LoadResult result =
        bigQueryClient.loadAvroTable(
            config.destBqProjectId(),
            snapshotDataset,
            summary.tableName(),
            config.destBqLocation(),
            shardUris);
    if (result.badRecords() != 0L) {
      throw new IllegalStateException(
          "BigQuery load for "
              + summary.tableName()
              + " reported "
              + result.badRecords()
              + " bad records (jobId="
              + result.jobId()
              + ")");
    }
    long actualRows =
        bigQueryClient.getTableRowCount(
            config.destBqProjectId(), snapshotDataset, summary.tableName());
    if (actualRows != summary.rowCount()) {
      throw new IllegalStateException(
          "BigQuery row count mismatch for "
              + summary.tableName()
              + ": expected "
              + summary.rowCount()
              + ", found "
              + actualRows);
    }
    LOG.info(
        "Loaded {}.{}.{} ({} rows, {} shards, jobId={})",
        config.destBqProjectId(),
        snapshotDataset,
        summary.tableName(),
        actualRows,
        shardUris.size(),
        result.jobId());
  }

  static String buildViewSql(String destBqProjectId, String snapshotDataset, String tableName) {
    requireMatch("destBqProjectId", destBqProjectId, PROJECT_ID_PATTERN);
    requireMatch("snapshotDataset", snapshotDataset, IDENTIFIER_PATTERN);
    requireMatch("tableName", tableName, IDENTIFIER_PATTERN);
    return "SELECT * FROM `" + destBqProjectId + "." + snapshotDataset + "." + tableName + "`";
  }

  static BlobId parseGcsUri(String gcsUri, boolean requireObjectName) {
    if (gcsUri == null || !gcsUri.startsWith("gs://")) {
      throw new IllegalArgumentException("Invalid GCS URI: " + gcsUri);
    }
    String rest = gcsUri.substring("gs://".length());
    int slash = rest.indexOf('/');
    String bucket = slash < 0 ? rest : rest.substring(0, slash);
    String object = slash < 0 ? "" : rest.substring(slash + 1);
    if (bucket.isBlank() || (requireObjectName && object.isBlank())) {
      throw new IllegalArgumentException("Incomplete GCS URI: " + gcsUri);
    }
    return BlobId.of(bucket, object);
  }

  private static String stripTrailingSlashes(String value) {
    String s = value.trim();
    while (s.endsWith("/")) s = s.substring(0, s.length() - 1);
    return s;
  }

  private static String requireNonBlank(String field, String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(field + " must not be blank");
    }
    return value.trim();
  }

  private static String requireMatch(String field, String value, Pattern pattern) {
    String trimmed = requireNonBlank(field, value);
    if (!pattern.matcher(trimmed).matches()) {
      throw new IllegalArgumentException("Invalid " + field + ": '" + trimmed + "'");
    }
    return trimmed;
  }

  /** Production {@link SnapshotStorageClient} backed by Google Cloud Storage. */
  public static final class GcsSnapshotStorageClient implements SnapshotStorageClient {
    private final Storage storage;

    public GcsSnapshotStorageClient(Storage storage) {
      this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public List<String> listSubdirectories(String gcsPrefix) {
      BlobId parsed = parseGcsUri(gcsPrefix, false);
      String prefix = parsed.getName();
      if (!prefix.isEmpty() && !prefix.endsWith("/")) prefix += "/";
      Set<String> dirs = new TreeSet<>();
      for (Blob blob :
          storage
              .list(
                  parsed.getBucket(),
                  Storage.BlobListOption.prefix(prefix),
                  Storage.BlobListOption.currentDirectory())
              .iterateAll()) {
        if (blob.isDirectory() && blob.getName().startsWith(prefix)) {
          String relative = stripTrailingSlashes(blob.getName().substring(prefix.length()));
          if (!relative.isEmpty()) dirs.add(relative);
        }
      }
      return List.copyOf(dirs);
    }

    @Override
    public boolean exists(String gcsUri) {
      return storage.get(parseGcsUri(gcsUri, true)) != null;
    }

    @Override
    public String readUtf8(String gcsUri) {
      return new String(storage.readAllBytes(parseGcsUri(gcsUri, true)), StandardCharsets.UTF_8);
    }

    @Override
    public void writeUtf8(String gcsUri, String contentType, String content) {
      BlobInfo info =
          BlobInfo.newBuilder(parseGcsUri(gcsUri, true)).setContentType(contentType).build();
      storage.create(info, content.getBytes(StandardCharsets.UTF_8));
    }
  }

  /** Production {@link BigQueryClient} backed by Google Cloud BigQuery. */
  public static final class RealBigQueryClient implements BigQueryClient {
    private final BigQuery bigQuery;

    public RealBigQueryClient(BigQuery bigQuery) {
      this.bigQuery = Objects.requireNonNull(bigQuery, "bigQuery");
    }

    @Override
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
        if (e.getCode() != 409) throw e;
        Dataset raced = bigQuery.getDataset(id);
        if (raced != null) {
          verifyDatasetLocation(raced, projectId, datasetId, location);
        }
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

    @Override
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

      for (int start = 0; start < uris.size(); start += MAX_SOURCE_URIS_PER_LOAD_JOB) {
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
        Job done = bigQuery.create(JobInfo.newBuilder(config).setJobId(jobId).build()).waitFor();
        if (done == null || (done.getStatus() != null && done.getStatus().getError() != null)) {
          throw new IllegalStateException(
              "BigQuery load failed for "
                  + tableName
                  + ": "
                  + (done == null ? "job disappeared" : done.getStatus().getError()));
        }
        JobStatistics.LoadStatistics stats = done.getStatistics();
        totalOutputRows +=
            stats != null && stats.getOutputRows() != null ? stats.getOutputRows() : 0L;
        totalBadRecords +=
            stats != null && stats.getBadRecords() != null ? stats.getBadRecords() : 0L;
        if (done.getJobId() != null && done.getJobId().getJob() != null) {
          jobIds.add(done.getJobId().getJob());
        }
      }
      return new LoadResult(totalOutputRows, totalBadRecords, String.join(",", jobIds));
    }

    @Override
    public long getTableRowCount(String projectId, String datasetId, String tableName) {
      Table table = bigQuery.getTable(TableId.of(projectId, datasetId, tableName));
      if (table == null || table.getNumRows() == null) {
        throw new IllegalStateException(
            "BigQuery table or numRows missing for "
                + projectId
                + "."
                + datasetId
                + "."
                + tableName);
      }
      return table.getNumRows().longValueExact();
    }

    @Override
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
  }
}
