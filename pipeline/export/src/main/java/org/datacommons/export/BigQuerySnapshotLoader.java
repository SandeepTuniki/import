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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Pattern;
import org.datacommons.export.BigQueryClient.LoadResult;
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
  private static final Pattern PROJECT_ID_PATTERN =
      Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:-]*$");
  private static final Pattern IDENTIFIER_PATTERN = Pattern.compile("^[A-Za-z0-9_]+$");

  /** Loader configuration for one snapshot publication run. */
  public record Config(
      String srcGcsPrefix,
      String snapshotId,
      String destBqProjectId,
      String destBqDatasetPrefix,
      String destBqLocation,
      List<String> explicitTables,
      boolean skipBqLoad,
      boolean skipPublish,
      String latestPointerGcs) {

    public Config(
        String srcGcsPrefix,
        String snapshotId,
        String destBqProjectId,
        String destBqDatasetPrefix,
        String destBqLocation,
        List<String> explicitTables,
        boolean skipBqLoad,
        boolean skipPublish) {
      this(
          srcGcsPrefix,
          snapshotId,
          destBqProjectId,
          destBqDatasetPrefix,
          destBqLocation,
          explicitTables,
          skipBqLoad,
          skipPublish,
          null);
    }

    public Config {
      srcGcsPrefix = GcsClient.stripTrailingSlashes(requireNonBlank("srcGcsPrefix", srcGcsPrefix));
      GcsClient.validateGcsUri(srcGcsPrefix, false);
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
      if (latestPointerGcs == null || latestPointerGcs.isBlank()) {
        latestPointerGcs = null;
      } else {
        latestPointerGcs = latestPointerGcs.trim();
        GcsClient.validateGcsUri(latestPointerGcs, true);
      }
    }
  }

  /** Pointer JSON written after {@code _SNAPSHOT_SUMMARY.json} for workflow change detection. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record LatestSnapshotPointer(
      @JsonProperty("snapshot_id") String snapshotId,
      @JsonProperty("snapshot_time_utc") String snapshotTimeUtc,
      @JsonProperty("summary_uri") String summaryUri,
      @JsonProperty("bq_project_id") String bqProjectId,
      @JsonProperty("bq_dataset") String bqDataset,
      @JsonProperty("bq_latest_dataset") String bqLatestDataset,
      @JsonProperty("bq_location") String bqLocation) {

    public String toJson() throws IOException {
      return TableExportSummary.objectMapper().writeValueAsString(this);
    }

    public static LatestSnapshotPointer parse(String json) throws IOException {
      return TableExportSummary.objectMapper().readValue(json, LatestSnapshotPointer.class);
    }
  }

  private final GcsClient gcsClient;
  private final BigQueryClient bigQueryClient;

  public BigQuerySnapshotLoader(GcsClient gcsClient, BigQueryClient bigQueryClient) {
    this.gcsClient = Objects.requireNonNull(gcsClient, "gcsClient");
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
        LOG.info(
            "Updated view {}.{}.{} -> {}.{}",
            config.destBqProjectId(),
            latestDataset,
            summary.tableName(),
            snapshotDataset,
            summary.tableName());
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
      gcsClient.writeUtf8(summaryUri, "application/json", snapshotSummary.toJson() + "\n");
      LOG.info("Wrote snapshot summary receipt to {}", summaryUri);
      if (config.latestPointerGcs() != null && !config.skipBqLoad()) {
        LatestSnapshotPointer pointer =
            new LatestSnapshotPointer(
                config.snapshotId(),
                snapshotTimeUtc,
                summaryUri,
                config.destBqProjectId(),
                bqDataset,
                bqLatest,
                config.destBqLocation());
        gcsClient.writeUtf8(config.latestPointerGcs(), "application/json", pointer.toJson() + "\n");
        LOG.info("Updated latest snapshot pointer at {}", config.latestPointerGcs());
      }
    }
    return snapshotSummary;
  }

  private List<TableExportSummary> discoverAndValidateExports(Config config) throws IOException {
    List<String> tableNames =
        config.explicitTables().isEmpty()
            ? gcsClient.listSubdirectories(config.srcGcsPrefix() + "/tables/")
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
      if (!gcsClient.exists(successUri)) {
        throw new IllegalStateException(
            "Missing _SUCCESS marker for " + tableName + ": " + successUri);
      }
      if (!gcsClient.exists(summaryUri)) {
        throw new IllegalStateException(
            "Missing "
                + TableExportSummary.SUMMARY_FILENAME
                + " for "
                + tableName
                + ": "
                + summaryUri);
      }
      TableExportSummary summary = TableExportSummary.parse(gcsClient.readUtf8(summaryUri));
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
}
