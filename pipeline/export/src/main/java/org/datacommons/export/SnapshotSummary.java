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
import java.util.List;
import java.util.Objects;

/**
 * Top-level GCS summary receipt ({@code _SNAPSHOT_SUMMARY.json}) written atomically after all
 * exported tables are validated, loaded into BigQuery (unless skipped), and published.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record SnapshotSummary(
    @JsonProperty("summary_version") String summaryVersion,
    @JsonProperty("snapshot_id") String snapshotId,
    @JsonProperty("snapshot_time_utc") String snapshotTimeUtc,
    @JsonProperty("bq_project_id") String bqProjectId,
    @JsonProperty("bq_dataset") String bqDataset,
    @JsonProperty("bq_latest_dataset") String bqLatestDataset,
    @JsonProperty("bq_location") String bqLocation,
    @JsonProperty("total_rows") long totalRows,
    @JsonProperty("total_bytes") long totalBytes,
    @JsonProperty("table_count") int tableCount,
    @JsonProperty("tables") List<TableEntry> tables) {

  public static final String SUMMARY_VERSION = "1.0";
  public static final String SUMMARY_FILENAME = "_SNAPSHOT_SUMMARY.json";

  public SnapshotSummary {
    Objects.requireNonNull(summaryVersion, "summaryVersion");
    Objects.requireNonNull(snapshotId, "snapshotId");
    Objects.requireNonNull(snapshotTimeUtc, "snapshotTimeUtc");
    tables = tables == null ? List.of() : List.copyOf(tables);
  }

  /** Per-table counts and BigQuery destinations recorded inside {@code _SNAPSHOT_SUMMARY.json}. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record TableEntry(
      @JsonProperty("table_name") String tableName,
      @JsonProperty("row_count") long rowCount,
      @JsonProperty("shard_count") int shardCount,
      @JsonProperty("total_bytes") long totalBytes,
      @JsonProperty("avro_schema_sha256") String avroSchemaSha256,
      @JsonProperty("bq_table") String bqTable,
      @JsonProperty("bq_view") String bqView) {

    public TableEntry {
      Objects.requireNonNull(tableName, "tableName");
    }
  }

  public String toJson() throws IOException {
    return TableExportSummary.objectMapper().writeValueAsString(this);
  }

  public static SnapshotSummary parse(String json) throws IOException {
    return TableExportSummary.objectMapper().readValue(json, SnapshotSummary.class);
  }
}
