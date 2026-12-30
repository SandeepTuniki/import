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
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Database;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.TimestampBound;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves a consistent Cloud Spanner snapshot timestamp, retention and pending-age guardrails,
 * skip-when-unchanged decision, and export table tier plan.
 */
public final class SnapshotTimeResolver {

  private static final Logger LOG = LoggerFactory.getLogger(SnapshotTimeResolver.class);

  public static final Duration MIN_RETENTION_MARGIN = Duration.ofHours(12);
  public static final Duration WARN_PENDING_AGE = Duration.ofHours(24);
  public static final Duration MAX_PENDING_AGE = Duration.ofHours(48);
  public static final String GLOBAL_LOCK_ID = "global_ingestion_lock";
  public static final String STATUS_READY = "READY";
  public static final String STATUS_NO_NEW_DATA = "NO_NEW_DATA";
  public static final DateTimeFormatter SNAPSHOT_ID_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy_MM_dd_HH_mm_ss").withZone(ZoneOffset.UTC);

  static final String CURRENT_TIMESTAMP_SQL = "SELECT CURRENT_TIMESTAMP() AS read_time";
  static final String LOCK_SQL =
      "SELECT LockOwner, AcquiredTimestamp FROM IngestionLock WHERE LockID = @lockId";
  static final String LATEST_SUCCESS_SQL =
      "SELECT MAX(CompletionTimestamp) AS latest_success FROM IngestionHistory"
          + " WHERE Status = 'SUCCESS'";
  static final String EARLIEST_UNCOMPLETED_SQL =
      "SELECT MIN(CreationTimestamp) AS staleness_ts FROM IngestionHistory"
          + " WHERE (SELECT MAX(CompletionTimestamp) FROM IngestionHistory"
          + " WHERE Status = 'SUCCESS') IS NULL"
          + " OR CreationTimestamp > (SELECT MAX(CompletionTimestamp) FROM IngestionHistory"
          + " WHERE Status = 'SUCCESS')";

  private SnapshotTimeResolver() {}

  /** Consistent metadata read from Spanner in one strong {@link ReadOnlyTransaction}. */
  public record SpannerState(
      Timestamp readTime,
      Timestamp earliestVersionTime,
      Timestamp latestSuccessCompletion,
      Timestamp earliestUncompletedCreation,
      boolean lockHeld,
      Timestamp lockAcquiredTimestamp,
      List<String> discoveredTables) {

    public SpannerState {
      Objects.requireNonNull(readTime, "readTime");
      discoveredTables = discoveredTables == null ? List.of() : List.copyOf(discoveredTables);
    }
  }

  /** Export tables grouped into Dataflow sizing tiers while preserving order. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record TierPlan(
      @JsonProperty("observation") List<String> observation,
      @JsonProperty("time_series") List<String> timeSeries,
      @JsonProperty("other_tables") List<String> otherTables) {

    public TierPlan {
      observation = observation == null ? List.of() : List.copyOf(observation);
      timeSeries = timeSeries == null ? List.of() : List.copyOf(timeSeries);
      otherTables = otherTables == null ? List.of() : List.copyOf(otherTables);
    }
  }

  /** Serializable snapshot resolution output for CLI and workflow consumers. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Resolution(
      @JsonProperty("status") String status,
      @JsonProperty("snapshot_time_utc") String snapshotTimeUtc,
      @JsonProperty("snapshot_id") String snapshotId,
      @JsonProperty("tables") List<String> tables,
      @JsonProperty("tiers") TierPlan tiers,
      @JsonProperty("reason") String reason) {

    public Resolution {
      Objects.requireNonNull(status, "status");
      tables = tables == null ? List.of() : List.copyOf(tables);
      tiers = tiers == null ? new TierPlan(List.of(), List.of(), List.of()) : tiers;
    }

    public String toJson() throws IOException {
      return TableExportSummary.objectMapper().writeValueAsString(this);
    }
  }

  /** Reads database retention metadata and ingestion state in one strong read-only transaction. */
  public static SpannerState readSpannerState(Spanner spanner, SpannerTarget target) {
    Objects.requireNonNull(spanner, "spanner");
    Objects.requireNonNull(target, "target");

    Database db =
        spanner.getDatabaseAdminClient().getDatabase(target.instanceId(), target.databaseId());
    Timestamp earliestVersionTime = db != null ? db.getEarliestVersionTime() : null;

    DatabaseClient dbClient = spanner.getDatabaseClient(target.toDatabaseId());
    try (ReadOnlyTransaction txn = dbClient.readOnlyTransaction(TimestampBound.strong())) {
      Timestamp readTime = querySingleTimestamp(txn, Statement.of(CURRENT_TIMESTAMP_SQL));
      if (readTime == null) {
        throw new IllegalStateException("Spanner CURRENT_TIMESTAMP() returned no rows");
      }

      boolean lockHeld = false;
      Timestamp lockAcquired = null;
      Statement lockStmt = Statement.newBuilder(LOCK_SQL).bind("lockId").to(GLOBAL_LOCK_ID).build();
      try (ResultSet rs = txn.executeQuery(lockStmt, Options.priority(Options.RpcPriority.LOW))) {
        if (rs.next() && !rs.isNull("LockOwner") && !rs.getString("LockOwner").isBlank()) {
          lockHeld = true;
          lockAcquired =
              rs.isNull("AcquiredTimestamp") ? null : rs.getTimestamp("AcquiredTimestamp");
        }
      }

      Timestamp latestSuccess = querySingleTimestamp(txn, Statement.of(LATEST_SUCCESS_SQL));
      Timestamp earliestUncompleted =
          querySingleTimestamp(txn, Statement.of(EARLIEST_UNCOMPLETED_SQL));
      return new SpannerState(
          readTime,
          earliestVersionTime,
          latestSuccess,
          earliestUncompleted,
          lockHeld,
          lockAcquired,
          TableSpec.discoverTables(txn));
    }
  }

  /** Resolves snapshot timestamp, validates guardrails, checks for new data, and tiers tables. */
  public static Resolution resolve(
      SpannerState state,
      String explicitSnapshotTime,
      String lastSnapshotTime,
      String tablesFilter,
      String excludeTablesFilter,
      boolean force) {
    Objects.requireNonNull(state, "state");

    Timestamp snapshotTs;
    String reason;
    if (explicitSnapshotTime != null && !explicitSnapshotTime.isBlank()) {
      snapshotTs = SpannerExporterMain.parseRfc3339Timestamp(explicitSnapshotTime);
      if (snapshotTs.compareTo(state.readTime()) > 0) {
        throw new IllegalArgumentException(
            "Explicit --snapshotTime (" + snapshotTs + ") exceeds read time " + state.readTime());
      }
      validateRetentionMargin(state.earliestVersionTime(), snapshotTs, true);
      reason = "Explicit --snapshotTime override";
    } else {
      if (state.latestSuccessCompletion() == null) {
        throw new IllegalStateException(
            "No completed SUCCESS row found in IngestionHistory; pass --snapshotTime explicitly"
                + " to export an uninitialized database");
      }
      if (state.lockHeld() && state.lockAcquiredTimestamp() == null) {
        throw new IllegalStateException(
            "Global ingestion lock is held without AcquiredTimestamp; cannot determine a safe"
                + " pre-ingestion snapshot timestamp");
      }

      Timestamp lockTs = state.lockHeld() ? state.lockAcquiredTimestamp() : null;
      Timestamp pinCandidate = minTimestamp(state.earliestUncompletedCreation(), lockTs);
      if (pinCandidate != null) {
        Duration age = Duration.between(toInstant(pinCandidate), toInstant(state.readTime()));
        if (age.compareTo(MAX_PENDING_AGE) > 0) {
          throw new IllegalStateException(
              "Pinned timestamp "
                  + pinCandidate
                  + " is "
                  + age.toHours()
                  + "h old (exceeds 48h ceiling); investigate or pass --snapshotTime explicitly");
        }
        if (age.compareTo(WARN_PENDING_AGE) > 0) {
          LOG.warn(
              "Snapshot pinned at {} is {}h old (exceeds 24h warning)",
              pinCandidate,
              age.toHours());
        }
        snapshotTs = pinCandidate;
        reason =
            (state.earliestUncompletedCreation() != null && lockTs != null)
                ? "Pinned to minimum of uncompleted IngestionHistory and active ingestion lock"
                : (lockTs != null
                    ? "Pinned to active global ingestion lock AcquiredTimestamp"
                    : "Pinned to earliest uncompleted IngestionHistory CreationTimestamp");
      } else {
        snapshotTs = state.readTime();
        reason = "Database quiescent; using current Spanner read timestamp";
      }

      validateRetentionMargin(state.earliestVersionTime(), snapshotTs, false);

      if (!force && lastSnapshotTime != null && !lastSnapshotTime.isBlank()) {
        Timestamp lastTs = SpannerExporterMain.parseRfc3339Timestamp(lastSnapshotTime);
        if (state.latestSuccessCompletion().compareTo(lastTs) <= 0) {
          return new Resolution(
              STATUS_NO_NEW_DATA,
              snapshotTs.toString(),
              formatSnapshotId(snapshotTs),
              List.of(),
              new TierPlan(List.of(), List.of(), List.of()),
              "No new SUCCESS ingestion since last snapshot " + lastTs);
        }
      }
    }

    List<String> candidates = DiscoverTablesFn.parseTableList(tablesFilter);
    List<String> selected =
        DiscoverTablesFn.applyExclusions(
            candidates.isEmpty() ? state.discoveredTables() : candidates,
            DiscoverTablesFn.parseTableList(excludeTablesFilter));
    if (selected.isEmpty()) {
      throw new IllegalStateException("No tables remaining to export after applying filters");
    }

    return new Resolution(
        STATUS_READY,
        snapshotTs.toString(),
        formatSnapshotId(snapshotTs),
        selected,
        groupIntoTiers(selected),
        reason);
  }

  public static String formatSnapshotId(Timestamp timestamp) {
    return SNAPSHOT_ID_FORMATTER.format(toInstant(Objects.requireNonNull(timestamp, "timestamp")));
  }

  static TierPlan groupIntoTiers(List<String> tables) {
    List<String> observation = new ArrayList<>();
    List<String> timeSeries = new ArrayList<>();
    List<String> other = new ArrayList<>();
    for (String table : tables) {
      if ("Observation".equalsIgnoreCase(table)) {
        observation.add(table);
      } else if ("TimeSeries".equalsIgnoreCase(table)) {
        timeSeries.add(table);
      } else {
        other.add(table);
      }
    }
    return new TierPlan(observation, timeSeries, other);
  }

  private static boolean isUnsetTimestamp(Timestamp ts) {
    return ts == null || (ts.getSeconds() == 0L && ts.getNanos() == 0);
  }

  private static void validateRetentionMargin(
      Timestamp earliestVersionTime, Timestamp snapshotTs, boolean explicitOverride) {
    if (isUnsetTimestamp(earliestVersionTime)) {
      if (explicitOverride) {
        LOG.warn(
            "Database earliest_version_time is unset ({}); skipping 12h retention margin check for"
                + " explicit --snapshotTime {}",
            earliestVersionTime,
            snapshotTs);
        return;
      }
      throw new IllegalStateException(
          "Database earliest_version_time is unset ("
              + earliestVersionTime
              + "); cannot verify 12h retention margin in auto mode (pass --snapshotTime explicitly"
              + " to override)");
    }
    Duration margin = Duration.between(toInstant(earliestVersionTime), toInstant(snapshotTs));
    if (margin.compareTo(MIN_RETENTION_MARGIN) < 0) {
      throw new IllegalStateException(
          "Snapshot "
              + snapshotTs
              + " leaves only "
              + margin
              + " after earliest_version_time "
              + earliestVersionTime
              + " (minimum required margin: 12h)");
    }
  }

  private static Timestamp minTimestamp(Timestamp a, Timestamp b) {
    if (a == null) return b;
    if (b == null) return a;
    return a.compareTo(b) <= 0 ? a : b;
  }

  private static Instant toInstant(Timestamp ts) {
    return Instant.ofEpochSecond(ts.getSeconds(), ts.getNanos());
  }

  private static Timestamp querySingleTimestamp(ReadOnlyTransaction txn, Statement statement) {
    try (ResultSet rs = txn.executeQuery(statement, Options.priority(Options.RpcPriority.LOW))) {
      return (rs.next() && !rs.isNull(0)) ? rs.getTimestamp(0) : null;
    }
  }
}
