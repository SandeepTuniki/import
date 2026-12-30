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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Database;
import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import com.google.cloud.spanner.Type;
import java.util.List;
import org.datacommons.export.SnapshotTimeResolver.Resolution;
import org.datacommons.export.SnapshotTimeResolver.SpannerState;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link SnapshotTimeResolver}. */
@RunWith(JUnit4.class)
public class SnapshotTimeResolverTest {

  private static final Timestamp READ_TIME = Timestamp.parseTimestamp("2026-12-30T06:00:00Z");
  private static final Timestamp EARLIEST_VERSION =
      Timestamp.parseTimestamp("2026-12-23T06:00:00Z");
  private static final Timestamp LAST_SUCCESS = Timestamp.parseTimestamp("2026-12-29T18:00:00Z");
  private static final List<String> DEFAULT_TABLES =
      List.of("Edge", "Node", "Observation", "TimeSeries", "Triple");

  private static SpannerState state(
      Timestamp earliestVersion,
      Timestamp latestSuccess,
      Timestamp earliestUncompleted,
      boolean lockHeld,
      Timestamp lockAcquired) {
    return new SpannerState(
        READ_TIME,
        earliestVersion,
        latestSuccess,
        earliestUncompleted,
        lockHeld,
        lockAcquired,
        DEFAULT_TABLES);
  }

  @Test
  public void resolve_idleDatabase_usesReadTimeAndGroupsTiers() {
    Resolution res =
        SnapshotTimeResolver.resolve(
            state(EARLIEST_VERSION, LAST_SUCCESS, null, false, null),
            null,
            null,
            null,
            null,
            false);

    assertEquals(SnapshotTimeResolver.STATUS_READY, res.status());
    assertEquals("2026-12-30T06:00:00Z", res.snapshotTimeUtc());
    assertEquals("2026_12_30_06_00_00", res.snapshotId());
    assertEquals(DEFAULT_TABLES, res.tables());
    assertEquals(List.of("Observation"), res.tiers().observation());
    assertEquals(List.of("TimeSeries"), res.tiers().timeSeries());
    assertEquals(List.of("Edge", "Node", "Triple"), res.tiers().otherTables());
  }

  @Test
  public void resolve_activePendingOrRollback_pinsToEarliestUncompletedCreation() {
    Timestamp pending = Timestamp.parseTimestamp("2026-12-30T03:15:00Z");
    Resolution pendingRes =
        SnapshotTimeResolver.resolve(
            state(EARLIEST_VERSION, LAST_SUCCESS, pending, false, null),
            null,
            null,
            null,
            null,
            false);
    assertEquals("2026-12-30T03:15:00Z", pendingRes.snapshotTimeUtc());
    assertEquals("2026_12_30_03_15_00", pendingRes.snapshotId());

    Timestamp rollback = Timestamp.parseTimestamp("2026-12-29T22:30:00Z");
    Resolution rollbackRes =
        SnapshotTimeResolver.resolve(
            state(EARLIEST_VERSION, LAST_SUCCESS, rollback, false, null),
            null,
            null,
            null,
            null,
            false);
    assertEquals("2026-12-29T22:30:00Z", rollbackRes.snapshotTimeUtc());
  }

  @Test
  public void resolve_prePendingLockHeld_pinsToMinimumAndFailsClosedWhenTimestampNull() {
    Timestamp lockOnly = Timestamp.parseTimestamp("2026-12-30T05:50:00Z");
    Resolution lockRes =
        SnapshotTimeResolver.resolve(
            state(EARLIEST_VERSION, LAST_SUCCESS, null, true, lockOnly),
            null,
            null,
            null,
            null,
            false);
    assertEquals("2026-12-30T05:50:00Z", lockRes.snapshotTimeUtc());

    Timestamp earlierLock = Timestamp.parseTimestamp("2026-12-30T04:00:00Z");
    Timestamp laterPending = Timestamp.parseTimestamp("2026-12-30T04:05:00Z");
    Resolution minRes =
        SnapshotTimeResolver.resolve(
            state(EARLIEST_VERSION, LAST_SUCCESS, laterPending, true, earlierLock),
            null,
            null,
            null,
            null,
            false);
    assertEquals("2026-12-30T04:00:00Z", minRes.snapshotTimeUtc());

    IllegalStateException nullLockTsErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(EARLIEST_VERSION, LAST_SUCCESS, null, true, null),
                    null,
                    null,
                    null,
                    null,
                    false));
    assertTrue(nullLockTsErr.getMessage().contains("AcquiredTimestamp"));
  }

  @Test
  public void resolve_retentionMarginUnsetEpochZeroOrBelow12Hours_failsClosedInAutoMode() {
    Timestamp tightRetention = Timestamp.parseTimestamp("2026-12-29T19:00:00Z");
    IllegalStateException tightErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(tightRetention, LAST_SUCCESS, null, false, null),
                    null,
                    "2026-12-29T18:00:00Z",
                    null,
                    null,
                    false));
    assertTrue(tightErr.getMessage().contains("12h"));

    IllegalStateException epochZeroErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(Timestamp.ofTimeSecondsAndNanos(0, 0), LAST_SUCCESS, null, false, null),
                    null,
                    null,
                    null,
                    null,
                    false));
    assertTrue(epochZeroErr.getMessage().contains("earliest_version_time"));

    IllegalStateException nullErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(null, LAST_SUCCESS, null, false, null), null, null, null, null, false));
    assertTrue(nullErr.getMessage().contains("earliest_version_time"));
  }

  @Test
  public void resolve_pendingAgeThresholds_warnsAbove24hAndFailsAbove48hBeforeNoNewData() {
    Timestamp thirtyHoursAgo = Timestamp.parseTimestamp("2026-12-29T00:00:00Z");
    Resolution ok =
        SnapshotTimeResolver.resolve(
            state(EARLIEST_VERSION, LAST_SUCCESS, thirtyHoursAgo, false, null),
            null,
            null,
            null,
            null,
            false);
    assertEquals("2026-12-29T00:00:00Z", ok.snapshotTimeUtc());

    // Even when --lastSnapshotTime matches latest SUCCESS, a >48h stuck pending must fail loud.
    Timestamp fiftyHoursAgo = Timestamp.parseTimestamp("2026-12-28T04:00:00Z");
    IllegalStateException err =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(EARLIEST_VERSION, LAST_SUCCESS, fiftyHoursAgo, false, null),
                    null,
                    "2026-12-29T18:00:00Z",
                    null,
                    null,
                    false));
    assertTrue(err.getMessage().contains("48h"));
  }

  @Test
  public void resolve_noNewSuccessSinceLastSnapshot_skipsUnlessForced() {
    SpannerState idle = state(EARLIEST_VERSION, LAST_SUCCESS, null, false, null);

    Resolution skipped =
        SnapshotTimeResolver.resolve(idle, null, "2026-12-29T18:00:00Z", null, null, false);
    assertEquals(SnapshotTimeResolver.STATUS_NO_NEW_DATA, skipped.status());
    assertTrue(skipped.tables().isEmpty());

    Resolution forced =
        SnapshotTimeResolver.resolve(idle, null, "2026-12-29T18:00:00Z", null, null, true);
    assertEquals(SnapshotTimeResolver.STATUS_READY, forced.status());
    assertEquals(DEFAULT_TABLES, forced.tables());
  }

  @Test
  public void
      resolve_explicitSnapshotTime_normalizesNonUtcAllowsUnsetRetentionAndValidatesBounds() {
    SpannerState uninitialized = state(EARLIEST_VERSION, null, null, false, null);

    Resolution normalized =
        SnapshotTimeResolver.resolve(
            uninitialized, "2026-12-30T10:30:00+05:30", null, null, null, false);
    assertEquals("2026-12-30T05:00:00Z", normalized.snapshotTimeUtc());
    assertEquals("2026_12_30_05_00_00", normalized.snapshotId());

    Resolution withUnsetRetention =
        SnapshotTimeResolver.resolve(
            state(Timestamp.ofTimeSecondsAndNanos(0, 0), null, null, false, null),
            "2026-12-30T05:00:00Z",
            null,
            null,
            null,
            false);
    assertEquals(SnapshotTimeResolver.STATUS_READY, withUnsetRetention.status());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            SnapshotTimeResolver.resolve(
                uninitialized, "2026-12-30T06:00:01Z", null, null, null, false));
    assertThrows(
        IllegalStateException.class,
        () ->
            SnapshotTimeResolver.resolve(
                uninitialized, "2026-12-23T10:00:00Z", null, null, null, false));
  }

  @Test
  public void resolve_uninitializedDatabaseWithOrWithoutPendingRow_failsFastInAutoMode() {
    IllegalStateException emptyErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(EARLIEST_VERSION, null, null, false, null),
                    null,
                    null,
                    null,
                    null,
                    false));
    assertTrue(emptyErr.getMessage().contains("--snapshotTime"));

    Timestamp pending = Timestamp.parseTimestamp("2026-12-30T05:00:00Z");
    IllegalStateException pendingErr =
        assertThrows(
            IllegalStateException.class,
            () ->
                SnapshotTimeResolver.resolve(
                    state(EARLIEST_VERSION, null, pending, false, null),
                    null,
                    null,
                    null,
                    null,
                    false));
    assertTrue(pendingErr.getMessage().contains("--snapshotTime"));
  }

  @Test
  public void resolve_tableFiltersAndExclusions_appliesFiltersAndRejectsEmpty() {
    SpannerState idle = state(EARLIEST_VERSION, LAST_SUCCESS, null, false, null);

    Resolution excluded =
        SnapshotTimeResolver.resolve(idle, null, null, null, "Observation,TimeSeries", false);
    assertEquals(List.of("Edge", "Node", "Triple"), excluded.tables());
    assertTrue(excluded.tiers().observation().isEmpty());
    assertTrue(excluded.tiers().timeSeries().isEmpty());

    Resolution explicit =
        SnapshotTimeResolver.resolve(idle, null, null, "Node,Observation", "node", false);
    assertEquals(List.of("Observation"), explicit.tables());
    assertEquals(List.of("Observation"), explicit.tiers().observation());

    assertThrows(
        IllegalStateException.class,
        () -> SnapshotTimeResolver.resolve(idle, null, null, "Node", "Node", false));
  }

  @Test
  public void readSpannerState_handlesMissingHeldReleasedAndBlankLockRows() {
    Timestamp lockTs = Timestamp.parseTimestamp("2026-12-30T05:30:00Z");

    SpannerState missing = readStateWithLockRows(List.of());
    assertEquals(READ_TIME, missing.readTime());
    assertEquals(EARLIEST_VERSION, missing.earliestVersionTime());
    assertEquals(LAST_SUCCESS, missing.latestSuccessCompletion());
    assertFalse(missing.lockHeld());
    assertNull(missing.lockAcquiredTimestamp());
    assertEquals(List.of("Node", "Observation"), missing.discoveredTables());

    SpannerState held =
        readStateWithLockRows(
            List.of(
                Struct.newBuilder()
                    .set("LockOwner")
                    .to("wf-1")
                    .set("AcquiredTimestamp")
                    .to(lockTs)
                    .build()));
    assertTrue(held.lockHeld());
    assertEquals(lockTs, held.lockAcquiredTimestamp());

    SpannerState released =
        readStateWithLockRows(
            List.of(
                Struct.newBuilder()
                    .set("LockOwner")
                    .to((String) null)
                    .set("AcquiredTimestamp")
                    .to((Timestamp) null)
                    .build()));
    assertFalse(released.lockHeld());
    assertNull(released.lockAcquiredTimestamp());

    SpannerState blankOwner =
        readStateWithLockRows(
            List.of(
                Struct.newBuilder()
                    .set("LockOwner")
                    .to("")
                    .set("AcquiredTimestamp")
                    .to(lockTs)
                    .build()));
    assertFalse(blankOwner.lockHeld());
    assertNull(blankOwner.lockAcquiredTimestamp());
  }

  private static SpannerState readStateWithLockRows(List<Struct> lockRows) {
    Spanner spanner = mock(Spanner.class);
    DatabaseAdminClient admin = mock(DatabaseAdminClient.class);
    Database database = mock(Database.class);
    DatabaseClient dbClient = mock(DatabaseClient.class);
    ReadOnlyTransaction txn = mock(ReadOnlyTransaction.class);
    SpannerTarget target = new SpannerTarget("test-project", "test-instance", "test-db");

    when(spanner.getDatabaseAdminClient()).thenReturn(admin);
    when(admin.getDatabase("test-instance", "test-db")).thenReturn(database);
    when(database.getEarliestVersionTime()).thenReturn(EARLIEST_VERSION);
    when(spanner.getDatabaseClient(DatabaseId.of("test-project", "test-instance", "test-db")))
        .thenReturn(dbClient);
    when(dbClient.readOnlyTransaction(TimestampBound.strong())).thenReturn(txn);

    when(txn.executeQuery(
            eq(Statement.of(SnapshotTimeResolver.CURRENT_TIMESTAMP_SQL)),
            any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                Type.struct(Type.StructField.of("read_time", Type.timestamp())),
                List.of(Struct.newBuilder().set("read_time").to(READ_TIME).build())));
    Statement lockStmt =
        Statement.newBuilder(SnapshotTimeResolver.LOCK_SQL)
            .bind("lockId")
            .to(SnapshotTimeResolver.GLOBAL_LOCK_ID)
            .build();
    when(txn.executeQuery(eq(lockStmt), any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                Type.struct(
                    Type.StructField.of("LockOwner", Type.string()),
                    Type.StructField.of("AcquiredTimestamp", Type.timestamp())),
                lockRows));
    when(txn.executeQuery(
            eq(Statement.of(SnapshotTimeResolver.LATEST_SUCCESS_SQL)),
            any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                Type.struct(Type.StructField.of("latest_success", Type.timestamp())),
                List.of(Struct.newBuilder().set("latest_success").to(LAST_SUCCESS).build())));
    when(txn.executeQuery(
            eq(Statement.of(SnapshotTimeResolver.EARLIEST_UNCOMPLETED_SQL)),
            any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                Type.struct(Type.StructField.of("staleness_ts", Type.timestamp())),
                List.of(Struct.newBuilder().set("staleness_ts").to((Timestamp) null).build())));
    when(txn.executeQuery(
            eq(Statement.of(TableSpec.DISCOVER_TABLES_SQL)), any(Options.QueryOption.class)))
        .thenReturn(
            ResultSets.forRows(
                Type.struct(Type.StructField.of("TABLE_NAME", Type.string())),
                List.of(
                    Struct.newBuilder().set("TABLE_NAME").to("Node").build(),
                    Struct.newBuilder().set("TABLE_NAME").to("Observation").build())));

    SpannerState result = SnapshotTimeResolver.readSpannerState(spanner, target);
    verify(txn).close();
    return result;
  }
}
