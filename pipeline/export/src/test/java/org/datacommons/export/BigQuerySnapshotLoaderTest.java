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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.paging.Page;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Dataset;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.LoadJobConfiguration;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.cloud.bigquery.ViewDefinition;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.Storage;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.datacommons.export.BigQueryClient.LoadResult;
import org.datacommons.export.BigQuerySnapshotLoader.Config;
import org.datacommons.export.TableExportSummary.ColumnEntry;
import org.datacommons.export.TableExportSummary.ShardEntry;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

/** Unit tests for {@link BigQuerySnapshotLoader} and {@link SnapshotSummary}. */
@RunWith(JUnit4.class)
public class BigQuerySnapshotLoaderTest {

  private static final String PREFIX = "gs://test-bucket/snapshots/2026_12_30_06_00_00";
  private static final String SNAPSHOT_ID = "2026_12_30_06_00_00";
  private static final String SNAPSHOT_TIME = "2026-12-30T06:00:00Z";
  private static final String BQ_PROJECT = "test-bq-project";
  private static final String BQ_PREFIX = "kg_snapshot";

  @Test
  public void loadAndPublish_happyPath_loadsShardsVerifiesParityUpdatesViewsAndWritesSummary()
      throws Exception {
    FakeStorageClient storage = new FakeStorageClient();
    addTableExport(
        storage,
        "Node",
        SNAPSHOT_TIME,
        120L,
        List.of(
            new ShardEntry(
                0, PREFIX + "/tables/Node/Node-part-00000-of-00002-aaaa.avro", 70L, 500L),
            new ShardEntry(
                1, PREFIX + "/tables/Node/Node-part-00001-of-00002-bbbb.avro", 50L, 400L)));
    addTableExport(
        storage,
        "Observation",
        "2026-12-30T11:30:00+05:30",
        300L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Observation/0.avro", 300L, 1500L)));

    FakeBigQueryClient bq = new FakeBigQueryClient();
    bq.rowCounts.put("Node", 120L);
    bq.rowCounts.put("Observation", 300L);

    Config config =
        new Config(PREFIX + "/", SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of(), false, false);
    SnapshotSummary summary = new BigQuerySnapshotLoader(storage, bq).loadAndPublish(config);

    assertEquals("US", bq.datasetLocations.get(BQ_PREFIX + "_" + SNAPSHOT_ID));
    assertEquals("US", bq.datasetLocations.get(BQ_PREFIX + "_latest"));
    assertEquals(
        List.of(
            PREFIX + "/tables/Node/Node-part-00000-of-00002-aaaa.avro",
            PREFIX + "/tables/Node/Node-part-00001-of-00002-bbbb.avro"),
        bq.loadedUris.get("Node"));
    assertEquals(
        "SELECT * FROM `test-bq-project.kg_snapshot_2026_12_30_06_00_00.Node`",
        bq.views.get("Node"));
    assertEquals(
        "SELECT * FROM `test-bq-project.kg_snapshot_2026_12_30_06_00_00.Observation`",
        bq.views.get("Observation"));
    assertFalse(bq.views.get("Node").contains("PARSE_JSON"));

    String receiptUri = PREFIX + "/" + SnapshotSummary.SUMMARY_FILENAME;
    SnapshotSummary parsed = SnapshotSummary.parse(storage.readUtf8(receiptUri));
    assertEquals(summary, parsed);
    assertEquals(SNAPSHOT_TIME, parsed.snapshotTimeUtc());
    assertEquals(420L, parsed.totalRows());
    assertEquals(2400L, parsed.totalBytes());
    assertEquals(2, parsed.tableCount());
  }

  @Test
  public void loadAndPublish_missingMarkersOrInconsistentSummary_failsBeforeBigQuery()
      throws Exception {
    FakeBigQueryClient bq = new FakeBigQueryClient();
    Config config =
        new Config(PREFIX, SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of("Node"), false, false);

    FakeStorageClient missingSuccess = new FakeStorageClient();
    addTableExport(
        missingSuccess,
        "Node",
        SNAPSHOT_TIME,
        10L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 10L, 100L)));
    missingSuccess.files.remove(PREFIX + "/tables/Node/_SUCCESS");
    assertTrue(
        assertThrows(
                IllegalStateException.class,
                () -> new BigQuerySnapshotLoader(missingSuccess, bq).loadAndPublish(config))
            .getMessage()
            .contains("_SUCCESS"));

    FakeStorageClient missingSummary = new FakeStorageClient();
    missingSummary.files.put(PREFIX + "/tables/Node/_SUCCESS", "");
    assertTrue(
        assertThrows(
                IllegalStateException.class,
                () -> new BigQuerySnapshotLoader(missingSummary, bq).loadAndPublish(config))
            .getMessage()
            .contains("_TABLE_EXPORT_SUMMARY.json"));

    FakeStorageClient badShardCount = new FakeStorageClient();
    addRawTableExport(
        badShardCount,
        "Node",
        SNAPSHOT_TIME,
        10L,
        2,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 10L, 100L)));
    assertTrue(
        assertThrows(
                IllegalStateException.class,
                () -> new BigQuerySnapshotLoader(badShardCount, bq).loadAndPublish(config))
            .getMessage()
            .contains("shard_count"));

    FakeStorageClient badRowSum = new FakeStorageClient();
    addRawTableExport(
        badRowSum,
        "Node",
        SNAPSHOT_TIME,
        10L,
        1,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 9L, 100L)));
    assertTrue(
        assertThrows(
                IllegalStateException.class,
                () -> new BigQuerySnapshotLoader(badRowSum, bq).loadAndPublish(config))
            .getMessage()
            .contains("row_count"));
    assertTrue(bq.datasetLocations.isEmpty());
  }

  @Test
  public void loadAndPublish_mismatchedSnapshotTimeAcrossTables_failsBeforeLoad() throws Exception {
    FakeStorageClient storage = new FakeStorageClient();
    addTableExport(
        storage,
        "Node",
        "2026-12-30T06:00:00Z",
        10L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 10L, 100L)));
    addTableExport(
        storage,
        "Edge",
        "2026-12-30T06:05:00Z",
        5L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Edge/0.avro", 5L, 50L)));

    FakeBigQueryClient bq = new FakeBigQueryClient();
    Config config =
        new Config(PREFIX, SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of(), false, false);

    IllegalStateException err =
        assertThrows(
            IllegalStateException.class,
            () -> new BigQuerySnapshotLoader(storage, bq).loadAndPublish(config));
    assertTrue(err.getMessage().contains("snapshot_time_utc"));
    assertTrue(bq.loadedUris.isEmpty());
  }

  @Test
  public void loadAndPublish_rowCountMismatchOrBadRecords_blocksViewUpdatesAndReceipt()
      throws Exception {
    FakeStorageClient storage = new FakeStorageClient();
    addTableExport(
        storage,
        "Node",
        SNAPSHOT_TIME,
        100L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 100L, 800L)));
    Config config =
        new Config(PREFIX, SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of(), false, false);

    FakeBigQueryClient bqMismatch = new FakeBigQueryClient();
    bqMismatch.rowCounts.put("Node", 99L);
    IllegalStateException mismatch =
        assertThrows(
            IllegalStateException.class,
            () -> new BigQuerySnapshotLoader(storage, bqMismatch).loadAndPublish(config));
    assertTrue(mismatch.getMessage().contains("row count mismatch"));
    assertTrue(bqMismatch.views.isEmpty());
    assertFalse(storage.exists(PREFIX + "/" + SnapshotSummary.SUMMARY_FILENAME));

    FakeBigQueryClient bqBad = new FakeBigQueryClient();
    bqBad.rowCounts.put("Node", 100L);
    bqBad.badRecords.put("Node", 2L);
    IllegalStateException badErr =
        assertThrows(
            IllegalStateException.class,
            () -> new BigQuerySnapshotLoader(storage, bqBad).loadAndPublish(config));
    assertTrue(badErr.getMessage().contains("bad records"));
    assertTrue(bqBad.views.isEmpty());
    assertFalse(storage.exists(PREFIX + "/" + SnapshotSummary.SUMMARY_FILENAME));
  }

  @Test
  public void loadAndPublish_skipPublishAndSkipBqLoadFlags_behaveIndependently() throws Exception {
    FakeStorageClient storage1 = new FakeStorageClient();
    addTableExport(
        storage1,
        "Node",
        SNAPSHOT_TIME,
        50L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 50L, 400L)));
    FakeBigQueryClient bq1 = new FakeBigQueryClient();
    bq1.rowCounts.put("Node", 50L);

    SnapshotSummary noPublish =
        new BigQuerySnapshotLoader(storage1, bq1)
            .loadAndPublish(
                new Config(
                    PREFIX, SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of(), false, true));
    assertEquals(BQ_PREFIX + "_" + SNAPSHOT_ID, noPublish.bqDataset());
    assertNull(noPublish.bqLatestDataset());
    assertTrue(bq1.views.isEmpty());
    assertFalse(storage1.exists(PREFIX + "/" + SnapshotSummary.SUMMARY_FILENAME));

    FakeStorageClient storage2 = new FakeStorageClient();
    addTableExport(
        storage2,
        "Node",
        SNAPSHOT_TIME,
        50L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 50L, 400L)));

    SnapshotSummary noBq =
        new BigQuerySnapshotLoader(storage2, null)
            .loadAndPublish(
                new Config(PREFIX, SNAPSHOT_ID, null, null, "US", List.of(), true, false));
    assertNull(noBq.bqDataset());
    assertNull(noBq.tables().get(0).bqTable());
    assertTrue(storage2.exists(PREFIX + "/" + SnapshotSummary.SUMMARY_FILENAME));
  }

  @Test
  public void config_rejectsUnsafeIdentifiersAndNonGcsPrefix() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new Config(
                "/local/path", SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of(), false, false));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new Config(
                PREFIX, SNAPSHOT_ID, BQ_PROJECT, "bad`dataset", "US", List.of(), false, false));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new Config(
                PREFIX,
                SNAPSHOT_ID,
                BQ_PROJECT,
                BQ_PREFIX,
                "US",
                List.of(),
                false,
                false,
                "/local/pointer.json"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new Config(
                PREFIX,
                SNAPSHOT_ID,
                BQ_PROJECT,
                BQ_PREFIX,
                "US",
                List.of(),
                false,
                false,
                "gs://test-bucket/"));
    Config blankPointer =
        new Config(PREFIX, SNAPSHOT_ID, BQ_PROJECT, BQ_PREFIX, "US", List.of(), false, false, "  ");
    assertNull(blankPointer.latestPointerGcs());
  }

  @Test
  public void loadAndPublish_latestPointer_writesAfterSummaryAndSkipsOnPartialModes()
      throws Exception {
    String pointerUri = "gs://test-bucket/snapshots/_LATEST_SNAPSHOT.json";
    FakeStorageClient storage = new FakeStorageClient();
    addTableExport(
        storage,
        "Node",
        SNAPSHOT_TIME,
        50L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 50L, 400L)));
    FakeBigQueryClient bq = new FakeBigQueryClient();
    bq.rowCounts.put("Node", 50L);

    new BigQuerySnapshotLoader(storage, bq)
        .loadAndPublish(
            new Config(
                PREFIX,
                SNAPSHOT_ID,
                BQ_PROJECT,
                BQ_PREFIX,
                "US",
                List.of(),
                false,
                false,
                pointerUri));

    String summaryUri = PREFIX + "/" + SnapshotSummary.SUMMARY_FILENAME;
    assertEquals(List.of(summaryUri, pointerUri), storage.writeOrder);
    @SuppressWarnings("unchecked")
    Map<String, Object> pointer =
        TableExportSummary.objectMapper().readValue(storage.readUtf8(pointerUri), Map.class);
    assertEquals(
        Map.of(
            "snapshot_id", SNAPSHOT_ID,
            "snapshot_time_utc", SNAPSHOT_TIME,
            "summary_uri", summaryUri,
            "bq_project_id", BQ_PROJECT,
            "bq_dataset", BQ_PREFIX + "_" + SNAPSHOT_ID,
            "bq_latest_dataset", BQ_PREFIX + "_latest",
            "bq_location", "US"),
        pointer);

    // --skipPublish must not write _LATEST_SNAPSHOT.json.
    FakeStorageClient skipPublishStorage = new FakeStorageClient();
    addTableExport(
        skipPublishStorage,
        "Node",
        SNAPSHOT_TIME,
        50L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 50L, 400L)));
    new BigQuerySnapshotLoader(skipPublishStorage, bq)
        .loadAndPublish(
            new Config(
                PREFIX,
                SNAPSHOT_ID,
                BQ_PROJECT,
                BQ_PREFIX,
                "US",
                List.of(),
                false,
                true,
                pointerUri));
    assertFalse(skipPublishStorage.exists(pointerUri));
    assertTrue(skipPublishStorage.writeOrder.isEmpty());

    // --skipBqLoad must write _SNAPSHOT_SUMMARY.json but not _LATEST_SNAPSHOT.json.
    FakeStorageClient skipBqStorage = new FakeStorageClient();
    addTableExport(
        skipBqStorage,
        "Node",
        SNAPSHOT_TIME,
        50L,
        List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 50L, 400L)));
    new BigQuerySnapshotLoader(skipBqStorage, null)
        .loadAndPublish(
            new Config(PREFIX, SNAPSHOT_ID, null, null, "US", List.of(), true, false, pointerUri));
    assertEquals(List.of(summaryUri), skipBqStorage.writeOrder);
    assertFalse(skipBqStorage.exists(pointerUri));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void gcsStorageClient_listSubdirectories_filtersDirectoriesAndStripsSlashes() {
    Storage storage = mock(Storage.class);
    Page<Blob> page = mock(Page.class);
    Blob obsDir = mockBlob("snaps/2026/tables/Observation/", true);
    Blob nodeDir = mockBlob("snaps/2026/tables/Node/", true);
    Blob strayFile = mockBlob("snaps/2026/tables/README.txt", false);

    when(storage.list(
            eq("bucket"), any(Storage.BlobListOption.class), any(Storage.BlobListOption.class)))
        .thenReturn(page);
    when(page.iterateAll()).thenReturn(List.of(obsDir, strayFile, nodeDir));

    GcsClient client = new GcsClient(storage);
    assertEquals(
        List.of("Node", "Observation"), client.listSubdirectories("gs://bucket/snaps/2026/tables"));
  }

  @Test
  public void bigQueryClient_ensureDatasetHandles409RaceAndLocationMismatch() {
    BigQuery bq = mock(BigQuery.class);
    BigQueryClient client = new BigQueryClient(bq);
    DatasetId id = DatasetId.of(BQ_PROJECT, "ds_1");
    Dataset usDataset = mock(Dataset.class);
    when(usDataset.getLocation()).thenReturn("US");
    Dataset euDataset = mock(Dataset.class);
    when(euDataset.getLocation()).thenReturn("EU");

    // 409 race where concurrent creator used the expected location -> succeeds.
    when(bq.getDataset(id)).thenReturn(null, usDataset);
    when(bq.create(any(DatasetInfo.class))).thenThrow(new BigQueryException(409, "Already Exists"));
    client.ensureDataset(BQ_PROJECT, "ds_1", "US");

    // 409 race where concurrent creator used wrong location -> fails closed.
    when(bq.getDataset(id)).thenReturn(null, euDataset);
    assertThrows(IllegalStateException.class, () -> client.ensureDataset(BQ_PROJECT, "ds_1", "US"));
  }

  @Test
  public void bigQueryClient_loadAvroTableChunksOver10kUrisAndHandlesNullableStats()
      throws Exception {
    BigQuery bq = mock(BigQuery.class);
    Job job1 = mockCompletedLoadJob("job-1", 10_000L, null);
    Job job2 = mockCompletedLoadJob("job-2", 5L, 0L);
    when(bq.create(any(JobInfo.class))).thenReturn(job1, job2);

    List<String> uris =
        IntStream.range(0, 10_001).mapToObj(i -> "gs://bucket/part-" + i + ".avro").toList();
    LoadResult result =
        new BigQueryClient(bq).loadAvroTable(BQ_PROJECT, "ds_1", "Observation", "US", uris);

    assertEquals(10_005L, result.outputRows());
    assertEquals(0L, result.badRecords());
    assertEquals("job-1,job-2", result.jobId());

    ArgumentCaptor<JobInfo> captor = ArgumentCaptor.forClass(JobInfo.class);
    verify(bq, times(2)).create(captor.capture());
    List<JobInfo> submitted = captor.getAllValues();

    LoadJobConfiguration firstCfg = submitted.get(0).getConfiguration();
    LoadJobConfiguration secondCfg = submitted.get(1).getConfiguration();
    assertEquals("US", submitted.get(0).getJobId().getLocation());
    assertEquals(10_000, firstCfg.getSourceUris().size());
    assertEquals(JobInfo.WriteDisposition.WRITE_TRUNCATE, firstCfg.getWriteDisposition());
    assertEquals(1, secondCfg.getSourceUris().size());
    assertEquals(JobInfo.WriteDisposition.WRITE_APPEND, secondCfg.getWriteDisposition());
  }

  @Test
  public void bigQueryClient_rowCountMissingAndViewCreateOrUpdate() {
    BigQuery bq = mock(BigQuery.class);
    BigQueryClient client = new BigQueryClient(bq);

    TableId missingId = TableId.of(BQ_PROJECT, "ds_1", "Missing");
    when(bq.getTable(missingId)).thenReturn(null);
    assertThrows(
        IllegalStateException.class, () -> client.getTableRowCount(BQ_PROJECT, "ds_1", "Missing"));

    Table nullRowsTable = mock(Table.class);
    when(nullRowsTable.getNumRows()).thenReturn(null);
    TableId nullRowsId = TableId.of(BQ_PROJECT, "ds_1", "NullRows");
    when(bq.getTable(nullRowsId)).thenReturn(nullRowsTable);
    assertThrows(
        IllegalStateException.class, () -> client.getTableRowCount(BQ_PROJECT, "ds_1", "NullRows"));

    TableId viewId = TableId.of(BQ_PROJECT, "ds_latest", "Node");
    String sql = "SELECT * FROM `test-bq-project.ds_1.Node`";
    when(bq.getTable(viewId)).thenReturn(null, mock(Table.class));
    client.createOrReplaceView(BQ_PROJECT, "ds_latest", "Node", sql);
    client.createOrReplaceView(BQ_PROJECT, "ds_latest", "Node", sql);

    ArgumentCaptor<TableInfo> created = ArgumentCaptor.forClass(TableInfo.class);
    ArgumentCaptor<TableInfo> updated = ArgumentCaptor.forClass(TableInfo.class);
    verify(bq).create(created.capture());
    verify(bq).update(updated.capture());
    assertFalse(((ViewDefinition) created.getValue().getDefinition()).useLegacySql());
    assertEquals(sql, ((ViewDefinition) updated.getValue().getDefinition()).getQuery());
  }

  private static Blob mockBlob(String name, boolean isDir) {
    Blob blob = mock(Blob.class);
    when(blob.getName()).thenReturn(name);
    when(blob.isDirectory()).thenReturn(isDir);
    return blob;
  }

  private static Job mockCompletedLoadJob(String id, Long outputRows, Long badRecords)
      throws InterruptedException {
    Job job = mock(Job.class);
    JobStatus status = mock(JobStatus.class);
    JobStatistics.LoadStatistics stats = mock(JobStatistics.LoadStatistics.class);
    when(job.waitFor()).thenReturn(job);
    when(job.getStatus()).thenReturn(status);
    when(status.getError()).thenReturn(null);
    when(job.getStatistics()).thenReturn(stats);
    when(stats.getOutputRows()).thenReturn(outputRows);
    when(stats.getBadRecords()).thenReturn(badRecords);
    when(job.getJobId()).thenReturn(JobId.of(BQ_PROJECT, id));
    return job;
  }

  private static void addTableExport(
      FakeStorageClient storage, String tableName, String ts, long rows, List<ShardEntry> shards)
      throws IOException {
    addRawTableExport(storage, tableName, ts, rows, shards.size(), shards);
  }

  private static void addRawTableExport(
      FakeStorageClient storage,
      String tableName,
      String ts,
      long rows,
      int shardCount,
      List<ShardEntry> shards)
      throws IOException {
    long bytes = shards.stream().mapToLong(ShardEntry::byteCount).sum();
    TableExportSummary summary =
        new TableExportSummary(
            TableExportSummary.SUMMARY_VERSION,
            ts,
            tableName,
            "PARTITION_READ",
            List.of(new ColumnEntry("id", "STRING(1024)", false, false, false)),
            rows,
            shardCount,
            shards.size(),
            0,
            bytes,
            "snappy",
            ReadAndWriteShardFn.SYNC_INTERVAL_BYTES,
            "sha-" + tableName,
            "{}",
            "abc1234",
            shards);
    String dir = ReadAndWriteShardFn.formatTableDir(PREFIX, tableName);
    storage.files.put(
        dir + "/" + TableExportSummary.SUMMARY_FILENAME,
        TableExportSummary.objectMapper().writeValueAsString(summary));
    storage.files.put(dir + "/" + TableExportSummary.SUCCESS_FILENAME, "");
  }

  private static final class FakeStorageClient extends GcsClient {
    final Map<String, String> files = new LinkedHashMap<>();
    final List<String> writeOrder = new ArrayList<>();

    @Override
    public List<String> listSubdirectories(String gcsPrefix) {
      String norm = gcsPrefix.endsWith("/") ? gcsPrefix : gcsPrefix + "/";
      TreeSet<String> dirs = new TreeSet<>();
      for (String key : files.keySet()) {
        if (key.startsWith(norm)) {
          int slash = key.indexOf('/', norm.length());
          if (slash > norm.length()) dirs.add(key.substring(norm.length(), slash));
        }
      }
      return new ArrayList<>(dirs);
    }

    @Override
    public boolean exists(String gcsUri) {
      return files.containsKey(gcsUri);
    }

    @Override
    public String readUtf8(String gcsUri) throws IOException {
      String val = files.get(gcsUri);
      if (val == null) throw new IOException("Not found: " + gcsUri);
      return val;
    }

    @Override
    public void writeUtf8(String gcsUri, String contentType, String content) {
      writeOrder.add(gcsUri);
      files.put(gcsUri, content);
    }
  }

  private static final class FakeBigQueryClient extends BigQueryClient {
    final Map<String, String> datasetLocations = new ConcurrentHashMap<>();
    final Map<String, List<String>> loadedUris = new ConcurrentHashMap<>();
    final Map<String, Long> rowCounts = new ConcurrentHashMap<>();
    final Map<String, Long> badRecords = new ConcurrentHashMap<>();
    final Map<String, String> views = Collections.synchronizedMap(new LinkedHashMap<>());

    @Override
    public void ensureDataset(String projectId, String datasetId, String location) {
      datasetLocations.put(datasetId, location);
    }

    @Override
    public LoadResult loadAvroTable(
        String projectId, String datasetId, String tableName, String location, List<String> uris) {
      loadedUris.put(tableName, List.copyOf(uris));
      return new LoadResult(
          rowCounts.getOrDefault(tableName, 0L),
          badRecords.getOrDefault(tableName, 0L),
          "job-" + tableName);
    }

    @Override
    public long getTableRowCount(String projectId, String datasetId, String tableName) {
      return rowCounts.getOrDefault(tableName, 0L);
    }

    @Override
    public void createOrReplaceView(
        String projectId, String datasetId, String viewName, String standardSqlQuery) {
      views.put(viewName, standardSqlQuery);
    }
  }
}
