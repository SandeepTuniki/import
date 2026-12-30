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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.google.cloud.Timestamp;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.datacommons.export.BigQuerySnapshotLoader.BigQueryClient;
import org.datacommons.export.BigQuerySnapshotLoader.LoadResult;
import org.datacommons.export.BigQuerySnapshotLoader.SnapshotStorageClient;
import org.datacommons.export.SnapshotTimeResolver.Resolution;
import org.datacommons.export.SnapshotTimeResolver.SpannerState;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.datacommons.export.TableExportSummary.ColumnEntry;
import org.datacommons.export.TableExportSummary.ShardEntry;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import picocli.CommandLine;

/** Unit tests for {@link SnapshotHelperMain} CLI parsing, defaults, and exit codes. */
@RunWith(JUnit4.class)
public class SnapshotHelperMainTest {

  private static final String PREFIX = "gs://test-bucket/snapshots/2026_12_30_06_00_00";
  private static final SpannerState IDLE_STATE =
      new SpannerState(
          Timestamp.parseTimestamp("2026-12-30T06:00:00Z"),
          Timestamp.parseTimestamp("2026-12-23T06:00:00Z"),
          Timestamp.parseTimestamp("2026-12-29T18:00:00Z"),
          null,
          false,
          null);

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void pickTime_readyAndNoNewData_returnOkWithExpectedJsonAndOutputFile() throws Exception {
    StringWriter out = new StringWriter();
    StringWriter err = new StringWriter();
    AtomicReference<SpannerTarget> captured = new AtomicReference<>();
    Path outputFile = tempFolder.getRoot().toPath().resolve("out/pick.json");

    CommandLine cmd =
        SnapshotHelperMain.createCommandLine(
            t -> {
              captured.set(t);
              return IDLE_STATE;
            },
            unused -> {
              throw new AssertionError("loader unused");
            },
            new PrintWriter(out, true),
            new PrintWriter(err, true));

    int readyCode =
        cmd.execute(
            "pick-time",
            "--srcSpannerProjectId=my-proj",
            "--srcSpannerInstanceId=my-inst",
            "--srcSpannerDatabaseId=my-db",
            "--outputFile=" + outputFile);
    assertEquals(CommandLine.ExitCode.OK, readyCode);
    assertEquals(new SpannerTarget("my-proj", "my-inst", "my-db"), captured.get());
    Resolution ready =
        TableExportSummary.objectMapper().readValue(out.toString(), Resolution.class);
    assertEquals(SnapshotTimeResolver.STATUS_READY, ready.status());
    assertEquals("2026_12_30_06_00_00", ready.snapshotId());
    assertEquals(
        ready,
        TableExportSummary.objectMapper()
            .readValue(Files.readString(outputFile, StandardCharsets.UTF_8), Resolution.class));

    out.getBuffer().setLength(0);
    int skipCode =
        cmd.execute(
            "pick-time",
            "--srcSpannerProjectId=my-proj",
            "--srcSpannerInstanceId=my-inst",
            "--srcSpannerDatabaseId=my-db",
            "--lastSnapshotTime=2026-12-29T18:00:00Z");
    assertEquals(CommandLine.ExitCode.OK, skipCode);
    Resolution skipped =
        TableExportSummary.objectMapper().readValue(out.toString(), Resolution.class);
    assertEquals(SnapshotTimeResolver.STATUS_NO_NEW_DATA, skipped.status());
  }

  @Test
  public void cli_missingRequiredFlagsInvalidArgsAndResolverError_returnExpectedExitCodes() {
    StringWriter out = new StringWriter();
    StringWriter err = new StringWriter();
    CommandLine cmd =
        SnapshotHelperMain.createCommandLine(
            t -> IDLE_STATE,
            unused -> null,
            new PrintWriter(out, true),
            new PrintWriter(err, true));

    assertEquals(
        CommandLine.ExitCode.USAGE,
        cmd.execute(
            "pick-time", "--srcSpannerProjectId=my-proj", "--srcSpannerInstanceId=my-inst"));
    assertEquals(
        CommandLine.ExitCode.USAGE,
        cmd.execute(
            "pick-time",
            "--srcSpannerProjectId=p",
            "--srcSpannerInstanceId=i",
            "--srcSpannerDatabaseId=d",
            "--tables=Node"));
    assertEquals(
        CommandLine.ExitCode.USAGE, cmd.execute("load-and-publish", "--srcGcsPrefix=" + PREFIX));

    int errCode =
        cmd.execute(
            "pick-time",
            "--srcSpannerProjectId=p",
            "--srcSpannerInstanceId=i",
            "--srcSpannerDatabaseId=d",
            "--snapshotTime=not-a-timestamp");
    assertEquals(CommandLine.ExitCode.SOFTWARE, errCode);
    assertTrue(err.toString().contains("Invalid RFC3339 timestamp"));
  }

  @Test
  public void loadAndPublish_parsesFlagsDefaultsAndSkipBqLoadOptionalBqArgs() throws Exception {
    SnapshotStorageClient stubStorage = stubNodeExportStorage();
    BigQueryClient stubBq =
        new BigQueryClient() {
          @Override
          public void ensureDataset(String p, String d, String l) {}

          @Override
          public LoadResult loadAvroTable(String p, String d, String t, String l, List<String> u) {
            return new LoadResult(25L, 0L, "job-1");
          }

          @Override
          public long getTableRowCount(String p, String d, String t) {
            return 25L;
          }

          @Override
          public void createOrReplaceView(String p, String d, String v, String q) {}
        };

    StringWriter out = new StringWriter();
    StringWriter err = new StringWriter();
    AtomicReference<String> capturedProject = new AtomicReference<>("unset");
    CommandLine cmd =
        SnapshotHelperMain.createCommandLine(
            t -> {
              throw new AssertionError("spanner unused");
            },
            p -> {
              capturedProject.set(p);
              return new BigQuerySnapshotLoader(stubStorage, p == null ? null : stubBq);
            },
            new PrintWriter(out, true),
            new PrintWriter(err, true));

    // Standard BigQuery load with --skipPublish.
    int okCode =
        cmd.execute(
            "load-and-publish",
            "--srcGcsPrefix=" + PREFIX,
            "--snapshotId=2026_12_30_06_00_00",
            "--destBqProjectId=bq-proj",
            "--destBqDatasetPrefix=kg_snap",
            "--skipPublish");
    assertEquals(CommandLine.ExitCode.OK, okCode);
    assertEquals("bq-proj", capturedProject.get());
    SnapshotSummary parsed = SnapshotSummary.parse(out.toString());
    assertEquals("US", parsed.bqLocation());
    assertEquals("kg_snap_2026_12_30_06_00_00", parsed.bqDataset());
    assertNull(parsed.bqLatestDataset());
    assertEquals(25L, parsed.totalRows());

    // --skipBqLoad succeeds without --destBqProjectId or --destBqDatasetPrefix.
    out.getBuffer().setLength(0);
    int skipBqCode =
        cmd.execute(
            "load-and-publish",
            "--srcGcsPrefix=" + PREFIX,
            "--snapshotId=2026_12_30_06_00_00",
            "--skipBqLoad");
    assertEquals(CommandLine.ExitCode.OK, skipBqCode);
    assertNull(capturedProject.get());
    SnapshotSummary skipBqSummary = SnapshotSummary.parse(out.toString());
    assertNull(skipBqSummary.bqProjectId());
    assertNull(skipBqSummary.bqDataset());

    // Without --skipBqLoad, omitting --destBqProjectId or --destBqDatasetPrefix fails fast.
    err.getBuffer().setLength(0);
    assertEquals(
        CommandLine.ExitCode.SOFTWARE,
        cmd.execute(
            "load-and-publish",
            "--srcGcsPrefix=" + PREFIX,
            "--snapshotId=2026_12_30_06_00_00",
            "--destBqDatasetPrefix=kg_snap"));
    assertTrue(err.toString().contains("destBqProjectId"));

    err.getBuffer().setLength(0);
    assertEquals(
        CommandLine.ExitCode.SOFTWARE,
        cmd.execute(
            "load-and-publish",
            "--srcGcsPrefix=" + PREFIX,
            "--snapshotId=2026_12_30_06_00_00",
            "--destBqProjectId=bq-proj"));
    assertTrue(err.toString().contains("destBqDatasetPrefix"));
  }

  private static SnapshotStorageClient stubNodeExportStorage() throws IOException {
    TableExportSummary node =
        new TableExportSummary(
            TableExportSummary.SUMMARY_VERSION,
            "2026-12-30T06:00:00Z",
            "Node",
            "PARTITION_READ",
            List.of(new ColumnEntry("id", "STRING(64)", false, false, false)),
            25L,
            1,
            1,
            0,
            256L,
            "snappy",
            ReadAndWriteShardFn.SYNC_INTERVAL_BYTES,
            "sha-node",
            "{}",
            "abc1234",
            List.of(new ShardEntry(0, PREFIX + "/tables/Node/0.avro", 25L, 256L)));
    Map<String, String> files =
        Map.of(
            PREFIX + "/tables/Node/_SUCCESS",
            "",
            PREFIX + "/tables/Node/" + TableExportSummary.SUMMARY_FILENAME,
            TableExportSummary.objectMapper().writeValueAsString(node));
    return new SnapshotStorageClient() {
      @Override
      public List<String> listSubdirectories(String gcsPrefix) {
        return List.of("Node");
      }

      @Override
      public boolean exists(String gcsUri) {
        return files.containsKey(gcsUri);
      }

      @Override
      public String readUtf8(String gcsUri) {
        return files.get(gcsUri);
      }

      @Override
      public void writeUtf8(String gcsUri, String contentType, String content) {}
    };
  }
}
