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

import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.spanner.SessionPoolOptions;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.storage.StorageOptions;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Function;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

/**
 * CLI helper for Cloud Spanner snapshot orchestration, exposing {@code pick-time} and {@code
 * load-and-publish} subcommands.
 */
@Command(
    name = "snapshot-helper",
    mixinStandardHelpOptions = true,
    description =
        "Resolves Spanner snapshot timestamps and loads exported Avro tables to BigQuery.",
    subcommands = {
      SnapshotHelperMain.PickTimeCommand.class,
      SnapshotHelperMain.LoadAndPublishCommand.class
    })
public final class SnapshotHelperMain {

  @FunctionalInterface
  interface SpannerStateReader {
    SnapshotTimeResolver.SpannerState read(SpannerTarget target);
  }

  private final SpannerStateReader spannerStateReader;
  private final Function<String, BigQuerySnapshotLoader> loaderFactory;
  private final PrintWriter out;

  SnapshotHelperMain(
      SpannerStateReader spannerStateReader,
      Function<String, BigQuerySnapshotLoader> loaderFactory,
      PrintWriter out) {
    this.spannerStateReader = Objects.requireNonNull(spannerStateReader, "spannerStateReader");
    this.loaderFactory = Objects.requireNonNull(loaderFactory, "loaderFactory");
    this.out = Objects.requireNonNull(out, "out");
  }

  public static void main(String[] args) {
    System.exit(
        createCommandLine(
                SnapshotHelperMain::readSpannerStateFromGcp,
                SnapshotHelperMain::createDefaultLoader,
                new PrintWriter(System.out, true),
                new PrintWriter(System.err, true))
            .execute(args));
  }

  static CommandLine createCommandLine(
      SpannerStateReader spannerStateReader,
      Function<String, BigQuerySnapshotLoader> loaderFactory,
      PrintWriter out,
      PrintWriter err) {
    CommandLine cmd =
        new CommandLine(new SnapshotHelperMain(spannerStateReader, loaderFactory, out));
    return cmd.setOut(out).setErr(err);
  }

  /** Uses a lightweight default-endpoint Spanner client for short admin and metadata queries. */
  private static SnapshotTimeResolver.SpannerState readSpannerStateFromGcp(SpannerTarget target) {
    SpannerOptions options =
        SpannerOptions.newBuilder()
            .setProjectId(target.projectId())
            .setBuiltInMetricsEnabled(false)
            .setSessionPoolOption(
                SessionPoolOptions.newBuilder().setMinSessions(0).setMaxSessions(2).build())
            .build();
    try (Spanner spanner = options.getService()) {
      return SnapshotTimeResolver.readSpannerState(spanner, target);
    }
  }

  private static BigQuerySnapshotLoader createDefaultLoader(String bqProjectId) {
    BigQuerySnapshotLoader.BigQueryClient bqClient =
        (bqProjectId == null || bqProjectId.isBlank())
            ? null
            : new BigQuerySnapshotLoader.RealBigQueryClient(
                BigQueryOptions.newBuilder().setProjectId(bqProjectId).build().getService());
    return new BigQuerySnapshotLoader(
        new BigQuerySnapshotLoader.GcsSnapshotStorageClient(
            StorageOptions.getDefaultInstance().getService()),
        bqClient);
  }

  private static String requireNonBlank(String flagName, String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(flagName + " must not be blank");
    }
    return value.trim();
  }

  @Command(
      name = "pick-time",
      mixinStandardHelpOptions = true,
      description = "Resolves a consistent snapshot timestamp and table export tier plan.")
  static final class PickTimeCommand implements Callable<Integer> {

    @ParentCommand private SnapshotHelperMain parent;

    @Option(names = "--spannerProjectId", required = true, description = "Spanner GCP project ID.")
    String spannerProjectId;

    @Option(names = "--instanceId", required = true, description = "Cloud Spanner instance ID.")
    String instanceId;

    @Option(names = "--databaseId", required = true, description = "Cloud Spanner database ID.")
    String databaseId;

    @Option(
        names = "--tables",
        description = "Optional comma-separated list of table names to export.")
    String tables;

    @Option(
        names = "--excludeTables",
        description = "Optional comma-separated list of table names to exclude.")
    String excludeTables;

    @Option(
        names = "--snapshotTime",
        description = "Optional explicit RFC3339 snapshot timestamp override.")
    String snapshotTime;

    @Option(
        names = "--lastSnapshotTime",
        description =
            "Optional previous RFC3339 snapshot timestamp for skip-when-unchanged checks.")
    String lastSnapshotTime;

    @Option(
        names = "--force",
        defaultValue = "false",
        description = "Export even if no new SUCCESS ingestion completed since --lastSnapshotTime.")
    boolean force;

    @Option(
        names = "--outputFile",
        description = "Optional local file path where the JSON output is also written.")
    Path outputFile;

    @Override
    public Integer call() throws IOException {
      SpannerTarget target =
          new SpannerTarget(
              requireNonBlank("--spannerProjectId", spannerProjectId),
              requireNonBlank("--instanceId", instanceId),
              requireNonBlank("--databaseId", databaseId));
      SnapshotTimeResolver.Resolution resolution =
          SnapshotTimeResolver.resolve(
              parent.spannerStateReader.read(target),
              snapshotTime,
              lastSnapshotTime,
              tables,
              excludeTables,
              force);
      String json = resolution.toJson();
      if (outputFile != null) {
        Path dir = outputFile.toAbsolutePath().getParent();
        if (dir != null) Files.createDirectories(dir);
        Files.writeString(outputFile, json + "\n", StandardCharsets.UTF_8);
      }
      parent.out.println(json);
      parent.out.flush();
      return CommandLine.ExitCode.OK;
    }
  }

  @Command(
      name = "load-and-publish",
      mixinStandardHelpOptions = true,
      description =
          "Validates GCS Avro exports, loads BigQuery tables, updates _latest views, and writes"
              + " _SNAPSHOT_SUMMARY.json.")
  static final class LoadAndPublishCommand implements Callable<Integer> {

    @ParentCommand private SnapshotHelperMain parent;

    @Option(
        names = "--outputPrefix",
        required = true,
        description = "GCS snapshot output prefix (<outputPrefix>/tables/<Table>/).")
    String outputPrefix;

    @Option(
        names = "--snapshotId",
        required = true,
        description = "Snapshot ID suffix (for example, 2026_12_30_06_00_00).")
    String snapshotId;

    @Option(
        names = "--bqProjectId",
        description = "BigQuery GCP project ID (required unless --skipBqLoad is set).")
    String bqProjectId;

    @Option(
        names = "--bqDatasetPrefix",
        description =
            "BigQuery dataset prefix (<prefix>_<snapshotId> and <prefix>_latest; required unless"
                + " --skipBqLoad is set).")
    String bqDatasetPrefix;

    @Option(
        names = "--bqLocation",
        defaultValue = BigQuerySnapshotLoader.DEFAULT_BQ_LOCATION,
        description = "BigQuery dataset and load location (default: ${DEFAULT-VALUE}).")
    String bqLocation;

    @Option(
        names = "--tables",
        description = "Optional comma-separated list of table names to validate and load.")
    String tables;

    @Option(
        names = "--skipBqLoad",
        defaultValue = "false",
        description = "Validate GCS exports without loading BigQuery tables or updating views.")
    boolean skipBqLoad;

    @Option(
        names = "--skipPublish",
        defaultValue = "false",
        description = "Skip updating _latest views and writing _SNAPSHOT_SUMMARY.json.")
    boolean skipPublish;

    @Override
    public Integer call() throws IOException, InterruptedException {
      BigQuerySnapshotLoader.Config config =
          new BigQuerySnapshotLoader.Config(
              outputPrefix,
              snapshotId,
              bqProjectId,
              bqDatasetPrefix,
              bqLocation,
              DiscoverTablesFn.parseTableList(tables),
              skipBqLoad,
              skipPublish);
      String loaderProject = skipBqLoad ? null : config.bqProjectId();
      SnapshotSummary summary = parent.loaderFactory.apply(loaderProject).loadAndPublish(config);
      parent.out.println(summary.toJson());
      parent.out.flush();
      return CommandLine.ExitCode.OK;
    }
  }
}
