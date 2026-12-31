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

import com.google.cloud.spanner.SessionPoolOptions;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.function.Supplier;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

  private static final Logger LOG = LoggerFactory.getLogger(SnapshotHelperMain.class);

  @FunctionalInterface
  interface SpannerStateReader {
    SnapshotTimeResolver.SpannerState read(SpannerTarget target);
  }

  private final SpannerStateReader spannerStateReader;
  private final Function<String, BigQuerySnapshotLoader> loaderFactory;
  private final Supplier<GcsClient> gcsClientSupplier;
  private final PrintWriter out;

  SnapshotHelperMain(
      SpannerStateReader spannerStateReader,
      Function<String, BigQuerySnapshotLoader> loaderFactory,
      Supplier<GcsClient> gcsClientSupplier,
      PrintWriter out) {
    this.spannerStateReader = Objects.requireNonNull(spannerStateReader, "spannerStateReader");
    this.loaderFactory = Objects.requireNonNull(loaderFactory, "loaderFactory");
    this.gcsClientSupplier = Objects.requireNonNull(gcsClientSupplier, "gcsClientSupplier");
    this.out = Objects.requireNonNull(out, "out");
  }

  public static void main(String[] args) {
    System.exit(
        createCommandLine(
                SnapshotHelperMain::readSpannerStateFromGcp,
                SnapshotHelperMain::createDefaultLoader,
                GcsClient::createDefault,
                new PrintWriter(System.out, true),
                new PrintWriter(System.err, true))
            .execute(args));
  }

  static CommandLine createCommandLine(
      SpannerStateReader spannerStateReader,
      Function<String, BigQuerySnapshotLoader> loaderFactory,
      Supplier<GcsClient> gcsClientSupplier,
      PrintWriter out,
      PrintWriter err) {
    CommandLine cmd =
        new CommandLine(
            new SnapshotHelperMain(spannerStateReader, loaderFactory, gcsClientSupplier, out));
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

  private static BigQuerySnapshotLoader createDefaultLoader(String destBqProjectId) {
    BigQueryClient bqClient =
        (destBqProjectId == null || destBqProjectId.isBlank())
            ? null
            : BigQueryClient.forProject(destBqProjectId);
    return new BigQuerySnapshotLoader(GcsClient.createDefault(), bqClient);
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
      description = "Resolves a consistent Cloud Spanner snapshot timestamp.")
  static final class PickTimeCommand implements Callable<Integer> {

    @ParentCommand private SnapshotHelperMain parent;

    @Option(
        names = "--srcSpannerProjectId",
        required = true,
        description = "Source GCP project ID hosting the Cloud Spanner instance.")
    String srcSpannerProjectId;

    @Option(
        names = "--srcSpannerInstanceId",
        required = true,
        description = "Source Cloud Spanner instance ID.")
    String srcSpannerInstanceId;

    @Option(
        names = "--srcSpannerDatabaseId",
        required = true,
        description = "Source Cloud Spanner database ID.")
    String srcSpannerDatabaseId;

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
        names = "--latestPointerGcs",
        description =
            "Optional gs:// URI to the latest published snapshot pointer JSON used when"
                + " --lastSnapshotTime is omitted.")
    String latestPointerGcs;

    @Option(
        names = "--force",
        defaultValue = "false",
        description = "Export even if no new SUCCESS ingestion completed since --lastSnapshotTime.")
    boolean force;

    @Option(
        names = "--outputFile",
        description =
            "Optional local file path or gs:// URI where the JSON output is also written.")
    String outputFile;

    @Override
    public Integer call() throws IOException {
      SpannerTarget target =
          new SpannerTarget(
              requireNonBlank("--srcSpannerProjectId", srcSpannerProjectId),
              requireNonBlank("--srcSpannerInstanceId", srcSpannerInstanceId),
              requireNonBlank("--srcSpannerDatabaseId", srcSpannerDatabaseId));
      String trimmedPointer = null;
      if (latestPointerGcs != null) {
        trimmedPointer = requireNonBlank("--latestPointerGcs", latestPointerGcs);
        GcsClient.validateGcsUri(trimmedPointer, true);
      }

      GcsClient gcsClient = null;
      String effectiveLastSnapshotTime = lastSnapshotTime;
      if ((lastSnapshotTime == null || lastSnapshotTime.isBlank())
          && trimmedPointer != null
          && (snapshotTime == null || snapshotTime.isBlank())
          && !force) {
        gcsClient = parent.gcsClientSupplier.get();
        if (gcsClient.exists(trimmedPointer)) {
          BigQuerySnapshotLoader.LatestSnapshotPointer pointer =
              BigQuerySnapshotLoader.LatestSnapshotPointer.parse(
                  gcsClient.readUtf8(trimmedPointer));
          if (pointer.snapshotTimeUtc() == null || pointer.snapshotTimeUtc().isBlank()) {
            throw new IllegalStateException(
                "Latest snapshot pointer at " + trimmedPointer + " is missing snapshot_time_utc");
          }
          effectiveLastSnapshotTime = pointer.snapshotTimeUtc().trim();
          LOG.info(
              "Using last snapshot time {} from {}", effectiveLastSnapshotTime, trimmedPointer);
        } else {
          LOG.info(
              "No latest snapshot pointer found at {}; proceeding without --lastSnapshotTime",
              trimmedPointer);
        }
      }

      SnapshotTimeResolver.Resolution resolution =
          SnapshotTimeResolver.resolve(
              parent.spannerStateReader.read(target),
              snapshotTime,
              effectiveLastSnapshotTime,
              force);
      String json = resolution.toJson();
      if (outputFile != null) {
        String trimmedOutput = requireNonBlank("--outputFile", outputFile);
        if (trimmedOutput.startsWith("gs://")) {
          GcsClient.validateGcsUri(trimmedOutput, true);
          if (gcsClient == null) {
            gcsClient = parent.gcsClientSupplier.get();
          }
          gcsClient.writeUtf8(trimmedOutput, "application/json", json + "\n");
          LOG.info("Wrote snapshot time resolution to {}", trimmedOutput);
        } else {
          Path path = Path.of(trimmedOutput);
          Path dir = path.toAbsolutePath().getParent();
          if (dir != null) Files.createDirectories(dir);
          Files.writeString(path, json + "\n", StandardCharsets.UTF_8);
          LOG.info("Wrote snapshot time resolution to {}", path);
        }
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
        names = "--srcGcsPrefix",
        required = true,
        description = "Source GCS snapshot prefix (<srcGcsPrefix>/tables/<Table>/).")
    String srcGcsPrefix;

    @Option(
        names = "--snapshotId",
        required = true,
        description = "Snapshot ID suffix (for example, 2026_12_30_06_00_00).")
    String snapshotId;

    @Option(
        names = "--destBqProjectId",
        description = "Destination BigQuery GCP project ID (required unless --skipBqLoad is set).")
    String destBqProjectId;

    @Option(
        names = "--destBqDatasetPrefix",
        description =
            "Destination BigQuery dataset prefix (<prefix>_<snapshotId> and <prefix>_latest;"
                + " required unless --skipBqLoad is set).")
    String destBqDatasetPrefix;

    @Option(
        names = "--destBqLocation",
        defaultValue = BigQuerySnapshotLoader.DEFAULT_BQ_LOCATION,
        description = "Destination BigQuery dataset and load location (default: ${DEFAULT-VALUE}).")
    String destBqLocation;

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

    @Option(
        names = "--latestPointerGcs",
        description =
            "Optional gs:// URI for the latest published snapshot pointer JSON (updated after"
                + " _SNAPSHOT_SUMMARY.json on full BigQuery publish).")
    String latestPointerGcs;

    @Override
    public Integer call() throws IOException, InterruptedException {
      BigQuerySnapshotLoader.Config config =
          new BigQuerySnapshotLoader.Config(
              srcGcsPrefix,
              snapshotId,
              destBqProjectId,
              destBqDatasetPrefix,
              destBqLocation,
              DiscoverTablesFn.parseTableList(tables),
              skipBqLoad,
              skipPublish,
              latestPointerGcs);
      String loaderProject = skipBqLoad ? null : config.destBqProjectId();
      SnapshotSummary summary = parent.loaderFactory.apply(loaderProject).loadAndPublish(config);
      parent.out.println(summary.toJson());
      parent.out.flush();
      return CommandLine.ExitCode.OK;
    }
  }
}
