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

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/** Thin Google Cloud Storage client for snapshot directory listing, markers, and JSON receipts. */
public class GcsClient {

  private final Storage storage;

  public GcsClient(Storage storage) {
    this.storage = Objects.requireNonNull(storage, "storage");
  }

  /** Subclass constructor for in-memory test doubles. */
  protected GcsClient() {
    this.storage = null;
  }

  public static GcsClient createDefault() {
    return new GcsClient(StorageOptions.getDefaultInstance().getService());
  }

  public List<String> listSubdirectories(String gcsPrefix) {
    BlobId parsed = parseGcsUri(gcsPrefix, false);
    String prefix = parsed.getName();
    if (!prefix.isEmpty() && !prefix.endsWith("/")) {
      prefix += "/";
    }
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
        if (!relative.isEmpty()) {
          dirs.add(relative);
        }
      }
    }
    return List.copyOf(dirs);
  }

  public boolean exists(String gcsUri) {
    return storage.get(parseGcsUri(gcsUri, true)) != null;
  }

  public String readUtf8(String gcsUri) throws IOException {
    return new String(storage.readAllBytes(parseGcsUri(gcsUri, true)), StandardCharsets.UTF_8);
  }

  public void writeUtf8(String gcsUri, String contentType, String content) throws IOException {
    BlobInfo info =
        BlobInfo.newBuilder(parseGcsUri(gcsUri, true)).setContentType(contentType).build();
    storage.create(info, content.getBytes(StandardCharsets.UTF_8));
  }

  static void validateGcsUri(String gcsUri, boolean requireObjectName) {
    parseGcsUri(gcsUri, requireObjectName);
  }

  public static BlobId parseGcsUri(String gcsUri, boolean requireObjectName) {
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

  static String stripTrailingSlashes(String value) {
    String s = value.trim();
    while (s.endsWith("/")) {
      s = s.substring(0, s.length() - 1);
    }
    return s;
  }
}
