/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.util;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.Set;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;

/**
 * EXPERIMENT ONLY: finds code outside of catalog implementations that touches metadata.json in
 * storage.
 *
 * <p>Controlled by the ICEBERG_MJ_PROBE env var: "record" logs every access that does not come
 * from a catalog implementation, "fail" also makes the file look missing to that caller, "null"
 * drops metadata-location from REST load/commit responses on the client.
 */
public class MetadataJsonProbe {
  // optional config directory: the closest "mj-probe" directory that has a "mode" file, searching
  // upwards from the working directory. Lets a run be configured without environment variables.
  private static final Path CONFIG_DIR = findConfigDir();
  private static final String MODE = resolveMode();
  private static final boolean RECORD = "record".equals(MODE) || "fail".equals(MODE);
  private static final boolean FAIL = "fail".equals(MODE);
  private static final boolean NULL_LOCATION = "null".equals(MODE);
  private static final String DIR = resolveDir();
  private static final String PACKAGE = "org.apache.iceberg";
  private static final String SELF = MetadataJsonProbe.class.getName();

  // frames that mean the access is made by a catalog implementation (or the test REST server)
  private static final Set<String> CATALOG_CLASSES =
      ImmutableSet.of(
          "BaseMetastoreCatalog",
          "BaseMetastoreViewCatalog",
          "HadoopCatalog",
          "HadoopTables",
          "JdbcCatalog",
          "InMemoryCatalog",
          "HiveCatalog",
          "CatalogHandlers",
          "RESTCatalogAdapter",
          "RESTServerCatalogAdapter",
          "RESTCatalogServlet");

  private static final Object LOCK = new Object();

  private MetadataJsonProbe() {}

  private static Path findConfigDir() {
    try {
      Path dir = Paths.get(System.getProperty("user.dir", ".")).toAbsolutePath();
      while (dir != null) {
        Path candidate = dir.resolve("mj-probe");
        if (Files.isRegularFile(candidate.resolve("mode"))) {
          return candidate;
        }

        dir = dir.getParent();
      }
    } catch (RuntimeException e) {
      // fall through: no config directory
    }

    return null;
  }

  private static String resolveMode() {
    String mode = System.getenv("ICEBERG_MJ_PROBE");
    if (mode == null && CONFIG_DIR != null) {
      try {
        mode = new String(Files.readAllBytes(CONFIG_DIR.resolve("mode")), StandardCharsets.UTF_8);
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }

    return mode == null ? "off" : mode.trim().toLowerCase(Locale.ROOT);
  }

  private static String resolveDir() {
    String dir = System.getenv("ICEBERG_MJ_PROBE_DIR");
    if (dir != null) {
      return dir;
    }

    if (CONFIG_DIR != null) {
      return CONFIG_DIR.resolve("out").resolve(MODE).resolve("probe").toString();
    }

    return "/tmp/mj-probe";
  }

  public static boolean nullLocation() {
    return NULL_LOCATION;
  }

  /**
   * Records an access to a metadata.json location made from outside of a catalog implementation.
   *
   * @return true if the caller should behave as if the file does not exist
   */
  public static boolean hide(String location, String op) {
    if (!RECORD || location == null || !location.contains(".metadata.json")) {
      return false;
    }

    String test = "-";
    StringBuilder signature = new StringBuilder();
    for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
      String className = frame.getClassName();
      if (!className.startsWith(PACKAGE) || className.startsWith(SELF)) {
        continue;
      }

      String simpleName = className.substring(className.lastIndexOf('.') + 1);
      String outerName =
          simpleName.contains("$") ? simpleName.substring(0, simpleName.indexOf('$')) : simpleName;
      if (CATALOG_CLASSES.contains(outerName)
          || (simpleName.contains("TableOperations") && !outerName.equals("StaticTableOperations"))
          || simpleName.contains("ViewOperations")) {
        return false;
      }

      if (outerName.startsWith("Test") || outerName.endsWith("TestBase")) {
        // the outermost test frame wins
        test = outerName + "." + frame.getMethodName();
      }

      signature
          .append(simpleName)
          .append('.')
          .append(frame.getMethodName())
          .append(':')
          .append(frame.getLineNumber())
          .append(" < ");
    }

    String line =
        String.join(
                "\t",
                MODE,
                op,
                test,
                Thread.currentThread().getName().replaceAll("[\\t\\n]", " "),
                location.contains("/metadata/") ? "table-or-view" : "other",
                signature.toString())
            + "\n";

    synchronized (LOCK) {
      try {
        Path dir = Paths.get(DIR);
        Files.createDirectories(dir);
        String jvm = ManagementFactory.getRuntimeMXBean().getName().replaceAll("[^A-Za-z0-9]", "_");
        Files.write(
            dir.resolve("probe-" + jvm + ".tsv"),
            line.getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND);
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }

    return FAIL;
  }

  /** An input file that behaves like an object that is not present in storage. */
  public static InputFile missingFile(String location) {
    return new InputFile() {
      @Override
      public long getLength() {
        throw new NotFoundException("[mj-probe] File does not exist: %s", location);
      }

      @Override
      public SeekableInputStream newStream() {
        throw new NotFoundException("[mj-probe] File does not exist: %s", location);
      }

      @Override
      public String location() {
        return location;
      }

      @Override
      public boolean exists() {
        return false;
      }
    };
  }
}
