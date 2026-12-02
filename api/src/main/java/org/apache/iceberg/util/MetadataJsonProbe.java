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
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;

/**
 * EXPERIMENT ONLY: finds code outside of catalog implementations that depends on metadata.json in
 * storage or on its location.
 *
 * <p>Catalog implementations and the test REST server are recognized by their stack frames and are
 * never affected. Every other caller is handled according to the ICEBERG_MJ_PROBE env var (or a
 * "mode" file in the closest "mj-probe" directory above the working directory):
 *
 * <ul>
 *   <li>record: behavior is unchanged. Every read, stat, delete and write of a metadata.json file
 *       is logged, as is every caller of the metadata file location and of the metadata log.
 *   <li>fail: metadata.json looks missing to the caller.
 *   <li>null: the REST client drops metadata-location from load and commit responses.
 *   <li>nullall: the metadata file location is null for the caller, for every catalog.
 * </ul>
 */
public class MetadataJsonProbe {
  private static final Path CONFIG_DIR = findConfigDir();
  private static final String MODE = resolveMode();
  private static final boolean RECORD_FILES = "record".equals(MODE) || "fail".equals(MODE);
  private static final boolean FAIL = "fail".equals(MODE);
  private static final boolean NULL_LOCATION = "null".equals(MODE);
  private static final boolean NULL_ALL = "nullall".equals(MODE);
  private static final boolean RECORD_ACCESSORS = "record".equals(MODE) || NULL_ALL;
  private static final boolean AUDIT = "record".equals(MODE);
  private static final String DIR = resolveDir();
  private static final String PACKAGE = "org.apache.iceberg";
  private static final String SELF = MetadataJsonProbe.class.getName();

  // the test REST server and catalog helpers that do not follow the naming rules below
  private static final Set<String> CATALOG_CLASSES =
      ImmutableSet.of(
          "HadoopTables",
          "CatalogHandlers",
          "RESTCatalogAdapter",
          "RESTServerCatalogAdapter",
          "RESTCatalogServlet",
          "BaseMetastoreOperations",
          "LoadTableResponse",
          "LoadTableResponseParser",
          "NessieIcebergClient");

  // classes named like a catalog that are engine or client code
  private static final Set<String> NOT_CATALOG_IMPLS =
      ImmutableSet.of(
          "RESTCatalog",
          "RESTSessionCatalog",
          "CachingCatalog",
          "BaseSessionCatalog",
          "BaseViewSessionCatalog",
          "SparkCatalog",
          "SparkSessionCatalog",
          "SparkCachedTableCatalog",
          "SparkRewriteTableCatalog",
          "SparkFunctionCatalog",
          "ProcedureCatalog",
          "HasIcebergCatalog",
          "BaseCatalog",
          "FlinkCatalog",
          "Catalog",
          "ViewCatalog",
          "SessionCatalog");

  private static final Set<String> SEEN = ConcurrentHashMap.newKeySet();
  private static final Object LOCK = new Object();

  private MetadataJsonProbe() {}

  public static boolean nullLocation() {
    return NULL_LOCATION;
  }

  /**
   * Records an access to a metadata.json file made from outside of a catalog implementation.
   *
   * @return true if the caller should behave as if the file does not exist
   */
  public static boolean hide(String location, String op) {
    if (!RECORD_FILES || location == null || !location.contains(".metadata.json")) {
      return false;
    }

    String[] caller = caller(op);
    if (caller == null) {
      return false;
    }

    write(op, caller);
    return FAIL;
  }

  /** Records a write of a metadata.json file made from outside of a catalog implementation. */
  public static void wrote(String location) {
    if (RECORD_FILES && location != null && location.contains(".metadata.json")) {
      String[] caller = caller("write");
      if (caller != null) {
        write("write", caller);
      }
    }
  }

  /**
   * Records a caller of the metadata file location from outside of a catalog implementation.
   *
   * @return the location that the caller should see
   */
  public static String location(String location) {
    if (!RECORD_ACCESSORS || location == null) {
      return location;
    }

    String[] caller = caller("location");
    if (caller == null) {
      return location;
    }

    writeOnce("location", caller);
    return NULL_ALL ? null : location;
  }

  /** Records a caller of the metadata log from outside of a catalog implementation. */
  public static void metadataLog() {
    if (RECORD_ACCESSORS) {
      String[] caller = caller("log");
      if (caller != null) {
        writeOnce("log", caller);
      }
    }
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

  /**
   * Returns the outermost test frame and the Iceberg frames of the current stack, or null if the
   * call is made by a catalog implementation.
   */
  private static String[] caller(String op) {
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
      if (isCatalogImpl(simpleName, outerName)) {
        if (AUDIT) {
          // audit trail: which catalog frame exempted which access
          String exemptedBy = simpleName + "." + frame.getMethodName();
          String inner = signature.toString();
          if (SEEN.add("exempt|" + op + '|' + exemptedBy + '|' + inner)) {
            write("exempt-" + op, new String[] {exemptedBy, inner});
          }
        }

        return null;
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

    return new String[] {test, signature.toString()};
  }

  private static boolean isCatalogImpl(String simpleName, String outerName) {
    if (CATALOG_CLASSES.contains(outerName)) {
      return true;
    }

    if (simpleName.contains("TableOperations")
        && !outerName.equals("StaticTableOperations")
        && !simpleName.contains("MetadataTableOperations")) {
      return true;
    }

    if (simpleName.contains("ViewOperations")) {
      return true;
    }

    return outerName.endsWith("Catalog")
        && !NOT_CATALOG_IMPLS.contains(outerName)
        && !outerName.startsWith("Test");
  }

  private static void writeOnce(String op, String[] caller) {
    if (SEEN.add(op + '|' + caller[0] + '|' + caller[1])) {
      write(op, caller);
    }
  }

  private static void write(String op, String[] caller) {
    String line =
        String.join(
                "\t",
                MODE,
                op,
                caller[0],
                Thread.currentThread().getName().replaceAll("[\\t\\n]", " "),
                "-",
                caller[1])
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
        throw new UncheckedIOException(e);
      }
    }
  }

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
        throw new UncheckedIOException(e);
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
}
