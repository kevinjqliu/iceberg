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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** EXPERIMENT ONLY: measures what carrying the table metadata adds to a serialized table. */
class TestSerializableTableSize {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()), required(2, "data", Types.StringType.get()));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).bucket("data", 16).build();

  @TempDir private File tableDir;

  @AfterEach
  void clearTables() {
    TestTables.clearTables();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 100, 1000})
  void serializedSize(int snapshots) throws IOException, ClassNotFoundException {
    TestTables.TestTable table = TestTables.create(tableDir, "size_" + snapshots, SCHEMA, SPEC, 2);
    for (int i = 0; i < snapshots; i += 1) {
      table
          .newFastAppend()
          .appendFile(
              DataFiles.builder(SPEC)
                  .withPath("/path/to/data-" + i + ".parquet")
                  .withFileSizeInBytes(10)
                  .withPartitionPath("data_bucket=" + (i % 16))
                  .withRecordCount(1)
                  .build())
          .commit();
    }

    SerializableTable serializable = (SerializableTable) SerializableTable.copyOf(table);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(serializable);
    }

    Table copy;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      copy = (Table) in.readObject();
    }

    // these are not cached by the serialized table: they come from the carried metadata
    assertThat(copy.currentSnapshot().snapshotId())
        .isEqualTo(table.currentSnapshot().snapshotId());
    assertThat(copy.snapshots()).hasSize(snapshots);

    int jsonLength = TableMetadataParser.toJson(table.ops().current()).length();
    String line =
        String.format(
            "size\t%d\t%d\t%d\t%d%n",
            snapshots, bytes.size(), serializable.metadataSizeInBytes(), jsonLength);
    Path dir =
        Paths.get(System.getenv().getOrDefault("ICEBERG_MJ_PROBE_DIR", tableDir + "/probe"));
    Files.createDirectories(dir);
    Files.write(
        dir.resolve("size-serializable-table.tsv"),
        line.getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.CREATE,
        StandardOpenOption.APPEND);
  }
}
