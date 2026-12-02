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

import java.io.File;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestStaticDataTask {
  private static final Schema SCHEMA = new Schema(required(1, "id", Types.IntegerType.get()));

  @TempDir private File tableDir;

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"SNAPSHOTS", "HISTORY", "REFS", "PARTITIONS", "METADATA_LOG_ENTRIES"})
  void planningDoesNotAccessMetadataFile(MetadataTableType type) throws IOException {
    Table table = new HadoopTables(new Configuration()).create(SCHEMA, tableDir.toString());
    table
        .newFastAppend()
        .appendFile(
            DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(tableDir + "/data/file.parquet")
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build())
        .commit();

    Table metadataTable = MetadataTableUtils.createMetadataTableInstance(table, type);
    TableMetadata current = ((HasTableOperations) table).operations().current();
    table.io().deleteFile(current.metadataFileLocation());

    try (CloseableIterable<FileScanTask> tasks = metadataTable.newScan().planFiles()) {
      assertThat(tasks).hasSize(1);
    }
  }
}
