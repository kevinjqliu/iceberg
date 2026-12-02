# metadata.json probe results

Modes: **record** changes nothing and logs every use (it is also the baseline), **fail** makes
metadata.json look missing to code outside of catalog implementations, **null** makes the REST
client drop `metadata-location`, **nullall** makes the metadata file location null for code
outside of catalog implementations, for every catalog.

## Tests

| suite | mode | tests | failed | skipped | new failures | new, probe in trace |
|---|---|---|---|---|---|---|
| delta | record | 51 | 0 | 0 | - | - |
| delta | fail | 51 | 0 | 0 | 0 | 0 |
| delta | nullall | 51 | 0 | 0 | 0 | 0 |
| flink-1.20 | record | 5155 | 0 | 495 | - | - |
| flink-1.20 | fail | 5155 | 693 | 495 | 693 | 671 |
| flink-1.20 | null | 5155 | 2 | 495 | 2 | 0 |
| flink-1.20 | nullall | 5155 | 695 | 495 | 695 | 0 |
| flink-2.3 | record | 5310 | 0 | 458 | - | - |
| flink-2.3 | fail | 5310 | 694 | 458 | 694 | 672 |
| flink-2.3 | null | 5310 | 2 | 458 | 2 | 0 |
| flink-2.3 | nullall | 5310 | 696 | 458 | 696 | 0 |
| java | record | 14078 | 0 | 768 | - | - |
| java | fail | 14078 | 55 | 768 | 55 | 43 |
| java | null | 14078 | 38 | 768 | 38 | 0 |
| java | nullall | 14078 | 146 | 768 | 146 | 0 |
| kafka-connect | record | 252 | 4 | 0 | - | - |
| kafka-connect | fail | 260 | 1 | 0 | 0 | 0 |
| kafka-connect | null | 260 | 1 | 0 | 0 | 0 |
| kafka-connect | nullall | 254 | 3 | 0 | 0 | 0 |
| spark-3.5 | record | 5456 | 0 | 1029 | - | - |
| spark-3.5 | fail | 5456 | 176 | 1029 | 176 | 153 |
| spark-3.5 | null | 5456 | 3 | 1029 | 3 | 0 |
| spark-3.5 | nullall | 5456 | 353 | 1029 | 353 | 0 |
| spark-4.2 | record | 6339 | 0 | 1119 | - | - |
| spark-4.2 | fail | 6339 | 184 | 1119 | 184 | 159 |
| spark-4.2 | null | 6339 | 4 | 1119 | 4 | 0 |
| spark-4.2 | nullall | 6339 | 364 | 1119 | 364 | 0 |
| spark-ext-3.5 | record | 2728 | 0 | 180 | - | - |
| spark-ext-3.5 | fail | 2728 | 55 | 180 | 55 | 44 |
| spark-ext-3.5 | null | 2728 | 39 | 180 | 39 | 0 |
| spark-ext-3.5 | nullall | 2728 | 178 | 180 | 178 | 0 |
| spark-ext-4.2 | record | 3023 | 0 | 199 | - | - |
| spark-ext-4.2 | fail | 3023 | 55 | 199 | 55 | 44 |
| spark-ext-4.2 | null | 3023 | 39 | 199 | 39 | 0 |
| spark-ext-4.2 | nullall | 3023 | 178 | 199 | 178 | 0 |

## Call sites outside of catalog implementations (record mode)

The first production frame that asked for the file, its location or the metadata log.
Needs: `bytes` reads the file, `stat` only opens a handle (length or existence), `string`
only uses the location, `log` uses the metadata log, `writes` writes a metadata file.
The last three columns are the new failures whose root-cause frame is this call site.

| call site | needs | suites | test classes | fail | null | nullall |
|---|---|---|---|---|---|---|
| `SerializableTable.<init>` | string | delta,flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 184 |  |  |  |
| `ReachableFileUtil.metadataFileLocations` | log,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 15 |  |  |  |
| `StaticTableOperations.current` | bytes,stat | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 13 | 1457 |  |  |
| `PartitionsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 10 | 135 | 12 | 50 |
| `SnapshotsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 6 | 29 | 6 | 14 |
| `StaticTableOperations.<init>` | string | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 12 |  |  |  |
| `ReachableFileUtil.findFirstExistentPreviousMetadata` | bytes,stat | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 6 |  |  |  |
| `HistoryTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 4 | 10 |  | 8 |
| `MetadataLogEntriesTable.task` | stat,log,string | flink-1.20,flink-2.3,java,spark-ext-3.5,spark-ext-4.2 | 4 | 25 | 4 | 20 |
| `RefsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-ext-3.5,spark-ext-4.2 | 4 | 17 | 4 | 11 |
| `RewriteTablePathUtil.updatePathInMetadataLogs` | log | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 4 |  |  |  |
| `BaseSparkAction.newStaticTable` | string | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 10 |  |  |  |
| `DeleteReachableFilesSparkAction.doExecute` | bytes,stat | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 6 | 44 |  | 36 |
| `SparkCatalog.purgeTable` | stat,string | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 5 |  | 11 | 9 |
| `RewriteTablePathSparkAction.rewriteVersionFile` | writes,log | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 3 |  |  |  |
| `RewriteTablePathSparkAction.fileExist` | stat | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 2 |  |  |  |
| `RewriteTablePathSparkAction.getMetadataLocation` | string | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 2 |  |  |  |
| `RewriteTablePathSparkAction.rewriteVersionFiles` | log | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 2 |  |  |  |
| `RewriteTablePathSparkAction.validateAndSetEndVersion` | string | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 2 |  | 6 | 126 |
| `RewriteTablePathSparkAction.validateVersion` | log,string | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 2 | 48 |  |  |
| `CatalogUtil.dropTableData` | log,string | java | 1 |  |  |  |
| `HMSTablePropertyHelper.hashOf` | log | java | 1 |  |  |  |
| `UnregisterTableResponseParser.toJson` | log | java | 1 |  |  |  |

## Who triggers a reload of a serialized table from the file

| table method | first engine frame | suites | test classes | events |
|---|---|---|---|---|
| `-` | `MetadataTableUtils.createMetadataTableInstance` | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 3 | 204 |
| `SerializableTable.currentSnapshot` | `MetadataTableUtils.createMetadataTableInstance` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 1 | 108 |
| `SerializableTable.currentSnapshot` | `(called from test code)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 2 | 57 |
| `-` | `RewriteTablePathSparkAction.lambda$rewriteVersionFiles$5` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 3 | 1108 |
| `-` | `RewriteTablePathSparkAction.rebuildMetadata` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 2 | 254 |
| `SerializableTable.<init>` | `IcebergSink.checkAndGetTable` | flink-1.20,flink-2.3 | 6 | 2005 |
| `SerializableTable.snapshot` | `DataFileRewritePlanner.processElement` | flink-1.20,flink-2.3 | 4 | 108 |
| `SerializableTable.snapshot` | `DataFileRewriteRunner.processElement` | flink-1.20,flink-2.3 | 3 | 108 |
| `SerializableTable.newScan` | `RemoveDanglingDeletesSparkAction.lambda$findDanglingDeletes$2c6bc39b$1` | spark-3.5,spark-4.2 | 1 | 32 |
| `SerializableTable.specs` | `RemoveDanglingDeletesSparkAction.lambda$findDanglingDeletes$b898f4a1$1` | spark-3.5,spark-4.2 | 1 | 5 |
| `-` | `(called from test code)` | spark-3.5,spark-4.2 | 1 | 4 |
| `SerializableTable.newScan` | `MetadataTableUtils.createMetadataTableInstance` | java | 1 | 22 |
| `SerializableTable.schemas` | `BaseReader$SparkDeleteFilter$FieldLookup.historicSchemas` | spark-4.2 | 1 | 4 |
| `-` | `HistoryTable.task` | java | 1 | 2 |
| `-` | `MetadataLogEntriesTable.task` | java | 1 | 2 |
| `-` | `SnapshotsTable.task` | java | 1 | 2 |
| `-` | `RefsTable.task` | java | 1 | 2 |
| `SerializableTable.newBatchScan` | `MetadataTableUtils.createMetadataTableInstance` | java | 1 | 2 |
| `SerializableTable.newScan` | `(called from test code)` | java | 1 | 1 |

## Accesses made directly by test code (record mode)

426 events from 40 test classes or helpers.

## New failures in fail mode by root-cause frame (1912 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 1457 | `StaticTableOperations.current` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestIcebergSinkBranch.testWriteRowWithTableSchema() |
| 135 | `PartitionsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testPartitionedTable() |
| 109 | `(no production frame)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestFlinkTableSinkCompaction.testSQLCompactionE2e() |
| 48 | `RewriteTablePathSparkAction.validateVersion` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWith3Snapshots(Path, Path) |
| 44 | `DeleteReachableFilesSparkAction.doExecute` | spark-3.5,spark-4.2 | TestDeleteReachableFilesAction.testRemoveFilesActionWhenGarbageCollectionDisabled() |
| 36 | `RewriteUtil.planDataFileRewrite` | flink-1.20,flink-2.3 | TestDataFileRewriteRunner.testPartitionSpecChange() |
| 29 | `SnapshotsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshots() |
| 25 | `MetadataLogEntriesTable.task` | flink-1.20,flink-2.3,java,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testMetadataLogEntries() |
| 17 | `RefsTable.task` | flink-1.20,flink-2.3,java,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshotReferencesMetatable() |
| 10 | `HistoryTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestFlinkMetaDataTable.testHistory() |
| 2 | `ViewMetadataParser.read` | java | TestViewMetadataParser.[1] "v1.metadata.json" |

## New failures in fail mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 328 | flink-1.20 | TestIcebergSink |
| 328 | flink-2.3 | TestIcebergSink |
| 182 | flink-1.20 | TestIcebergCommitter |
| 182 | flink-2.3 | TestIcebergCommitter |
| 72 | flink-1.20 | TestFlinkIcebergSinkV2DistributionMode |
| 72 | flink-2.3 | TestFlinkIcebergSinkV2DistributionMode |
| 71 | spark-3.5 | TestRewriteTablePathsAction |
| 71 | spark-4.2 | TestRewriteTablePathsAction |
| 33 | spark-3.5 | TestMetadataTablesWithPartitionEvolution |
| 33 | spark-4.2 | TestMetadataTablesWithPartitionEvolution |
| 24 | flink-1.20 | TestIcebergSinkV2 |
| 24 | flink-2.3 | TestIcebergSinkV2 |
| 23 | java | TestTableSerialization |
| 22 | spark-3.5 | TestDeleteReachableFilesAction |
| 22 | spark-4.2 | TestDeleteReachableFilesAction |
| 22 | spark-ext-3.5 | TestMetadataTables |
| 22 | spark-ext-4.2 | TestMetadataTables |
| 21 | flink-2.3 | TestIcebergSinkTableMaintenance |
| 20 | flink-1.20 | TestIcebergSinkTableMaintenance |
| 18 | flink-1.20 | TestRewriteDataFiles |
| 18 | flink-2.3 | TestRewriteDataFiles |
| 16 | spark-ext-3.5 | TestRewriteTablePathProcedure |
| 16 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 9 | flink-1.20 | TestFlinkMetaDataTable |
| 9 | flink-2.3 | TestFlinkMetaDataTable |
| 8 | spark-3.5 | TestRemoveDanglingDeleteAction |
| 8 | spark-3.5 | TestIcebergSourceHiveTables |
| 8 | spark-3.5 | TestIcebergSourceHadoopTables |
| 8 | spark-4.2 | TestRemoveDanglingDeleteAction |
| 8 | spark-4.2 | TestIcebergSourceHiveTables |
| 8 | spark-4.2 | TestIcebergSourceHadoopTables |
| 7 | flink-1.20 | TestDataFileRewriteRunner |
| 7 | flink-1.20 | TestEqualityConvertPlanner |
| 7 | flink-1.20 | TestDataFileRewritePlanner |
| 7 | flink-2.3 | TestDataFileRewriteRunner |
| 7 | flink-2.3 | TestEqualityConvertPlanner |
| 7 | flink-2.3 | TestDataFileRewritePlanner |
| 7 | spark-ext-3.5 | TestRemoveOrphanFilesProcedure |
| 7 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 6 | flink-1.20 | TestDataFileRewriteCommitter |

## New failures in null mode by root-cause frame (127 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 24 | `(no production frame)` | java | TestRESTScanPlanning.[10] PARTITIONS |
| 24 | `MetadataTableUtils.metadataTableName` | spark-ext-3.5,spark-ext-4.2 | TestExpireSnapshotsProcedure.testExpireSnapshotsUsingPositionalArgs() |
| 16 | `DeleteOrphanFilesSparkAction$ToFileURI.toFileURI` | spark-ext-3.5,spark-ext-4.2 | TestRemoveOrphanFilesProcedure.testRemoveOrphanFilesProcedureWithEqualAuthorities() |
| 12 | `PartitionsTable.task` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestPartitionedWritesToBranch.testWriteWithOutputSpec() |
| 11 | `SparkCatalog.purgeTable` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestDropTable.testPurgeTable() |
| 10 | `RESTSessionCatalog.registerTable` | java | TestRESTViewCatalog.registerTableThatAlreadyExistsAsView() |
| 6 | `SnapshotsTable.task` | flink-1.20,flink-2.3,spark-ext-3.5,spark-ext-4.2 | TestFlinkCatalogView.testMetadataTableNotRoutedToViewPath() |
| 6 | `RewriteTablePathSparkAction.validateAndSetEndVersion` | spark-ext-3.5,spark-ext-4.2 | TestRewriteTablePathProcedure.testRewriteTablePathWithManifestAndDeleteCounts() |
| 4 | `InMemoryInputFile.content` | java | TestRESTScanPlanning.[5] HISTORY |
| 4 | `MetadataLogEntriesTable.task` | spark-ext-3.5,spark-ext-4.2 | TestMetadataTables.testMetadataLogEntries() |
| 4 | `RefsTable.task` | spark-ext-3.5,spark-ext-4.2 | TestMetadataTables.testSnapshotReferencesMetatable() |
| 4 | `RewriteTablePathUtil.fileName` | spark-ext-3.5,spark-ext-4.2 | TestRewriteTablePathProcedure.testProcedureWithInvalidInput() |
| 2 | `ErrorHandlers$DefaultErrorHandler.accept` | spark-ext-3.5,spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |

## New failures in null mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 12 | spark-ext-3.5 | TestExpireSnapshotsProcedure |
| 12 | spark-ext-3.5 | TestRemoveOrphanFilesProcedure |
| 12 | spark-ext-4.2 | TestExpireSnapshotsProcedure |
| 12 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 8 | java | RESTCompatibilityKitCatalogTests |
| 7 | java | TestLoadTableResponseParser |
| 6 | java | TestFreshnessAwareLoading |
| 6 | spark-ext-3.5 | TestMetadataTables |
| 6 | spark-ext-4.2 | TestMetadataTables |
| 5 | java | TestRESTScanPlanning |
| 5 | spark-ext-3.5 | TestRewriteTablePathProcedure |
| 5 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 4 | java | TestRESTCatalog |
| 4 | java | TestLoadTableResponse |
| 2 | flink-1.20 | TestFlinkCatalogView |
| 2 | flink-2.3 | TestFlinkCatalogView |
| 2 | java | RESTCompatibilityKitViewCatalogTests |
| 1 | java | TestRESTViewCatalog |
| 1 | java | TestRESTViewCatalogWithAssumedViewSupport |
| 1 | spark-3.5 | TestDropTable |
| 1 | spark-3.5 | TestPartitionedWritesToBranch |
| 1 | spark-3.5 | TestPartitionedWrites |
| 1 | spark-4.2 | TestDropTable |
| 1 | spark-4.2 | TestPartitionedWritesToBranch |
| 1 | spark-4.2 | TestPartitionedWrites |
| 1 | spark-4.2 | TestTableEncryption |
| 1 | spark-ext-3.5 | TestMergeOnReadDelete |
| 1 | spark-ext-3.5 | TestRegisterTableProcedure |
| 1 | spark-ext-3.5 | TestRemoteScanPlanning |
| 1 | spark-ext-3.5 | TestCopyOnWriteDelete |
| 1 | spark-ext-4.2 | TestMergeOnReadDelete |
| 1 | spark-ext-4.2 | TestRegisterTableProcedure |
| 1 | spark-ext-4.2 | TestRemoteScanPlanning |
| 1 | spark-ext-4.2 | TestCopyOnWriteDelete |

## New failures in nullall mode by root-cause frame (2610 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 1315 | `SerializableTable.lazyTable` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestIcebergSinkBranch.testWriteRowWithTableSchema() |
| 332 | `(no production frame)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestFlinkTableSinkCompaction.testSQLCompactionE2e() |
| 280 | `DeleteOrphanFilesSparkAction$ToFileURI.toFileURI` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestRewriteDataFilesAction.testParallelPartialProgressWithRewriteFailure() |
| 264 | `MetadataTableUtils.metadataTableName` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestRewriteTablePathsAction.testMoveTheVersionExpireSnapshot() |
| 126 | `RewriteTablePathSparkAction.validateAndSetEndVersion` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWith3Snapshots(Path, Path) |
| 50 | `PartitionsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testPartitionedTable() |
| 36 | `RewriteUtil.planDataFileRewrite` | flink-1.20,flink-2.3 | TestDataFileRewriteRunner.testPartitionSpecChange() |
| 36 | `DeleteReachableFilesSparkAction.doExecute` | spark-3.5,spark-4.2 | TestDeleteReachableFilesAction.testPositionDeleteFiles() |
| 32 | `RewriteTablePathUtil.fileName` | spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | TestRewriteTablePathsAction.testMetadataCompressionWithMetastoreTable() |
| 20 | `MetadataLogEntriesTable.task` | flink-1.20,flink-2.3,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testMetadataLogEntries() |
| 20 | `BaseMetastoreCatalog.registerTable` | java | TestBigQueryCatalog.testRegisterExistingTable() |
| 18 | `HadoopTables.loadMetadataTable` | java | TestStaticTable.testCannotDoIncrementalScanOnMetadataTable() |
| 16 | `RESTSessionCatalog.registerTable` | java | TestRESTViewCatalog.registerTableThatAlreadyExistsAsView() |
| 14 | `SnapshotsTable.task` | flink-1.20,flink-2.3,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshots() |
| 11 | `RefsTable.task` | flink-1.20,flink-2.3,spark-ext-3.5,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshotReferencesMetatable() |
| 9 | `SparkCatalog.purgeTable` | spark-3.5,spark-4.2,spark-ext-4.2 | TestDropTable.testPurgeTable() |
| 8 | `HistoryTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestFlinkMetaDataTable.testHistory() |
| 6 | `TableMetadataParser$Codec.fromFileName` | spark-ext-3.5,spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |
| 5 | `HadoopTables.parseMetadataType` | java | TestStaticTable.testImmutable() |
| 3 | `Iterators.addAll` | flink-1.20 | TestFlinkMetaDataTable.testHistory() |
| 3 | `HiveCatalog.registerTable` | java | TestHiveCatalog.testRegisterExistingTable() |
| 3 | `InMemoryInputFile.content` | java | TestRESTScanPlanning.[5] HISTORY |
| 2 | `ErrorHandlers$DefaultErrorHandler.accept` | spark-ext-3.5,spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |
| 1 | `InMemoryInputFile.exists` | java | TestInMemoryCatalog.unregisterTable() |

## New failures in nullall mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 328 | flink-1.20 | TestIcebergSink |
| 328 | flink-2.3 | TestIcebergSink |
| 182 | flink-1.20 | TestIcebergCommitter |
| 182 | flink-2.3 | TestIcebergCommitter |
| 83 | spark-3.5 | TestRemoveOrphanFilesAction3 |
| 83 | spark-4.2 | TestRemoveOrphanFilesAction3 |
| 72 | flink-1.20 | TestFlinkIcebergSinkV2DistributionMode |
| 72 | flink-2.3 | TestFlinkIcebergSinkV2DistributionMode |
| 72 | spark-3.5 | TestExpireSnapshotsAction |
| 72 | spark-4.2 | TestExpireSnapshotsAction |
| 71 | spark-3.5 | TestRewriteTablePathsAction |
| 71 | spark-4.2 | TestRewriteTablePathsAction |
| 48 | spark-ext-3.5 | TestExpireSnapshotsProcedure |
| 48 | spark-ext-3.5 | TestRemoveOrphanFilesProcedure |
| 48 | spark-ext-4.2 | TestExpireSnapshotsProcedure |
| 48 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 33 | spark-3.5 | TestMetadataTablesWithPartitionEvolution |
| 33 | spark-4.2 | TestMetadataTablesWithPartitionEvolution |
| 24 | flink-1.20 | TestIcebergSinkV2 |
| 24 | flink-2.3 | TestIcebergSinkV2 |
| 24 | spark-3.5 | TestRewriteDataFilesAction |
| 24 | spark-4.2 | TestRewriteDataFilesAction |
| 24 | spark-ext-3.5 | TestSystemFunctionPushDownInRowLevelOperations |
| 24 | spark-ext-4.2 | TestSystemFunctionPushDownInRowLevelOperations |
| 23 | java | TestTableSerialization |
| 22 | spark-3.5 | TestDeleteReachableFilesAction |
| 22 | spark-4.2 | TestDeleteReachableFilesAction |
| 22 | spark-ext-3.5 | TestMetadataTables |
| 22 | spark-ext-4.2 | TestMetadataTables |
| 21 | flink-2.3 | TestIcebergSinkTableMaintenance |
| 20 | flink-1.20 | TestIcebergSinkTableMaintenance |
| 20 | spark-ext-3.5 | TestRewriteTablePathProcedure |
| 20 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 18 | flink-1.20 | TestRewriteDataFiles |
| 18 | flink-2.3 | TestRewriteDataFiles |
| 17 | java | TestTableUtil |
| 13 | java | TestHiveCommits |
| 10 | java | RESTCompatibilityKitCatalogTests |
| 9 | flink-1.20 | TestFlinkMetaDataTable |
| 9 | flink-2.3 | TestFlinkMetaDataTable |

## Static call sites that no test reached

Lines that use the metadata file, its location or the metadata log, and that never
appeared in a probe record of any suite and mode.

| file | line | kind | code |
|---|---|---|---|
| core `AllManifestsTable` | 151 | location | `((BaseTable) table()).operations().current().metadataFileLocation()),` |
| core `CatalogUtil` | 161 | location | `deleteFile(io, metadata.metadataFileLocation(), "metadata");` |
| core `CatalogUtil` | 594 | log | `Sets.newHashSet(base.previousFiles());` |
| core `CatalogUtil` | 599 | log | `removedPreviousMetadataFiles.removeAll(metadata.previousFiles());` |
| core `ManifestsTable` | 85 | location | `location != null ? location : table().operations().current().metadataFileLocation()),` |
| core `TableUtil` | 51 | location | `return serializableTable.metadataFileLocation();` |
| core `UnregisterTableResponseParser` | 69 | location | `if (null == metadata.metadataFileLocation()) {` |

55 of 62 static call sites were reached by at least one test.

## Audit: accesses exempt because a catalog frame was on the stack (record mode, top 60)

| op | exempted by | first frame that asked | suites | count |
|---|---|---|---|---|
| newInputFile | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `(direct)` | delta,flink-1.20,flink-2.3,java,kafka-connect,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 33 |
| write | `BaseMetastoreTableOperations.writeNewMetadata` | `(direct)` | delta,flink-1.20,flink-2.3,java,kafka-connect,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 25 |
| log | `BaseMetastoreTableOperations.writeNewMetadata` | `(direct)` | delta,flink-1.20,flink-2.3,java,kafka-connect,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 25 |
| read | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `(direct)` | delta,flink-1.20,flink-2.3,java,kafka-connect,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 24 |
| write | `HadoopTableOperations.commit` | `(direct)` | delta,flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 22 |
| log | `HadoopTableOperations.commit` | `(direct)` | delta,flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 22 |
| newInputFile | `HadoopTableOperations.updateVersionAndMetadata` | `(direct)` | delta,flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 22 |
| read | `HadoopTableOperations.updateVersionAndMetadata` | `(direct)` | delta,flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 22 |
| location | `JdbcTableOperations.validateMetadataLocation` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 15 |
| location | `JdbcTableOperations.doCommit` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 15 |
| location | `LoadTableResponse$Builder.withTableMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 15 |
| log | `LoadTableResponseParser.toJson` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 15 |
| newInputFile | `BaseViewOperations.lambda$refreshFromMetadataLocation$0` | `ViewMetadataParser.read` | flink-1.20,flink-2.3,java,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 15 |
| location | `HiveTableOperations.doCommit` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 14 |
| location | `RESTTableOperations.updateCurrentMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 13 |
| newInputFile | `BaseMetastoreCatalog.registerTable` | `(direct)` | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 13 |
| read | `BaseMetastoreCatalog.registerTable` | `(direct)` | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 12 |
| log | `BaseMetastoreTableOperations.commit` | `CatalogUtil.deleteRemovedMetadataFiles` | java | 12 |
| location | `BaseMetastoreTableOperations.writeNewMetadataIfRequired` | `(direct)` | java,spark-3.5,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 11 |
| log | `HiveCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 10 |
| location | `HiveCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 10 |
| delete | `HiveCatalog.dropTable` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 10 |
| log | `HadoopCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 9 |
| location | `HadoopCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 9 |
| delete | `HadoopCatalog.dropTable` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 9 |
| location | `InMemoryCatalog$InMemoryTableOperations.doCommit` | `(direct)` | flink-1.20,flink-2.3,java,kafka-connect,spark-ext-3.5,spark-ext-4.2 | 9 |
| delete | `JdbcCatalog.dropView` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-ext-3.5,spark-ext-4.2 | 7 |
| delete | `HiveCatalog.dropView` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 6 |
| delete | `HadoopTableOperations.tryDelete` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 6 |
| log | `HadoopTables.dropTable` | `CatalogUtil.dropTableData` | java,spark-3.5,spark-4.2 | 6 |
| location | `HadoopTables.dropTable` | `CatalogUtil.dropTableData` | java,spark-3.5,spark-4.2 | 6 |
| delete | `HadoopTables.dropTable` | `CatalogUtil.deleteFile` | java,spark-3.5,spark-4.2 | 6 |
| delete | `HiveTableOperations.doCommit` | `HiveOperationsBase.cleanupMetadata` | java,spark-4.2,spark-ext-3.5,spark-ext-4.2 | 6 |
| log | `JdbcCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java | 5 |
| location | `JdbcCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java | 5 |
| delete | `JdbcCatalog.dropTable` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java | 5 |
| newInputFile | `BaseMetastoreViewCatalog.registerView` | `ViewMetadataParser.read` | java | 5 |
| log | `HiveTableOperations.doCommit` | `HMSTablePropertyHelper.hashOf` | spark-3.5,spark-4.2 | 3 |
| log | `HiveTableOperations.checkIntegrityForEncryption` | `HMSTablePropertyHelper.hashOf` | spark-3.5,spark-4.2 | 3 |
| location | `JdbcCatalog.unregisterTable` | `(direct)` | java | 2 |
| location | `JdbcCatalog.unregisterTable` | `StaticTableOperations.<init>` | java | 2 |
| newInputFile | `NessieViewOperations.lambda$doRefresh$1` | `ViewMetadataParser.read` | java | 2 |
| newInputFile | `NessieTableOperations.lambda$doRefresh$1` | `(direct)` | java | 2 |
| read | `NessieTableOperations.lambda$doRefresh$1` | `(direct)` | java | 2 |
| delete | `NessieTableOperations.doCommit` | `(direct)` | java | 2 |
| delete | `BigQueryTableOperations.doCommit` | `(direct)` | java | 2 |
| newInputFile | `HadoopTables.loadMetadataTable` | `StaticTableOperations.current` | java | 2 |
| read | `HadoopTables.loadMetadataTable` | `StaticTableOperations.current` | java | 2 |
| log | `InMemoryCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 2 |
| location | `InMemoryCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 2 |
| delete | `InMemoryCatalog.dropTable` | `CatalogUtil.deleteFile` | java | 2 |
| location | `CatalogHandlers.loadTable` | `(direct)` | java | 2 |
| location | `BaseMetastoreTableOperations.checkCurrentMetadataLocation` | `(direct)` | java | 2 |
| newInputFile | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `TestSparkExecutorCache$CustomInputFile.<init>` | spark-3.5,spark-4.2 | 2 |
| newInputFile | `HadoopTableOperations.updateVersionAndMetadata` | `TestStreamingCheckpointHadoopIO$TrackingFileIO.newInputFile` | spark-3.5,spark-4.2 | 2 |
| newInputFile | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `TestWriteAborts$CustomFileIO.newInputFile` | spark-ext-3.5,spark-ext-4.2 | 2 |
| location | `CatalogHandlers.unregisterTable` | `(direct)` | java | 1 |
| log | `RESTCatalogServlet.execute` | `UnregisterTableResponseParser.toJson` | java | 1 |
| delete | `NessieViewOperations.doCommit` | `(direct)` | java | 1 |
| log | `BigQueryMetastoreCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 1 |
