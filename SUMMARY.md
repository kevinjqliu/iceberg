# metadata.json probe results

Modes: **record** changes nothing and logs every use (it is also the baseline), **fail** makes
metadata.json look missing to code outside of catalog implementations, **null** makes the REST
client drop `metadata-location`, **nullall** makes the metadata file location null for code
outside of catalog implementations, for every catalog.

## Tests

| suite | mode | tests | failed | skipped | new failures | new, probe in trace |
|---|---|---|---|---|---|---|
| flink-1.20 | record | 5155 | 0 | 495 | - | - |
| flink-1.20 | fail | 5155 | 681 | 495 | 681 | 659 |
| flink-1.20 | nullall | 5155 | 695 | 495 | 695 | 0 |
| flink-2.3 | record | 5334 | 0 | 458 | - | - |
| flink-2.3 | fail | 5334 | 57 | 458 | 57 | 29 |
| flink-2.3 | nullall | 5334 | 95 | 458 | 95 | 0 |
| java | record | 14083 | 0 | 768 | - | - |
| java | fail | 14083 | 50 | 768 | 50 | 38 |
| java | nullall | 14083 | 151 | 768 | 151 | 0 |
| spark-3.5 | record | 5456 | 0 | 1029 | - | - |
| spark-3.5 | fail | 5456 | 116 | 1029 | 116 | 93 |
| spark-3.5 | nullall | 5456 | 353 | 1029 | 353 | 0 |
| spark-4.2 | record | 6339 | 0 | 1119 | - | - |
| spark-4.2 | fail | 6339 | 122 | 1119 | 122 | 97 |
| spark-4.2 | nullall | 6339 | 364 | 1119 | 364 | 0 |
| spark-ext-4.2 | record | 3023 | 0 | 199 | - | - |
| spark-ext-4.2 | fail | 3023 | 23 | 199 | 23 | 12 |
| spark-ext-4.2 | nullall | 3023 | 178 | 199 | 178 | 0 |

## Call sites outside of catalog implementations (record mode)

The first production frame that asked for the file, its location or the metadata log.
Needs: `bytes` reads the file, `stat` only opens a handle (length or existence), `string`
only uses the location, `log` uses the metadata log, `writes` writes a metadata file.
The last three columns are the new failures whose root-cause frame is this call site.

| call site | needs | suites | test classes | fail | null | nullall |
|---|---|---|---|---|---|---|
| `SerializableTable.<init>` | string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 182 |  |  |  |
| `ReachableFileUtil.metadataFileLocations` | log,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 15 |  |  |  |
| `StaticTableOperations.current` | bytes,stat | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 13 | 815 |  |  |
| `PartitionsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 11 |  |  | 40 |
| `SnapshotsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 7 |  |  | 17 |
| `HistoryTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 5 |  |  | 10 |
| `StaticTableOperations.<init>` | string | java,spark-3.5,spark-4.2,spark-ext-4.2 | 12 |  |  |  |
| `ReachableFileUtil.findFirstExistentPreviousMetadata` | bytes,stat | java,spark-3.5,spark-4.2,spark-ext-4.2 | 6 |  |  |  |
| `MetadataLogEntriesTable.task` | stat,log,string | flink-1.20,flink-2.3,java,spark-ext-4.2 | 5 |  |  | 11 |
| `RefsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-ext-4.2 | 5 |  |  | 8 |
| `RewriteTablePathUtil.updatePathInMetadataLogs` | log | java,spark-3.5,spark-4.2,spark-ext-4.2 | 4 |  |  |  |
| `BaseSparkAction.newStaticTable` | string | spark-3.5,spark-4.2,spark-ext-4.2 | 10 |  |  |  |
| `DeleteReachableFilesSparkAction.doExecute` | bytes,stat | spark-3.5,spark-4.2,spark-ext-4.2 | 6 | 44 |  | 36 |
| `SparkCatalog.purgeTable` | stat,string | spark-3.5,spark-4.2,spark-ext-4.2 | 5 |  |  | 9 |
| `RewriteTablePathSparkAction.rewriteVersionFile` | writes,log | spark-3.5,spark-4.2,spark-ext-4.2 | 3 |  |  |  |
| `RewriteTablePathSparkAction.fileExist` | stat | spark-3.5,spark-4.2,spark-ext-4.2 | 2 |  |  |  |
| `RewriteTablePathSparkAction.getMetadataLocation` | string | spark-3.5,spark-4.2,spark-ext-4.2 | 2 |  |  |  |
| `RewriteTablePathSparkAction.rewriteVersionFiles` | log | spark-3.5,spark-4.2,spark-ext-4.2 | 2 |  |  |  |
| `RewriteTablePathSparkAction.validateAndSetEndVersion` | string | spark-3.5,spark-4.2,spark-ext-4.2 | 2 |  |  | 114 |
| `RewriteTablePathSparkAction.validateVersion` | log,string | spark-3.5,spark-4.2,spark-ext-4.2 | 2 | 44 |  |  |
| `CatalogUtil.dropTableData` | log,string | java | 1 |  |  |  |
| `HMSTablePropertyHelper.hashOf` | log | java | 1 |  |  |  |
| `UnregisterTableResponseParser.toJson` | log | java | 1 |  |  |  |

## Who triggers a reload of a serialized table from the file

| table method | first engine frame | suites | test classes | events |
|---|---|---|---|---|
| `SerializableTable.currentSnapshot` | `MetadataTableUtils.createMetadataTableInstance` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 1 | 108 |
| `SerializableTable.currentSnapshot` | `(called from test code)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 2 | 57 |
| `-` | `MetadataTableUtils.createMetadataTableInstance` | java,spark-3.5,spark-4.2,spark-ext-4.2 | 3 | 188 |
| `-` | `RewriteTablePathSparkAction.lambda$rewriteVersionFiles$5` | spark-3.5,spark-4.2,spark-ext-4.2 | 3 | 1088 |
| `-` | `RewriteTablePathSparkAction.rebuildMetadata` | spark-3.5,spark-4.2,spark-ext-4.2 | 2 | 234 |
| `SerializableTable.snapshot` | `DataFileRewritePlanner.processElement` | flink-1.20,flink-2.3 | 4 | 108 |
| `SerializableTable.snapshot` | `DataFileRewriteRunner.processElement` | flink-1.20,flink-2.3 | 3 | 108 |
| `SerializableTable.newScan` | `RemoveDanglingDeletesSparkAction.lambda$findDanglingDeletes$2c6bc39b$1` | spark-3.5,spark-4.2 | 1 | 32 |
| `SerializableTable.specs` | `RemoveDanglingDeletesSparkAction.lambda$findDanglingDeletes$b898f4a1$1` | spark-3.5,spark-4.2 | 1 | 5 |
| `-` | `(called from test code)` | spark-3.5,spark-4.2 | 1 | 4 |
| `SerializableTable.<init>` | `IcebergSink.checkAndGetTable` | flink-1.20 | 6 | 1002 |
| `SerializableTable.newScan` | `MetadataTableUtils.createMetadataTableInstance` | java | 1 | 22 |
| `SerializableTable.schemas` | `BaseReader$SparkDeleteFilter$FieldLookup.historicSchemas` | spark-4.2 | 1 | 4 |
| `-` | `HistoryTable.task` | java | 1 | 2 |
| `-` | `MetadataLogEntriesTable.task` | java | 1 | 2 |
| `-` | `SnapshotsTable.task` | java | 1 | 2 |
| `-` | `RefsTable.task` | java | 1 | 2 |
| `SerializableTable.newBatchScan` | `MetadataTableUtils.createMetadataTableInstance` | java | 1 | 2 |
| `SerializableTable.newScan` | `(called from test code)` | java | 1 | 1 |

## Accesses made directly by test code (record mode)

442 events from 42 test classes or helpers.

## New failures in fail mode by root-cause frame (1049 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 815 | `StaticTableOperations.current` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestIcebergSink.testWriteRowWithTableRefreshInterval() |
| 108 | `(no production frame)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkTableSinkCompaction.testSQLCompactionE2e() |
| 44 | `DeleteReachableFilesSparkAction.doExecute` | spark-3.5,spark-4.2 | TestDeleteReachableFilesAction.testRemoveFilesActionWhenGarbageCollectionDisabled() |
| 44 | `RewriteTablePathSparkAction.validateVersion` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWith3Snapshots(Path, Path) |
| 36 | `RewriteUtil.planDataFileRewrite` | flink-1.20,flink-2.3 | TestDataFileRewriteRunner.testPartitionSpecChange() |
| 2 | `ViewMetadataParser.read` | java | TestViewMetadataParser.[1] "v1.metadata.json" |

## New failures in fail mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 328 | flink-1.20 | TestIcebergSink |
| 182 | flink-1.20 | TestIcebergCommitter |
| 72 | flink-1.20 | TestFlinkIcebergSinkV2DistributionMode |
| 71 | spark-3.5 | TestRewriteTablePathsAction |
| 71 | spark-4.2 | TestRewriteTablePathsAction |
| 24 | flink-1.20 | TestIcebergSinkV2 |
| 23 | java | TestTableSerialization |
| 22 | spark-3.5 | TestDeleteReachableFilesAction |
| 22 | spark-4.2 | TestDeleteReachableFilesAction |
| 20 | flink-1.20 | TestIcebergSinkTableMaintenance |
| 18 | flink-1.20 | TestRewriteDataFiles |
| 18 | flink-2.3 | TestRewriteDataFiles |
| 16 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 8 | spark-3.5 | TestRemoveDanglingDeleteAction |
| 8 | spark-4.2 | TestRemoveDanglingDeleteAction |
| 7 | flink-1.20 | TestEqualityConvertPlanner |
| 7 | flink-1.20 | TestDataFileRewriteRunner |
| 7 | flink-1.20 | TestDataFileRewritePlanner |
| 7 | flink-2.3 | TestEqualityConvertPlanner |
| 7 | flink-2.3 | TestDataFileRewriteRunner |
| 7 | flink-2.3 | TestDataFileRewritePlanner |
| 7 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 6 | flink-1.20 | TestDataFileRewriteCommitter |
| 6 | flink-2.3 | TestIcebergSinkTableMaintenance |
| 6 | flink-2.3 | TestDataFileRewriteCommitter |
| 6 | spark-3.5 | TestRewriteDataFilesAction |
| 6 | spark-4.2 | TestRewriteDataFilesAction |
| 4 | flink-1.20 | TestFlinkTableSinkCompaction |
| 4 | flink-1.20 | TestIcebergSinkBranch |
| 4 | flink-2.3 | TestFlinkTableSinkCompaction |
| 4 | java | TestBranchVisibility |
| 4 | spark-3.5 | TestTableSerialization |
| 4 | spark-4.2 | TestTableSerialization |
| 4 | spark-4.2 | TestSparkReaderDeletes |
| 3 | java | TestCatalogUtilDropTable |
| 3 | java | TestHiveCommits |
| 3 | spark-3.5 | TestDropTable |
| 3 | spark-4.2 | TestDropTable |
| 2 | flink-1.20 | TestTableSerialization |
| 2 | flink-2.3 | TestTableSerialization |

## New failures in null mode by root-cause frame (0 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|

## New failures in null mode by test class (top 40)

| count | suite | class |
|---|---|---|

## New failures in nullall mode by root-cause frame (1836 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 684 | `SerializableTable.lazyTable` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestIcebergSink.testWriteRowWithTableRefreshInterval() |
| 318 | `(no production frame)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkTableSinkCompaction.testSQLCompactionE2e() |
| 246 | `DeleteOrphanFilesSparkAction$ToFileURI.toFileURI` | spark-3.5,spark-4.2,spark-ext-4.2 | TestDeleteReachableFilesAction.testIgnoreMetadataFilesNotFound() |
| 216 | `MetadataTableUtils.metadataTableName` | spark-3.5,spark-4.2,spark-ext-4.2 | TestExpireSnapshotsAction.testExpireFileDeletionMostExpired() |
| 114 | `RewriteTablePathSparkAction.validateAndSetEndVersion` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWith3Snapshots(Path, Path) |
| 40 | `PartitionsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testPartitionedTable() |
| 36 | `RewriteUtil.planDataFileRewrite` | flink-1.20,flink-2.3 | TestDataFileRewriteRunner.testPartitionSpecChange() |
| 36 | `DeleteReachableFilesSparkAction.doExecute` | spark-3.5,spark-4.2 | TestDeleteReachableFilesAction.testPositionDeleteFiles() |
| 24 | `RewriteTablePathUtil.fileName` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testMetadataCompressionWithMetastoreTable() |
| 20 | `BaseMetastoreCatalog.registerTable` | java | TestBigQueryCatalog.testRegisterExistingTable() |
| 18 | `HadoopTables.loadMetadataTable` | java | TestStaticTable.testCannotDoIncrementalScanOnMetadataTable() |
| 17 | `SnapshotsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshots() |
| 16 | `RESTSessionCatalog.registerTable` | java | RESTCompatibilityKitCatalogTests.testRegisterExistingTable() |
| 11 | `MetadataLogEntriesTable.task` | flink-1.20,flink-2.3,java,spark-ext-4.2 | TestFlinkMetaDataTable.testMetadataLogEntries() |
| 10 | `HistoryTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestFlinkMetaDataTable.testHistory() |
| 9 | `SparkCatalog.purgeTable` | spark-3.5,spark-4.2,spark-ext-4.2 | TestDropTable.testPurgeTable() |
| 8 | `RefsTable.task` | flink-1.20,flink-2.3,java,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshotReferencesMetatable() |
| 5 | `HadoopTables.parseMetadataType` | java | TestStaticTable.testImmutable() |
| 3 | `HiveCatalog.registerTable` | java | TestHiveCatalog.testRegisterExistingTable() |
| 3 | `TableMetadataParser$Codec.fromFileName` | spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |
| 1 | `InMemoryInputFile.exists` | java | TestInMemoryCatalog.unregisterTable() |
| 1 | `ErrorHandlers$DefaultErrorHandler.accept` | spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |

## New failures in nullall mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 328 | flink-1.20 | TestIcebergSink |
| 182 | flink-1.20 | TestIcebergCommitter |
| 83 | spark-3.5 | TestRemoveOrphanFilesAction3 |
| 83 | spark-4.2 | TestRemoveOrphanFilesAction3 |
| 72 | flink-1.20 | TestFlinkIcebergSinkV2DistributionMode |
| 72 | spark-3.5 | TestExpireSnapshotsAction |
| 72 | spark-4.2 | TestExpireSnapshotsAction |
| 71 | spark-3.5 | TestRewriteTablePathsAction |
| 71 | spark-4.2 | TestRewriteTablePathsAction |
| 48 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 48 | spark-ext-4.2 | TestExpireSnapshotsProcedure |
| 33 | spark-3.5 | TestMetadataTablesWithPartitionEvolution |
| 33 | spark-4.2 | TestMetadataTablesWithPartitionEvolution |
| 24 | flink-1.20 | TestIcebergSinkV2 |
| 24 | flink-2.3 | TestIcebergSink |
| 24 | spark-3.5 | TestRewriteDataFilesAction |
| 24 | spark-4.2 | TestRewriteDataFilesAction |
| 24 | spark-ext-4.2 | TestSystemFunctionPushDownInRowLevelOperations |
| 23 | java | TestTableSerialization |
| 22 | spark-3.5 | TestDeleteReachableFilesAction |
| 22 | spark-4.2 | TestDeleteReachableFilesAction |
| 22 | spark-ext-4.2 | TestMetadataTables |
| 20 | flink-1.20 | TestIcebergSinkTableMaintenance |
| 20 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 18 | flink-1.20 | TestRewriteDataFiles |
| 18 | flink-2.3 | TestRewriteDataFiles |
| 17 | java | TestTableUtil |
| 13 | java | TestHiveCommits |
| 10 | java | RESTCompatibilityKitCatalogTests |
| 9 | flink-1.20 | TestFlinkMetaDataTable |
| 9 | flink-2.3 | TestFlinkMetaDataTable |
| 9 | spark-3.5 | TestIcebergSourceHiveTables |
| 9 | spark-3.5 | TestIcebergSourceHadoopTables |
| 9 | spark-4.2 | TestIcebergSourceHiveTables |
| 9 | spark-4.2 | TestIcebergSourceHadoopTables |
| 8 | java | TestFreshnessAwareLoading |
| 8 | spark-3.5 | TestRemoveDanglingDeleteAction |
| 8 | spark-4.2 | TestRemoveDanglingDeleteAction |
| 7 | flink-1.20 | TestEqualityConvertPlanner |
| 7 | flink-1.20 | TestDataFileRewriteRunner |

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
| newInputFile | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 26 |
| write | `HadoopTableOperations.commit` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 19 |
| log | `HadoopTableOperations.commit` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 19 |
| newInputFile | `HadoopTableOperations.updateVersionAndMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 19 |
| read | `HadoopTableOperations.updateVersionAndMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 19 |
| write | `BaseMetastoreTableOperations.writeNewMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 19 |
| log | `BaseMetastoreTableOperations.writeNewMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 19 |
| read | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 18 |
| newInputFile | `BaseViewOperations.lambda$refreshFromMetadataLocation$0` | `ViewMetadataParser.read` | flink-1.20,flink-2.3,java,spark-4.2,spark-ext-4.2 | 13 |
| location | `LoadTableResponse$Builder.withTableMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 13 |
| log | `LoadTableResponseParser.toJson` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 13 |
| location | `JdbcTableOperations.validateMetadataLocation` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 13 |
| location | `JdbcTableOperations.doCommit` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 13 |
| location | `HiveTableOperations.doCommit` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 12 |
| newInputFile | `BaseMetastoreCatalog.registerTable` | `(direct)` | java,spark-3.5,spark-4.2,spark-ext-4.2 | 12 |
| log | `BaseMetastoreTableOperations.commit` | `CatalogUtil.deleteRemovedMetadataFiles` | java | 12 |
| location | `RESTTableOperations.updateCurrentMetadata` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 11 |
| read | `BaseMetastoreCatalog.registerTable` | `(direct)` | java,spark-3.5,spark-4.2,spark-ext-4.2 | 11 |
| log | `HiveCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 10 |
| location | `HiveCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 10 |
| delete | `HiveCatalog.dropTable` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 10 |
| location | `BaseMetastoreTableOperations.writeNewMetadataIfRequired` | `(direct)` | java,spark-3.5,spark-4.2,spark-ext-4.2 | 10 |
| log | `HadoopCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 9 |
| location | `HadoopCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 9 |
| delete | `HadoopCatalog.dropTable` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 9 |
| delete | `JdbcCatalog.dropView` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-ext-4.2 | 6 |
| delete | `HadoopTableOperations.tryDelete` | `(direct)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 6 |
| location | `InMemoryCatalog$InMemoryTableOperations.doCommit` | `(direct)` | flink-1.20,flink-2.3,java,spark-ext-4.2 | 6 |
| log | `HadoopTables.dropTable` | `CatalogUtil.dropTableData` | java,spark-3.5,spark-4.2 | 6 |
| location | `HadoopTables.dropTable` | `CatalogUtil.dropTableData` | java,spark-3.5,spark-4.2 | 6 |
| delete | `HadoopTables.dropTable` | `CatalogUtil.deleteFile` | java,spark-3.5,spark-4.2 | 6 |
| delete | `HiveCatalog.dropView` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java,spark-4.2,spark-ext-4.2 | 5 |
| log | `JdbcCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java | 5 |
| location | `JdbcCatalog.dropTable` | `CatalogUtil.dropTableData` | flink-1.20,flink-2.3,java | 5 |
| delete | `JdbcCatalog.dropTable` | `CatalogUtil.deleteFile` | flink-1.20,flink-2.3,java | 5 |
| newInputFile | `BaseMetastoreViewCatalog.registerView` | `ViewMetadataParser.read` | java | 5 |
| delete | `HiveTableOperations.doCommit` | `HiveOperationsBase.cleanupMetadata` | java,spark-4.2,spark-ext-4.2 | 4 |
| log | `HiveTableOperations.doCommit` | `HMSTablePropertyHelper.hashOf` | spark-3.5,spark-4.2 | 3 |
| log | `HiveTableOperations.checkIntegrityForEncryption` | `HMSTablePropertyHelper.hashOf` | spark-3.5,spark-4.2 | 3 |
| log | `InMemoryCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 2 |
| location | `InMemoryCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 2 |
| delete | `InMemoryCatalog.dropTable` | `CatalogUtil.deleteFile` | java | 2 |
| newInputFile | `HadoopTables.loadMetadataTable` | `StaticTableOperations.current` | java | 2 |
| read | `HadoopTables.loadMetadataTable` | `StaticTableOperations.current` | java | 2 |
| location | `CatalogHandlers.loadTable` | `(direct)` | java | 2 |
| location | `JdbcCatalog.unregisterTable` | `(direct)` | java | 2 |
| location | `JdbcCatalog.unregisterTable` | `StaticTableOperations.<init>` | java | 2 |
| delete | `BigQueryTableOperations.doCommit` | `(direct)` | java | 2 |
| newInputFile | `NessieTableOperations.lambda$doRefresh$1` | `(direct)` | java | 2 |
| read | `NessieTableOperations.lambda$doRefresh$1` | `(direct)` | java | 2 |
| delete | `NessieTableOperations.doCommit` | `(direct)` | java | 2 |
| newInputFile | `NessieViewOperations.lambda$doRefresh$1` | `ViewMetadataParser.read` | java | 2 |
| location | `BaseMetastoreTableOperations.checkCurrentMetadataLocation` | `(direct)` | java | 2 |
| newInputFile | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `TestSparkExecutorCache$CustomInputFile.<init>` | spark-3.5,spark-4.2 | 2 |
| newInputFile | `HadoopTableOperations.updateVersionAndMetadata` | `TestStreamingCheckpointHadoopIO$TrackingFileIO.newInputFile` | spark-3.5,spark-4.2 | 2 |
| location | `TestTables$TestTableOperations.commit` | `(direct)` | java | 1 |
| newInputFile | `HadoopTables.load` | `StaticTableOperations.current` | java | 1 |
| read | `HadoopTables.load` | `StaticTableOperations.current` | java | 1 |
| location | `InMemoryCatalog.unregisterTable` | `StaticTableOperations.<init>` | java | 1 |
| log | `BigQueryMetastoreCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 1 |
