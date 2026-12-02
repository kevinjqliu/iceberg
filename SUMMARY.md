# metadata.json probe results

Modes: **record** changes nothing and logs every use (it is also the baseline), **fail** makes
metadata.json look missing to code outside of catalog implementations, **null** makes the REST
client drop `metadata-location`, **nullall** makes the metadata file location null for code
outside of catalog implementations, for every catalog.

## Tests

| suite | mode | tests | failed | skipped | new failures | new, probe in trace |
|---|---|---|---|---|---|---|
| flink-1.20 | record | 5155 | 0 | 495 | - | - |
| flink-1.20 | fail | 5155 | 19 | 495 | 19 | 19 |
| flink-1.20 | nullall | 5155 | 21 | 495 | 21 | 0 |
| flink-2.3 | record | 5310 | 0 | 458 | - | - |
| flink-2.3 | fail | 5310 | 19 | 458 | 19 | 19 |
| flink-2.3 | nullall | 5310 | 21 | 458 | 21 | 0 |
| java | record | 14081 | 0 | 768 | - | - |
| java | fail | 14081 | 34 | 768 | 34 | 22 |
| java | nullall | 14081 | 142 | 768 | 142 | 0 |
| spark-3.5 | record | 5456 | 0 | 1029 | - | - |
| spark-3.5 | fail | 5456 | 156 | 1029 | 156 | 133 |
| spark-3.5 | nullall | 5456 | 333 | 1029 | 333 | 0 |
| spark-4.2 | record | 6339 | 0 | 1119 | - | - |
| spark-4.2 | fail | 6339 | 160 | 1119 | 160 | 135 |
| spark-4.2 | nullall | 6339 | 340 | 1119 | 340 | 0 |
| spark-ext-4.2 | record | 3023 | 0 | 199 | - | - |
| spark-ext-4.2 | fail | 3023 | 55 | 199 | 55 | 44 |
| spark-ext-4.2 | nullall | 3023 | 178 | 199 | 178 | 0 |

## Call sites outside of catalog implementations (record mode)

The first production frame that asked for the file, its location or the metadata log.
Needs: `bytes` reads the file, `stat` only opens a handle (length or existence), `string`
only uses the location, `log` uses the metadata log, `writes` writes a metadata file.
The last three columns are the new failures whose root-cause frame is this call site.

| call site | needs | suites | test classes | fail | null | nullall |
|---|---|---|---|---|---|---|
| `SerializableTable.compress` | log | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 188 |  |  |  |
| `SerializableTable.<init>` | string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 182 |  |  |  |
| `StaticTableOperations.<init>` | string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 22 |  |  |  |
| `ReachableFileUtil.metadataFileLocations` | log,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 15 |  |  |  |
| `PartitionsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 10 | 120 |  | 37 |
| `SnapshotsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | 6 | 28 |  | 15 |
| `HistoryTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | 4 | 11 |  | 9 |
| `ReachableFileUtil.findFirstExistentPreviousMetadata` | bytes,stat | java,spark-3.5,spark-4.2,spark-ext-4.2 | 6 |  |  |  |
| `MetadataLogEntriesTable.task` | stat,log,string | flink-1.20,flink-2.3,java,spark-ext-4.2 | 4 | 15 |  | 10 |
| `RefsTable.task` | stat,string | flink-1.20,flink-2.3,java,spark-ext-4.2 | 4 | 11 |  | 6 |
| `RewriteTablePathUtil.updatePathInMetadataLogs` | log | java,spark-3.5,spark-4.2,spark-ext-4.2 | 4 |  |  |  |
| `BaseSparkAction.newStaticTable` | string | spark-3.5,spark-4.2,spark-ext-4.2 | 10 |  |  |  |
| `DeleteReachableFilesSparkAction.doExecute` | bytes,stat | spark-3.5,spark-4.2,spark-ext-4.2 | 6 | 44 |  | 36 |
| `SparkCatalog.purgeTable` | stat,string | spark-3.5,spark-4.2,spark-ext-4.2 | 5 |  |  | 12 |
| `RewriteTablePathSparkAction.rewriteVersionFile` | writes,log | spark-3.5,spark-4.2,spark-ext-4.2 | 3 |  |  |  |
| `StaticTableOperations.current` | bytes,stat | spark-3.5,spark-4.2,spark-ext-4.2 | 3 | 114 |  |  |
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
| `-` | `RewriteTablePathSparkAction.lambda$rewriteVersionFiles$5` | spark-3.5,spark-4.2,spark-ext-4.2 | 3 | 1088 |
| `-` | `RewriteTablePathSparkAction.rebuildMetadata` | spark-3.5,spark-4.2,spark-ext-4.2 | 2 | 234 |
| `-` | `MetadataTableUtils.createMetadataTableInstance` | spark-3.5,spark-4.2,spark-ext-4.2 | 2 | 186 |
| `-` | `(called from test code)` | spark-3.5,spark-4.2 | 1 | 4 |

## Accesses made directly by test code (record mode)

412 events from 41 test classes or helpers.

## New failures in fail mode by root-cause frame (443 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 120 | `PartitionsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testPartitionedTable() |
| 114 | `StaticTableOperations.current` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWithManyStatisticFiles() |
| 54 | `(no production frame)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestEqualityConvertPlanner.skipsExternalCommitThatReportsNoFileChanges() |
| 44 | `RewriteTablePathSparkAction.validateVersion` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWith3Snapshots(Path, Path) |
| 44 | `DeleteReachableFilesSparkAction.doExecute` | spark-3.5,spark-4.2 | TestDeleteReachableFilesAction.testRemoveFilesActionWhenGarbageCollectionDisabled() |
| 28 | `SnapshotsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshots() |
| 15 | `MetadataLogEntriesTable.task` | flink-1.20,flink-2.3,java,spark-ext-4.2 | TestFlinkMetaDataTable.testMetadataLogEntries() |
| 11 | `HistoryTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestFlinkMetaDataTable.testHistory() |
| 11 | `RefsTable.task` | flink-1.20,flink-2.3,java,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshotReferencesMetatable() |
| 2 | `ViewMetadataParser.read` | java | TestViewMetadataParser.[1] "v1.metadata.json" |

## New failures in fail mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 71 | spark-3.5 | TestRewriteTablePathsAction |
| 71 | spark-4.2 | TestRewriteTablePathsAction |
| 33 | spark-3.5 | TestMetadataTablesWithPartitionEvolution |
| 33 | spark-4.2 | TestMetadataTablesWithPartitionEvolution |
| 22 | spark-3.5 | TestDeleteReachableFilesAction |
| 22 | spark-4.2 | TestDeleteReachableFilesAction |
| 22 | spark-ext-4.2 | TestMetadataTables |
| 16 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 9 | flink-1.20 | TestFlinkMetaDataTable |
| 9 | flink-2.3 | TestFlinkMetaDataTable |
| 8 | spark-3.5 | TestIcebergSourceHiveTables |
| 8 | spark-3.5 | TestIcebergSourceHadoopTables |
| 8 | spark-4.2 | TestIcebergSourceHiveTables |
| 8 | spark-4.2 | TestIcebergSourceHadoopTables |
| 7 | flink-1.20 | TestEqualityConvertPlanner |
| 7 | flink-2.3 | TestEqualityConvertPlanner |
| 7 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 5 | java | TestRESTScanPlanning |
| 4 | java | TestBranchVisibility |
| 4 | spark-3.5 | TestPartitionedWritesToBranch |
| 4 | spark-3.5 | TestPartitionedWrites |
| 4 | spark-4.2 | TestPartitionedWritesToBranch |
| 4 | spark-4.2 | TestPartitionedWrites |
| 3 | flink-1.20 | TestFlinkCatalogView |
| 3 | flink-2.3 | TestFlinkCatalogView |
| 3 | java | TestHiveCommits |
| 3 | java | TestCatalogUtilDropTable |
| 3 | spark-3.5 | TestDropTable |
| 3 | spark-3.5 | TestSelect |
| 3 | spark-4.2 | TestDropTable |
| 3 | spark-4.2 | TestSelect |
| 3 | spark-ext-4.2 | TestAddFilesProcedure |
| 3 | spark-ext-4.2 | TestMergeOnReadDelete |
| 3 | spark-ext-4.2 | TestCopyOnWriteDelete |
| 2 | java | TestHadoopCommits |
| 2 | java | TestViewMetadataParser |
| 2 | java | TestTableSerialization |
| 2 | java | TestTableMetadataParser |
| 2 | java | RESTCompatibilityKitCatalogTests |
| 2 | java | TestNessieViewCatalog |

## New failures in null mode by root-cause frame (0 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|

## New failures in null mode by test class (top 40)

| count | suite | class |
|---|---|---|

## New failures in nullall mode by root-cause frame (1035 failures, top 50)

| count | frame | suites | example |
|---|---|---|---|
| 246 | `DeleteOrphanFilesSparkAction$ToFileURI.toFileURI` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteDataFilesAction.testParallelPartialProgressWithRewriteFailure() |
| 237 | `(no production frame)` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestEqualityConvertPlanner.skipsExternalCommitThatReportsNoFileChanges() |
| 216 | `MetadataTableUtils.metadataTableName` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testMoveTheVersionExpireSnapshot() |
| 114 | `RewriteTablePathSparkAction.validateAndSetEndVersion` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testTableWith3Snapshots(Path, Path) |
| 37 | `PartitionsTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testPartitionedTable() |
| 36 | `DeleteReachableFilesSparkAction.doExecute` | spark-3.5,spark-4.2 | TestDeleteReachableFilesAction.testPositionDeleteFiles() |
| 24 | `RewriteTablePathUtil.fileName` | spark-3.5,spark-4.2,spark-ext-4.2 | TestRewriteTablePathsAction.testMetadataCompressionWithMetastoreTable() |
| 20 | `BaseMetastoreCatalog.registerTable` | java | TestBigQueryCatalog.testRegisterExistingTable() |
| 18 | `HadoopTables.loadMetadataTable` | java | TestStaticTable.testCannotDoIncrementalScanOnMetadataTable() |
| 16 | `RESTSessionCatalog.registerTable` | java | TestRESTViewCatalog.registerTableThatAlreadyExistsAsView() |
| 15 | `SnapshotsTable.task` | flink-1.20,flink-2.3,spark-3.5,spark-4.2,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshots() |
| 12 | `SparkCatalog.purgeTable` | spark-3.5,spark-4.2,spark-ext-4.2 | TestDropTable.testPurgeTable() |
| 10 | `MetadataLogEntriesTable.task` | flink-1.20,flink-2.3,spark-ext-4.2 | TestFlinkMetaDataTable.testMetadataLogEntries() |
| 9 | `HistoryTable.task` | flink-1.20,flink-2.3,java,spark-3.5,spark-4.2 | TestFlinkMetaDataTable.testHistory() |
| 6 | `RefsTable.task` | flink-1.20,flink-2.3,spark-ext-4.2 | TestFlinkMetaDataTable.testSnapshotReferencesMetatable() |
| 5 | `HadoopTables.parseMetadataType` | java | TestStaticTable.testImmutable() |
| 3 | `Iterators.addAll` | flink-1.20 | TestFlinkMetaDataTable.testHistory() |
| 3 | `HiveCatalog.registerTable` | java | TestHiveCatalog.testRegisterExistingTable() |
| 3 | `InMemoryInputFile.content` | java | TestRESTScanPlanning.[5] HISTORY |
| 3 | `TableMetadataParser$Codec.fromFileName` | spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |
| 1 | `InMemoryInputFile.exists` | java | TestInMemoryCatalog.unregisterTable() |
| 1 | `ErrorHandlers$DefaultErrorHandler.accept` | spark-ext-4.2 | TestRegisterTableProcedure.testRegisterTable() |

## New failures in nullall mode by test class (top 40)

| count | suite | class |
|---|---|---|
| 83 | spark-3.5 | TestRemoveOrphanFilesAction3 |
| 83 | spark-4.2 | TestRemoveOrphanFilesAction3 |
| 72 | spark-3.5 | TestExpireSnapshotsAction |
| 72 | spark-4.2 | TestExpireSnapshotsAction |
| 71 | spark-3.5 | TestRewriteTablePathsAction |
| 71 | spark-4.2 | TestRewriteTablePathsAction |
| 48 | spark-ext-4.2 | TestExpireSnapshotsProcedure |
| 48 | spark-ext-4.2 | TestRemoveOrphanFilesProcedure |
| 33 | spark-3.5 | TestMetadataTablesWithPartitionEvolution |
| 33 | spark-4.2 | TestMetadataTablesWithPartitionEvolution |
| 24 | spark-ext-4.2 | TestSystemFunctionPushDownInRowLevelOperations |
| 22 | spark-3.5 | TestDeleteReachableFilesAction |
| 22 | spark-4.2 | TestDeleteReachableFilesAction |
| 22 | spark-ext-4.2 | TestMetadataTables |
| 20 | spark-ext-4.2 | TestRewriteTablePathProcedure |
| 19 | java | TestTableSerialization |
| 18 | spark-3.5 | TestRewriteDataFilesAction |
| 18 | spark-4.2 | TestRewriteDataFilesAction |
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
| 7 | flink-1.20 | TestEqualityConvertPlanner |
| 7 | flink-2.3 | TestEqualityConvertPlanner |
| 7 | java | TestStaticTable |
| 7 | java | TestRESTCatalog |
| 6 | java | TestMetadataTableScansWithPartitionEvolution |
| 6 | java | TestNessieCatalog |
| 5 | java | TestRESTScanPlanning |
| 5 | java | TestJdbcCatalog |
| 4 | java | TestHiveCatalog |
| 4 | java | TestInMemoryCatalog |
| 4 | spark-3.5 | TestDropTable |
| 4 | spark-3.5 | TestPartitionedWritesToBranch |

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
| core `SerializableTable` | 194 | static-ops | `ops = new StaticTableOperations(metadataFileLocation, io, locationProvider());` |
| core `TableUtil` | 51 | location | `return serializableTable.metadataFileLocation();` |
| core `UnregisterTableResponseParser` | 69 | location | `if (null == metadata.metadataFileLocation()) {` |

54 of 62 static call sites were reached by at least one test.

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
| location | `JdbcCatalog.unregisterTable` | `(direct)` | java | 2 |
| location | `JdbcCatalog.unregisterTable` | `StaticTableOperations.<init>` | java | 2 |
| newInputFile | `NessieViewOperations.lambda$doRefresh$1` | `ViewMetadataParser.read` | java | 2 |
| newInputFile | `NessieTableOperations.lambda$doRefresh$1` | `(direct)` | java | 2 |
| read | `NessieTableOperations.lambda$doRefresh$1` | `(direct)` | java | 2 |
| delete | `NessieTableOperations.doCommit` | `(direct)` | java | 2 |
| newInputFile | `HadoopTables.loadMetadataTable` | `StaticTableOperations.current` | java | 2 |
| read | `HadoopTables.loadMetadataTable` | `StaticTableOperations.current` | java | 2 |
| log | `InMemoryCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 2 |
| location | `InMemoryCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 2 |
| delete | `InMemoryCatalog.dropTable` | `CatalogUtil.deleteFile` | java | 2 |
| location | `CatalogHandlers.loadTable` | `(direct)` | java | 2 |
| location | `BaseMetastoreTableOperations.checkCurrentMetadataLocation` | `(direct)` | java | 2 |
| delete | `BigQueryTableOperations.doCommit` | `(direct)` | java | 2 |
| newInputFile | `BaseMetastoreTableOperations.lambda$refreshFromMetadataLocation$0` | `TestSparkExecutorCache$CustomInputFile.<init>` | spark-3.5,spark-4.2 | 2 |
| newInputFile | `HadoopTableOperations.updateVersionAndMetadata` | `TestStreamingCheckpointHadoopIO$TrackingFileIO.newInputFile` | spark-3.5,spark-4.2 | 2 |
| location | `CatalogHandlers.unregisterTable` | `(direct)` | java | 1 |
| log | `RESTCatalogServlet.execute` | `UnregisterTableResponseParser.toJson` | java | 1 |
| log | `EcsCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 1 |
| location | `EcsCatalog.dropTable` | `CatalogUtil.dropTableData` | java | 1 |
| delete | `NessieViewOperations.doCommit` | `(direct)` | java | 1 |
