# metadata.json probe (experiment, not for upstream)

Finds code that depends on `metadata.json` being readable from storage, for the dev-list
discussion on making the file optional when a REST catalog is the source of table metadata.

`MetadataJsonProbe` is called from `HadoopFileIO`, `InMemoryFileIO` and `TableMetadataParser.read`.
Catalog implementations and the test REST server are recognized by their stack frames and are
never affected. Any other caller is handled according to the `ICEBERG_MJ_PROBE` env var:

| mode | effect |
|---|---|
| `record` | behavior unchanged, the access is logged to `ICEBERG_MJ_PROBE_DIR` |
| `fail` | logged, and the file looks missing to that caller |
| `null` | the REST client drops `metadata-location` from load and commit responses |

The `metadata.json probe` workflow runs core, Spark 4.2, Spark extensions and Flink 2.3 in all
three modes without stopping at the first failure, then pushes a summary to the
`mj-probe-results` branch.
