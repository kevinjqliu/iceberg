# metadata.json probe (experiment, not for upstream)

Finds code that depends on `metadata.json` being readable from storage, for the dev-list
discussion on making the file optional when a REST catalog is the source of table metadata.

`MetadataJsonProbe` is called from `HadoopFileIO`, `InMemoryFileIO`, `Files.localInput`,
`TableMetadataParser` and the `TableMetadata` accessors for the metadata file location and the
metadata log. Catalog implementations and the test REST server are recognized by their stack frames
and are never affected. Any other caller is handled according to the `ICEBERG_MJ_PROBE` env var:

| mode | effect |
|---|---|
| `record` | behavior unchanged; every use of the file, its location or the metadata log is logged to `ICEBERG_MJ_PROBE_DIR`, with an audit trail of what the catalog exemption skipped |
| `fail` | the file looks missing |
| `null` | the REST client drops `metadata-location` from load and commit responses, and uses the metadata content as its change token |
| `nullall` | the metadata file location is null, for every catalog |

The `metadata.json probe` workflow runs the base modules, Spark 3.5 and 4.2, Flink 1.20 and 2.3,
Kafka Connect and Delta in these modes without stopping at the first failure. A report job then
pushes a summary to the `mj-probe-results` branch: the call sites found, what each one needs from
the file, the tests that break in each mode, and the static call sites (`static_sites.py`) that no
test reached. View metadata files are out of scope.
