# arrow-dataset

Shared Arrow dataset abstractions, lakehouse contracts, and multi-file Parquet scan engine for the Crystal Arrow ecosystem (`arrow-cr`).

`arrow-dataset` defines the uniform table, catalog, versioning, error-marker, and OCC interfaces alongside the high-performance multi-file Parquet I/O and execution engine shared by `arrow-delta`, `arrow-iceberg`, `arrow-ducklake`, and generic multi-file `FileDataset` / `ParquetDataset` tables.

## Features

- **Uniform Table & ScanPlan Interfaces:** `Arrow::Dataset::Table`, `Arrow::Dataset::WritableTable` (`append`, `append_stream`), and `Arrow::Dataset::ScanPlan` (`open_stream`, `read_batches`, `describe`) with positional (`projection:`) or named (`columns:`) column projection.
- **Versioned Tables & Catalogs:** `Arrow::Dataset::VersionedTable` (`current_snapshot_id`, `pinned_snapshot_id`, `pinned?`, `at_snapshot`, `as_of`, `snapshot_history`, `refresh`), `Arrow::Dataset::SnapshotInfo`, and `Arrow::Dataset::Catalog` (`list_namespaces`, `list_tables`, `table_exists?`, `open_table`, `drop_table`).
- **Schema Evolution:** `Arrow::Dataset::SchemaMapping` finds the fields of a table in its files by name, field ID or name mapping, at every level of nesting, with default values for those that are missing. `Arrow::Dataset::SchemaEvolution.can_widen?` tells which type changes are allowed, by the rules of Delta Lake or Apache Iceberg or wherever nothing is lost.
- **Shared Error Markers & OCC Retry:** `Arrow::Dataset::ConflictError`, `Arrow::Dataset::NotFoundError`, and `Arrow::Dataset::AlreadyExistsError` marker modules for format-agnostic `rescue`, paired with `Arrow::Dataset::OCC.retry` linear jittered backoff.
- **Shared Parquet I/O, Paths & Caching:** `ParquetIO` (`write_batches`, `write_batches_with_stats`), `StorePaths` (`resolve`, `join`, `hive_partition_prefix`, `hive_partitions`), `ParquetMetaCache` (bounded in bytes, and aware of files that were replaced), `ScanScratch`, `ParquetScratchPool`, `FastParquetIO` (`try_read_whole_file`, `read_small_file_into`), and `ParallelScanContext`.
- **Shared Positional Deletes:** `PositionalDeletes` reader/writer (`load_parquet_delete_files`, `load_single_file_positions`, `write_parquet_delete_file`, `write_single_file_deletes`, `apply`) supporting `DeleteMode::SelectionVector` (zero-copy) and `DeleteMode::Materialize` (`Arrow::Kernels.take`).
- **Zero-Allocation JSON Fast Path:** `Arrow::Dataset::FastJson` byte-pointer JSON scanning and primitive parsing helpers for transaction logs and metadata stores.
- **Multi-File Parquet Scan Engine:** `DirectParquetStream`, `ParallelParquetStream` (with optional deterministic `preserve_order` under `-Dexecution_context`), `ParquetScanPlan`, and `ParquetScanHelpers` with row-group, page and Split-Block Bloom Filter pruning (also by fields of structs, as `"address.city"`, even if they were renamed since), schema-evolution null-fill, and Hive partition column synthesis. Parallel scans decode row groups, and the columns of large ones, on all threads of the `ParallelScanContext`.
- **Hive Partition Discovery:** `ParquetDataset.from_prefix` and `FileDataset.from_prefix` turn directories such as `year=2024/region=eu` into columns, whose types are inferred or given by `partition_schema:`. If a file has such a column too, the directory counts, as for the other engines. Escaping is compatible with Spark, Hive, pyarrow and DuckDB.
- **Encrypted files:** `ParquetFileTask`, `ParquetDataset.from_paths` and `from_prefix` take a `decryption:` from `arrow-parquet/encryption`, which may differ from file to file and for delete files. Cached footers are only used by those with the same one.
- **Format-Agnostic & Fast-Path Datasets:** `FileDataset`, `FileScanPlan`, and `MultiFileStream` over any `Arrow::File::Format`, plus fast-path `ParquetDataset`.
- **Deterministic Zero-Leak Memory Management:** All buffers and batches are explicitly managed through `Arrow::MemoryPool`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-dataset:
    github: arrow-cr/arrow-dataset
    version: ~> 1.0.0
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `arrow-parquet`).

## Quick Example

```crystal
require "arrow-dataset"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new

file_schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])
table_schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
])

batch = Arrow::RecordBatch.new(file_schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
  Arrow::Float64Array.from_values([10.0, 250.0, 400.0], pool: pool),
] of Arrow::ColumnArray)

part_values = {"region" => "us-east"} of String => String?
prefix = Arrow::Dataset::StorePaths.hive_partition_prefix(part_values)
path = Arrow::Dataset::StorePaths.join("warehouse/sales", prefix, "part-0.parquet")

begin
  size, stats = Arrow::Dataset::ParquetIO.write_batches_with_stats(
    store,
    path,
    file_schema,
    [batch],
    pool: pool,
  )
ensure
  batch.release
end

# Scan with partition pruning, row-group pruning, and named column projection
task = Arrow::Dataset::ParquetFileTask.new(
  path: path,
  size: size,
  row_count: stats.row_count,
  partition_values: part_values,
)
dataset = Arrow::Dataset::ParquetDataset.new(store, [task], schema: table_schema)

preds = [
  Arrow::Predicate.eq("region", "us-east"),
  Arrow::Predicate.gt("amount", 100.0),
]
plan = dataset.plan_scan(columns: ["id", "region", "amount"], predicates: preds)
batches = plan.read_batches(pool: pool)
batches.each(&.release)
```

### Reading a directory

```crystal
# sales/year=2024/region=eu/part-0.parquet, sales/year=2024/region=us/part-0.parquet, ...
sales = Arrow::Dataset::ParquetDataset.from_prefix(store, "sales")
sales.schema.column_names # => ["id", "address", "year", "region"]

batches = sales.read_batches(
  columns: ["id", "address.city", "region"], # parts of nested columns, too
  predicates: [Arrow::Predicate.eq("year", 2024)],
  pool: pool,
)
```

Scans that use a `CancellationToken` raise `Arrow::CancelledError` or `Arrow::TimeoutError` when they are cut short, so that `nil` from `#next_batch` always means that all rows were read. Parallel scans (`-Dexecution_context`) return files in no fixed order unless the dataset has `preserve_order: true`.

`StorePaths.join` and `resolve` keep a leading `/`, so that an absolute path stays one. `LocalObjectStore.new` without a root can open such paths; one with a root refuses them.

### Renamed, added and dropped fields

Table formats give every field an ID, which stays the same when the field is renamed. With a `SchemaMapping`, a scan finds fields by that ID in each file, inside of structs, lists and maps too. Fields that a file does not have are null, or have a default value, and values of a narrower type are widened:

```crystal
id = Arrow::Dataset::SchemaMapping::FIELD_ID_KEY
schema = Arrow::Schema.new([
  Arrow::Field.new("customer", Arrow::DataType.struct_type([
    Arrow::Field.new("full_name", Arrow::DataType.utf8_view, metadata: {id => "2"}), # was "name"
    Arrow::Field.new("tier", Arrow::DataType.int32, metadata: {id => "7"}),          # new
  ]), metadata: {id => "1"}),
  Arrow::Field.new("amount", Arrow::DataType.decimal128(18, 2), metadata: {id => "3"}), # was decimal(10, 2)
])

mapping = Arrow::Dataset::SchemaMapping.by_field_id(defaults: {7 => "1"})
plan = Arrow::Dataset::ParquetScanPlan.new(store, schema, tasks, mapping: mapping)
```

- `SchemaMapping.by_field_id(names: ...)` takes the names to use for files without field IDs, as in the name mapping of Iceberg. `SchemaMapping.by_mapped_name` only uses such names, as in Delta tables with column mapping by name.
- `defaults` are written like partition values. A field that may not be null, has no default and is missing in a file raises `Arrow::SchemaError`.
- `variant_reader:` takes a function that puts shredded Variant columns together, for tables whose schema has them unshredded.
- Predicates name fields of the table. Row groups and pages are still skipped if a field was renamed or widened.

`SchemaEvolution.can_widen?(from, to, rules)` checks a change before it is made:

| From | To, with `:delta` | To, with `:iceberg` |
| --- | --- | --- |
| `Int8`, `Int16`, `Int32` | wider integers, `Float64`, decimals with 10 digits before the point | `Int32` to `Int64` |
| `Int64` | decimals with 20 digits before the point | |
| `Float32` | `Float64` | `Float64` |
| decimals | more digits before or after the point, or both | more digits, with the same scale |
| `Date32` | `Timestamp` without time zone | `Timestamp` without time zone |

The default, `:lossless`, allows whatever a scan can convert without loss.

### Values of partitions

`ColumnAdapter.constant` makes a column from the text of a partition value, for all types but lists, structs, maps, unions and intervals, which no table format partitions by. `Dictionary` columns need `Int32` keys. Decimals may have an exponent, such as `1.25e3`. A value that the type does not have, such as `Date64` with a time of day, raises `Arrow::Error`.

### Shared Lakehouse Abstractions

- **Uniform Errors & OCC (`ConflictError`, `NotFoundError`, `AlreadyExistsError`, `OCC.retry`):** Format-specific exceptions in `arrow-delta`, `arrow-iceberg`, and `arrow-ducklake` include these marker modules so callers can retry commits uniformly:

  ```crystal
  result = Arrow::Dataset::OCC.retry(max_retries: 5) do |_attempt|
    # perform optimistic commit; transient ConflictError triggers jittered retry
    "committed"
  end
  ```

- **Time-Travel & Catalogs (`VersionedTable`, `SnapshotInfo`, `Catalog`):** Write generic lakehouse tooling against `Arrow::Dataset::VersionedTable` (`at_snapshot`, `as_of`, `snapshot_history`, `refresh`) and `Arrow::Dataset::Catalog` (`list_namespaces`, `list_tables`, `table_exists?`, `open_table`, `drop_table`).
- **Positional Deletes (`PositionalDeletes`):** Reads and writes standard `(file_path, pos)` Parquet delete files and applies them via `DeleteMode::SelectionVector` or `DeleteMode::Materialize`. A missing delete file raises `Arrow::Dataset::MissingFileError`, an `Arrow::Error` that includes `NotFoundError`, as ignoring it would bring back deleted rows.
- **Zero-Allocation JSON (`FastJson`):** Parses JSON strings, integers, floats, booleans, nullable string maps, and nested sections directly over `(Pointer(UInt8), pos, n)` byte slices.

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
