# arrow-dataset

Shared Arrow dataset abstractions, lakehouse contracts, and multi-file Parquet scan engine for the Crystal Arrow ecosystem (`arrow-cr`).

`arrow-dataset` defines the uniform table, catalog, versioning, error-marker, and OCC interfaces alongside the high-performance multi-file Parquet I/O and execution engine shared by `arrow-delta`, `arrow-iceberg`, `arrow-ducklake`, and generic multi-file `FileDataset` / `ParquetDataset` tables.

## Features

- **Uniform Table & ScanPlan Interfaces:** `Arrow::Dataset::Table`, `Arrow::Dataset::WritableTable` (`append`, `append_stream`), and `Arrow::Dataset::ScanPlan` (`open_stream`, `read_batches`, `describe`) with positional (`projection:`) or named (`columns:`) column projection.
- **Versioned Tables & Catalogs:** `Arrow::Dataset::VersionedTable` (`current_snapshot_id`, `pinned_snapshot_id`, `pinned?`, `at_snapshot`, `as_of`, `snapshot_history`, `refresh`), `Arrow::Dataset::SnapshotInfo`, and `Arrow::Dataset::Catalog` (`list_namespaces`, `list_tables`, `table_exists?`, `open_table`, `drop_table`).
- **Schema Evolution Rules:** `Arrow::Dataset::SchemaEvolution.can_widen?` for lossless numeric, decimal, and temporal type-widening checks shared across lakehouse formats.
- **Shared Error Markers & OCC Retry:** `Arrow::Dataset::ConflictError`, `Arrow::Dataset::NotFoundError`, and `Arrow::Dataset::AlreadyExistsError` marker modules for format-agnostic `rescue`, paired with `Arrow::Dataset::OCC.retry` linear jittered backoff.
- **Shared Parquet I/O, Paths & Caching:** `ParquetIO` (`write_batches`, `write_batches_with_stats`), `StorePaths` (`resolve`, `join`, `hive_partition_prefix`), `ParquetMetaCache`, `ScanScratch`, `ParquetScratchPool`, `FastParquetIO` (`try_read_whole_file`, `read_small_file_into`), and `ParallelScanContext`.
- **Shared Positional Deletes:** `PositionalDeletes` reader/writer (`load_parquet_delete_files`, `load_single_file_positions`, `write_parquet_delete_file`, `write_single_file_deletes`, `apply`) supporting `DeleteMode::SelectionVector` (zero-copy) and `DeleteMode::Materialize` (`Arrow::Kernels.take`).
- **Zero-Allocation JSON Fast Path:** `Arrow::Dataset::FastJson` byte-pointer JSON scanning and primitive parsing helpers for transaction logs and metadata stores.
- **Multi-File Parquet Scan Engine:** `DirectParquetStream`, `ParallelParquetStream` (with optional deterministic `preserve_order` under `-Dexecution_context`), `ParquetScanPlan`, and `ParquetScanHelpers` with row-group / Split-Block Bloom Filter pruning, schema-evolution null-fill, and Hive partition column synthesis.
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

### Shared Lakehouse Abstractions

- **Uniform Errors & OCC (`ConflictError`, `NotFoundError`, `AlreadyExistsError`, `OCC.retry`):** Format-specific exceptions in `arrow-delta`, `arrow-iceberg`, and `arrow-ducklake` include these marker modules so callers can retry commits uniformly:

  ```crystal
  result = Arrow::Dataset::OCC.retry(max_retries: 5) do |_attempt|
    # perform optimistic commit; transient ConflictError triggers jittered retry
    "committed"
  end
  ```

- **Time-Travel & Catalogs (`VersionedTable`, `SnapshotInfo`, `Catalog`):** Write generic lakehouse tooling against `Arrow::Dataset::VersionedTable` (`at_snapshot`, `as_of`, `snapshot_history`, `refresh`) and `Arrow::Dataset::Catalog` (`list_namespaces`, `list_tables`, `table_exists?`, `open_table`, `drop_table`).
- **Schema Evolution (`SchemaEvolution.can_widen?`):** Validates safe widening such as `Int32 -> Int64`, `Float32 -> Float64`, `Decimal128(10, 2) -> Decimal128(18, 2)`, and `Date32 -> Timestamp`.
- **Positional Deletes (`PositionalDeletes`):** Reads and writes standard `(file_path, pos)` Parquet delete files and applies them via `DeleteMode::SelectionVector` or `DeleteMode::Materialize`.
- **Zero-Allocation JSON (`FastJson`):** Parses JSON strings, integers, floats, booleans, nullable string maps, and nested sections directly over `(Pointer(UInt8), pos, n)` byte slices.

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```

## License

MIT
