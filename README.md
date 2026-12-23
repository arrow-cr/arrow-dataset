# arrow-dataset

Shared Arrow dataset abstractions and multi-file Parquet scan engine for the Crystal Arrow ecosystem (`arrow-cr`).

`arrow-dataset` provides the uniform `Arrow::Dataset::Table`, `Arrow::Dataset::WritableTable`, and `Arrow::Dataset::ScanPlan` interfaces along with the shared high-performance multi-file Parquet execution engine used by `arrow-delta`, `arrow-iceberg`, `arrow-ducklake`, and generic multi-file `FileDataset` / `ParquetDataset` tables.

## Features

- **Uniform Table & ScanPlan interfaces** (`Arrow::Dataset::Table`, `Arrow::Dataset::WritableTable`, `Arrow::Dataset::ScanPlan`)
- **Shared Parquet I/O & caching** (`ParquetMetaCache`, `ScanScratch`, `ParquetScratchPool`, `FastParquetIO`, `ParallelScanContext`)
- **Shared positional deletes** (`PositionalDeletes`, `DeleteMode::SelectionVector` and `DeleteMode::Materialize`)
- **Multi-file Parquet scan engine** (`DirectParquetStream`, `ParallelParquetStream` with optional deterministic `preserve_order`, `ParquetScanPlan`, `ParquetScanHelpers`)
- **Schema evolution & Hive partition synthesis** (column mapping, optional case-insensitive lookup, typed null-fill, materialized partition columns)
- **Format-agnostic multi-file datasets** (`FileDataset`, `FileScanPlan`, `MultiFileStream`) + fast-path `ParquetDataset`
- **Deterministic zero-leak memory management** across all `Arrow::MemoryPool` paths

## Installation

Add to `shard.yml`:

```yaml
dependencies:
  arrow-dataset:
    github: arrow-cr/arrow-dataset
    branch: main
```

## License

MIT
