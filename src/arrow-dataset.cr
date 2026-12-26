require "sync"
require "sync/condition_variable"
require "wait_group"
require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-file"
require "arrow-parquet"
require "object-store"

require "./arrow/dataset/errors"
require "./arrow/dataset/interfaces"
require "./arrow/dataset/fast_json"
require "./arrow/dataset/parquet_io"
require "./arrow/dataset/positional_deletes"
require "./arrow/dataset/schema_mapping"
require "./arrow/dataset/literals"
require "./arrow/dataset/column_adapter"
require "./arrow/dataset/hive_partitions"
require "./arrow/dataset/parquet_scan"
require "./arrow/dataset/parallel_scan"

# Top-level namespace for Apache Arrow Crystal shards, including
# `Arrow::Dataset` for multi-file dataset scanning and lakehouse abstractions.
module Arrow
  # Shared Arrow dataset interfaces, lakehouse contracts, and multi-file
  # Parquet scan engine used across `arrow-delta`, `arrow-iceberg`,
  # `arrow-ducklake`, and standalone `FileDataset` / `ParquetDataset` tables.
  #
  # ```
  # require "arrow-dataset"
  #
  # pool = Arrow::MemoryPool.new
  # store = ObjectStore::MemoryObjectStore.new
  # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  # ] of Arrow::ColumnArray)
  # begin
  #   Arrow::Dataset::ParquetIO.write_batches(store, "data/part-0.parquet", schema, [batch], pool: pool)
  # ensure
  #   batch.release
  # end
  #
  # ds = Arrow::Dataset::ParquetDataset.from_prefix(store, "data")
  # results = ds.read_batches(columns: ["id"], pool: pool)
  # results.each(&.release)
  # ```
  module Dataset
    # Semantic version string of the `arrow-dataset` shard.
    VERSION = "1.0.1"
  end
end
