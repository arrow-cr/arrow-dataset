module Arrow
  module Dataset
    # Uniform planned multi-file scan interface shared across generic datasets
    # (`FileDataset`, `ParquetDataset`) and lakehouse table formats
    # (`arrow-delta`, `arrow-iceberg`, `arrow-ducklake`).
    module ScanPlan
      abstract def schema : Arrow::Schema
      abstract def full_schema : Arrow::Schema
      abstract def file_count : Int32
      abstract def pruned_files : Int32

      abstract def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream

      # Executes this scan plan and collects all resulting `Arrow::RecordBatch`es.
      # Caller owns the returned batches and must call `#release` on each.
      def read_batches(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Array(Arrow::RecordBatch)
        open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          metrics: metrics,
          bloom_cache: bloom_cache,
        ).collect_batches
      end

      abstract def describe : String

      def describe(io : IO) : Nil
        io << describe
      end
    end

    # Uniform read-only table interface shared across generic multi-file datasets
    # and lakehouse table formats.
    module Table
      abstract def schema : Arrow::Schema

      # Resolves either positional `projection` indices or named `columns` against
      # `schema` into an optional `Array(Int32)`. Raises `ArgumentError` if both
      # are specified, or `Arrow::SchemaError` if a named column does not exist.
      def resolve_projection(
        projection : Array(Int32)?,
        columns : Array(String)?,
      ) : Array(Int32)?
        if projection && columns
          raise ArgumentError.new("Cannot specify both projection and columns")
        end
        return projection if projection
        if cols = columns
          s = schema
          cols.map { |name| s.index_of(name) }
        else
          nil
        end
      end

      abstract def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : ScanPlan

      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        plan_scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
        ).open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          metrics: metrics,
          bloom_cache: bloom_cache,
        )
      end

      def read_batches(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
        ).collect_batches
      end
    end

    # Uniform writable table interface extending `Arrow::Dataset::Table`.
    module WritableTable
      include Table

      abstract def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64

      # Consumes all batches from `stream`, appends them to this table, and
      # guarantees release of every collected batch and closure of `stream`.
      def append_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        batches = [] of Arrow::RecordBatch
        begin
          while batch = stream.next_batch
            batches << batch
          end
          return 0_i64 if batches.empty?
          append(batches, pool: pool)
        ensure
          batches.each(&.release)
          stream.close
        end
      end
    end

    # Uniform snapshot / version metadata descriptor for time-travel tables.
    struct SnapshotInfo
      getter id : Int64
      getter timestamp_ms : Int64?
      getter parent_id : Int64?
      getter operation : String?

      def initialize(
        @id : Int64,
        @timestamp_ms : Int64? = nil,
        @parent_id : Int64? = nil,
        @operation : String? = nil,
      )
      end
    end

    # Uniform time-travel and snapshot-management interface for versioned
    # lakehouse tables (`arrow-delta`, `arrow-iceberg`, `arrow-ducklake`).
    module VersionedTable
      include Table

      abstract def current_snapshot_id : Int64?
      abstract def pinned_snapshot_id : Int64?

      def pinned? : Bool
        !pinned_snapshot_id.nil?
      end

      abstract def at_snapshot(snapshot_id : Int64) : self
      abstract def as_of(timestamp_ms : Int64) : self
      abstract def snapshot_history : Array(SnapshotInfo)
      abstract def refresh
    end

    # Minimal uniform catalog interface shared across lakehouse catalog
    # implementations.
    module Catalog
      abstract def list_namespaces : Array(Array(String))
      abstract def list_tables(namespace : Array(String)) : Array(String)
      abstract def table_exists?(namespace : Array(String), name : String) : Bool
      abstract def open_table(namespace : Array(String), name : String) : Arrow::Dataset::Table
      abstract def drop_table(namespace : Array(String), name : String)
    end

    # Safe type-widening rules shared across lakehouse schema evolution engines.
    module SchemaEvolution
      # Returns `true` if values of type `from` can be losslessly widened to `to`.
      def self.can_widen?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        return true if from == to

        case from.kind
        when .int8?
          to.kind.int16? || to.kind.int32? || to.kind.int64?
        when .int16?
          to.kind.int32? || to.kind.int64?
        when .int32?
          to.kind.int64?
        when .uint8?
          to.kind.uint16? || to.kind.uint32? || to.kind.uint64?
        when .uint16?
          to.kind.uint32? || to.kind.uint64?
        when .uint32?
          to.kind.uint64?
        when .float32?
          to.kind.float64?
        when .decimal128?
          return false unless to.kind.decimal128?
          return false unless from.scale == to.scale
          fp = from.precision
          tp = to.precision
          !fp.nil? && !tp.nil? && tp >= fp
        when .date32?
          to.kind.timestamp?
        else
          false
        end
      end
    end
  end
end
