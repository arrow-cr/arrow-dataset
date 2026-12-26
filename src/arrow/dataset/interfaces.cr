module Arrow
  module Dataset
    # Uniform planned multi-file scan interface shared across generic datasets
    # (`FileDataset`, `ParquetDataset`) and lakehouse table formats
    # (`arrow-delta`, `arrow-iceberg`, `arrow-ducklake`).
    #
    # ```
    # plan = dataset.plan_scan(columns: ["id"], predicates: [Arrow::Predicate.gt("id", 10_i64)])
    # puts plan.describe
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    module ScanPlan
      # Output `Arrow::Schema` produced by this plan (after projection).
      abstract def schema : Arrow::Schema

      # Full unprojected table `Arrow::Schema`.
      abstract def full_schema : Arrow::Schema

      # Number of surviving data files scheduled for scanning.
      abstract def file_count : Int32

      # Number of files eliminated by partition or statistics pruning.
      abstract def pruned_files : Int32

      # Opens a pull-based `Arrow::BatchStream` executing this plan.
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

      # Returns a human-readable single-line summary of the planned scan.
      abstract def describe : String

      # Writes the human-readable scan summary to `io`.
      def describe(io : IO) : Nil
        io << describe
      end
    end

    # Uniform read-only table interface shared across generic multi-file datasets
    # and lakehouse table formats.
    #
    # ```
    # def read_ids(table : Arrow::Dataset::Table, pool : Arrow::MemoryPool)
    #   batches = table.read_batches(columns: ["id"], limit: 100_i64, pool: pool)
    #   batches.each(&.release)
    # end
    # ```
    module Table
      # Returns the current `Arrow::Schema` of this table.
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

      # Builds a `ScanPlan` applying optional projection (`projection:` or
      # `columns:`), predicate pushdown/pruning, and row `limit`.
      abstract def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : ScanPlan

      # Plans and immediately opens an `Arrow::BatchStream` over this table.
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

      # Scans this table and materializes all resulting `Arrow::RecordBatch`es.
      # Caller owns and must call `#release` on each returned batch.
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
    #
    # ```
    # def copy_table(src : Arrow::Dataset::Table, dst : Arrow::Dataset::WritableTable, pool : Arrow::MemoryPool)
    #   dst.append_stream(src.scan(pool: pool), pool: pool)
    # end
    # ```
    module WritableTable
      include Table

      # Appends `batches` to this table without consuming caller ownership of
      # `batches`. Returns a format-specific commit identifier (such as the
      # committed snapshot/version ID or row count).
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
    #
    # ```
    # info = Arrow::Dataset::SnapshotInfo.new(
    #   id: 2_i64,
    #   timestamp_ms: Time.utc.to_unix_ms,
    #   parent_id: 1_i64,
    #   operation: "append",
    # )
    # ```
    struct SnapshotInfo
      # Unique snapshot or commit version identifier.
      getter id : Int64

      # Commit timestamp in Unix epoch milliseconds, if recorded by the format.
      getter timestamp_ms : Int64?

      # Identifier of the immediate parent snapshot, or `nil` for the initial snapshot.
      getter parent_id : Int64?

      # High-level write operation name (for example `"append"`, `"overwrite"`, or `"delete"`), if available.
      getter operation : String?

      # Creates a new `SnapshotInfo` descriptor for snapshot `id`.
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
    #
    # ```
    # def read_previous(table : Arrow::Dataset::VersionedTable, pool : Arrow::MemoryPool)
    #   history = table.snapshot_history
    #   prev = table.at_snapshot(history.first.id)
    #   batches = prev.read_batches(pool: pool)
    #   batches.each(&.release)
    # end
    # ```
    module VersionedTable
      include Table

      # Returns the active snapshot or version ID currently viewed by this handle,
      # or `nil` if the table has no committed snapshots yet.
      abstract def current_snapshot_id : Int64?

      # Returns the pinned historical snapshot ID if this handle is a time-travel
      # view, or `nil` for a live handle tracking the latest snapshot.
      abstract def pinned_snapshot_id : Int64?

      # Returns `true` if this handle is pinned to a historical snapshot.
      def pinned? : Bool
        !pinned_snapshot_id.nil?
      end

      # Returns a read-only time-travel view pinned to `snapshot_id`.
      abstract def at_snapshot(snapshot_id : Int64) : self

      # Returns a read-only time-travel view pinned to the latest snapshot committed
      # at or before `timestamp_ms` (Unix epoch milliseconds).
      abstract def as_of(timestamp_ms : Int64) : self

      # Returns chronological `SnapshotInfo` entries for this table.
      abstract def snapshot_history : Array(SnapshotInfo)

      # Reloads table metadata from the underlying store or catalog.
      abstract def refresh
    end

    # Minimal uniform catalog interface shared across lakehouse catalog
    # implementations (`Arrow::Iceberg::RestClient`, `Arrow::DuckLake::Catalog`).
    #
    # ```
    # def inspect_catalog(catalog : Arrow::Dataset::Catalog)
    #   catalog.list_namespaces.each do |ns|
    #     catalog.list_tables(ns).each do |name|
    #       table = catalog.open_table(ns, name)
    #       puts "#{ns.join(".")}.#{name}: #{table.schema.column_names.join(", ")}"
    #     end
    #   end
    # end
    # ```
    module Catalog
      # Lists all namespaces in this catalog as path segments.
      abstract def list_namespaces : Array(Array(String))

      # Lists table names residing in `namespace`.
      abstract def list_tables(namespace : Array(String)) : Array(String)

      # Returns `true` if `name` exists in `namespace`.
      abstract def table_exists?(namespace : Array(String), name : String) : Bool

      # Opens `name` in `namespace` as an `Arrow::Dataset::Table`.
      abstract def open_table(namespace : Array(String), name : String) : Arrow::Dataset::Table

      # Drops `name` from `namespace`.
      abstract def drop_table(namespace : Array(String), name : String)
    end

    # Safe type-widening rules shared across lakehouse schema evolution engines.
    #
    # ```
    # Arrow::Dataset::SchemaEvolution.can_widen?(Arrow::DataType.int32, Arrow::DataType.int64)     # => true
    # Arrow::Dataset::SchemaEvolution.can_widen?(Arrow::DataType.float32, Arrow::DataType.float64) # => true
    # Arrow::Dataset::SchemaEvolution.can_widen?(Arrow::DataType.int64, Arrow::DataType.int32)     # => false
    # ```
    module SchemaEvolution
      # Which changes of a column's type are allowed.
      enum Rules : UInt8
        # All that `ColumnAdapter.convert` can do without loss.
        Lossless
        # Type changes of the Delta protocol ("Type Widening").
        Delta
        # Type promotion of Apache Iceberg, including that of format version 3.
        Iceberg
      end

      # Returns `true` if values of type `from` can be losslessly widened to `to`, and
      # `rules` allow that. Every type can stay as it is.
      #
      # ```
      # int, decimal = Arrow::DataType.int32, Arrow::DataType.decimal128(12, 2)
      # Arrow::Dataset::SchemaEvolution.can_widen?(int, decimal)           # => true
      # Arrow::Dataset::SchemaEvolution.can_widen?(int, decimal, :delta)   # => true
      # Arrow::Dataset::SchemaEvolution.can_widen?(int, decimal, :iceberg) # => false
      # ```
      def self.can_widen?(from : Arrow::DataType, to : Arrow::DataType, rules : Rules = Rules::Lossless) : Bool
        return true if from == to
        case rules
        in .lossless? then lossless?(from, to)
        in .delta?    then delta?(from, to)
        in .iceberg?  then iceberg?(from, to)
        end
      end

      private def self.lossless?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        case from.kind
        when .null?
          !to.union?
        when .int8?
          to.kind.int16? || to.kind.int32? || to.kind.int64? || to.kind.float64? || holds?(to, 3)
        when .int16?
          to.kind.int32? || to.kind.int64? || to.kind.float64? || holds?(to, 5)
        when .int32?
          to.kind.int64? || to.kind.float64? || holds?(to, 10)
        when .int64?
          holds?(to, 19)
        when .uint8?
          to.kind.uint16? || to.kind.uint32? || to.kind.uint64? || holds?(to, 3)
        when .uint16?
          to.kind.uint32? || to.kind.uint64? || holds?(to, 5)
        when .uint32?
          to.kind.uint64? || holds?(to, 10)
        when .uint64?
          holds?(to, 20)
        when .float16?
          to.kind.float32? || to.kind.float64?
        when .float32?
          to.kind.float64?
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          holds?(to, whole_digits(from), from.decimal_scale.to_i32)
        when .date32?
          to.kind.timestamp?
        else
          false
        end
      end

      private def self.delta?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        case from.kind
        when .int8?, .int16?, .int32?
          return false if to.integer? && !lossless?(from, to)
          to.kind.int16? || to.kind.int32? || to.kind.int64? || to.kind.float64? || holds?(to, 10)
        when .int64?   then holds?(to, 20)
        when .float32? then to.kind.float64?
        when .date32?  then to.kind.timestamp? && to.timezone.nil?
        else                from.decimal? && lossless?(from, to)
        end
      end

      private def self.iceberg?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        case from.kind
        when .null?    then lossless?(from, to)
        when .int32?   then to.kind.int64?
        when .float32? then to.kind.float64?
        when .date32?
          to.kind.timestamp? && to.timezone.nil?
        else
          from.decimal? && to.decimal? && from.decimal_scale == to.decimal_scale && lossless?(from, to)
        end
      end

      # Whether decimals of type `to` have room for that many digits.
      private def self.holds?(to : Arrow::DataType, whole : Int32, scale : Int32 = 0) : Bool
        to.decimal? && to.decimal_scale >= scale && whole_digits(to) >= whole
      end

      private def self.whole_digits(type : Arrow::DataType) : Int32
        type.decimal_precision.to_i32 - type.decimal_scale.to_i32
      end
    end
  end
end
