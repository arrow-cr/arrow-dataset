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
      ) : Arrow::BatchStream

      # Executes this scan plan and collects all resulting `Arrow::RecordBatch`es.
      # Caller owns the returned batches and must call `#release` on each.
      def read_batches(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
      ) : Array(Arrow::RecordBatch)
        open_stream(pool: pool, cancellation: cancellation, parallel: parallel).collect_batches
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

      abstract def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
      ) : ScanPlan

      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
      ) : Arrow::BatchStream
        plan_scan(projection: projection, predicates: predicates, limit: limit)
          .open_stream(pool: pool, cancellation: cancellation, parallel: parallel)
      end

      def read_batches(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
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
    end
  end
end
