module Arrow
  module Dataset
    # Cached immutable Parquet footer metadata + derived `Arrow::Schema` for a data file.
    struct CachedParquetMeta
      getter metadata : Arrow::Parquet::FileMetaData
      getter schema : Arrow::Schema

      def initialize(@metadata : Arrow::Parquet::FileMetaData, @schema : Arrow::Schema)
      end
    end

    # Thread-safe cache of immutable Parquet `FileMetaData` keyed by `{path, size}`.
    class ParquetMetaCache
      @lock = Sync::RWLock.new
      @entries = Hash({String, Int64}, CachedParquetMeta).new

      def get(path : String, size : Int64) : CachedParquetMeta?
        @lock.read { @entries[{path, size}]? }
      end

      def put(path : String, size : Int64, entry : CachedParquetMeta) : CachedParquetMeta
        @lock.write { @entries[{path, size}] = entry }
      end

      def fetch(path : String, size : Int64, & : -> CachedParquetMeta) : CachedParquetMeta
        if cached = get(path, size)
          return cached
        end
        entry = yield
        put(path, size, entry)
      end

      def clear : Nil
        @lock.write { @entries.clear }
      end

      def size : Int32
        @lock.read { @entries.size }
      end
    end

    # Reusable per-worker scratch buffers for direct Parquet file reads and decoding.
    class ScanScratch
      MAX_RETAINED_BYTES = 4 * 1024 * 1024

      getter reader : Arrow::Parquet::Reader::Scratch
      property read_buf : Bytes

      def initialize
        @reader = Arrow::Parquet::Reader::Scratch.new
        @read_buf = Bytes.empty
      end

      def ensure_read_buf(size : Int32) : Bytes
        if @read_buf.size < size
          cap = Math.max(size, @read_buf.size * 2)
          @read_buf = Bytes.new(cap)
        end
        @read_buf[0, size]
      end

      def trim_oversized : Nil
        if @read_buf.size > MAX_RETAINED_BYTES
          @read_buf = Bytes.empty
        end
        if @reader.comp_buf.size > MAX_RETAINED_BYTES
          @reader.comp_buf = Bytes.empty
        end
        if @reader.decomp_buf.size > MAX_RETAINED_BYTES
          @reader.decomp_buf = Bytes.empty
        end
      end

      def close : Nil
        @reader.close
      end
    end

    # Thread-safe bounded pool of `ScanScratch` instances to avoid repeated GC
    # allocations of page decompression buffers, Zstd contexts, and file read buffers.
    module ParquetScratchPool
      extend self

      MAX_POOLED = 32
      @@mutex = Sync::Mutex.new
      @@pool = Array(ScanScratch).new(MAX_POOLED)

      def acquire : ScanScratch
        @@mutex.synchronize do
          @@pool.pop?
        end || ScanScratch.new
      end

      def release(sc : ScanScratch) : Nil
        sc.trim_oversized
        kept = @@mutex.synchronize do
          if @@pool.size < MAX_POOLED
            @@pool << sc
            true
          else
            false
          end
        end
        sc.close unless kept
      end

      def with_scratch(& : ScanScratch -> T) : T forall T
        sc = acquire
        begin
          yield sc
        ensure
          release(sc)
        end
      end
    end

    # Fast single-open whole-file read helper for small/medium Parquet files.
    # Returns `{bytes, true}` when loaded directly into memory, or `{Bytes.empty, false}`
    # when the caller should fall back to streaming `store.open_read_io`.
    module FastParquetIO
      extend self

      MAX_WHOLE_FILE_BYTES = 8_i64 * 1024 * 1024

      def try_read_whole_file(
        store : ::ObjectStore,
        full_path : String,
        expected_size : Int64,
        scratch : ScanScratch,
        narrow_projection : Bool,
      ) : {Bytes, Bool}
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return {store.get(full_path), true}
        end

        return {Bytes.empty, false} if narrow_projection
        return {Bytes.empty, false} if expected_size > MAX_WHOLE_FILE_BYTES

        {% if flag?(:unix) %}
          if store.is_a?(::ObjectStore::LocalObjectStore) && !store.io_pool_active?
            return read_local_fd_into(store, full_path, MAX_WHOLE_FILE_BYTES) do |sz|
              scratch.ensure_read_buf(sz)
            end
          end
        {% end %}

        {Bytes.empty, false}
      end

      # Fast small-file reader for lakehouse metadata/log files (Delta commit JSON,
      # Iceberg manifests, DuckLake metadata) that reuses a caller-owned `Bytes`
      # buffer on `LocalObjectStore`, returns zero-copy slices on `MemoryObjectStore`,
      # and falls back to `store.get` for remote object stores.
      # Returns `{file_slice, possibly_grown_buf}`.
      def read_small_file_into(
        store : ::ObjectStore,
        full_path : String,
        buf : Bytes,
      ) : {Bytes, Bytes}
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return {store.get(full_path), buf}
        end

        {% if flag?(:unix) %}
          if store.is_a?(::ObjectStore::LocalObjectStore) && !store.io_pool_active?
            grown_buf = buf
            slice, _ = read_local_fd_into(store, full_path, nil) do |sz|
              if grown_buf.size < sz
                grown_buf = Bytes.new(Math.max(sz, Math.max(8192, grown_buf.size * 2)))
              end
              grown_buf[0, sz]
            end
            return {slice, grown_buf}
          end
        {% end %}

        {store.get(full_path), buf}
      end

      {% if flag?(:unix) %}
        private def read_local_fd_into(
          store : ::ObjectStore::LocalObjectStore,
          full_path : String,
          max_bytes : Int64?,
          & : Int32 -> Bytes
        ) : {Bytes, Bool}
          fs_path = store.resolve(full_path)
          fd = LibC.open(fs_path, LibC::O_RDONLY)
          if fd < 0
            if Errno.value == Errno::ENOENT
              raise ::ObjectStore::NotFoundError.new("Object not found in LocalObjectStore: #{full_path.inspect}")
            end
            raise ::File::Error.from_errno("Error opening file", file: fs_path)
          end
          begin
            if LibC.fstat(fd, out st) != 0
              raise ::File::Error.from_errno("Error stating file", file: fs_path)
            end
            size = st.st_size.to_i64
            if max_bytes && size > max_bytes
              return {Bytes.empty, false}
            end
            return {Bytes.empty, true} if size <= 0_i64

            sz = size.to_i32
            dst = yield sz
            ptr = dst.to_unsafe
            total = 0
            while total < sz
              n = LibC.read(fd, (ptr + total).as(Void*), (sz - total).to_u64)
              if n < 0
                next if Errno.value == Errno::EINTR
                raise ::File::Error.from_errno("Error reading file", file: fs_path)
              end
              break if n == 0
              total += n.to_i32
            end
            {dst[0, total], true}
          ensure
            LibC.close(fd)
          end
        end
      {% end %}
    end

    # Write-side Parquet helpers shared across lakehouse table formats.
    #
    # ```
    # written_bytes, stats = Arrow::Dataset::ParquetIO.write_batches_with_stats(
    #   store,
    #   "warehouse/part-0.parquet",
    #   schema,
    #   [batch],
    #   pool: pool,
    # )
    # ```
    module ParquetIO
      extend self

      # Serializes `batches` matching `schema` to Parquet in a pre-sized
      # `IO::Memory` buffer and writes the resulting bytes to `store` at
      # `full_path`. Returns the written byte size.
      def write_batches(
        store : ::ObjectStore,
        full_path : String,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        est_rows = batches.sum(&.row_count.to_i64)
        init_cap = Math.min(4_194_304_i64, Math.max(65_536_i64, est_rows * Math.max(1, schema.size).to_i64 * 4_i64)).to_i32
        parquet_io = IO::Memory.new(init_cap)
        Arrow::Parquet::Writer.write_batches(batches, schema, parquet_io, pool, options)
        parquet_bytes = parquet_io.to_slice
        store.put(full_path, parquet_bytes)
        parquet_bytes.size.to_i64
      end

      # Collects `Arrow::Stats::TableStats` for `batches` aligned to `schema`
      # and writes the Parquet file via `write_batches`. Returns
      # `{written_bytes, stats}`.
      def write_batches_with_stats(
        store : ::ObjectStore,
        full_path : String,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : {Int64, Arrow::Stats::TableStats}
        stats = Arrow::Stats::Collector.collect(schema, batches)
        written = write_batches(store, full_path, schema, batches, pool: pool, options: options)
        {written, stats}
      end
    end

    # Object-store path normalization and Hive partition prefix utilities.
    #
    # ```
    # prefix = Arrow::Dataset::StorePaths.hive_partition_prefix({"region" => "us", "tier" => nil} of String => String?)
    # path = Arrow::Dataset::StorePaths.join("warehouse/orders", prefix, "part-0.parquet")
    # full = Arrow::Dataset::StorePaths.resolve("warehouse/orders", "part-0.parquet")
    # ```
    module StorePaths
      extend self

      HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"

      # Resolves `rel` against `base`, stripping extraneous leading/trailing `/`
      # without duplicating `base` if `rel` is already prefixed by `base`.
      def resolve(base : String, rel : String) : String
        clean_base = base.strip('/')
        clean_rel = rel.lstrip('/')
        return clean_rel if clean_base.empty?
        return clean_base if clean_rel.empty? || clean_rel == clean_base
        prefix = "#{clean_base}/"
        clean_rel.starts_with?(prefix) ? clean_rel : "#{prefix}#{clean_rel}"
      end

      # Joins path segments cleanly with `'/'`, omitting empty segments and
      # stripping leading/trailing `'/'` from each segment.
      def join(*parts : String) : String
        String.build do |io|
          first = true
          parts.each do |part|
            cleaned = part.strip('/')
            next if cleaned.empty?
            io << '/' unless first
            io << cleaned
            first = false
          end
        end
      end

      # Formats a Hive-style partition directory prefix `"k1=v1/k2=v2/"` (or
      # `""` when empty), substituting `"__HIVE_DEFAULT_PARTITION__"` for `nil`
      # partition values.
      def hive_partition_prefix(
        partition_values : Hash(String, String?) | Hash(String, String),
      ) : String
        return "" if partition_values.empty?
        String.build do |io|
          partition_values.each do |k, v|
            io << k << '=' << (v.nil? ? HIVE_DEFAULT_PARTITION : v) << '/'
          end
        end
      end
    end

    {% if flag?(:execution_context) %}
      # Lazily initialized shared parallel execution context (up to 16 workers)
      # used for multi-file Parquet decoding under `-Dexecution_context`.
      module ParallelScanContext
        extend self

        MAX_WORKERS = 16

        @@mutex = Sync::Mutex.new
        @@ctx = Atomic(Fiber::ExecutionContext::Parallel?).new(nil)

        def resolve : Fiber::ExecutionContext::Parallel?
          caller_ctx = Fiber::ExecutionContext.current
          if caller_ctx.is_a?(Fiber::ExecutionContext::Parallel) && caller_ctx.capacity > 1
            return caller_ctx
          end
          return nil unless caller_ctx == Fiber::ExecutionContext.default
          max_workers = Math.min(Fiber::ExecutionContext.default_workers_count, MAX_WORKERS)
          return nil if max_workers <= 1

          if existing = @@ctx.get(:acquire)
            return existing
          end
          @@mutex.synchronize do
            if existing = @@ctx.get(:acquire)
              return existing
            end
            ctx = Fiber::ExecutionContext::Parallel.new("arrow-dataset-scan", maximum: max_workers).tap(&.scale_up)
            @@ctx.set(ctx, :release)
            ctx
          end
        end
      end
    {% end %}
  end
end
