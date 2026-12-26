require "uri"

module Arrow
  module Dataset
    # Cached immutable Parquet footer metadata and derived `Arrow::Schema` for a data file.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # cached = Arrow::Dataset::CachedParquetMeta.new(meta, meta.to_arrow_schema)
    # puts cached.schema.column_names
    # ```
    struct CachedParquetMeta
      # Parsed Parquet file footer metadata (row groups, column chunks, and statistics).
      getter metadata : Arrow::Parquet::FileMetaData

      # `Arrow::Schema` derived from `#metadata`.
      getter schema : Arrow::Schema

      # Creates a cache entry pairing Parquet `metadata` with its derived Arrow `schema`.
      def initialize(@metadata : Arrow::Parquet::FileMetaData, @schema : Arrow::Schema)
      end
    end

    # What a file looked like when it was listed or read, to notice when it is replaced.
    #
    # ```
    # version = Arrow::Dataset::FileVersion.of(store, "data/part-0.parquet")
    # version.size # => 4096
    # version.tag  # => "\"1-4096\""
    # ```
    record FileVersion, size : Int64, tag : String? do
      # Asks `store` for the current version of `path`. Its `tag` is `nil` if the
      # store knows neither an ETag nor a modification time.
      def self.of(store : ::ObjectStore, path : String) : FileVersion
        meta = store.head(path)
        new(meta.size, meta.e_tag || meta.last_modified.try(&.to_unix_ns.to_s))
      end
    end

    # Thread-safe cache of Parquet footers, which forgets those not used for the
    # longest time when it gets too large.
    #
    # Entries belong to a path and file size. That identifies a file of a lakehouse
    # table, as those never change. For files that may be replaced, give the
    # `FileVersion#tag` too, so that a new file of the same size is noticed.
    #
    # ```
    # cache = Arrow::Dataset::ParquetMetaCache.new(max_bytes: 64_i64 * 1024 * 1024)
    # entry = cache.fetch("data/part-0.parquet", file_size) do
    #   meta = Arrow::Parquet::Reader.read_metadata(io)
    #   Arrow::Dataset::CachedParquetMeta.new(meta, meta.to_arrow_schema)
    # end
    # puts entry.metadata.num_rows
    # ```
    class ParquetMetaCache
      private record Entry, size : Int64, tag : String?, meta : CachedParquetMeta, bytes : Int64

      # Default of `#max_bytes`.
      DEFAULT_MAX_BYTES = 256_i64 * 1024 * 1024

      # Approximate memory that entries may take up.
      getter max_bytes : Int64

      @lock = Sync::Mutex.new
      # From the least to the most recently used.
      @entries = {} of String => Entry
      @bytes = 0_i64

      # Creates an empty cache.
      def initialize(@max_bytes : Int64 = DEFAULT_MAX_BYTES)
      end

      # Returns the entry for the file at `path`, or `nil` if there is none or it is
      # about a file of another `size` or `tag`.
      def get(path : String, size : Int64, tag : String? = nil) : CachedParquetMeta?
        @lock.synchronize do
          entry = @entries[path]?
          return nil if entry.nil? || entry.size != size || entry.tag != tag
          unless @entries.last_key? == path
            @entries.delete(path)
            @entries[path] = entry
          end
          entry.meta
        end
      end

      # Stores and returns `entry`, replacing one for another version of the file.
      def put(path : String, size : Int64, entry : CachedParquetMeta, tag : String? = nil) : CachedParquetMeta
        bytes = path.bytesize + footprint(entry)
        @lock.synchronize do
          remove(path)
          if bytes <= @max_bytes
            @entries[path] = Entry.new(size, tag, entry, bytes)
            @bytes += bytes
            while @bytes > @max_bytes
              remove(@entries.first_key)
            end
          end
        end
        entry
      end

      # Returns the entry for the file, or yields to build and store it.
      def fetch(path : String, size : Int64, tag : String? = nil, & : -> CachedParquetMeta) : CachedParquetMeta
        get(path, size, tag) || put(path, size, yield, tag)
      end

      # Removes all entries.
      def clear : Nil
        @lock.synchronize do
          @entries.clear
          @bytes = 0_i64
        end
      end

      # Returns the number of entries.
      def size : Int32
        @lock.synchronize { @entries.size }
      end

      # Returns approximately how much memory the entries take up.
      def bytes : Int64
        @lock.synchronize { @bytes }
      end

      private def remove(path : String) : Nil
        @entries.delete(path).try { |entry| @bytes -= entry.bytes }
      end

      private def footprint(entry : CachedParquetMeta) : Int64
        meta = entry.metadata
        bytes = 1024_i64 + meta.schema_elements.size * 256_i64
        meta.key_value_metadata.try(&.each { |key, value| bytes += key.bytesize + (value.try(&.bytesize) || 0) })
        meta.row_groups.each do |group|
          group.columns.each do |column|
            bytes += 512
            if stats = column.statistics
              bytes += (stats.min_value.try(&.size) || 0) + (stats.max_value.try(&.size) || 0)
            end
          end
        end
        bytes
      end
    end

    # Reusable per-worker scratch buffers for direct Parquet file reads and decoding.
    #
    # Acquire instances through `ParquetScratchPool.with_scratch` so buffers and
    # codec contexts are reused across scans and oversized buffers are trimmed
    # automatically on release.
    #
    # ```
    # scratch = Arrow::Dataset::ScanScratch.new
    # begin
    #   buf = scratch.ensure_read_buf(4096)
    #   scratch.trim_oversized
    # ensure
    #   scratch.close
    # end
    # ```
    class ScanScratch
      # Maximum retained byte capacity per scratch buffer before `#trim_oversized`
      # releases it back to GC.
      MAX_RETAINED_BYTES = 4 * 1024 * 1024

      # Underlying Parquet column/page reader scratch buffers and reusable codec state.
      getter reader : Arrow::Parquet::Reader::Scratch

      # Reusable byte buffer backing whole-file reads via `FastParquetIO`.
      property read_buf : Bytes

      # Allocates a fresh `ScanScratch` with an empty read buffer and Parquet reader scratch.
      def initialize
        @reader = Arrow::Parquet::Reader::Scratch.new
        @read_buf = Bytes.empty
      end

      # Ensures `#read_buf` holds at least `size` bytes (growing geometrically as
      # needed) and returns a `size`-byte leading slice.
      def ensure_read_buf(size : Int32) : Bytes
        if @read_buf.size < size
          cap = Math.max(size, @read_buf.size * 2)
          @read_buf = Bytes.new(cap)
        end
        @read_buf[0, size]
      end

      # Resets `#read_buf` to `Bytes.empty` if it exceeds `MAX_RETAINED_BYTES`.
      def trim_oversized : Nil
        if @read_buf.size > MAX_RETAINED_BYTES
          @read_buf = Bytes.empty
        end
      end

      # Releases native codec contexts held by `#reader`.
      def close : Nil
        @reader.close
      end
    end

    # Thread-safe bounded pool of `ScanScratch` instances to avoid repeated GC
    # allocations of page decompression buffers, Zstd contexts, and file read buffers.
    #
    # ```
    # Arrow::Dataset::ParquetScratchPool.with_scratch do |scratch|
    #   raw, loaded = Arrow::Dataset::FastParquetIO.try_read_whole_file(
    #     store, "data/part-0.parquet", file_size, scratch, narrow_projection: false
    #   )
    # end
    # ```
    module ParquetScratchPool
      extend self

      # Maximum number of `ScanScratch` instances retained in the global pool.
      MAX_POOLED = 32
      @@mutex = Sync::Mutex.new
      @@pool = Array(ScanScratch).new(MAX_POOLED)

      # Pops a pooled `ScanScratch` if available, or allocates a new one.
      # Callers must return it via `#release` (or prefer `#with_scratch`).
      def acquire : ScanScratch
        @@mutex.synchronize do
          @@pool.pop?
        end || ScanScratch.new
      end

      # Trims oversized buffers on `sc` and returns it to the pool if under
      # `MAX_POOLED`, otherwise closes its native resources.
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

      # Acquires a `ScanScratch`, yields it to the block, and guarantees release
      # back to the pool when the block exits.
      def with_scratch(& : ScanScratch -> T) : T forall T
        sc = acquire
        begin
          yield sc
        ensure
          release(sc)
        end
      end
    end

    # Fast single-open whole-file read helper for small/medium Parquet files and
    # lakehouse metadata files.
    #
    # ```
    # Arrow::Dataset::ParquetScratchPool.with_scratch do |scratch|
    #   raw, loaded = Arrow::Dataset::FastParquetIO.try_read_whole_file(
    #     store, "data/part-0.parquet", file_size, scratch, narrow_projection: false
    #   )
    #   io = loaded ? IO::Memory.new(raw, writable: false) : store.open_read_io("data/part-0.parquet")
    #   io.close unless loaded
    # end
    # ```
    module FastParquetIO
      extend self

      # Upper byte-size threshold (`8 MiB`) for eager whole-file reads from
      # `ObjectStore::LocalObjectStore`.
      MAX_WHOLE_FILE_BYTES = 8_i64 * 1024 * 1024

      # Attempts to read `full_path` completely into memory (zero-copy for
      # `MemoryObjectStore`, or single-`open`/`read` into `scratch` for local
      # files up to `max_bytes` when `narrow_projection` is `false`).
      #
      # Returns `{bytes, true}` when loaded directly into memory, or
      # `{Bytes.empty, false}` when the caller should fall back to streaming
      # `store.open_read_io`.
      def try_read_whole_file(
        store : ::ObjectStore,
        full_path : String,
        expected_size : Int64,
        scratch : ScanScratch,
        narrow_projection : Bool,
        max_bytes : Int64 = MAX_WHOLE_FILE_BYTES,
      ) : {Bytes, Bool}
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return {store.get(full_path), true}
        end

        return {Bytes.empty, false} if narrow_projection
        return {Bytes.empty, false} if expected_size > max_bytes

        {% if flag?(:unix) %}
          if store.is_a?(::ObjectStore::LocalObjectStore) && !store.io_pool_active?
            return read_local_fd_into(store, full_path, max_bytes) do |sz|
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

      # Hive sentinel value substituted when formatting `nil` partition values.
      HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"

      # Returns where `rel`, a path relative to the directory `base`, lies in the store. An
      # absolute `rel` inside of an absolute `base` is taken as it is. Any other one always
      # lies below `base`, even if it starts with the name of that: `sales/sales/a.parquet`
      # is what `sales/a.parquet` means in the directory `sales`. The result is an absolute
      # path if `base` is. Just `"/"` stands for the root of the store.
      #
      # ```
      # Arrow::Dataset::StorePaths.resolve("sales", "a.parquet")       # => "sales/a.parquet"
      # Arrow::Dataset::StorePaths.resolve("sales", "sales/a.parquet") # => "sales/sales/a.parquet"
      # Arrow::Dataset::StorePaths.resolve("/data", "/data/a.parquet") # => "/data/a.parquet"
      # ```
      def resolve(base : String, rel : String) : String
        root = root_of(base)
        inside = root.starts_with?('/') && (rel == root || rel.starts_with?("#{root}/"))
        inside ? join(rel) : join(base, rel)
      end

      # Joins path segments cleanly with `'/'`, omitting empty segments and
      # stripping leading/trailing `'/'` from each segment. The result is an absolute
      # path if the first segment is one.
      #
      # ```
      # Arrow::Dataset::StorePaths.join("/data/lake/", "events", "a.parquet") # => "/data/lake/events/a.parquet"
      # ```
      def join(*parts : String) : String
        String.build do |io|
          first = true
          parts.each_with_index do |part, i|
            cleaned = i == 0 ? root_of(part) : part.strip('/')
            next if cleaned.empty?
            io << '/' unless first
            io << cleaned
            first = false
          end
        end
      end

      # Strips all but one leading `/`.
      private def root_of(path : String) : String
        inner = path.strip('/')
        path.starts_with?('/') && !inner.empty? ? "/#{inner}" : inner
      end

      # Formats a Hive-style partition directory prefix `"k1=v1/k2=v2/"` (or
      # `""` when empty), substituting `"__HIVE_DEFAULT_PARTITION__"` for `nil`
      # partition values. Characters that are special in paths are percent-encoded
      # like Hive and Spark do, which pyarrow and DuckDB also understand.
      #
      # ```
      # Arrow::Dataset::StorePaths.hive_partition_prefix({"at" => "12:30"}) # => "at=12%3A30/"
      # ```
      def hive_partition_prefix(
        partition_values : Hash(String, String?) | Hash(String, String),
      ) : String
        return "" if partition_values.empty?
        String.build do |io|
          partition_values.each do |k, v|
            escape_hive(k, io)
            io << '='
            v.nil? ? io << HIVE_DEFAULT_PARTITION : escape_hive(v, io)
            io << '/'
          end
        end
      end

      # Returns the values in the Hive-style directory names of `path`, in order.
      # This undoes `#hive_partition_prefix`.
      #
      # ```
      # Arrow::Dataset::StorePaths.hive_partitions("at=12%3A30/region=__HIVE_DEFAULT_PARTITION__/part-0.parquet")
      # # => {"at" => "12:30", "region" => nil}
      # ```
      def hive_partitions(path : String) : Hash(String, String?)
        values = {} of String => String?
        directories = path.split('/')
        directories.pop
        directories.each do |directory|
          key, separator, value = directory.partition('=')
          next if separator.empty? || key.empty?
          values[unescape(key)] = value == HIVE_DEFAULT_PARTITION ? nil : unescape(value)
        end
        values
      end

      private def escape_hive(text : String, io : IO) : Nil
        text.each_byte do |byte|
          if byte < 0x20 || byte == 0x7F || %("#%'*/:=?\\{[]^).to_slice.includes?(byte)
            io << '%'
            io << '0' if byte < 0x10
            byte.to_s(io, 16, upcase: true)
          else
            io.write_byte(byte)
          end
        end
      end

      private def unescape(text : String) : String
        decoded = text.includes?('%') ? URI.decode(text) : text
        decoded.valid_encoding? ? decoded : text
      end
    end

    {% if flag?(:execution_context) %}
      # Lazily initialized shared parallel execution context (up to 16 workers)
      # used for multi-file Parquet decoding under `-Dexecution_context`.
      #
      # ```
      # if ctx = Arrow::Dataset::ParallelScanContext.resolve
      #   puts "Parallel scan workers available: #{ctx.capacity}"
      # end
      # ```
      module ParallelScanContext
        extend self

        # Maximum number of worker threads spawned by the shared parallel scan context.
        MAX_WORKERS = 16

        @@mutex = Sync::Mutex.new
        @@ctx = Atomic(Fiber::ExecutionContext::Parallel?).new(nil)

        # Resolves the `Fiber::ExecutionContext::Parallel` to use for multi-file
        # Parquet scanning, reusing the caller's parallel context if active or
        # lazily initializing a shared worker pool (up to `MAX_WORKERS`).
        # Returns `nil` when parallel execution is unavailable or single-threaded.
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
