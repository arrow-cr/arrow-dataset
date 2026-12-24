module Arrow
  module Dataset
    # Descriptor for a single Parquet data file within a multi-file scan plan.
    #
    # Carries physical file location and byte size along with optional lakehouse
    # metadata such as known row count, Hive/table partition values, positional
    # deletes (eager positions or lazy delete-file references), and logical-to-physical
    # column name mappings for schema evolution.
    #
    # ```
    # task = Arrow::Dataset::ParquetFileTask.new(
    #   path: "warehouse/region=us/part-0.parquet",
    #   size: 4096_i64,
    #   row_count: 1000_i64,
    #   partition_values: {"region" => "us"} of String => String?,
    # )
    # ```
    struct ParquetFileTask
      # Object-store path to the Parquet data file.
      getter path : String

      # Known byte size of the Parquet file (used for metadata caching and whole-file reads).
      getter size : Int64

      # Optional known total row count of the file (enables zero-I/O partition/null synthesis).
      getter row_count : Int64?

      # Optional map of partition column names to string-encoded scalar values (`nil` for null partition).
      getter partition_values : Hash(String, String?)?

      # Optional sorted, deduplicated 0-based row positions to exclude when scanning this file.
      getter deleted_positions : Array(Int64)?

      # Optional logical-to-physical column name mapping for renamed columns across files.
      getter column_mapping : Hash(String, String)?

      # Optional per-file positional delete Parquet files as `{path, size}` pairs loaded lazily at scan time.
      getter delete_file_paths : Array({String, Int64})?

      # Creates a `ParquetFileTask` describing a single Parquet file to scan.
      def initialize(
        @path : String,
        @size : Int64,
        @row_count : Int64? = nil,
        @partition_values : Hash(String, String?)? = nil,
        @deleted_positions : Array(Int64)? = nil,
        @column_mapping : Hash(String, String)? = nil,
        @delete_file_paths : Array({String, Int64})? = nil,
      )
      end
    end

    # Result of `ParquetScanHelpers.prepare_file_scan`, encapsulating either an
    # empty/pruned file, a zero-I/O synthesized batch (partition/null columns only),
    # or an open file handle + surviving row groups ready to decode.
    #
    # ```
    # prep = Arrow::Dataset::ParquetScanHelpers.prepare_file_scan(
    #   store: store,
    #   out_schema: schema,
    #   task: task,
    #   predicates: [] of Arrow::Predicate,
    #   pool: pool,
    #   scratch: scratch,
    #   narrow_projection: false,
    # )
    # begin
    #   if prep.status.ready?
    #     puts "Surviving row groups: #{prep.rgs.not_nil!.size}"
    #   end
    # ensure
    #   prep.close_io
    # end
    # ```
    struct PreparedFileScan
      # Preparation outcome determining how the caller should process the file.
      enum Status : UInt8
        # All row groups were pruned or the file has no rows to emit.
        Empty

        # No projected columns reside in the Parquet file; synthesize rows from partition values / nulls.
        SynthesizeOnly

        # File IO is open and `#rgs` contains surviving row groups ready to decode.
        Ready
      end

      # Preparation outcome (`Empty`, `SynthesizeOnly`, or `Ready`).
      getter status : Status

      # Open readable `IO` positioned over the Parquet file when `#status` is `Status::Ready`.
      getter io : IO?

      # Returns `true` if `#io` is an owned streaming handle that must be closed by `#close_io`.
      getter? owned_io : Bool

      # Physical `Arrow::Schema` decoded from the Parquet file footer when `#status` is `Status::Ready`.
      getter file_schema : Arrow::Schema?

      # Mapping from each output schema field index to its 0-based physical column index (or `-1` if absent).
      getter out_map : Array(Int32)?

      # Surviving `{row_group_meta, file_row_offset}` pairs after statistics and Bloom-filter pruning.
      getter rgs : Array({Arrow::Parquet::RowGroupMeta, Int64})?

      # Merged sorted deleted row positions applicable to this file, if any.
      getter file_deletes : Array(Int64)?

      # Total row count to synthesize when `#status` is `Status::SynthesizeOnly`.
      getter synthesized_rows : Int64

      # Creates a `PreparedFileScan` descriptor for the given `status` and scan state.
      def initialize(
        @status : Status,
        @io : IO? = nil,
        @owned_io : Bool = false,
        @file_schema : Arrow::Schema? = nil,
        @out_map : Array(Int32)? = nil,
        @rgs : Array({Arrow::Parquet::RowGroupMeta, Int64})? = nil,
        @file_deletes : Array(Int64)? = nil,
        @synthesized_rows : Int64 = 0_i64,
      )
      end

      # Closes `#io` if it is present and owned by this scan (`#owned_io?` is `true`).
      def close_io : Nil
        if io = @io
          io.close if @owned_io
        end
      end
    end

    # Shared Parquet metadata loading, schema-evolution mapping, row-group &
    # Bloom-filter pruning, partition-column synthesis, and null-fill decoding
    # helpers used by `DirectParquetStream`, `ParallelParquetStream`, and
    # lakehouse table readers (`arrow-delta`, `arrow-iceberg`, `arrow-ducklake`).
    #
    # ```
    # out_map, any_present = Arrow::Dataset::ParquetScanHelpers.build_out_to_file_map(
    #   out_schema,
    #   file_schema,
    #   case_insensitive: true,
    # )
    # ```
    module ParquetScanHelpers
      extend self

      # Opens a `ParquetFileTask`, resolves positional deletes, applies the
      # zero-I/O metadata-cache fast path when no projected columns reside in the
      # file, maps output columns to physical file columns, rewrites predicates,
      # and evaluates row-group statistics / Bloom filters.
      #
      # Ownership: when `status.ready?`, caller MUST close `io` via `prep.close_io`
      # when finished. For `.empty?` and `.synthesize_only?`, any opened IO is
      # already closed.
      def prepare_file_scan(
        store : ::ObjectStore,
        out_schema : Arrow::Schema,
        task : ParquetFileTask,
        predicates : Array(Arrow::Predicate),
        pool : Arrow::MemoryPool,
        scratch : ScanScratch,
        narrow_projection : Bool,
        meta_cache : ParquetMetaCache? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        case_insensitive : Bool = false,
      ) : PreparedFileScan
        file_deletes = resolve_task_deletes(store, task, pool, meta_cache)

        # Zero-I/O fast path when metadata is cached, no projected column lives in
        # the Parquet file, and no row-group predicates need evaluation.
        if predicates.empty? && (cache = meta_cache) && (cached = cache.get(task.path, task.size))
          _, any_present = build_out_to_file_map(
            out_schema,
            cached.schema,
            column_mapping: task.column_mapping,
            case_insensitive: case_insensitive,
          )
          unless any_present
            return PreparedFileScan.new(
              status: PreparedFileScan::Status::SynthesizeOnly,
              file_deletes: file_deletes,
              synthesized_rows: task.row_count || cached.metadata.num_rows,
            )
          end
        end

        raw, loaded = FastParquetIO.try_read_whole_file(store, task.path, task.size, scratch, narrow_projection)
        owned_io = !loaded
        io : IO = if loaded
          metrics.try(&.record_bytes_read(raw.size))
          IO::Memory.new(raw, writable: false)
        else
          store.open_read_io(task.path)
        end

        begin
          meta, file_schema = load_metadata_from_io(io, task.path, task.size, meta_cache)
          out_map, any_present = build_out_to_file_map(
            out_schema,
            file_schema,
            column_mapping: task.column_mapping,
            case_insensitive: case_insensitive,
          )
          file_preds = rewrite_predicates(
            predicates,
            file_schema,
            column_mapping: task.column_mapping,
            case_insensitive: case_insensitive,
          )

          if !any_present && file_preds.empty?
            io.close if owned_io
            return PreparedFileScan.new(
              status: PreparedFileScan::Status::SynthesizeOnly,
              file_deletes: file_deletes,
              synthesized_rows: task.row_count || meta.num_rows,
            )
          end

          rgs = active_row_groups_for(
            io,
            meta,
            file_schema,
            file_preds,
            metrics: metrics,
            bloom_cache: bloom_cache,
            cache_key: task.path,
          )
          if rgs.empty?
            io.close if owned_io
            return PreparedFileScan.new(status: PreparedFileScan::Status::Empty)
          end

          metrics.try(&.record_files_read(1))
          PreparedFileScan.new(
            status: PreparedFileScan::Status::Ready,
            io: io,
            owned_io: owned_io,
            file_schema: file_schema,
            out_map: out_map,
            rgs: rgs,
            file_deletes: file_deletes,
          )
        rescue ex
          io.close if owned_io
          raise ex
        end
      end

      # Reads Parquet footer metadata and derives its `Arrow::Schema` from `io`,
      # consulting and populating `meta_cache` keyed by `{full_path, expected_size}`
      # when provided.
      def load_metadata_from_io(
        io : IO,
        full_path : String,
        expected_size : Int64,
        meta_cache : ParquetMetaCache? = nil,
      ) : {Arrow::Parquet::FileMetaData, Arrow::Schema}
        if cache = meta_cache
          if cached = cache.get(full_path, expected_size)
            return {cached.metadata, cached.schema}
          end
          meta = Arrow::Parquet::Reader.read_metadata(io)
          entry = CachedParquetMeta.new(meta, meta.to_arrow_schema)
          cache.put(full_path, expected_size, entry)
          {entry.metadata, entry.schema}
        else
          meta = Arrow::Parquet::Reader.read_metadata(io)
          {meta, meta.to_arrow_schema}
        end
      end

      # Maps each field index in `out_schema` to its 0-based column index in
      # `file_schema`, or `-1` if absent (to be synthesized from `partition_values`
      # or filled with typed nulls for schema evolution).
      # Returns `{out_to_file_map, any_present}`.
      def build_out_to_file_map(
        out_schema : Arrow::Schema,
        file_schema : Arrow::Schema,
        column_mapping : Hash(String, String)? = nil,
        case_insensitive : Bool = false,
      ) : {Array(Int32), Bool}
        fields = out_schema.fields
        map = Array(Int32).new(fields.size)
        any_present = false
        lower_lookup : Hash(String, Int32)? = nil

        fields.each do |rf|
          fi : Int32? = nil
          if cm = column_mapping
            if mapped = cm[rf.name]?
              fi = file_schema.index_of?(mapped)
            end
          end
          fi ||= file_schema.index_of?(rf.name)

          if fi.nil? && case_insensitive
            lower_lookup ||= begin
              h = Hash(String, Int32).new(initial_capacity: file_schema.size)
              file_schema.fields.each_with_index { |ff, idx| h[ff.name.downcase] ||= idx }
              h
            end
            if cm = column_mapping
              if mapped = cm[rf.name]?
                fi = lower_lookup[mapped.downcase]?
              end
            end
            fi ||= lower_lookup[rf.name.downcase]?
          end

          if idx = fi
            map << idx
            any_present = true
          else
            map << -1
          end
        end

        {map, any_present}
      end

      # Rewrites predicate column references to physical column names in `file_schema`
      # when `column_mapping` or `case_insensitive` lookup is enabled.
      def rewrite_predicates(
        predicates : Array(Arrow::Predicate),
        file_schema : Arrow::Schema,
        column_mapping : Hash(String, String)? = nil,
        case_insensitive : Bool = false,
      ) : Array(Arrow::Predicate)
        return predicates if predicates.empty?
        return predicates if column_mapping.nil? && !case_insensitive

        lower_names : Hash(String, String)? = nil
        if case_insensitive
          lower_names = Hash(String, String).new(initial_capacity: file_schema.size)
          file_schema.fields.each { |ff| lower_names[ff.name.downcase] ||= ff.name }
        end

        predicates.map { |p| rewrite_predicate(p, file_schema, column_mapping, lower_names) }
      end

      private def rewrite_predicate(
        pred : Arrow::Predicate,
        file_schema : Arrow::Schema,
        column_mapping : Hash(String, String)?,
        lower_names : Hash(String, String)?,
      ) : Arrow::Predicate
        case pred.kind
        when .compare?, .in_list?, .is_null?, .is_not_null?
          resolved = resolve_file_col_name(pred.column, file_schema, column_mapping, lower_names)
          return pred if resolved == pred.column
          Arrow::Predicate.new(
            pred.kind,
            column: resolved,
            op: pred.op,
            value: pred.value,
            values: pred.values,
            negated: pred.negated?,
          )
        when .and?
          l = pred.left
          r = pred.right
          return pred unless l && r
          nl = rewrite_predicate(l, file_schema, column_mapping, lower_names)
          nr = rewrite_predicate(r, file_schema, column_mapping, lower_names)
          (nl.same?(l) && nr.same?(r)) ? pred : Arrow::Predicate.and(nl, nr)
        when .or?
          l = pred.left
          r = pred.right
          return pred unless l && r
          nl = rewrite_predicate(l, file_schema, column_mapping, lower_names)
          nr = rewrite_predicate(r, file_schema, column_mapping, lower_names)
          (nl.same?(l) && nr.same?(r)) ? pred : Arrow::Predicate.or(nl, nr)
        when .not?
          inner = pred.left
          return pred unless inner
          ni = rewrite_predicate(inner, file_schema, column_mapping, lower_names)
          ni.same?(inner) ? pred : Arrow::Predicate.not(ni)
        else
          pred
        end
      end

      private def resolve_file_col_name(
        col_name : String,
        file_schema : Arrow::Schema,
        column_mapping : Hash(String, String)?,
        lower_names : Hash(String, String)?,
      ) : String
        if cm = column_mapping
          if mapped = cm[col_name]?
            if file_schema.index_of?(mapped)
              return mapped
            elsif ln = lower_names
              if exact = ln[mapped.downcase]?
                return exact
              end
            end
          end
        end
        return col_name if file_schema.index_of?(col_name)
        if ln = lower_names
          if exact = ln[col_name.downcase]?
            return exact
          end
        end
        col_name
      end

      # Evaluates row-group min/max statistics and optional Split-Block Bloom Filters,
      # returning `{row_group_meta, file_row_offset}` pairs for surviving row groups so
      # positional deletes remain exact even when earlier row groups are pruned.
      def active_row_groups_for(
        io : IO,
        meta : Arrow::Parquet::FileMetaData,
        file_schema : Arrow::Schema,
        predicates : Array(Arrow::Predicate),
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        cache_key : String = "",
      ) : Array({Arrow::Parquet::RowGroupMeta, Int64})
        active = Array({Arrow::Parquet::RowGroupMeta, Int64}).new(meta.row_groups.size)
        row_offset = 0_i64
        meta.row_groups.each_with_index do |rg, rg_idx|
          if predicates.empty?
            active << {rg, row_offset}
          else
            is_pruned, via_bloom = Arrow::Parquet::RowGroupPruner.prune_row_group(rg, file_schema, predicates) do |col_idx|
              if cache = bloom_cache
                cache.fetch(cache_key, rg_idx, col_idx) do
                  Arrow::Parquet::Reader.read_bloom_filter(io, rg.columns[col_idx])
                end
              else
                Arrow::Parquet::Reader.read_bloom_filter(io, rg.columns[col_idx])
              end
            end
            if is_pruned
              metrics.try do |m|
                m.record_row_groups_pruned(1)
                m.record_bloom_pruned(1) if via_bloom
              end
            else
              active << {rg, row_offset}
            end
          end
          row_offset += rg.num_rows
        end
        active
      end

      # Synthesizes an all-null typed `Arrow::ColumnArray` of length `length` for
      # schema-evolution columns absent from older Parquet files.
      def null_array(
        dt : Arrow::DataType,
        length : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ColumnArray
        case dt.kind
        when .null?
          Arrow::NullColumnArray.new(length)
        when .boolean?
          vals = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
          begin
            valid = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
            Arrow::BooleanArray.new(vals, valid, length)
          rescue ex
            vals.release
            raise ex
          end
        when .int8?
          alloc_null_primitive(Int8, dt, length, pool)
        when .int16?
          alloc_null_primitive(Int16, dt, length, pool)
        when .int32?, .date32?
          alloc_null_primitive(Int32, dt, length, pool)
        when .int64?, .timestamp?, .duration?
          alloc_null_primitive(Int64, dt, length, pool)
        when .uint8?
          alloc_null_primitive(UInt8, dt, length, pool)
        when .uint16?
          alloc_null_primitive(UInt16, dt, length, pool)
        when .uint32?
          alloc_null_primitive(UInt32, dt, length, pool)
        when .uint64?
          alloc_null_primitive(UInt64, dt, length, pool)
        when .float32?
          alloc_null_primitive(Float32, dt, length, pool)
        when .float64?
          alloc_null_primitive(Float64, dt, length, pool)
        when .decimal128?
          buf = Arrow::AlignedBuffer.allocate(length.to_i64 * Arrow::Decimal128Array::BYTE_WIDTH.to_i64, pool: pool, zero: true)
          begin
            vb = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
            Arrow::Decimal128Array.new(buf, length, vb, dt)
          rescue ex
            buf.release
            raise ex
          end
        when .utf8_view?
          views = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(Arrow::StringView).to_i64, pool: pool, zero: true)
          begin
            vb = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
            Arrow::Utf8ViewArray.new(views, [] of Arrow::AlignedBuffer, length, vb)
          rescue ex
            views.release
            raise ex
          end
        when .binary_view?
          views = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(Arrow::StringView).to_i64, pool: pool, zero: true)
          begin
            vb = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
            Arrow::BinaryViewArray.new(views, [] of Arrow::AlignedBuffer, length, vb)
          rescue ex
            views.release
            raise ex
          end
        else
          raise Arrow::UnsupportedError.new("Cannot synthesize null column for type #{dt}")
        end
      end

      # Synthesizes a `RecordBatch` of `row_count` rows matching `schema`, filling
      # partition columns from `partition_values` when present and typed nulls otherwise.
      def build_null_batch(
        schema : Arrow::Schema,
        row_count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String?)? = nil,
      ) : Arrow::RecordBatch
        cols = Array(Arrow::ColumnArray).new(schema.size)
        begin
          schema.fields.each do |field|
            if (pv = partition_values) && pv.has_key?(field.name)
              cols << build_partition_column(field, pv[field.name], row_count, pool)
            else
              cols << null_array(field.data_type, row_count, pool)
            end
          end
          Arrow::RecordBatch.new(schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Synthesizes a materialized typed `Arrow::ColumnArray` of length `row_count`
      # filled with a Hive/table partition scalar value (or typed nulls when `raw_val`
      # is `nil`).
      def build_partition_column(
        field : Arrow::Field,
        raw_val : String?,
        row_count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ColumnArray
        dt = field.data_type
        return null_array(dt, row_count, pool) if raw_val.nil?

        parsed = Arrow::Predicate.parse_partition_value(raw_val, dt)
        return null_array(dt, row_count, pool) if parsed.nil?

        case dt.kind
        when .null?
          Arrow::NullColumnArray.new(row_count)
        when .boolean?
          bm = Arrow::ValidityBitmap.new_filled(row_count, parsed.as(Bool), pool: pool)
          Arrow::BooleanArray.new(bm, nil, row_count)
        when .int8?
          alloc_filled_primitive(Int8, dt, parsed.as(Int8), row_count, pool)
        when .int16?
          alloc_filled_primitive(Int16, dt, parsed.as(Int16), row_count, pool)
        when .int32?, .date32?
          alloc_filled_primitive(Int32, dt, parsed.as(Int32), row_count, pool)
        when .int64?, .timestamp?, .duration?
          alloc_filled_primitive(Int64, dt, parsed.as(Int64), row_count, pool)
        when .uint8?
          alloc_filled_primitive(UInt8, dt, parsed.as(UInt8), row_count, pool)
        when .uint16?
          alloc_filled_primitive(UInt16, dt, parsed.as(UInt16), row_count, pool)
        when .uint32?
          alloc_filled_primitive(UInt32, dt, parsed.as(UInt32), row_count, pool)
        when .uint64?
          alloc_filled_primitive(UInt64, dt, parsed.as(UInt64), row_count, pool)
        when .float32?
          alloc_filled_primitive(Float32, dt, parsed.as(Float32), row_count, pool)
        when .float64?
          alloc_filled_primitive(Float64, dt, parsed.as(Float64), row_count, pool)
        when .decimal128?
          val = parsed.as(Int128)
          buf = Arrow::AlignedBuffer.allocate(row_count.to_i64 * Arrow::Decimal128Array::BYTE_WIDTH.to_i64, pool: pool, zero: false)
          ptr = buf.as_ptr(Int128)
          i = 0
          while i < row_count
            ptr[i] = val
            i += 1
          end
          Arrow::Decimal128Array.new(buf, row_count, nil, dt)
        when .utf8_view?
          alloc_filled_utf8_view(parsed.as(String), row_count, pool)
        when .binary_view?
          alloc_filled_binary_view(parsed.as(Bytes), row_count, pool)
        else
          raise Arrow::UnsupportedError.new("Cannot synthesize partition column for type #{dt}")
        end
      end

      # Decodes a Parquet row group into `out_schema` using `out_map`:
      # - Reads present columns directly from Parquet chunks with zero-copy projection
      #   and timestamp/timezone metadata adaptation.
      # - Synthesizes absent columns from `partition_values` if present, or typed nulls
      #   for schema evolution.
      def decode_row_group(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        file_schema : Arrow::Schema,
        out_schema : Arrow::Schema,
        out_map : Array(Int32),
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
        partition_values : Hash(String, String?)? = nil,
      ) : Arrow::RecordBatch
        row_count = rg.num_rows.to_i32
        cols = Array(Arrow::ColumnArray).new(out_schema.size)
        begin
          out_schema.fields.each_with_index do |field, out_i|
            fi = out_map[out_i]
            if fi >= 0
              ff = file_schema[fi]
              read_field = if ff.data_type != field.data_type &&
                              ff.data_type.kind == field.data_type.kind &&
                              ff.data_type.time_unit == field.data_type.time_unit
                             Arrow::Field.new(ff.name, field.data_type, nullable: ff.nullable?)
                           else
                             ff
                           end
              cols << Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[fi], read_field, pool, reader_scratch)
            elsif (pv = partition_values) && pv.has_key?(field.name)
              cols << build_partition_column(field, pv[field.name], row_count, pool)
            else
              cols << null_array(field.data_type, row_count, pool)
            end
          end
          Arrow::RecordBatch.new(out_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Resolves sorted deleted row positions for a `ParquetFileTask`, combining
      # eager `task.deleted_positions` and lazy `task.delete_file_paths`.
      def resolve_task_deletes(
        store : ::ObjectStore,
        task : ParquetFileTask,
        pool : Arrow::MemoryPool,
        meta_cache : ParquetMetaCache? = nil,
      ) : Array(Int64)?
        eager = task.deleted_positions
        del_paths = task.delete_file_paths
        return eager if del_paths.nil? || del_paths.empty?

        loaded = PositionalDeletes.load_single_file_positions(store, del_paths, pool: pool, meta_cache: meta_cache)
        return eager unless loaded
        return loaded if eager.nil? || eager.empty?

        merged = Array(Int64).new(eager.size + loaded.size)
        merged.concat(eager)
        merged.concat(loaded)
        merged.sort!
        merged.uniq!
        merged
      end

      private def alloc_null_primitive(
        type : T.class,
        dt : Arrow::DataType,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(T).to_i64, pool: pool, zero: true)
        begin
          vb = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
          Arrow::PrimitiveArray(T).new(buf, length, vb, dt)
        rescue ex
          buf.release
          raise ex
        end
      end

      private def alloc_filled_primitive(
        type : T.class,
        dt : Arrow::DataType,
        value : T,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(T).to_i64, pool: pool, zero: false)
        ptr = buf.as_ptr(T)
        i = 0
        while i < length
          ptr[i] = value
          i += 1
        end
        Arrow::PrimitiveArray(T).new(buf, length, nil, dt)
      end

      private def alloc_filled_utf8_view(
        str : String,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::Utf8ViewArray
        bytes = str.to_slice
        views, data_bufs = build_filled_views(bytes, length, pool)
        Arrow::Utf8ViewArray.new(views, data_bufs, length, nil)
      end

      private def alloc_filled_binary_view(
        bytes : Bytes,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::BinaryViewArray
        views, data_bufs = build_filled_views(bytes, length, pool)
        Arrow::BinaryViewArray.new(views, data_bufs, length, nil)
      end

      private def build_filled_views(
        bytes : Bytes,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(Arrow::AlignedBuffer)}
        views = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(Arrow::StringView).to_i64, pool: pool, zero: false)
        data_bufs = [] of Arrow::AlignedBuffer
        begin
          sv = if bytes.size <= Arrow::StringView::INLINE_MAX_LEN
                 Arrow::StringView.make_inline(bytes.to_unsafe, bytes.size)
               else
                 dbuf = Arrow::AlignedBuffer.allocate(bytes.size.to_i64, pool: pool, zero: false)
                 Arrow::AlignedLibC.memcpy(dbuf.data_ptr.as(Void*), bytes.to_unsafe.as(Void*), bytes.size.to_u64)
                 data_bufs << dbuf
                 Arrow::StringView.make_outline(bytes.to_unsafe, bytes.size, 0, 0)
               end
          vptr = views.as_ptr(Arrow::StringView)
          i = 0
          while i < length
            vptr[i] = sv
            i += 1
          end
          {views, data_bufs}
        rescue ex
          data_bufs.each(&.release)
          views.release
          raise ex
        end
      end
    end

    # Zero-fiber, zero-channel synchronous pull-based `Arrow::BatchStream` scanning
    # a list of `ParquetFileTask`s with `FastParquetIO`, `ParquetScratchPool`,
    # `ParquetMetaCache`, row-group & Bloom-filter pruning, schema evolution,
    # partition column synthesis, positional deletes, row limits, and cancellation.
    #
    # ```
    # stream = Arrow::Dataset::DirectParquetStream.new(
    #   store: store,
    #   full_schema: schema,
    #   schema: schema,
    #   files: tasks,
    #   pool: pool,
    # )
    # begin
    #   while batch = stream.next_batch
    #     puts batch.row_count
    #     batch.release
    #   end
    # ensure
    #   stream.close
    # end
    # ```
    class DirectParquetStream
      include Arrow::BatchStream

      # Projected output `Arrow::Schema` emitted by this stream.
      getter schema : Arrow::Schema

      @store : ::ObjectStore
      @full_schema : Arrow::Schema
      @files : Array(ParquetFileTask)
      @projection : Array(Int32)?
      @predicates : Array(Arrow::Predicate)
      @limit : Int64?
      @pool : Arrow::MemoryPool
      @meta_cache : ParquetMetaCache?
      @bloom_cache : Arrow::Parquet::BloomFilterCache?
      @metrics : Arrow::Stats::ReadMetrics?
      @cancellation : Arrow::CancellationToken?
      @delete_mode : DeleteMode
      @case_insensitive : Bool
      @scratch : ScanScratch?
      @narrow_projection : Bool

      @file_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @closed : Bool = false

      @cur_io : IO? = nil
      @cur_owned_io : Bool = false
      @cur_file_schema : Arrow::Schema? = nil
      @cur_out_map : Array(Int32)? = nil
      @cur_rgs : Array({Arrow::Parquet::RowGroupMeta, Int64})? = nil
      @cur_rg_idx : Int32 = 0
      @cur_file_deletes : Array(Int64)? = nil
      @cur_partition_values : Hash(String, String?)? = nil

      # Creates a synchronous `DirectParquetStream` over `files` in `store`.
      #
      # Acquires a reusable `ScanScratch` from `ParquetScratchPool`, which is
      # automatically returned when `#close` is called or the stream reaches EOF.
      def initialize(
        @store : ::ObjectStore,
        @full_schema : Arrow::Schema,
        @schema : Arrow::Schema,
        @files : Array(ParquetFileTask),
        @projection : Array(Int32)? = nil,
        @predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @meta_cache : ParquetMetaCache? = nil,
        @bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
        @cancellation : Arrow::CancellationToken? = nil,
        @delete_mode : DeleteMode = DeleteMode::SelectionVector,
        @case_insensitive : Bool = false,
      )
        @scratch = ParquetScratchPool.acquire
        @narrow_projection = if proj = @projection
                               proj.size * 2 < @full_schema.size
                             else
                               false
                             end
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit
        cancel = @cancellation

        loop do
          if (cancel && cancel.cancelled?) || (limit && @emitted >= limit)
            close
            return nil
          end

          if (rgs = @cur_rgs) && @cur_rg_idx < rgs.size
            rg, rg_start_row = rgs[@cur_rg_idx]
            @cur_rg_idx += 1

            # Skip decoding entire row group if all its rows are deleted.
            if del_range = PositionalDeletes.deleted_range_for_row_group(@cur_file_deletes, rg_start_row, rg.num_rows)
              if (del_range[1] - del_range[0]).to_i64 >= rg.num_rows
                close_current_file if @cur_rg_idx >= rgs.size
                next
              end
            end

            io = @cur_io.not_nil!
            file_schema = @cur_file_schema.not_nil!
            out_map = @cur_out_map.not_nil!
            sc = @scratch.not_nil!

            batch = ParquetScanHelpers.decode_row_group(
              io,
              rg,
              file_schema,
              @schema,
              out_map,
              @pool,
              sc.reader,
              partition_values: @cur_partition_values,
            )
            @metrics.try(&.record_row_groups_read(1))

            filtered = PositionalDeletes.apply(
              batch,
              rg_start_row,
              @cur_file_deletes,
              @pool,
              mode: @delete_mode,
            )
            unless filtered
              close_current_file if @cur_rg_idx >= rgs.size
              next
            end
            batch = filtered

            if limit
              rem = (limit - @emitted).to_i32
              if rem <= 0
                batch.release
                close
                return nil
              end
              if batch.row_count > rem
                sliced = batch.slice(0, rem)
                batch.release
                batch = sliced
              end
            end

            @emitted += batch.row_count.to_i64
            @metrics.try(&.record_rows_read(batch.row_count))
            close_current_file if @cur_rg_idx >= rgs.size
            return batch
          end

          close_current_file
          if @file_idx >= @files.size
            close
            return nil
          end

          task = @files[@file_idx]
          @file_idx += 1
          if synthesized = open_next_file(task, limit)
            return synthesized
          end
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        close_current_file
        if sc = @scratch
          @scratch = nil
          ParquetScratchPool.release(sc)
        end
      end

      private def close_current_file : Nil
        if io = @cur_io
          io.close if @cur_owned_io
          @cur_io = nil
          @cur_owned_io = false
        end
        @cur_file_schema = nil
        @cur_out_map = nil
        @cur_rgs = nil
        @cur_rg_idx = 0
        @cur_file_deletes = nil
        @cur_partition_values = nil
      end

      private def open_next_file(task : ParquetFileTask, limit : Int64?) : Arrow::RecordBatch?
        prep = ParquetScanHelpers.prepare_file_scan(
          store: @store,
          out_schema: @schema,
          task: task,
          predicates: @predicates,
          pool: @pool,
          scratch: @scratch.not_nil!,
          narrow_projection: @narrow_projection,
          meta_cache: @meta_cache,
          bloom_cache: @bloom_cache,
          metrics: @metrics,
          case_insensitive: @case_insensitive,
        )

        case prep.status
        when .empty?
          nil
        when .synthesize_only?
          emit_synthesized_batch(prep.synthesized_rows, prep.file_deletes, task.partition_values, limit)
        when .ready?
          @cur_io = prep.io
          @cur_owned_io = prep.owned_io?
          @cur_file_schema = prep.file_schema
          @cur_out_map = prep.out_map
          @cur_rgs = prep.rgs
          @cur_rg_idx = 0
          @cur_file_deletes = prep.file_deletes
          @cur_partition_values = task.partition_values
          nil
        end
      rescue ex
        close_current_file
        raise ex
      end

      private def emit_synthesized_batch(
        num_rows : Int64,
        file_deletes : Array(Int64)?,
        partition_values : Hash(String, String?)?,
        limit : Int64?,
      ) : Arrow::RecordBatch?
        effective = PositionalDeletes.surviving_row_count(num_rows, file_deletes)
        effective = Math.min(effective, limit - @emitted) if limit
        return nil if effective <= 0_i64
        batch = ParquetScanHelpers.build_null_batch(@schema, effective.to_i32, @pool, partition_values: partition_values)
        @emitted += batch.row_count.to_i64
        @metrics.try(&.record_rows_read(batch.row_count))
        batch
      end
    end

    {% if flag?(:execution_context) %}
      # Multi-worker parallel `Arrow::BatchStream` decoding multiple Parquet files
      # concurrently across `ParallelScanContext` (up to 16 workers).
      #
      # Guarantees:
      # - Isolated `local_cancel` token: EOF, errors, or `close()` NEVER cancel the
      #   caller's `external_cancel` token.
      # - Supports both unordered high-throughput streaming (`preserve_order: false`)
      #   and deterministic per-file ordering (`preserve_order: true`).
      # - Zero `MemoryPool` leaks on normal EOF, `limit` stop, early `close()`, or error.
      #
      # ```
      # stream = Arrow::Dataset::ParallelParquetStream.spawn(
      #   store: store,
      #   full_schema: schema,
      #   out_schema: schema,
      #   files: tasks,
      #   pool: pool,
      # )
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      class ParallelParquetStream
        include Arrow::BatchStream

        private alias Message = Arrow::RecordBatch | Exception

        # Projected output `Arrow::Schema` emitted by this stream.
        getter schema : Arrow::Schema

        @shared_channel : Channel(Message)?
        @file_channels : Array(Channel(Message))?
        @cur_file_idx : Int32 = 0
        @local_cancel : Arrow::CancellationToken
        @external_cancel : Arrow::CancellationToken?
        @limit : Int64?
        @emitted : Int64 = 0_i64
        @done : WaitGroup
        @closed = Atomic(Bool).new(false)

        # Spawns parallel worker fibers across `pctx` (or `ParallelScanContext.resolve`)
        # to decode `files` concurrently and returns the pull-based `ParallelParquetStream`.
        def self.spawn(
          store : ::ObjectStore,
          full_schema : Arrow::Schema,
          out_schema : Arrow::Schema,
          files : Array(ParquetFileTask),
          projection : Array(Int32)? = nil,
          predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
          limit : Int64? = nil,
          pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
          meta_cache : ParquetMetaCache? = nil,
          bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
          metrics : Arrow::Stats::ReadMetrics? = nil,
          cancellation : Arrow::CancellationToken? = nil,
          delete_mode : DeleteMode = DeleteMode::SelectionVector,
          preserve_order : Bool = false,
          case_insensitive : Bool = false,
          pctx : Fiber::ExecutionContext::Parallel? = nil,
        ) : ParallelParquetStream
          ctx = pctx || ParallelScanContext.resolve || raise Arrow::Error.new("ParallelScanContext unavailable")
          worker_count = Math.min(files.size, Math.min(ctx.capacity, ParallelScanContext::MAX_WORKERS))
          done = WaitGroup.new(worker_count)
          narrow_projection = projection ? (projection.size * 2 < full_schema.size) : false
          # Isolated cancellation token so closing this stream never mutates caller's token.
          local_cancel = Arrow::CancellationToken.new

          shared_ch : Channel(Message)? = nil
          file_chs : Array(Channel(Message))? = nil
          if preserve_order
            file_chs = Array(Channel(Message)).new(files.size) { Channel(Message).new(8) }
          else
            shared_ch = Channel(Message).new(Math.max(16, worker_count * 2))
          end

          next_idx = Atomic(Int32).new(0)
          remaining = Atomic(Int32).new(worker_count)
          has_error = Atomic(Int32).new(0)

          stream = new(
            out_schema,
            shared_ch,
            file_chs,
            local_cancel,
            cancellation,
            limit,
            done,
          )

          worker_count.times do
            ctx.spawn do
              sc = ParquetScratchPool.acquire
              begin
                loop do
                  break if cancelled?(local_cancel, cancellation)
                  idx = next_idx.add(1)
                  break if idx >= files.size

                  task = files[idx]
                  target_ch = file_chs ? file_chs[idx] : shared_ch.not_nil!
                  begin
                    process_file(
                      store,
                      out_schema,
                      task,
                      predicates,
                      pool,
                      meta_cache,
                      bloom_cache,
                      metrics,
                      delete_mode,
                      case_insensitive,
                      narrow_projection,
                      sc,
                      target_ch,
                      local_cancel,
                      cancellation,
                    )
                  rescue ex
                    if has_error.swap(1) == 0
                      begin
                        target_ch.send(ex)
                      rescue Channel::ClosedError
                      end
                      local_cancel.cancel
                    end
                    break
                  ensure
                    target_ch.close if file_chs
                  end
                end
              ensure
                ParquetScratchPool.release(sc)
                if remaining.sub(1) == 1
                  if fchs = file_chs
                    fchs.each(&.close)
                  elsif sch = shared_ch
                    sch.close
                  end
                end
                done.done
              end
            end
          end

          ctx.scale_up(to: Math.min(ctx.capacity, worker_count))

          stream
        end

        private def self.process_file(
          store : ::ObjectStore,
          out_schema : Arrow::Schema,
          task : ParquetFileTask,
          predicates : Array(Arrow::Predicate),
          pool : Arrow::MemoryPool,
          meta_cache : ParquetMetaCache?,
          bloom_cache : Arrow::Parquet::BloomFilterCache?,
          metrics : Arrow::Stats::ReadMetrics?,
          delete_mode : DeleteMode,
          case_insensitive : Bool,
          narrow_projection : Bool,
          sc : ScanScratch,
          ch : Channel(Message),
          local_cancel : Arrow::CancellationToken,
          external_cancel : Arrow::CancellationToken?,
        ) : Nil
          prep = ParquetScanHelpers.prepare_file_scan(
            store: store,
            out_schema: out_schema,
            task: task,
            predicates: predicates,
            pool: pool,
            scratch: sc,
            narrow_projection: narrow_projection,
            meta_cache: meta_cache,
            bloom_cache: bloom_cache,
            metrics: metrics,
            case_insensitive: case_insensitive,
          )

          case prep.status
          when .empty?
            return
          when .synthesize_only?
            rows = PositionalDeletes.surviving_row_count(prep.synthesized_rows, prep.file_deletes)
            if rows > 0_i64
              batch = ParquetScanHelpers.build_null_batch(out_schema, rows.to_i32, pool, partition_values: task.partition_values)
              metrics.try(&.record_rows_read(batch.row_count))
              send_batch(ch, local_cancel, external_cancel, batch)
            end
            return
          when .ready?
            io = prep.io.not_nil!
            file_schema = prep.file_schema.not_nil!
            out_map = prep.out_map.not_nil!
            rgs = prep.rgs.not_nil!
            file_deletes = prep.file_deletes
            begin
              rgs.each do |(rg, rg_start_row)|
                break if cancelled?(local_cancel, external_cancel)

                if del_range = PositionalDeletes.deleted_range_for_row_group(file_deletes, rg_start_row, rg.num_rows)
                  next if (del_range[1] - del_range[0]).to_i64 >= rg.num_rows
                end

                batch = ParquetScanHelpers.decode_row_group(
                  io,
                  rg,
                  file_schema,
                  out_schema,
                  out_map,
                  pool,
                  sc.reader,
                  partition_values: task.partition_values,
                )
                metrics.try(&.record_row_groups_read(1))

                filtered = PositionalDeletes.apply(
                  batch,
                  rg_start_row,
                  file_deletes,
                  pool,
                  mode: delete_mode,
                )
                next unless filtered

                metrics.try(&.record_rows_read(filtered.row_count))
                break unless send_batch(ch, local_cancel, external_cancel, filtered)
              end
            ensure
              prep.close_io
            end
          end
        end

        @[AlwaysInline]
        private def self.cancelled?(
          local_cancel : Arrow::CancellationToken,
          external_cancel : Arrow::CancellationToken?,
        ) : Bool
          local_cancel.cancelled? || (external_cancel ? external_cancel.cancelled? : false)
        end

        private def self.send_batch(
          ch : Channel(Message),
          local_cancel : Arrow::CancellationToken,
          external_cancel : Arrow::CancellationToken?,
          batch : Arrow::RecordBatch,
        ) : Bool
          if cancelled?(local_cancel, external_cancel)
            batch.release
            return false
          end
          begin
            ch.send(batch)
            true
          rescue Channel::ClosedError
            batch.release
            false
          end
        end

        # Initializes a `ParallelParquetStream` around pre-created worker channels
        # and synchronization primitives; callers should normally use `.spawn`.
        def initialize(
          @schema : Arrow::Schema,
          @shared_channel : Channel(Message)?,
          @file_channels : Array(Channel(Message))?,
          @local_cancel : Arrow::CancellationToken,
          @external_cancel : Arrow::CancellationToken?,
          @limit : Int64?,
          @done : WaitGroup,
        )
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @closed.get

          if (ext = @external_cancel) && ext.cancelled?
            close
            return nil
          end

          if (lim = @limit) && @emitted >= lim
            close
            return nil
          end

          msg = receive_next_message
          if msg.nil?
            close
            return nil
          end

          case msg
          when Exception
            close
            raise msg
          when Arrow::RecordBatch
            batch = msg
            if lim = @limit
              rem = (lim - @emitted).to_i32
              if rem <= 0
                batch.release
                close
                return nil
              end
              if batch.row_count > rem
                sliced = batch.slice(0, rem)
                batch.release
                batch = sliced
              end
              @emitted += batch.row_count.to_i64
              close if @emitted >= lim
            else
              @emitted += batch.row_count.to_i64
            end
            batch
          end
        end

        def close : Nil
          prev = @closed.swap(true)
          return if prev

          @local_cancel.cancel
          if sch = @shared_channel
            sch.close
            drain_channel(sch)
          elsif fchs = @file_channels
            fchs.each do |ch|
              ch.close
              drain_channel(ch)
            end
          end
          @done.wait
          # Drain any race-window batches queued just before worker exit.
          if sch = @shared_channel
            drain_channel(sch)
          elsif fchs = @file_channels
            fchs.each { |ch| drain_channel(ch) }
          end
        end

        private def receive_next_message : Message?
          if sch = @shared_channel
            sch.receive?
          elsif fchs = @file_channels
            while @cur_file_idx < fchs.size
              msg = fchs[@cur_file_idx].receive?
              return msg unless msg.nil?
              @cur_file_idx += 1
            end
            nil
          else
            nil
          end
        end

        private def drain_channel(ch : Channel(Message)) : Nil
          while (queued = ch.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
        end
      end
    {% end %}

    # Ready-to-use multi-file Parquet `Arrow::Dataset::ScanPlan` usable directly
    # by `ParquetDataset` and lakehouse tables (`arrow-delta`, `arrow-iceberg`,
    # `arrow-ducklake`).
    #
    # ```
    # plan = Arrow::Dataset::ParquetScanPlan.new(
    #   store: store,
    #   full_schema: schema,
    #   files: tasks,
    #   projection: [0],
    #   predicates: [Arrow::Predicate.gt("id", 10_i64)],
    #   limit: 50_i64,
    # )
    # puts plan.describe
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    class ParquetScanPlan
      include ScanPlan

      # Backing `::ObjectStore` from which Parquet data and delete files are read.
      getter store : ::ObjectStore

      # Full unprojected table `Arrow::Schema`.
      getter full_schema : Arrow::Schema

      # Output `Arrow::Schema` produced by this plan (projected if `#projection` is set).
      getter schema : Arrow::Schema

      # Surviving `ParquetFileTask` entries scheduled to be scanned.
      getter files : Array(ParquetFileTask)

      # Number of files eliminated by partition or statistics pruning before execution.
      getter pruned_files : Int32

      # Optional 0-based column indices into `#full_schema` selected by this plan.
      getter projection : Array(Int32)?

      # Predicates pushed down to row-group statistics and Bloom-filter pruning.
      getter predicates : Array(Arrow::Predicate)

      # Optional maximum number of rows to emit across all files.
      getter limit : Int64?

      # Strategy used to apply positional deletes (`DeleteMode::SelectionVector` or `DeleteMode::Materialize`).
      getter delete_mode : DeleteMode

      # Returns `true` when parallel scans must preserve the input `#files` order.
      getter? preserve_order : Bool

      # Returns `true` when physical column resolution falls back to case-insensitive matching.
      getter? case_insensitive : Bool

      # Human-readable plan prefix used by `#describe` (for example `"ParquetDatasetScan"`).
      getter label : String

      @meta_cache : ParquetMetaCache?
      @bloom_cache : Arrow::Parquet::BloomFilterCache?
      @metrics : Arrow::Stats::ReadMetrics?

      # Creates a `ParquetScanPlan` over `files` in `store` with optional
      # projection, predicates, limit, caches, delete mode, and ordering options.
      def initialize(
        @store : ::ObjectStore,
        @full_schema : Arrow::Schema,
        @files : Array(ParquetFileTask),
        @pruned_files : Int32 = 0,
        @projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @limit : Int64? = nil,
        @meta_cache : ParquetMetaCache? = nil,
        @bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
        @delete_mode : DeleteMode = DeleteMode::SelectionVector,
        @preserve_order : Bool = false,
        @case_insensitive : Bool = false,
        @label : String = "ParquetScan",
      )
        @predicates = predicates.dup
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def file_count : Int32
        @files.size
      end

      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        eff_metrics = metrics || @metrics
        eff_bloom = bloom_cache || @bloom_cache

        if @files.empty? || ((lim = @limit) && lim <= 0_i64)
          return Arrow::EmptyBatchStream.new(@schema)
        end

        {% if flag?(:execution_context) %}
          if parallel && @files.size >= 2 && @limit.nil?
            if pctx = ParallelScanContext.resolve
              return ParallelParquetStream.spawn(
                store: @store,
                full_schema: @full_schema,
                out_schema: @schema,
                files: @files,
                projection: @projection,
                predicates: @predicates,
                limit: @limit,
                pool: pool,
                meta_cache: @meta_cache,
                bloom_cache: eff_bloom,
                metrics: eff_metrics,
                cancellation: cancellation,
                delete_mode: @delete_mode,
                preserve_order: @preserve_order,
                case_insensitive: @case_insensitive,
                pctx: pctx,
              )
            end
          end
        {% end %}

        DirectParquetStream.new(
          store: @store,
          full_schema: @full_schema,
          schema: @schema,
          files: @files,
          projection: @projection,
          predicates: @predicates,
          limit: @limit,
          pool: pool,
          meta_cache: @meta_cache,
          bloom_cache: eff_bloom,
          metrics: eff_metrics,
          cancellation: cancellation,
          delete_mode: @delete_mode,
          case_insensitive: @case_insensitive,
        )
      end

      def describe(io : IO) : Nil
        parts = ["#{@label}: files=#{@files.size}"]
        parts << "pruned_files=#{@pruned_files}" if @pruned_files > 0
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        parts << "predicates=#{@predicates.size}" unless @predicates.empty?
        if lim = @limit
          parts << "limit=#{lim}"
        end
        io << parts.join(' ')
      end

      def describe : String
        String.build { |io| describe(io) }
      end
    end

    # Sequential multi-file `Arrow::BatchStream` backed by any `Arrow::File::Format`
    # (Parquet, Avro, ORC, Vortex, IPC, etc.).
    #
    # ```
    # stream = Arrow::Dataset::MultiFileStream.new(
    #   store: store,
    #   format: format,
    #   schema: schema,
    #   paths: ["events/part-0.parquet", "events/part-1.parquet"],
    #   limit: 100_i64,
    #   pool: pool,
    # )
    # batches = stream.collect_batches
    # batches.each(&.release)
    # ```
    class MultiFileStream
      include Arrow::BatchStream

      # Output `Arrow::Schema` emitted by this stream.
      getter schema : Arrow::Schema

      @store : ::ObjectStore
      @format : Arrow::File::Format
      @paths : Array(String)
      @projection : Array(Int32)?
      @predicates : Array(Arrow::Predicate)
      @limit : Int64?
      @pool : Arrow::MemoryPool
      @cancellation : Arrow::CancellationToken?
      @metrics : Arrow::Stats::ReadMetrics?

      @file_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @closed : Bool = false
      @cur_io : IO? = nil
      @cur_owned_io : Bool = false
      @cur_stream : Arrow::BatchStream? = nil

      # Creates a sequential `MultiFileStream` reading `paths` from `store` via `format`.
      def initialize(
        @store : ::ObjectStore,
        @format : Arrow::File::Format,
        @schema : Arrow::Schema,
        @paths : Array(String),
        @projection : Array(Int32)? = nil,
        @predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cancellation : Arrow::CancellationToken? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit
        cancel = @cancellation

        loop do
          if (cancel && cancel.cancelled?) || (limit && @emitted >= limit)
            close
            return nil
          end

          if cs = @cur_stream
            if batch = cs.next_batch
              if limit
                rem = (limit - @emitted).to_i32
                if rem <= 0
                  batch.release
                  close
                  return nil
                end
                if batch.row_count > rem
                  sliced = batch.slice(0, rem)
                  batch.release
                  batch = sliced
                end
              end
              @emitted += batch.row_count.to_i64
              return batch
            end
            close_current_file
          end

          if @file_idx >= @paths.size
            close
            return nil
          end

          path = @paths[@file_idx]
          @file_idx += 1
          open_next_file(path, limit)
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        close_current_file
      end

      private def close_current_file : Nil
        if cs = @cur_stream
          @cur_stream = nil
          cs.close
        end
        if io = @cur_io
          @cur_io = nil
          io.close if @cur_owned_io
          @cur_owned_io = false
        end
      end

      private def open_next_file(path : String, limit : Int64?) : Nil
        io : IO = if @store.is_a?(::ObjectStore::MemoryObjectStore)
          @cur_owned_io = false
          IO::Memory.new(@store.get(path), writable: false)
        else
          @cur_owned_io = true
          @store.open_read_io(path)
        end
        @cur_io = io

        rem_limit = limit ? (limit - @emitted) : nil
        opts = Arrow::File::ReadOptions.new(
          projection: @projection,
          predicates: @predicates,
          limit: rem_limit,
          pool: @pool,
          cancellation: @cancellation,
          metrics: @metrics,
        )
        @cur_stream = @format.open_stream(io, opts)
      rescue ex
        close_current_file
        raise ex
      end
    end

    # Generic format-agnostic `Arrow::Dataset::ScanPlan` over any `Arrow::File::Format`.
    #
    # ```
    # plan = Arrow::Dataset::FileScanPlan.new(
    #   store: store,
    #   format: format,
    #   full_schema: schema,
    #   paths: ["events/part-0.ipc"],
    #   projection: [0],
    #   limit: 25_i64,
    # )
    # puts plan.describe
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    class FileScanPlan
      include ScanPlan

      # Backing `::ObjectStore` storing the dataset files.
      getter store : ::ObjectStore

      # `Arrow::File::Format` implementation used to open each file.
      getter format : Arrow::File::Format

      # Full unprojected dataset `Arrow::Schema`.
      getter full_schema : Arrow::Schema

      # Output `Arrow::Schema` produced by this plan (projected if `#projection` is set).
      getter schema : Arrow::Schema

      # Object-store file paths scheduled to be scanned.
      getter paths : Array(String)

      # Number of files eliminated prior to execution.
      getter pruned_files : Int32

      # Optional 0-based column indices into `#full_schema` selected by this plan.
      getter projection : Array(Int32)?

      # Predicates forwarded to the underlying `Arrow::File::Format` reader.
      getter predicates : Array(Arrow::Predicate)

      # Optional maximum number of rows to emit across all files.
      getter limit : Int64?

      @metrics : Arrow::Stats::ReadMetrics?

      # Creates a `FileScanPlan` scanning `paths` in `store` using `format`.
      def initialize(
        @store : ::ObjectStore,
        @format : Arrow::File::Format,
        @full_schema : Arrow::Schema,
        @paths : Array(String),
        @pruned_files : Int32 = 0,
        @projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @limit : Int64? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
        @predicates = predicates.dup
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def file_count : Int32
        @paths.size
      end

      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        if @paths.empty? || ((lim = @limit) && lim <= 0_i64)
          return Arrow::EmptyBatchStream.new(@schema)
        end

        MultiFileStream.new(
          store: @store,
          format: @format,
          schema: @schema,
          paths: @paths,
          projection: @projection,
          predicates: @predicates,
          limit: @limit,
          pool: pool,
          cancellation: cancellation,
          metrics: metrics || @metrics,
        )
      end

      def describe(io : IO) : Nil
        parts = ["FileScan(#{@format.name}): files=#{@paths.size}"]
        parts << "pruned_files=#{@pruned_files}" if @pruned_files > 0
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        parts << "predicates=#{@predicates.size}" unless @predicates.empty?
        if lim = @limit
          parts << "limit=#{lim}"
        end
        io << parts.join(' ')
      end

      def describe : String
        String.build { |io| describe(io) }
      end
    end

    # Generic multi-file read-only `Arrow::Dataset::Table` over any `::ObjectStore`
    # and `Arrow::File::Format` (Parquet, Avro, ORC, Vortex, IPC, etc.).
    #
    # ```
    # ds = Arrow::Dataset::FileDataset.from_prefix(store, "events", format)
    # batches = ds.read_batches(columns: ["id"], limit: 100_i64, pool: pool)
    # batches.each(&.release)
    # ```
    class FileDataset
      include Table

      # Backing `::ObjectStore` containing the dataset files.
      getter store : ::ObjectStore

      # Sorted or explicit list of object-store file paths in this dataset.
      getter paths : Array(String)

      # `Arrow::File::Format` used to inspect metadata and read batches.
      getter format : Arrow::File::Format

      # Dataset `Arrow::Schema` (either provided explicitly or inferred from the first file).
      getter schema : Arrow::Schema

      @metrics : Arrow::Stats::ReadMetrics?

      # Discovers all objects under `prefix` in `store` whose extensions match
      # `format.file_extensions` and builds a `FileDataset` in sorted path order.
      #
      # ```
      # ds = Arrow::Dataset::FileDataset.from_prefix(store, "events", format)
      # puts ds.paths.size
      # ```
      def self.from_prefix(
        store : ::ObjectStore,
        prefix : String,
        format : Arrow::File::Format,
        schema : Arrow::Schema? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
      ) : FileDataset
        exts = format.file_extensions.map { |e| (e.starts_with?('.') ? e : ".#{e}").downcase }
        matched = store.list(prefix).select do |p|
          low = p.downcase
          exts.any? { |ext| low.ends_with?(ext) }
        end.sort!
        new(store, matched, format, schema: schema, metrics: metrics)
      end

      # Creates a `FileDataset` over explicit object-store `paths` using `format`.
      #
      # When `schema` is omitted, infers the schema from the first file in `paths`
      # (raising `Arrow::Error` if `paths` is empty).
      def initialize(
        @store : ::ObjectStore,
        paths : Array(String),
        @format : Arrow::File::Format,
        schema : Arrow::Schema? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
        @paths = paths.dup
        @schema = schema || infer_schema!
      end

      # Builds a `FileScanPlan` applying optional column projection, normalized
      # predicates, and row `limit`.
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : FileScanPlan
        resolved_proj = resolve_projection(projection, columns)
        norm_preds = Arrow::Predicate.normalize_for_schema(predicates, @schema)
        eff_metrics = metrics || @metrics
        eff_metrics.try(&.record_files_total(@paths.size))
        FileScanPlan.new(
          store: @store,
          format: @format,
          full_schema: @schema,
          paths: @paths,
          pruned_files: 0,
          projection: resolved_proj,
          predicates: norm_preds,
          limit: limit,
          metrics: eff_metrics,
        )
      end

      private def infer_schema! : Arrow::Schema
        first = @paths.first? || raise Arrow::Error.new("Cannot infer schema for empty FileDataset; pass explicit schema")
        if @store.is_a?(::ObjectStore::MemoryObjectStore)
          io = IO::Memory.new(@store.get(first), writable: false)
          @format.read_metadata(io).schema
        else
          io = @store.open_read_io(first)
          begin
            @format.read_metadata(io).schema
          ensure
            io.close
          end
        end
      end
    end

    # Fast-path multi-file Parquet `Arrow::Dataset::Table` backed by `ParquetScanPlan`,
    # `ParquetMetaCache`, `FastParquetIO`, `ParquetScratchPool`, partition pruning,
    # and optional parallel execution under `-Dexecution_context`.
    #
    # ```
    # ds = Arrow::Dataset::ParquetDataset.from_prefix(store, "warehouse/sales")
    # plan = ds.plan_scan(columns: ["id", "amount"], predicates: [Arrow::Predicate.gt("amount", 100.0)])
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    class ParquetDataset
      include Table

      # Backing `::ObjectStore` storing the Parquet files.
      getter store : ::ObjectStore

      # `ParquetFileTask` descriptors belonging to this dataset.
      getter files : Array(ParquetFileTask)

      # Dataset `Arrow::Schema` (provided explicitly or inferred from the first Parquet file).
      getter schema : Arrow::Schema

      # Shared `ParquetMetaCache` used to cache Parquet footers across scans.
      getter meta_cache : ParquetMetaCache

      # Positional delete application strategy (`DeleteMode::SelectionVector` or `DeleteMode::Materialize`).
      getter delete_mode : DeleteMode

      # Returns `true` when parallel scans must preserve `#files` order.
      getter? preserve_order : Bool

      # Returns `true` when physical column resolution falls back to case-insensitive matching.
      getter? case_insensitive : Bool

      @bloom_cache : Arrow::Parquet::BloomFilterCache?
      @metrics : Arrow::Stats::ReadMetrics?

      # Builds a `ParquetDataset` from explicit object-store `paths`, probing each
      # file's byte size via `store.head_size`.
      #
      # ```
      # ds = Arrow::Dataset::ParquetDataset.from_paths(
      #   store,
      #   ["warehouse/part-0.parquet", "warehouse/part-1.parquet"],
      # )
      # batches = ds.read_batches(pool: pool)
      # batches.each(&.release)
      # ```
      def self.from_paths(
        store : ::ObjectStore,
        paths : Array(String),
        schema : Arrow::Schema? = nil,
        meta_cache : ParquetMetaCache = ParquetMetaCache.new,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        delete_mode : DeleteMode = DeleteMode::SelectionVector,
        preserve_order : Bool = false,
        case_insensitive : Bool = false,
      ) : ParquetDataset
        tasks = paths.map do |path|
          size = store.head_size(path)
          ParquetFileTask.new(path: path, size: size)
        end
        new(
          store: store,
          files: tasks,
          schema: schema,
          meta_cache: meta_cache,
          bloom_cache: bloom_cache,
          metrics: metrics,
          delete_mode: delete_mode,
          preserve_order: preserve_order,
          case_insensitive: case_insensitive,
        )
      end

      # Discovers all `.parquet` objects under `prefix` in `store` in sorted order
      # and builds a `ParquetDataset`.
      def self.from_prefix(
        store : ::ObjectStore,
        prefix : String = "",
        schema : Arrow::Schema? = nil,
        meta_cache : ParquetMetaCache = ParquetMetaCache.new,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        delete_mode : DeleteMode = DeleteMode::SelectionVector,
        preserve_order : Bool = false,
        case_insensitive : Bool = false,
      ) : ParquetDataset
        paths = store.list(prefix).select { |p| p.downcase.ends_with?(".parquet") }.sort!
        from_paths(
          store: store,
          paths: paths,
          schema: schema,
          meta_cache: meta_cache,
          bloom_cache: bloom_cache,
          metrics: metrics,
          delete_mode: delete_mode,
          preserve_order: preserve_order,
          case_insensitive: case_insensitive,
        )
      end

      # Creates a `ParquetDataset` from explicit `ParquetFileTask` descriptors.
      #
      # When `schema` is omitted, infers the schema from the first file in `files`
      # (raising `Arrow::Error` if `files` is empty).
      def initialize(
        @store : ::ObjectStore,
        files : Array(ParquetFileTask),
        schema : Arrow::Schema? = nil,
        @meta_cache : ParquetMetaCache = ParquetMetaCache.new,
        @bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
        @delete_mode : DeleteMode = DeleteMode::SelectionVector,
        @preserve_order : Bool = false,
        @case_insensitive : Bool = false,
      )
        @files = files.dup
        @schema = schema || infer_schema!
      end

      # Builds a `ParquetScanPlan` applying optional column projection,
      # partition-value file pruning, predicate pushdown, and row `limit`.
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : ParquetScanPlan
        resolved_proj = resolve_projection(projection, columns)
        norm_preds = Arrow::Predicate.normalize_for_schema(predicates, @schema)
        eff_metrics = metrics || @metrics
        eff_bloom = bloom_cache || @bloom_cache
        eff_metrics.try(&.record_files_total(@files.size))

        kept = @files
        pruned = 0
        unless norm_preds.empty?
          empty_stats = Hash(String, Arrow::Stats::ColumnStats).new
          kept = Array(ParquetFileTask).new(@files.size)
          @files.each do |task|
            if (pv = task.partition_values) && !pv.empty? &&
               Arrow::Stats::Pruner.can_prune_all?(norm_preds, task.row_count || 1_i64, empty_stats, pv, @schema)
              pruned += 1
            else
              kept << task
            end
          end
          eff_metrics.try(&.record_files_pruned(pruned)) if pruned > 0
        end

        ParquetScanPlan.new(
          store: @store,
          full_schema: @schema,
          files: kept,
          pruned_files: pruned,
          projection: resolved_proj,
          predicates: norm_preds,
          limit: limit,
          meta_cache: @meta_cache,
          bloom_cache: eff_bloom,
          metrics: eff_metrics,
          delete_mode: @delete_mode,
          preserve_order: @preserve_order,
          case_insensitive: @case_insensitive,
          label: "ParquetDatasetScan",
        )
      end

      private def infer_schema! : Arrow::Schema
        first = @files.first? || raise Arrow::Error.new("Cannot infer schema for empty ParquetDataset; pass explicit schema")
        ParquetScratchPool.with_scratch do |sc|
          raw, loaded = FastParquetIO.try_read_whole_file(@store, first.path, first.size, sc, narrow_projection: false)
          io : IO = loaded ? IO::Memory.new(raw, writable: false) : @store.open_read_io(first.path)
          begin
            _, file_schema = ParquetScanHelpers.load_metadata_from_io(io, first.path, first.size, @meta_cache)
            file_schema
          ensure
            io.close unless loaded
          end
        end
      end
    end
  end
end
