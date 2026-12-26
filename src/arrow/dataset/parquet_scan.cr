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
      # What `#column_mapping` calls a column that is not to be read from the file even if
      # that has one of its name.
      NOT_IN_FILE = "\0"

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

      # Optional `FileVersion#tag`, for files that may be replaced. A scan then looks up
      # the current version of the file first, instead of trusting `#size` and caches.
      # Empty if the store has no such tags.
      getter version : String?

      # Optional way to find the columns of this file, instead of that of the scan.
      getter mapping : SchemaMapping?

      # Optional keys of this file, and of its delete files that are not in `#delete_decryptions`.
      getter decryption : Arrow::Parquet::Decryption?

      # Optional keys of the files in `#delete_file_paths`, by path.
      getter delete_decryptions : Hash(String, Arrow::Parquet::Decryption)?

      # Creates a `ParquetFileTask` describing a single Parquet file to scan.
      def initialize(
        @path : String,
        @size : Int64,
        @row_count : Int64? = nil,
        @partition_values : Hash(String, String?)? = nil,
        @deleted_positions : Array(Int64)? = nil,
        @column_mapping : Hash(String, String)? = nil,
        @delete_file_paths : Array({String, Int64})? = nil,
        @version : String? = nil,
        @mapping : SchemaMapping? = nil,
        @decryption : Arrow::Parquet::Decryption? = nil,
        @delete_decryptions : Hash(String, Arrow::Parquet::Decryption)? = nil,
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

      # Columns of the file when `#status` is `Status::Ready`.
      getter tree : Arrow::Parquet::SchemaTree?

      # Predicates in terms of the columns of the file.
      getter predicates : Array(Arrow::Predicate)

      # :nodoc:
      # Where each column of the output comes from, unless the file is empty.
      getter sources : Array(FieldSource)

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
        @tree : Arrow::Parquet::SchemaTree? = nil,
        @predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        @sources : Array(FieldSource) = [] of FieldSource,
      )
      end

      # Returns which rows of row group `rg`, which starts at row `start` of the file,
      # to read, as positions in the row group. This leaves out pages that cannot match
      # the predicates, and rows that are deleted. Returns `nil` to read all rows, some
      # of which may still be deleted.
      def rows_to_read(io : IO, rg : Arrow::Parquet::RowGroupMeta, start : Int64) : Slice(UInt32)?
        deleted = PositionalDeletes.deleted_range_for_row_group(@file_deletes, start, rg.num_rows)
        return Slice(UInt32).empty if deleted && (deleted[1] - deleted[0]).to_i64 >= rg.num_rows
        file_schema = @file_schema
        return nil if file_schema.nil? || @predicates.empty?
        ranges = Arrow::Parquet::RowGroupPruner.row_ranges(io, rg, file_schema, @predicates) || return nil
        rows = Arrow::Parquet::Reader.rows_in(ranges)
        if deleted && (positions = @file_deletes)
          rows = without(rows, positions[deleted[0]...deleted[1]], start)
        end
        rows
      end

      # Removes the deleted `positions` from `rows`, both being in ascending order.
      private def without(rows : Slice(UInt32), positions : Array(Int64), start : Int64) : Slice(UInt32)
        kept = 0
        at = 0
        rows.each do |row|
          while at < positions.size && positions[at] - start < row
            at += 1
          end
          next if at < positions.size && positions[at] - start == row
          rows[kept] = row
          kept += 1
        end
        rows[0, kept]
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

      # Most rows that a batch made up without reading a file has.
      MAX_SYNTHESIZED_ROWS = 1_i64 << 20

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
        table_schema : Arrow::Schema? = nil,
        whole_file_bytes : Int64 = FastParquetIO::MAX_WHOLE_FILE_BYTES,
        mapping : SchemaMapping? = nil,
      ) : PreparedFileScan
        mapping = task.mapping || mapping || SchemaMapping.by_name
        file_deletes = resolve_task_deletes(store, task, pool, meta_cache)
        size = task.size
        if task.version
          current = FileVersion.of(store, task.path)
          size, version = current.size, current.tag
          # Without a tag there is no telling whether what caches have is still right.
          meta_cache = bloom_cache = nil unless version
        end

        # Zero-I/O fast path when metadata is cached, no projected column lives in
        # the Parquet file, and no row-group predicates need evaluation.
        if predicates.empty? && (cache = meta_cache) && (cached = cached_metadata(cache, task.path, size, version, task.decryption))
          tree = cached.metadata.tree
          finder = FieldSource::Finder.new(mapping, tree, task.column_mapping, case_insensitive)
          sources = FieldSource.all(out_schema, tree, finder)
          if sources.all?(&.node.nil?)
            return PreparedFileScan.new(
              status: PreparedFileScan::Status::SynthesizeOnly,
              file_deletes: file_deletes,
              synthesized_rows: task.row_count || cached.metadata.num_rows,
              sources: sources,
            )
          end
        end

        raw, loaded = FastParquetIO.try_read_whole_file(store, task.path, size, scratch, narrow_projection, whole_file_bytes)
        owned_io = !loaded
        io : IO = if loaded
          metrics.try(&.record_bytes_read(raw.size))
          IO::Memory.new(raw, writable: false)
        else
          store.open_read_io(task.path)
        end

        begin
          meta, file_schema = load_metadata_from_io(io, task.path, size, meta_cache, version, task.decryption)
          finder = FieldSource::Finder.new(mapping, meta.tree, task.column_mapping, case_insensitive)
          sources = FieldSource.all(out_schema, meta.tree, finder)
          file_preds = file_predicates(predicates, table_schema || out_schema, file_schema, meta.tree, finder)

          if sources.all?(&.node.nil?) && file_preds.empty?
            io.close if owned_io
            return PreparedFileScan.new(
              status: PreparedFileScan::Status::SynthesizeOnly,
              file_deletes: file_deletes,
              synthesized_rows: task.row_count || meta.num_rows,
              sources: sources,
            )
          end

          rgs = active_row_groups_for(
            io,
            meta,
            file_schema,
            file_preds,
            metrics: metrics,
            bloom_cache: bloom_cache,
            cache_key: version ? "#{task.path}##{version}" : task.path,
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
            out_map: sources.map(&.index),
            rgs: rgs,
            file_deletes: file_deletes,
            tree: meta.tree,
            predicates: file_preds,
            sources: sources,
          )
        rescue ex
          io.close if owned_io
          raise ex
        end
      end

      # Reads Parquet footer metadata and derives its `Arrow::Schema` from `io`,
      # consulting and populating `meta_cache` when provided. An `expected_size` that is
      # not positive is unknown, so that nothing is cached. An encrypted file takes a
      # `decryption`, and is read again if a cached footer was decrypted with another one.
      def load_metadata_from_io(
        io : IO,
        full_path : String,
        expected_size : Int64,
        meta_cache : ParquetMetaCache? = nil,
        version : String? = nil,
        decryption : Arrow::Parquet::Decryption? = nil,
      ) : {Arrow::Parquet::FileMetaData, Arrow::Schema}
        if (cache = meta_cache) && expected_size > 0
          if cached = cached_metadata(cache, full_path, expected_size, version, decryption)
            return {cached.metadata, cached.schema}
          end
          meta = Arrow::Parquet::Reader.read_metadata(io, decryption)
          entry = CachedParquetMeta.new(meta, meta.to_arrow_schema)
          cache.put(full_path, expected_size, entry, version)
          {entry.metadata, entry.schema}
        else
          meta = Arrow::Parquet::Reader.read_metadata(io, decryption)
          {meta, meta.to_arrow_schema}
        end
      end

      # Returns what `cache` has for a file, unless that was decrypted with other keys, as
      # those of the caller may not permit as much, or permit more.
      def cached_metadata(
        cache : ParquetMetaCache,
        path : String,
        size : Int64,
        version : String?,
        decryption : Arrow::Parquet::Decryption?,
      ) : CachedParquetMeta?
        cached = cache.get(path, size, version) || return nil
        known = cached.metadata.decryption
        cached if known.nil? ? decryption.nil? : known.same?(decryption)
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
          # A mapped column is only ever looked up by its file name: a file column that
          # happens to carry the table name holds some other column's data.
          file_name = column_mapping.try(&.[rf.name]?) || rf.name
          fi = file_schema.index_of?(file_name)

          if fi.nil? && case_insensitive
            lower_lookup ||= begin
              h = Hash(String, Int32).new(initial_capacity: file_schema.size)
              file_schema.fields.each_with_index { |ff, idx| h[ff.name.downcase] ||= idx }
              h
            end
            fi = lower_lookup[file_name.downcase]?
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

      # Returns the predicates in terms of the columns of the file, or of the fields of its
      # structs. This leaves out those about columns that it does not have, and those whose
      # values, given in the table's type, cannot be compared with the statistics of a file
      # that stores another type.
      private def file_predicates(
        predicates : Array(Arrow::Predicate),
        table_schema : Arrow::Schema,
        file_schema : Arrow::Schema,
        tree : Arrow::Parquet::SchemaTree,
        finder : FieldSource::Finder,
      ) : Array(Arrow::Predicate)
        return predicates if predicates.empty?
        names = {} of String => String
        unusable = Set(String).new
        FieldSource.indices(table_schema, tree, finder).each_with_index do |index, i|
          field = table_schema[i]
          stored = file_schema[index] if index >= 0
          if stored && file_schema.index_of?(stored.name) == index && comparable?(stored.data_type, field.data_type)
            names[field.name] = stored.name
          else
            unusable << field.name
          end
        end
        Arrow::Predicate.collect_columns(predicates).each do |name|
          next if table_schema.index_of?(name) || !name.includes?('.')
          if stored = stored_name(name, table_schema, file_schema, tree, finder)
            names[name] = stored
          else
            unusable << name
          end
        end
        usable = unusable.empty? ? predicates : predicates.reject(&.referenced_columns.intersects?(unusable))
        return usable if names.all? { |name, stored| name == stored }
        usable.map { |predicate| rewrite_predicate(predicate) { |name| names[name]? || name } }
      end

      # Returns what the file calls a field of the table's structs, or `nil` if it does not
      # have it or its values cannot be compared.
      private def stored_name(
        name : String,
        table_schema : Arrow::Schema,
        file_schema : Arrow::Schema,
        tree : Arrow::Parquet::SchemaTree,
        finder : FieldSource::Finder,
      ) : String?
        path = Arrow::Predicate::ColumnPath.find?(name, table_schema) || return nil
        fields, nodes = table_schema.fields, tree.fields
        node : Arrow::Parquet::SchemaNode? = nil
        path.names.each_with_index do |part, depth|
          # The fields of a Variant are for its reader, and may be stored in other ways.
          return nil if node && (!node.struct? || node.variant?)
          field = fields.find(&.name.== part) || return nil
          node = nodes[finder.find(field, nodes, depth == 0) || return nil]
          fields, nodes = field.data_type.child_fields || [] of Arrow::Field, node.children
        end
        return nil unless node && node.leaf? && comparable?(node.data_type, path.data_type)
        stored = node.path.join('.')
        found = Arrow::Predicate::ColumnPath.find?(stored, file_schema)
        stored if found && found.names == node.path
      end

      private def comparable?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        ColumnAdapter.same_representation?(from, to) || (from.integer? && to.integer?) || (from.float? && to.float?)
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

        predicates.map do |predicate|
          rewrite_predicate(predicate) { |name| resolve_file_col_name(name, file_schema, column_mapping, lower_names) }
        end
      end

      private def rewrite_predicate(pred : Arrow::Predicate, &rename : String -> String) : Arrow::Predicate
        case pred.kind
        when .compare?, .in_list?, .is_null?, .is_not_null?
          resolved = rename.call(pred.column)
          return pred if resolved == pred.column
          Arrow::Predicate.new(pred.kind, column: resolved, op: pred.op, value: pred.value, values: pred.values, negated: pred.negated?)
        when .and?, .or?
          left, right = pred.left, pred.right
          return pred unless left && right
          new_left, new_right = rewrite_predicate(left, &rename), rewrite_predicate(right, &rename)
          return pred if new_left.same?(left) && new_right.same?(right)
          pred.kind.and? ? Arrow::Predicate.and(new_left, new_right) : Arrow::Predicate.or(new_left, new_right)
        when .not?
          inner = pred.left || return pred
          renamed = rewrite_predicate(inner, &rename)
          renamed.same?(inner) ? pred : Arrow::Predicate.not(renamed)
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
            is_pruned, via_bloom = Arrow::Parquet::RowGroupPruner.prune_leaves(rg, file_schema, predicates) do |chunk, leaf|
              if cache = bloom_cache
                cache.fetch(cache_key, rg_idx, leaf) { Arrow::Parquet::Reader.read_bloom_filter(io, chunk) }
              else
                Arrow::Parquet::Reader.read_bloom_filter(io, chunk)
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
        ColumnAdapter.nulls(dt, length, pool)
      end

      # Synthesizes a `RecordBatch` of `row_count` rows matching `schema`, filling
      # partition columns from `partition_values` when present and typed nulls otherwise.
      def build_null_batch(
        schema : Arrow::Schema,
        row_count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String?)? = nil,
        sources : Array(FieldSource)? = nil,
      ) : Arrow::RecordBatch
        Arrow::Handles.collect do |handles|
          cols = schema.fields.map_with_index do |field, i|
            handles.add(absent_column(field, row_count, pool, partition_values, sources.try(&.[i]))).as(Arrow::ColumnArray)
          end
          Arrow::RecordBatch.new(schema, cols, row_count, nil)
        end
      end

      # Returns the values of a column that a file does not have: those of the partition,
      # or its default, or nulls.
      private def absent_column(
        field : Arrow::Field,
        length : Int32,
        pool : Arrow::MemoryPool,
        partition_values : Hash(String, String?)?,
        source : FieldSource?,
      ) : Arrow::ColumnArray
        if partition_values && partition_values.has_key?(field.name)
          build_partition_column(field, partition_values[field.name], length, pool)
        elsif source
          source.synthesize(length, pool)
        else
          null_array(field.data_type, length, pool)
        end
      end

      # Returns `values` with `nil` for each value that `build_partition_column`
      # reads as NULL, so that pruning sees the same values as the scan.
      #
      # :nodoc:
      def typed_partition_nulls(values : Hash(String, String?), schema : Arrow::Schema) : Hash(String, String?)
        return values unless values.any? { |_, raw| raw && (raw.empty? || raw == StorePaths::HIVE_DEFAULT_PARTITION) }
        values.map do |name, raw|
          field = schema.fields.find(&.name.== name)
          null = raw && field && (raw.empty? || raw == StorePaths::HIVE_DEFAULT_PARTITION) &&
                 Arrow::Predicate.parse_partition_value(raw, field.data_type).nil?
          {name, null ? nil : raw}
        end.to_h
      end

      # Synthesizes a materialized typed `Arrow::ColumnArray` of length `row_count`
      # filled with a Hive/table partition scalar value (or typed nulls when `raw_val`
      # is `nil`, or is empty and the column is not a string). See `ColumnAdapter.constant`.
      # Raises `Arrow::Error` if `raw_val` is not a value of the column's type.
      def build_partition_column(
        field : Arrow::Field,
        raw_val : String?,
        row_count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ColumnArray
        dt = field.data_type
        return null_array(dt, row_count, pool) if raw_val.nil?

        column = Literals.constant(dt, raw_val, row_count, pool)
        return column if column
        unless raw_val.empty? || raw_val == StorePaths::HIVE_DEFAULT_PARTITION || dt.null?
          raise Arrow::Error.new("Invalid partition value #{raw_val.inspect} for column #{field.name.inspect} of type #{dt}")
        end
        null_array(dt, row_count, pool)
      end

      # Decodes a Parquet row group into `out_schema`:
      # - Reads present columns from their chunks, converting them if the table has a
      #   wider type or other struct fields.
      # - Synthesizes absent columns from `partition_values` if present, or their default
      #   value or nulls for schema evolution.
      #
      # `sources` are those of a `PreparedFileScan`, and only the parts of nested columns
      # in `out_schema` are read. With `selection`, only the rows at those positions are.
      def decode_row_group(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        out_schema : Arrow::Schema,
        sources : Array(FieldSource),
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
        partition_values : Hash(String, String?)? = nil,
        selection : Slice(UInt32)? = nil,
      ) : Arrow::RecordBatch
        row_count = selection ? selection.size : row_count_of(rg)
        Arrow::Handles.collect do |handles|
          cols = sources.map do |source|
            handles.add(decode_column(io, rg, source, pool, reader_scratch, partition_values, selection)).as(Arrow::ColumnArray)
          end
          Arrow::RecordBatch.new(out_schema, cols, row_count, nil)
        end
      end

      # Decodes or synthesizes one column of a row group. See `#decode_row_group`.
      def decode_column(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        source : FieldSource,
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
        partition_values : Hash(String, String?)? = nil,
        selection : Slice(UInt32)? = nil,
      ) : Arrow::ColumnArray
        node = source.node
        if node.nil?
          return absent_column(source.field, selection ? selection.size : row_count_of(rg), pool, partition_values, source)
        end
        type = node.data_type if node.leaf?
        col = Arrow::Parquet::Reader.read_column(io, rg, node, pool, reader_scratch, selection, type)
        ColumnAdapter.convert(col, source, pool)
      end

      # Like the other overload, for columns that are found by name or by their position in
      # `out_map`, which is -1 for those that the file does not have.
      def decode_row_group(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        file_schema : Arrow::Schema,
        out_schema : Arrow::Schema,
        out_map : Array(Int32),
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
        partition_values : Hash(String, String?)? = nil,
        tree : Arrow::Parquet::SchemaTree? = nil,
        selection : Slice(UInt32)? = nil,
      ) : Arrow::RecordBatch
        tree ||= Arrow::Parquet::SchemaTree.build(Arrow::Parquet::SchemaTree.elements_for(file_schema))
        names = {} of String => String
        out_schema.fields.each_with_index { |field, i| names[field.name] = out_map[i] < 0 ? ParquetFileTask::NOT_IN_FILE : file_schema[out_map[i]].name }
        sources = FieldSource.all(out_schema, tree, FieldSource::Finder.new(SchemaMapping.by_name, tree, names))
        decode_row_group(io, rg, out_schema, sources, pool, reader_scratch, partition_values, selection)
      end

      # :nodoc:
      # Returns at most `rows` of `batch`, which is released.
      def first_rows(batch : Arrow::RecordBatch, rows : Int64) : Arrow::RecordBatch
        return batch if batch.row_count <= rows
        begin
          batch.slice(0, rows.to_i32)
        ensure
          batch.release
        end
      end

      private def row_count_of(rg : Arrow::Parquet::RowGroupMeta) : Int32
        raise Arrow::UnsupportedError.new("Parquet row group of #{rg.num_rows} rows does not fit a record batch") if rg.num_rows > Int32::MAX
        rg.num_rows.to_i32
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

        loaded = PositionalDeletes.load_single_file_positions(store, del_paths, pool: pool, meta_cache: meta_cache, decryption: task.decryption, decryptions: task.delete_decryptions)
        return eager unless loaded
        return loaded if eager.nil? || eager.empty?

        merged = Array(Int64).new(eager.size + loaded.size)
        merged.concat(eager)
        merged.concat(loaded)
        merged.sort!
        merged.uniq!
        merged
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
      @failure : Exception?

      @cur_io : IO? = nil
      @cur_owned_io : Bool = false
      @cur_scan : PreparedFileScan? = nil
      # Rows still to be made up for a file that has none of the columns.
      @cur_synthesized = 0_i64
      @cur_rgs : Array({Arrow::Parquet::RowGroupMeta, Int64})? = nil
      @cur_rg_idx : Int32 = 0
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
        @mapping : SchemaMapping? = nil,
      )
        @scratch = ParquetScratchPool.acquire
        @narrow_projection = if proj = @projection
                               proj.size * 2 < @full_schema.size
                             else
                               false
                             end
      end

      # Returns the next batch, or `nil` after the last one. Raises
      # `Arrow::CancelledError` if the scan was cancelled before that. After an error, all
      # further calls raise the same.
      def next_batch : Arrow::RecordBatch?
        # Going on after an error would leave out rows.
        @failure.try { |error| raise error }
        begin
          read_batch
        rescue ex
          @failure = ex
          begin
            close
          rescue
            # The first error says more.
          end
          raise ex
        end
      end

      private def read_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit
        cancel = @cancellation

        loop do
          cancel.try(&.check!)
          if limit && @emitted >= limit
            close
            return nil
          end

          if (rgs = @cur_rgs) && @cur_rg_idx < rgs.size
            rg, rg_start_row = rgs[@cur_rg_idx]
            @cur_rg_idx += 1

            scan = @cur_scan.not_nil!
            io = @cur_io.not_nil!
            rows = scan.rows_to_read(io, rg, rg_start_row)
            if rows && rows.empty?
              close_current_file if @cur_rg_idx >= rgs.size
              next
            end

            batch = ParquetScanHelpers.decode_row_group(
              io,
              rg,
              @schema,
              scan.sources,
              @pool,
              @scratch.not_nil!.reader,
              partition_values: @cur_partition_values,
              selection: rows,
            )
            @metrics.try(&.record_row_groups_read(1))

            unless rows
              filtered = PositionalDeletes.apply(
                batch,
                rg_start_row,
                scan.file_deletes,
                @pool,
                mode: @delete_mode,
              )
              unless filtered
                close_current_file if @cur_rg_idx >= rgs.size
                next
              end
              batch = filtered
            end

            if limit
              rem = limit - @emitted
              if rem <= 0
                batch.release
                close
                return nil
              end
              batch = ParquetScanHelpers.first_rows(batch, rem)
            end

            @emitted += batch.row_count.to_i64
            @metrics.try(&.record_rows_read(batch.row_count))
            begin
              close_current_file if @cur_rg_idx >= rgs.size
            rescue ex
              batch.release
              raise ex
            end
            return batch
          end

          return synthesized_batch(limit) if @cur_synthesized > 0

          close_current_file
          if @file_idx >= @files.size
            close
            return nil
          end

          task = @files[@file_idx]
          @file_idx += 1
          open_next_file(task)
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        close_current_file
      ensure
        if sc = @scratch
          @scratch = nil
          ParquetScratchPool.release(sc)
        end
      end

      private def close_current_file : Nil
        io = @cur_io if @cur_owned_io
        @cur_io = nil
        @cur_owned_io = false
        @cur_scan = nil
        @cur_synthesized = 0_i64
        @cur_rgs = nil
        @cur_rg_idx = 0
        @cur_partition_values = nil
        io.try(&.close)
      end

      private def open_next_file(task : ParquetFileTask) : Nil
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
          table_schema: @full_schema,
          mapping: @mapping,
        )

        case prep.status
        when .empty?
          nil
        when .synthesize_only?
          @cur_synthesized = PositionalDeletes.surviving_row_count(prep.synthesized_rows, prep.file_deletes)
          @cur_scan = prep
          @cur_partition_values = task.partition_values
        when .ready?
          @cur_io = prep.io
          @cur_owned_io = prep.owned_io?
          @cur_scan = prep
          @cur_rgs = prep.rgs
          @cur_rg_idx = 0
          @cur_partition_values = task.partition_values
          nil
        end
      rescue ex
        close_current_file
        raise ex
      end

      private def synthesized_batch(limit : Int64?) : Arrow::RecordBatch
        rows = Math.min(@cur_synthesized, ParquetScanHelpers::MAX_SYNTHESIZED_ROWS)
        rows = Math.min(rows, limit - @emitted) if limit
        batch = ParquetScanHelpers.build_null_batch(@schema, rows.to_i32, @pool, partition_values: @cur_partition_values, sources: @cur_scan.try(&.sources))
        @cur_synthesized -= rows
        @emitted += batch.row_count.to_i64
        @metrics.try(&.record_rows_read(batch.row_count))
        batch
      end
    end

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

      # How to find the columns of the files, which is by name if not given.
      getter mapping : SchemaMapping?

      # Human-readable plan prefix used by `#describe` (for example `"ParquetDatasetScan"`).
      getter label : String

      @meta_cache : ParquetMetaCache?
      @bloom_cache : Arrow::Parquet::BloomFilterCache?
      @metrics : Arrow::Stats::ReadMetrics?

      # Creates a `ParquetScanPlan` over `files` in `store` with optional
      # projection, predicates, limit, caches, delete mode, and ordering options.
      #
      # `read_schema` is returned instead of the projected `full_schema`, and may have
      # only parts of its nested columns.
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
        read_schema : Arrow::Schema? = nil,
        @mapping : SchemaMapping? = nil,
      )
        @predicates = predicates.dup
        @schema = if read_schema
                    read_schema
                  elsif proj = @projection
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
          if parallel && @limit.nil? && ParallelParquetStream.worthwhile?(@files)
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
                mapping: @mapping,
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
          mapping: @mapping,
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
      @failure : Exception?
      @cur_io : IO? = nil
      @cur_owned_io : Bool = false
      @cur_stream : Arrow::BatchStream? = nil

      # Creates a sequential `MultiFileStream` reading `paths` from `store` via `format`.
      #
      # `partition_values` has, for each path, the columns of `full_schema` that are not
      # read from the file. `projection` and `schema` may refer to them. The files have none
      # of them, unless `file_columns` has the names of all columns that they have.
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
        full_schema : Arrow::Schema? = nil,
        @partition_values : Array(Hash(String, String?))? = nil,
        file_columns : Array(String)? = nil,
      )
        @file_schema = @schema
        if (partitions = @partition_values.try(&.first?)) && !partitions.empty?
          whole = full_schema || @schema
          names = file_columns || whole.column_names.reject { |name| partitions.has_key?(name) }
          fields = @schema.fields.reject { |field| partitions.has_key?(field.name) }
          # Something has to be read to know the number of rows.
          fields << whole[whole.index_of(names[0])] if fields.empty? && !names.empty?
          @file_schema = Arrow::Schema.new(fields)
          @projection = fields.map { |field| names.index!(field.name) }
          @predicates = @predicates.reject { |predicate| predicate.referenced_columns.any? { |name| partitions.has_key?(name) } }
        end
      end

      # Returns the next batch, or `nil` after the last one. Raises
      # `Arrow::CancelledError` if the scan was cancelled before that. After an error, all
      # further calls raise the same.
      def next_batch : Arrow::RecordBatch?
        # Going on after an error would leave out rows.
        @failure.try { |error| raise error }
        begin
          read_batch
        rescue ex
          @failure = ex
          begin
            close
          rescue
            # The first error says more.
          end
          raise ex
        end
      end

      private def read_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit
        cancel = @cancellation

        loop do
          cancel.try(&.check!)
          if limit && @emitted >= limit
            close
            return nil
          end

          if cs = @cur_stream
            if batch = cs.next_batch
              batch = add_partitions(batch)
              if limit
                rem = limit - @emitted
                if rem <= 0
                  batch.release
                  close
                  return nil
                end
                batch = ParquetScanHelpers.first_rows(batch, rem)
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

      # Puts the partition columns of the current file into `batch`, which is released.
      private def add_partitions(batch : Arrow::RecordBatch) : Arrow::RecordBatch
        return batch if @file_schema.same?(@schema)
        values = @partition_values.not_nil![@file_idx - 1]
        columns = [] of Arrow::ColumnArray
        begin
          @schema.fields.each do |field|
            columns << if at = values.has_key?(field.name) ? nil : @file_schema.index_of(field.name)
              batch.columns[at].retain
            else
              # A selection refers to rows of the columns.
              rows = batch.columns.first?.try(&.length) || batch.row_count
              ParquetScanHelpers.build_partition_column(field, values[field.name], rows, @pool)
            end
          end
          whole = Arrow::RecordBatch.new(@schema, columns, columns[0]?.try(&.length) || batch.row_count, nil)
          columns = [] of Arrow::ColumnArray
          return whole unless selection = batch.selection
          begin
            whole.with_selection(selection)
          ensure
            whole.release
          end
        rescue ex
          columns.each(&.release)
          raise ex
        ensure
          batch.release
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
        stream = @cur_stream = @format.open_stream(io, opts)
        # Columns are projected by position, which only works for files laid out alike.
        if stream.schema.column_names != @file_schema.column_names
          raise Arrow::SchemaError.new("File #{path.inspect} has columns #{stream.schema.column_names}, but the dataset expects #{@file_schema.column_names}")
        end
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
        @partition_values : Array(Hash(String, String?))? = nil,
        @file_columns : Array(String)? = nil,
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
          full_schema: @full_schema,
          partition_values: @partition_values,
          file_columns: @file_columns,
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

      # Values of the partition columns, which are not read from the files, for each file.
      getter partition_values : Array(Hash(String, String?))?

      # Columns of the files, if that is known.
      @file_columns : Array(String)?
      @metrics : Arrow::Stats::ReadMetrics?

      # Discovers all objects under `prefix` in `store` whose extensions match
      # `format.file_extensions` and builds a `FileDataset` in sorted path order.
      # `hive` and `partition_schema` are as for `ParquetDataset.from_prefix`.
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
        hive : Bool = true,
        partition_schema : Arrow::Schema? = nil,
      ) : FileDataset
        exts = format.file_extensions.map { |e| (e.starts_with?('.') ? e : ".#{e}").downcase }
        found = HivePartitions.discover(store, prefix, exts)
        fields = hive ? HivePartitions.fields(found.map(&.values), partition_schema || schema) : [] of Arrow::Field
        return new(store, found.map(&.path), format, schema: schema, metrics: metrics) if fields.empty?
        new(
          store, found.map(&.path), format, schema: schema, metrics: metrics,
          partition_fields: fields, partition_values: found.map(&.values), partition_schema: partition_schema,
        )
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
        partition_fields : Array(Arrow::Field) = [] of Arrow::Field,
        partition_values : Array(Hash(String, String?))? = nil,
        partition_schema : Arrow::Schema? = nil,
      )
        @paths = paths.dup
        if partition_values && partition_values.size != @paths.size
          raise ArgumentError.new("Expected partition values for #{@paths.size} files, got #{partition_values.size}")
        end
        inferred = schema || infer_schema!
        names = partition_fields.map(&.name)
        if schema
          # The files are taken to have only the other columns.
          names.select! { |name| inferred.index_of?(name) }
        elsif partition_values
          # A column of the files is needed if one of them is not in such a directory.
          names.select! { |name| inferred.index_of?(name).nil? || partition_values.all?(&.has_key?(name)) }
          @file_columns = inferred.column_names
        end
        values = partition_values.try(&.map { |row| names.to_h { |name| {name, row[name]?} } }) unless names.empty?
        @partition_values = values
        @schema = if schema || values.nil?
                    inferred
                  else
                    HivePartitions.merge_schema(inferred, values, partition_schema || Arrow::Schema.new(partition_fields.reject { |field| inferred.index_of?(field.name) }))
                  end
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
        paths = @paths
        values = @partition_values
        if (all = @partition_values) && !norm_preds.empty?
          kept = (0...all.size).reject { |i| HivePartitions.excluded?(all[i], norm_preds, @schema) }
          paths = kept.map { |i| @paths[i] }
          values = kept.map { |i| all[i] }
          eff_metrics.try(&.record_files_pruned(@paths.size - paths.size)) if paths.size < @paths.size
        end
        FileScanPlan.new(
          store: @store,
          format: @format,
          full_schema: @schema,
          paths: paths,
          pruned_files: @paths.size - paths.size,
          projection: resolved_proj,
          predicates: norm_preds,
          limit: limit,
          metrics: eff_metrics,
          partition_values: values,
          file_columns: @file_columns,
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
      # file's byte size via `store.head_size`. `decryption` has the keys of encrypted files.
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
        decryption : Arrow::Parquet::Decryption? = nil,
      ) : ParquetDataset
        tasks = paths.map do |path|
          version = FileVersion.of(store, path)
          ParquetFileTask.new(path: path, size: version.size, version: version.tag || "", decryption: decryption)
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
      # and builds a `ParquetDataset`. See `HivePartitions.discover`.
      #
      # Directories below `prefix` that are named like `year=2024` become columns at the
      # end of the schema, unless `hive` is `false`. Their types are those in
      # `partition_schema`, or are guessed from the values. When `schema` is given, only
      # the partition columns in it are available. For a file that also has such a column,
      # the directory counts. One that is not below such a directory keeps its own column.
      # `decryption` has the keys of encrypted files.
      #
      # ```
      # ds = Arrow::Dataset::ParquetDataset.from_prefix(store, "sales")
      # ds.schema.column_names # => ["id", "amount", "year"]
      # ds.read_batches(predicates: [Arrow::Predicate.eq("year", 2024)], pool: pool)
      # ```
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
        hive : Bool = true,
        partition_schema : Arrow::Schema? = nil,
        decryption : Arrow::Parquet::Decryption? = nil,
      ) : ParquetDataset
        found = HivePartitions.discover(store, prefix, [".parquet"])
        tasks = found.map do |file|
          version = FileVersion.of(store, file.path)
          values = file.values if hive && !file.values.empty?
          ParquetFileTask.new(path: file.path, size: version.size, version: version.tag || "", partition_values: values, decryption: decryption)
        end
        if schema.nil? && hive && found.any? { |file| !file.values.empty? }
          schema = HivePartitions.merge_schema(file_schema(store, tasks[0], meta_cache), found.map(&.values), partition_schema)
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

      # Creates a `ParquetDataset` from explicit `ParquetFileTask` descriptors.
      #
      # When `schema` is omitted, infers the schema from the first file in `files`
      # (raising `Arrow::Error` if `files` is empty). Columns among the partition values of
      # a file are not read from it.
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
        @files = files.map { |task| prefer_partition_values(task) }
        @schema = schema || infer_schema!
      end

      # Builds a `ParquetScanPlan` applying optional column projection,
      # partition-value file pruning, predicate pushdown, and row `limit`.
      #
      # `columns` may also name parts of nested columns, such as `"address.city"` or
      # `"tags.element"`, which then have only these parts. See `ColumnAdapter.project`.
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : ParquetScanPlan
        read_schema = nil
        if columns && columns.any? { |name| @schema.index_of?(name).nil? }
          raise ArgumentError.new("Cannot specify both projection and columns") if projection
          read_schema = ColumnAdapter.project(@schema, columns)
          resolved_proj = read_schema.column_names.map { |name| @schema.index_of(name) }
        else
          resolved_proj = resolve_projection(projection, columns)
        end
        norm_preds = Arrow::Predicate.normalize_for_schema(predicates, @schema)
        eff_metrics = metrics || @metrics
        eff_bloom = bloom_cache || @bloom_cache
        eff_metrics.try(&.record_files_total(@files.size))

        kept = @files
        pruned = 0
        unless norm_preds.empty?
          kept = Array(ParquetFileTask).new(@files.size)
          @files.each do |task|
            if (pv = task.partition_values) && !pv.empty? &&
               HivePartitions.excluded?(pv, norm_preds, @schema, task.row_count || 1_i64)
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
          read_schema: read_schema,
        )
      end

      # Files are skipped by their partition values, so the rows have to have these too.
      private def prefer_partition_values(task : ParquetFileTask) : ParquetFileTask
        values = task.partition_values
        return task if values.nil? || values.empty?
        names = task.column_mapping.try(&.dup) || {} of String => String
        values.each_key { |name| names[name] = ParquetFileTask::NOT_IN_FILE }
        ParquetFileTask.new(
          task.path, task.size, task.row_count, values, task.deleted_positions, names, task.delete_file_paths,
          task.version, task.mapping, task.decryption, task.delete_decryptions,
        )
      end

      private def infer_schema! : Arrow::Schema
        first = @files.first? || raise Arrow::Error.new("Cannot infer schema for empty ParquetDataset; pass explicit schema")
        self.class.file_schema(@store, first, @meta_cache)
      end

      # :nodoc:
      def self.file_schema(store : ::ObjectStore, file : ParquetFileTask, meta_cache : ParquetMetaCache) : Arrow::Schema
        version = file.version.try(&.presence)
        cache = meta_cache unless file.version == ""
        if cached = cache.try { |entries| ParquetScanHelpers.cached_metadata(entries, file.path, file.size, version, file.decryption) }
          return cached.schema
        end
        ParquetScratchPool.with_scratch do |sc|
          raw, loaded = FastParquetIO.try_read_whole_file(store, file.path, file.size, sc, narrow_projection: false)
          io : IO = loaded ? IO::Memory.new(raw, writable: false) : store.open_read_io(file.path)
          begin
            _, schema = ParquetScanHelpers.load_metadata_from_io(io, file.path, file.size, cache, version, file.decryption)
            schema
          ensure
            io.close unless loaded
          end
        end
      end
    end
  end
end
