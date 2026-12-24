module Arrow
  module Dataset
    # Strategy used when applying positional deletes to a decoded `Arrow::RecordBatch`.
    #
    # - `SelectionVector`: attaches a zero-copy `Arrow::SelectionVector` (used by Iceberg).
    # - `Materialize`: gathers surviving rows via `Arrow::Kernels.take` (used by DuckLake).
    #
    # ```
    # ds = Arrow::Dataset::ParquetDataset.new(
    #   store: store,
    #   files: tasks,
    #   delete_mode: Arrow::Dataset::DeleteMode::Materialize,
    # )
    # ```
    enum DeleteMode : UInt8
      # Attaches a zero-copy `Arrow::SelectionVector` filtering out deleted rows.
      SelectionVector

      # Materializes surviving rows into compact column buffers via `Arrow::Kernels.take`.
      Materialize
    end

    # Shared Parquet positional delete loading, range lookup, and row filtering
    # supporting both multi-file delete maps (`file_path`, `pos` — Iceberg) and
    # single-file position lists (`pos` / `row_id` — DuckLake).
    #
    # ```
    # bytes, count = Arrow::Dataset::PositionalDeletes.write_parquet_delete_file(
    #   store,
    #   "deletes/pos-0.parquet",
    #   {"data/part-0.parquet" => [0_i64, 4_i64]},
    #   pool: pool,
    # )
    # deletes = Arrow::Dataset::PositionalDeletes.load_parquet_delete_files(
    #   store,
    #   [{"deletes/pos-0.parquet", bytes}],
    #   pool: pool,
    # )
    # ```
    module PositionalDeletes
      extend self

      # Reads Parquet positional delete files containing `file_path` (`Utf8View`)
      # and `pos` (`Int64`) columns and returns sorted, deduplicated deleted row
      # positions keyed by `file_path`.
      def load_parquet_delete_files(
        store : ::ObjectStore,
        delete_paths : Array({String, Int64}),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        meta_cache : ParquetMetaCache? = nil,
      ) : Hash(String, Array(Int64))
        deleted = Hash(String, Array(Int64)).new
        return deleted if delete_paths.empty?

        unsorted = Hash(String, Bool).new

        ParquetScratchPool.with_scratch do |sc|
          delete_paths.each do |(full_path, expected_size)|
            raw, loaded = FastParquetIO.try_read_whole_file(store, full_path, expected_size, sc, narrow_projection: false)
            io : IO = loaded ? IO::Memory.new(raw, writable: false) : store.open_read_io(full_path)
            begin
              meta, file_schema = ParquetScanHelpers.load_metadata_from_io(io, full_path, expected_size, meta_cache)
              fp_idx = file_schema.index_of?("file_path")
              pos_idx = file_schema.index_of?("pos")
              next unless fp_idx && pos_idx

              fp_field = file_schema[fp_idx]
              pos_field = file_schema[pos_idx]

              meta.row_groups.each do |rg|
                nrows = rg.num_rows.to_i32
                next if nrows <= 0

                fp_col_arr : Arrow::ColumnArray? = nil
                pos_col_arr : Arrow::ColumnArray? = nil
                begin
                  fp_col_arr = Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[fp_idx], fp_field, pool, sc.reader)
                  pos_col_arr = Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[pos_idx], pos_field, pool, sc.reader)

                  fp_col = fp_col_arr.as(Arrow::Utf8ViewArray)
                  pos_col = pos_col_arr.as(Arrow::Int64Array)

                  fp_has_nulls = !fp_col.validity.nil? && fp_col.null_count > 0
                  pos_has_nulls = !pos_col.validity.nil? && pos_col.null_count > 0
                  pos_ptr = pos_col.values_ptr
                  vptr = fp_col.views_ptr
                  buf_ptrs = fp_col.data_buffers.map(&.data_ptr)
                  bptrs = buf_ptrs.to_unsafe

                  last_fp : String? = nil
                  last_arr : Array(Int64)? = nil
                  last_pos = Int64::MIN
                  last_unsorted = false

                  i = 0
                  while i < nrows
                    if (fp_has_nulls && fp_col.null?(i)) || (pos_has_nulls && pos_col.null?(i))
                      i += 1
                      next
                    end

                    vp = vptr + i
                    slen = vp.value.length
                    src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                            vp.as(Pointer(UInt8)) + 4
                          else
                            bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                          end

                    arr = if (lfp = last_fp) && lfp.bytesize == slen &&
                             (slen == 0 || Arrow::AlignedLibC.memcmp(lfp.to_unsafe.as(Void*), src.as(Void*), slen.to_u64) == 0)
                            last_arr.not_nil!
                          else
                            if lfp = last_fp
                              unsorted[lfp] = true if last_unsorted
                            end
                            fp = String.new(Bytes.new(src, slen))
                            a = deleted[fp]? || (deleted[fp] = Array(Int64).new(64))
                            last_fp = fp
                            last_arr = a
                            last_pos = a.empty? ? Int64::MIN : a.last
                            last_unsorted = unsorted[fp]? || false
                            a
                          end

                    pos = pos_ptr[i]
                    if pos <= last_pos
                      last_unsorted = true
                    else
                      last_pos = pos
                    end
                    arr << pos
                    i += 1
                  end
                  if lfp = last_fp
                    unsorted[lfp] = true if last_unsorted
                  end
                ensure
                  fp_col_arr.try(&.release)
                  pos_col_arr.try(&.release)
                end
              end
            ensure
              io.close unless loaded
            end
          end
        end

        deleted.each do |fp, arr|
          if unsorted[fp]?
            arr.sort!
            arr.uniq!
          end
        end
        deleted
      end

      # Reads one or more per-file Parquet positional delete files (containing a
      # `pos` or `row_id` `Int64` column) and returns sorted, deduplicated row
      # positions, or `nil` when empty. Missing files are skipped gracefully.
      def load_single_file_positions(
        store : ::ObjectStore,
        delete_paths : Array({String, Int64}),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        meta_cache : ParquetMetaCache? = nil,
      ) : Array(Int64)?
        return nil if delete_paths.empty?

        positions : Array(Int64)? = nil
        unsorted = false
        last_pos = Int64::MIN

        ParquetScratchPool.with_scratch do |sc|
          delete_paths.each do |(full_path, expected_size)|
            raw : Bytes
            loaded : Bool
            begin
              raw, loaded = FastParquetIO.try_read_whole_file(store, full_path, expected_size, sc, narrow_projection: false)
            rescue ::ObjectStore::NotFoundError
              next
            end

            io : IO = if loaded
              IO::Memory.new(raw, writable: false)
            else
              begin
                store.open_read_io(full_path)
              rescue ::ObjectStore::NotFoundError
                next
              end
            end

            begin
              meta, file_schema = ParquetScanHelpers.load_metadata_from_io(io, full_path, expected_size, meta_cache)
              pos_idx = file_schema.index_of?("pos") || file_schema.index_of?("row_id")
              next unless pos_idx
              pos_field = file_schema[pos_idx]

              meta.row_groups.each do |rg|
                nrows = rg.num_rows.to_i32
                next if nrows <= 0

                col_arr = Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[pos_idx], pos_field, pool, sc.reader)
                begin
                  next unless col_arr.is_a?(Arrow::Int64Array)
                  arr = (positions ||= Array(Int64).new(nrows))
                  has_nulls = !col_arr.validity.nil? && col_arr.null_count > 0
                  ptr = col_arr.values_ptr
                  i = 0
                  while i < nrows
                    if has_nulls && col_arr.null?(i)
                      i += 1
                      next
                    end
                    p = ptr[i]
                    if p <= last_pos
                      unsorted = true
                    else
                      last_pos = p
                    end
                    arr << p
                    i += 1
                  end
                ensure
                  col_arr.release
                end
              end
            ensure
              io.close unless loaded
            end
          end
        end

        if arr = positions
          return nil if arr.empty?
          if unsorted
            arr.sort!
            arr.uniq!
          end
        end
        positions
      end

      # Convenience overload accepting plain file paths (size unknown / 0).
      def load_single_file_positions(
        store : ::ObjectStore,
        delete_paths : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        meta_cache : ParquetMetaCache? = nil,
      ) : Array(Int64)?
        return nil if delete_paths.empty?
        pairs = delete_paths.map { |p| {p, 0_i64} }
        load_single_file_positions(store, pairs, pool: pool, meta_cache: meta_cache)
      end

      # Writes a standard 2-column `(file_path : Utf8View, pos : Int64)` Parquet
      # positional-delete file to `store` at `full_path`, deduplicating and
      # sorting row positions per data file. Releases all temporary Arrow buffers
      # before returning `{written_bytes, deleted_row_count}`.
      def write_parquet_delete_file(
        store : ::ObjectStore,
        full_path : String,
        deletes_by_file : Hash(String, Array(Int64)),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : {Int64, Int64}
        paths = [] of String
        positions = [] of Int64
        deletes_by_file.each do |fp, pos_list|
          next if pos_list.empty?
          pos_list.uniq.sort.each do |pos|
            paths << fp
            positions << pos
          end
        end

        if paths.empty?
          raise ArgumentError.new("Cannot write an empty positional delete file")
        end

        pos_schema = Arrow::Schema.new([
          Arrow::Field.new("file_path", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("pos", Arrow::DataType.int64, nullable: false),
        ])

        fp_col : Arrow::ColumnArray? = nil
        pos_col : Arrow::ColumnArray? = nil
        batch : Arrow::RecordBatch? = nil
        begin
          fp_col = Arrow::Utf8ViewArray.from_values(paths, pool: pool)
          pos_col = Arrow::Int64Array.from_values(positions, pool: pool)
          batch = Arrow::RecordBatch.new(pos_schema, [fp_col.not_nil!, pos_col.not_nil!], paths.size)
          fp_col = nil
          pos_col = nil

          written_bytes = ParquetIO.write_batches(
            store,
            full_path,
            pos_schema,
            [batch],
            pool: pool,
            options: options,
          )
          {written_bytes, paths.size.to_i64}
        ensure
          batch.try(&.release)
          fp_col.try(&.release)
          pos_col.try(&.release)
        end
      end

      # Convenience overload writing positional deletes targeting a single data file.
      def write_single_file_deletes(
        store : ::ObjectStore,
        full_path : String,
        data_file_path : String,
        positions : Array(Int64),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : {Int64, Int64}
        write_parquet_delete_file(
          store,
          full_path,
          {data_file_path => positions},
          pool: pool,
          options: options,
        )
      end

      # Returns `{start_idx, end_idx}` half-open slice indices into `sorted_deletes`
      # covering deleted positions in `[rg_start_row, rg_start_row + rg_row_count)`,
      # or `nil` if no rows in this row group are deleted. Runs in O(log D).
      def deleted_range_for_row_group(
        sorted_deletes : Array(Int64)?,
        rg_start_row : Int64,
        rg_row_count : Int64,
      ) : {Int32, Int32}?
        return nil unless sorted_deletes && !sorted_deletes.empty? && rg_row_count > 0_i64

        rg_end = rg_start_row + rg_row_count
        start_idx = sorted_deletes.bsearch_index { |p| p >= rg_start_row }
        return nil unless start_idx

        dptr = sorted_deletes.to_unsafe
        dlen = sorted_deletes.size
        return nil if dptr[start_idx] >= rg_end

        end_idx = if dptr[dlen - 1] < rg_end
                    dlen
                  elsif dlen - start_idx <= 64
                    ei = start_idx + 1
                    while ei < dlen && dptr[ei] < rg_end
                      ei += 1
                    end
                    ei
                  else
                    lo = start_idx + 1
                    hi = dlen
                    while lo < hi
                      mid = lo + ((hi - lo) >> 1)
                      if dptr[mid] < rg_end
                        lo = mid + 1
                      else
                        hi = mid
                      end
                    end
                    lo
                  end

        {start_idx, end_idx}
      end

      # Returns the surviving row count in `[rg_start_row, rg_start_row + total_rows)`
      # after subtracting any positions in `sorted_deletes`.
      def surviving_row_count(
        total_rows : Int64,
        sorted_deletes : Array(Int64)?,
        rg_start_row : Int64 = 0_i64,
      ) : Int64
        return 0_i64 if total_rows <= 0_i64
        if range = deleted_range_for_row_group(sorted_deletes, rg_start_row, total_rows)
          Math.max(0_i64, total_rows - (range[1] - range[0]).to_i64)
        else
          total_rows
        end
      end

      # Applies `sorted_deletes` to `batch` (whose row 0 corresponds to `rg_start_row`).
      #
      # Ownership: takes ownership of `batch`.
      # - If no rows in `batch` are deleted, returns `batch` untouched (zero-copy).
      # - If all rows in `batch` are deleted, releases `batch` and returns `nil`.
      # - Otherwise returns a new `RecordBatch` (with either a zero-copy
      #   `SelectionVector` or materialized columns via `Arrow::Kernels.take`),
      #   cleanly releasing the original `batch`.
      #
      # ```
      # filtered = Arrow::Dataset::PositionalDeletes.apply(
      #   batch,
      #   rg_start_row: 0_i64,
      #   sorted_deletes: [1_i64, 3_i64],
      #   pool: pool,
      #   mode: Arrow::Dataset::DeleteMode::SelectionVector,
      # )
      # filtered.try(&.release)
      # ```
      def apply(
        batch : Arrow::RecordBatch,
        rg_start_row : Int64,
        sorted_deletes : Array(Int64)?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        mode : DeleteMode = DeleteMode::SelectionVector,
      ) : Arrow::RecordBatch?
        row_count = batch.row_count
        return batch if row_count == 0

        range = deleted_range_for_row_group(sorted_deletes, rg_start_row, row_count.to_i64)
        return batch unless range

        start_idx, end_idx = range
        del_in_rg = end_idx - start_idx
        surviving = row_count - del_in_rg
        if surviving <= 0
          batch.release
          return nil
        end

        dptr = sorted_deletes.not_nil!.to_unsafe

        # Fast branchless run-fill directly into a pool-allocated AlignedBuffer.
        buf = Arrow::AlignedBuffer.allocate(surviving.to_i64 * sizeof(UInt32).to_i64, pool: pool, zero: false)
        sel : Arrow::SelectionVector? = nil
        cols : Array(Arrow::ColumnArray)? = nil
        begin
          out_ptr = buf.data_ptr.as(Pointer(UInt32))
          out_i = 0
          cursor = 0
          di = start_idx
          while di < end_idx
            del_local = (dptr[di] - rg_start_row).to_i32
            while cursor < del_local
              out_ptr[out_i] = cursor.to_u32
              out_i += 1
              cursor += 1
            end
            cursor = del_local + 1
            di += 1
          end
          while cursor < row_count
            out_ptr[out_i] = cursor.to_u32
            out_i += 1
            cursor += 1
          end

          sel = Arrow::SelectionVector.new(buf, out_i)
          result = case mode
                   when .selection_vector?
                     batch.with_selection(sel)
                   when .materialize?
                     mat_cols = Array(Arrow::ColumnArray).new(batch.column_count)
                     cols = mat_cols
                     batch.columns.each do |col|
                       mat_cols << Arrow::Kernels.take(col, sel, pool)
                     end
                     Arrow::RecordBatch.new(batch.schema, mat_cols, out_i)
                   else
                     raise Arrow::UnsupportedError.new("Unsupported DeleteMode: #{mode}")
                   end

          batch.release
          result
        rescue ex
          cols.try(&.each(&.release))
          buf.release unless sel
          batch.release
          raise ex
        ensure
          sel.try(&.release)
        end
      end
    end
  end
end
