require "./spec_helper"

private class InMemoryWritableTable
  include Arrow::Dataset::WritableTable

  getter schema : Arrow::Schema
  getter store : ::ObjectStore::MemoryObjectStore
  @files = [] of Arrow::Dataset::ParquetFileTask
  @counter = 0

  def initialize(@schema : Arrow::Schema)
    @store = ::ObjectStore::MemoryObjectStore.new
  end

  def append(
    batches : Array(Arrow::RecordBatch),
    pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
  ) : Int64
    @counter += 1
    path = "part-#{@counter}.parquet"
    size = DatasetSpecHelper.put_parquet(@store, path, @schema, batches, pool)
    rows = batches.sum(&.row_count.to_i64)
    @files << Arrow::Dataset::ParquetFileTask.new(path: path, size: size, row_count: rows)
    rows
  end

  def plan_scan(
    projection : Array(Int32)? = nil,
    predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
    limit : Int64? = nil,
    columns : Array(String)? = nil,
    metrics : Arrow::Stats::ReadMetrics? = nil,
    bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
  ) : Arrow::Dataset::ScanPlan
    Arrow::Dataset::ParquetScanPlan.new(
      store: @store,
      full_schema: @schema,
      files: @files.dup,
      projection: resolve_projection(projection, columns),
      predicates: predicates,
      limit: limit,
      metrics: metrics,
      bloom_cache: bloom_cache,
    )
  end
end

describe Arrow::Dataset do
  describe "ParquetMetaCache" do
    it "caches metadata keyed by {path, size} and supports fetch/clear/size" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        b = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64], ["a", "b"] of String?, pool)
        begin
          size = DatasetSpecHelper.put_parquet(store, "f1.parquet", b.schema, [b], pool)
          cache = Arrow::Dataset::ParquetMetaCache.new
          cache.size.should eq(0)
          cache.get("f1.parquet", size).should be_nil

          loads = 0
          entry1 = cache.fetch("f1.parquet", size) do
            loads += 1
            meta = Arrow::Parquet::Reader.read_metadata(IO::Memory.new(store.get("f1.parquet"), writable: false))
            Arrow::Dataset::CachedParquetMeta.new(meta, meta.to_arrow_schema)
          end
          loads.should eq(1)
          cache.size.should eq(1)

          entry2 = cache.fetch("f1.parquet", size) do
            loads += 1
            raise "should not recompute"
          end
          loads.should eq(1)
          entry2.metadata.num_rows.should eq(2_i64)
          entry1.schema.size.should eq(2)

          # Different size misses cache
          cache.get("f1.parquet", size + 1_i64).should be_nil

          cache.clear
          cache.size.should eq(0)
          cache.get("f1.parquet", size).should be_nil
        ensure
          b.release
        end
      end
    end
  end

  describe "ScanScratch & ParquetScratchPool" do
    it "reuses buffers, trims oversized buffers on release, and supports with_scratch" do
      sc = Arrow::Dataset::ParquetScratchPool.acquire
      buf1 = sc.ensure_read_buf(1024)
      buf1.size.should eq(1024)
      buf2 = sc.ensure_read_buf(Arrow::Dataset::ScanScratch::MAX_RETAINED_BYTES + 128)
      buf2.size.should eq(Arrow::Dataset::ScanScratch::MAX_RETAINED_BYTES + 128)
      Arrow::Dataset::ParquetScratchPool.release(sc)

      reused = Arrow::Dataset::ParquetScratchPool.with_scratch do |s|
        # Oversized read_buf must have been trimmed to empty on release
        s.read_buf.size.should eq(0)
        s.ensure_read_buf(256).size
      end
      reused.should eq(256)
    end
  end

  describe "FastParquetIO" do
    it "reads zero-copy from MemoryObjectStore and direct fd from LocalObjectStore" do
      DatasetSpecHelper.with_pool do |pool|
        b = DatasetSpecHelper.make_id_val_batch([10_i64, 20_i64], ["x", "y"] of String?, pool)
        begin
          bytes = DatasetSpecHelper.write_parquet_bytes(b.schema, [b], pool)

          mem = ::ObjectStore::MemoryObjectStore.new
          mem.put("m.parquet", bytes)

          Arrow::Dataset::ParquetScratchPool.with_scratch do |sc|
            raw, loaded = Arrow::Dataset::FastParquetIO.try_read_whole_file(mem, "m.parquet", bytes.size.to_i64, sc, narrow_projection: true)
            loaded.should be_true
            raw.should eq(bytes)
          end

          DatasetSpecHelper.with_temp_dir do |dir|
            local = ::ObjectStore::LocalObjectStore.new(dir)
            local.put("l.parquet", bytes)

            Arrow::Dataset::ParquetScratchPool.with_scratch do |sc|
              raw, loaded = Arrow::Dataset::FastParquetIO.try_read_whole_file(local, "l.parquet", bytes.size.to_i64, sc, narrow_projection: false)
              loaded.should be_true
              raw.should eq(bytes)

              # Narrow projection falls back to streaming IO on LocalObjectStore
              _, loaded_narrow = Arrow::Dataset::FastParquetIO.try_read_whole_file(local, "l.parquet", bytes.size.to_i64, sc, narrow_projection: true)
              loaded_narrow.should be_false

              # Oversized expected_size falls back to streaming IO
              _, loaded_big = Arrow::Dataset::FastParquetIO.try_read_whole_file(
                local,
                "l.parquet",
                Arrow::Dataset::FastParquetIO::MAX_WHOLE_FILE_BYTES + 1_i64,
                sc,
                narrow_projection: false,
              )
              loaded_big.should be_false

              expect_raises(::ObjectStore::NotFoundError) do
                Arrow::Dataset::FastParquetIO.try_read_whole_file(local, "missing.parquet", 16_i64, sc, narrow_projection: false)
              end
            end
          end
        ensure
          b.release
        end
      end
    end
  end

  describe "PositionalDeletes" do
    it "computes deleted ranges accurately across row groups including large lists" do
      deletes = (0_i64...200_i64).select { |i| i % 2 == 0 } # 100 even positions: 0, 2, ..., 198
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group(deletes, 0_i64, 10_i64).should eq({0, 5})
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group(deletes, 10_i64, 10_i64).should eq({5, 10})
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group(deletes, 190_i64, 20_i64).should eq({95, 100})
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group(deletes, 200_i64, 10_i64).should be_nil
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group([] of Int64, 0_i64, 10_i64).should be_nil
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group(nil, 0_i64, 10_i64).should be_nil

      # Full span > 64 entries exercises binary search upper bound
      Arrow::Dataset::PositionalDeletes.deleted_range_for_row_group(deletes, 20_i64, 140_i64).should eq({10, 80})
    end

    it "loads multi-file Iceberg positional delete files (with duplicates, unsorted, outline strings, nulls)" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        del_schema = Arrow::Schema.new([
          Arrow::Field.new("file_path", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("pos", Arrow::DataType.int64, nullable: true),
        ])
        long_path = "data/partition=2026-12-23/part-00001-very-long-outline-path.parquet"
        fp_col = Arrow::Utf8ViewArray.from_nullable(
          ["a.parquet", "a.parquet", long_path, "a.parquet", long_path, nil, "a.parquet"] of String?,
          pool: pool,
        )
        pos_col = Arrow::Int64Array.from_nullable(
          [5_i64, 1_i64, 10_i64, 1_i64, 3_i64, 99_i64, nil] of Int64?,
          pool: pool,
        )
        del_batch = Arrow::RecordBatch.new(del_schema, [fp_col.as(Arrow::ColumnArray), pos_col.as(Arrow::ColumnArray)], 7)
        begin
          sz = DatasetSpecHelper.put_parquet(store, "deletes/d1.parquet", del_schema, [del_batch], pool)
          cache = Arrow::Dataset::ParquetMetaCache.new
          loaded = Arrow::Dataset::PositionalDeletes.load_parquet_delete_files(store, [{"deletes/d1.parquet", sz}], pool: pool, meta_cache: cache)
          loaded["a.parquet"].should eq([1_i64, 5_i64])
          loaded[long_path].should eq([3_i64, 10_i64])
          loaded.size.should eq(2)
          cache.size.should eq(1)
        ensure
          del_batch.release
        end
      end
    end

    it "loads single-file DuckLake positional delete files (`pos` / `row_id`) and raises for missing files" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        s1 = Arrow::Schema.new([Arrow::Field.new("pos", Arrow::DataType.int64, nullable: false)])
        s2 = Arrow::Schema.new([Arrow::Field.new("row_id", Arrow::DataType.int64, nullable: true)])
        b1 = Arrow::RecordBatch.new(s1, [Arrow::Int64Array.from_values([8_i64, 2_i64, 2_i64], pool: pool).as(Arrow::ColumnArray)], 3)
        b2 = Arrow::RecordBatch.new(s2, [Arrow::Int64Array.from_nullable([5_i64, nil, 0_i64] of Int64?, pool: pool).as(Arrow::ColumnArray)], 3)
        begin
          sz1 = DatasetSpecHelper.put_parquet(store, "del1.parquet", s1, [b1], pool)
          sz2 = DatasetSpecHelper.put_parquet(store, "del2.parquet", s2, [b2], pool)
          positions = Arrow::Dataset::PositionalDeletes.load_single_file_positions(
            store,
            [{"del1.parquet", sz1}, {"del2.parquet", sz2}],
            pool: pool,
          )
          positions.should eq([0_i64, 2_i64, 5_i64, 8_i64])

          expect_raises(Arrow::Dataset::MissingFileError, "missing.parquet") do
            Arrow::Dataset::PositionalDeletes.load_single_file_positions(store, ["del1.parquet", "missing.parquet"], pool: pool)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "applies deletes in both SelectionVector and Materialize modes (0%, partial, 100%, multi-RG offset) with zero leaks" do
      [Arrow::Dataset::DeleteMode::SelectionVector, Arrow::Dataset::DeleteMode::Materialize].each do |mode|
        DatasetSpecHelper.with_pool do |pool|
          # 0% deleted in this RG [10, 15)
          b0 = DatasetSpecHelper.make_id_val_batch([10_i64, 11_i64, 12_i64, 13_i64, 14_i64], ["a", "b", "c", "d", "e"] of String?, pool)
          r0 = Arrow::Dataset::PositionalDeletes.apply(b0, 10_i64, [0_i64, 9_i64, 15_i64], pool, mode: mode)
          r0.should_not be_nil
          r0 = r0.not_nil!
          r0.row_count.should eq(5)
          r0.selection.should be_nil
          r0.release

          # Partial deleted: positions 10, 12, 14 deleted -> keep 11, 13
          b1 = DatasetSpecHelper.make_id_val_batch([10_i64, 11_i64, 12_i64, 13_i64, 14_i64], ["a", "b", "c", "d", "e"] of String?, pool)
          r1 = Arrow::Dataset::PositionalDeletes.apply(b1, 10_i64, [2_i64, 10_i64, 12_i64, 14_i64, 20_i64], pool, mode: mode)
          r1.should_not be_nil
          r1 = r1.not_nil!
          r1.row_count.should eq(2)
          if mode.selection_vector?
            r1.selection.should_not be_nil
          else
            r1.selection.should be_nil
          end
          DatasetSpecHelper.collect_i64_column([r1], 0).should eq([11_i64, 13_i64] of Int64?)
          DatasetSpecHelper.collect_str_column([r1], 1).should eq(["b", "d"] of String?)
          r1.release

          # 100% deleted -> nil and releases original batch
          b2 = DatasetSpecHelper.make_id_val_batch([0_i64, 1_i64, 2_i64], ["x", "y", "z"] of String?, pool)
          r2 = Arrow::Dataset::PositionalDeletes.apply(b2, 0_i64, [0_i64, 1_i64, 2_i64], pool, mode: mode)
          r2.should be_nil
        end
      end
    end
  end

  describe "DirectParquetStream & ParquetScanPlan" do
    it "scans multi-file Parquet with projection, predicates, Bloom filters, metrics, and limit" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2, bloom_filter_columns: ["name"])

        b1 = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64, 3_i64, 4_i64], ["alpha", "beta", "gamma", "delta"] of String?, pool)
        b2 = DatasetSpecHelper.make_id_val_batch([5_i64, 6_i64, 7_i64, 8_i64], ["eps", "zeta", "eta", "theta"] of String?, pool)
        begin
          sz1 = DatasetSpecHelper.put_parquet(store, "f1.parquet", b1.schema, [b1], pool, opts)
          sz2 = DatasetSpecHelper.put_parquet(store, "f2.parquet", b2.schema, [b2], pool, opts)

          tasks = [
            Arrow::Dataset::ParquetFileTask.new("f1.parquet", sz1, row_count: 4_i64),
            Arrow::Dataset::ParquetFileTask.new("f2.parquet", sz2, row_count: 4_i64),
          ]
          cache = Arrow::Dataset::ParquetMetaCache.new
          bloom_cache = Arrow::Parquet::BloomFilterCache.new
          metrics = Arrow::Stats::ReadMetrics.new

          # Predicate prunes row groups with id <= 4
          plan = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: b1.schema,
            files: tasks,
            projection: [0],
            predicates: [Arrow::Predicate.gt("id", 4_i64)],
            limit: 3_i64,
            meta_cache: cache,
            bloom_cache: bloom_cache,
            metrics: metrics,
          )
          plan.file_count.should eq(2)
          plan.pruned_files.should eq(0)
          plan.schema.size.should eq(1)
          plan.schema[0].name.should eq("id")
          plan.describe.should contain("files=2")
          plan.describe.should contain("projection=[id]")
          plan.describe.should contain("limit=3")

          batches = plan.read_batches(pool: pool, parallel: false)
          begin
            DatasetSpecHelper.collect_i64_column(batches, 0).should eq([5_i64, 6_i64, 7_i64] of Int64?)
            metrics.row_groups_pruned.should eq(2_i64)
            metrics.files_read.should eq(1_i64)
            metrics.rows_read.should eq(3_i64)
            cache.size.should eq(2)
          ensure
            batches.each(&.release)
          end

          # Bloom filter pruning on string equality
          metrics2 = Arrow::Stats::ReadMetrics.new
          plan2 = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: b1.schema,
            files: tasks,
            predicates: [Arrow::Predicate.eq("name", "gamma")],
            meta_cache: cache,
            bloom_cache: bloom_cache,
            metrics: metrics2,
          )
          batches2 = plan2.read_batches(pool: pool, parallel: false)
          begin
            DatasetSpecHelper.collect_i64_column(batches2, 0).should eq([3_i64, 4_i64] of Int64?)
            metrics2.row_groups_pruned.should eq(3_i64)
          ensure
            batches2.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "supports schema evolution null-fill, column mapping, case-insensitive lookup, and Hive partition column synthesis" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        file_schema = Arrow::Schema.new([
          Arrow::Field.new("old_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("Score", Arrow::DataType.float64, nullable: true),
        ])
        fb = Arrow::RecordBatch.new(
          file_schema,
          [
            Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool).as(Arrow::ColumnArray),
            Arrow::Float64Array.from_values([1.5, 2.5, 3.5], pool: pool).as(Arrow::ColumnArray),
          ],
          3,
        )
        begin
          sz = DatasetSpecHelper.put_parquet(store, "region=us-east-very-long/p.parquet", file_schema, [fb], pool)

          full_schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
            Arrow::Field.new("evolved_note", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("evolved_dec", Arrow::DataType.decimal128(10, 2), nullable: true),
            Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("year", Arrow::DataType.int32, nullable: true),
            Arrow::Field.new("active", Arrow::DataType.boolean, nullable: true),
            Arrow::Field.new("dt", Arrow::DataType.date32, nullable: true),
            Arrow::Field.new("null_part", Arrow::DataType.int64, nullable: true),
          ])

          pvals = {
            "region"    => "us-east-very-long-partition",
            "year"      => "2026",
            "active"    => "true",
            "dt"        => "2026-01-01",
            "null_part" => nil,
          } of String => String?

          task = Arrow::Dataset::ParquetFileTask.new(
            path: "region=us-east-very-long/p.parquet",
            size: sz,
            row_count: 3_i64,
            partition_values: pvals,
            column_mapping: {"id" => "old_id"},
          )

          cache = Arrow::Dataset::ParquetMetaCache.new
          plan = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: full_schema,
            files: [task],
            meta_cache: cache,
            case_insensitive: true,
          )
          batches = plan.read_batches(pool: pool, parallel: false)
          begin
            batches.size.should eq(1)
            b = batches[0]
            b.row_count.should eq(3)
            b[0].as(Arrow::Int64Array).to_a.should eq([100_i64, 200_i64, 300_i64])
            b[1].as(Arrow::Float64Array).to_a.should eq([1.5, 2.5, 3.5])
            b[2].as(Arrow::Utf8ViewArray).to_a.should eq([nil, nil, nil])
            b[3].as(Arrow::Decimal128Array).to_a.should eq([nil, nil, nil])
            b[4].as(Arrow::Utf8ViewArray).to_a.should eq([
              "us-east-very-long-partition",
              "us-east-very-long-partition",
              "us-east-very-long-partition",
            ])
            b[5].as(Arrow::Int32Array).to_a.should eq([2026, 2026, 2026])
            b[6].as(Arrow::BooleanArray).to_a.should eq([true, true, true])
            b[7].as(Arrow::Int32Array).to_a.should eq([20454, 20454, 20454])
            b[8].as(Arrow::Int64Array).to_a.should eq([nil, nil, nil])
          ensure
            batches.each(&.release)
          end

          # Partition-only + evolved-only projection (any_present == false) uses zero-I/O fast path
          plan_synth = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: full_schema,
            files: [task],
            projection: [2, 4, 5],
            meta_cache: cache,
            case_insensitive: true,
          )
          synth_batches = plan_synth.read_batches(pool: pool, parallel: false)
          begin
            synth_batches.size.should eq(1)
            sb = synth_batches[0]
            sb.row_count.should eq(3)
            sb[0].as(Arrow::Utf8ViewArray).to_a.should eq([nil, nil, nil])
            sb[1].as(Arrow::Utf8ViewArray).to_a.should eq([
              "us-east-very-long-partition",
              "us-east-very-long-partition",
              "us-east-very-long-partition",
            ])
            sb[2].as(Arrow::Int32Array).to_a.should eq([2026, 2026, 2026])
          ensure
            synth_batches.each(&.release)
          end

          # Predicate rewriting on renamed column ("id" -> "old_id") prunes file
          plan_pruned = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: full_schema,
            files: [task],
            predicates: [Arrow::Predicate.gt("id", 500_i64)],
            meta_cache: cache,
            case_insensitive: true,
          )
          pruned_batches = plan_pruned.read_batches(pool: pool, parallel: false)
          pruned_batches.should be_empty
        ensure
          fb.release
        end
      end
    end

    it "releases all MemoryPool buffers on early close() without leaking" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2)
        b = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64], ["a", "b", "c", "d", "e", "f"] of String?, pool)
        begin
          tasks = (0...4).map do |i|
            sz = DatasetSpecHelper.put_parquet(store, "f#{i}.parquet", b.schema, [b], pool, opts)
            Arrow::Dataset::ParquetFileTask.new("f#{i}.parquet", sz, row_count: 6_i64)
          end

          plan = Arrow::Dataset::ParquetScanPlan.new(store: store, full_schema: b.schema, files: tasks)
          stream = plan.open_stream(pool: pool, parallel: false)
          first = stream.next_batch
          first.should_not be_nil
          first.not_nil!.release
          stream.close
          # Second close is idempotent
          stream.close
          stream.next_batch.should be_nil
        ensure
          b.release
        end
      end
    end

    it "never cancels caller's CancellationToken after EOF or close (sequential and parallel)" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2)
        b = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64, 3_i64, 4_i64], ["a", "b", "c", "d"] of String?, pool)
        begin
          tasks = (0...4).map do |i|
            sz = DatasetSpecHelper.put_parquet(store, "c#{i}.parquet", b.schema, [b], pool, opts)
            Arrow::Dataset::ParquetFileTask.new("c#{i}.parquet", sz, row_count: 4_i64)
          end

          [false, true].each do |use_parallel|
            [false, true].each do |preserve_order|
              token = Arrow::CancellationToken.new
              plan = Arrow::Dataset::ParquetScanPlan.new(
                store: store,
                full_schema: b.schema,
                files: tasks,
                preserve_order: preserve_order,
              )
              batches = plan.read_batches(pool: pool, cancellation: token, parallel: use_parallel)
              begin
                batches.sum(&.row_count).should eq(16)
              ensure
                batches.each(&.release)
              end
              token.cancelled?.should be_false

              # Early close also must not cancel caller's token
              stream = plan.open_stream(pool: pool, cancellation: token, parallel: use_parallel)
              first = stream.next_batch
              first.should_not be_nil
              first.not_nil!.release
              stream.close
              token.cancelled?.should be_false

              # A cancelled scan can be told from one that has no more data
              cancelled_tok = Arrow::CancellationToken.new
              cancelled_tok.cancel
              expect_raises(Arrow::CancelledError) do
                plan.read_batches(pool: pool, cancellation: cancelled_tok, parallel: use_parallel)
              end
            end
          end
        ensure
          b.release
        end
      end
    end

    it "supports deterministic preserve_order and unordered parallel scans with deletes, limit, and lazy delete_file_paths" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2)
        del_schema = Arrow::Schema.new([Arrow::Field.new("pos", Arrow::DataType.int64, nullable: false)])

        tasks = [] of Arrow::Dataset::ParquetFileTask
        schema : Arrow::Schema? = nil

        8.times do |i|
          base = (i * 4).to_i64
          b = DatasetSpecHelper.make_id_val_batch(
            [base, base + 1_i64, base + 2_i64, base + 3_i64],
            ["v#{base}", "v#{base + 1}", "v#{base + 2}", "v#{base + 3}"] of String?,
            pool,
          )
          schema ||= b.schema
          begin
            sz = DatasetSpecHelper.put_parquet(store, "data/f#{i}.parquet", b.schema, [b], pool, opts)
          ensure
            b.release
          end

          # Delete row 1 via lazy delete file on odd files, row 2 via eager deleted_positions on even files
          if i.odd?
            db = Arrow::RecordBatch.new(del_schema, [Arrow::Int64Array.from_values([1_i64], pool: pool).as(Arrow::ColumnArray)], 1)
            begin
              dsz = DatasetSpecHelper.put_parquet(store, "del/d#{i}.parquet", del_schema, [db], pool)
            ensure
              db.release
            end
            tasks << Arrow::Dataset::ParquetFileTask.new("data/f#{i}.parquet", sz, row_count: 4_i64, delete_file_paths: [{"del/d#{i}.parquet", dsz}])
          else
            tasks << Arrow::Dataset::ParquetFileTask.new("data/f#{i}.parquet", sz, row_count: 4_i64, deleted_positions: [2_i64])
          end
        end

        expected = (0...8).flat_map do |i|
          base = (i * 4).to_i64
          if i.odd?
            [base, base + 2_i64, base + 3_i64]
          else
            [base, base + 1_i64, base + 3_i64]
          end
        end.map(&.as(Int64?))

        [Arrow::Dataset::DeleteMode::SelectionVector, Arrow::Dataset::DeleteMode::Materialize].each do |mode|
          # Ordered scan preserves exact file order
          plan_ordered = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: schema.not_nil!,
            files: tasks,
            delete_mode: mode,
            preserve_order: true,
          )
          b_ord = plan_ordered.read_batches(pool: pool, parallel: true)
          begin
            DatasetSpecHelper.collect_i64_column(b_ord, 0).should eq(expected)
          ensure
            b_ord.each(&.release)
          end

          # Unordered scan yields exact same multiset of rows
          plan_unordered = Arrow::Dataset::ParquetScanPlan.new(
            store: store,
            full_schema: schema.not_nil!,
            files: tasks,
            delete_mode: mode,
            preserve_order: false,
          )
          b_unord = plan_unordered.read_batches(pool: pool, parallel: true)
          begin
            got = DatasetSpecHelper.collect_i64_column(b_unord, 0).compact.sort!
            got.should eq(expected.compact)
          ensure
            b_unord.each(&.release)
          end
        end

        {% if flag?(:execution_context) %}
          # Direct ParallelParquetStream test with limit + preserve_order + error propagation
          if pctx = Arrow::Dataset::ParallelScanContext.resolve
            pstream = Arrow::Dataset::ParallelParquetStream.spawn(
              store: store,
              full_schema: schema.not_nil!,
              out_schema: schema.not_nil!,
              files: tasks,
              limit: 7_i64,
              pool: pool,
              preserve_order: true,
              pctx: pctx,
            )
            pbatches = pstream.collect_batches
            begin
              DatasetSpecHelper.collect_i64_column(pbatches, 0).should eq(expected[0, 7])
            ensure
              pbatches.each(&.release)
            end

            # Error propagation on missing file does not deadlock or leak
            bad_tasks = [tasks[0], Arrow::Dataset::ParquetFileTask.new("data/does_not_exist.parquet", 100_i64)]
            err_stream = Arrow::Dataset::ParallelParquetStream.spawn(
              store: store,
              full_schema: schema.not_nil!,
              out_schema: schema.not_nil!,
              files: bad_tasks,
              pool: pool,
              preserve_order: true,
              pctx: pctx,
            )
            expect_raises(::ObjectStore::NotFoundError) do
              bs = err_stream.collect_batches
              bs.each(&.release)
            end
          end
        {% end %}
      end
    end
  end

  describe "FileDataset, ParquetDataset, and uniform Table / WritableTable interfaces" do
    it "scans FileDataset and ParquetDataset interchangeably via Arrow::Dataset::Table" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        b1 = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64], ["a", "b"] of String?, pool)
        b2 = DatasetSpecHelper.make_id_val_batch([3_i64, 4_i64], ["c", "d"] of String?, pool)
        begin
          DatasetSpecHelper.put_parquet(store, "tbl/part-1.parquet", b1.schema, [b1], pool)
          DatasetSpecHelper.put_parquet(store, "tbl/part-2.parquet", b2.schema, [b2], pool)
          store.put("tbl/README.txt", "ignore me".to_slice)

          file_ds = Arrow::Dataset::FileDataset.from_prefix(store, "tbl/", Arrow::Parquet::Format.new)
          pq_ds = Arrow::Dataset::ParquetDataset.from_prefix(store, "tbl/", preserve_order: true)

          tables : Array(Arrow::Dataset::Table) = [file_ds.as(Arrow::Dataset::Table), pq_ds.as(Arrow::Dataset::Table)]
          tables.each do |tbl|
            tbl.schema.size.should eq(2)
            plan = tbl.plan_scan(projection: [0], limit: 3_i64)
            plan.file_count.should eq(2)
            plan.pruned_files.should eq(0)
            plan.schema.size.should eq(1)
            plan.describe.should contain("files=2")

            batches = plan.read_batches(pool: pool)
            begin
              DatasetSpecHelper.collect_i64_column(batches, 0).should eq([1_i64, 2_i64, 3_i64] of Int64?)
            ensure
              batches.each(&.release)
            end

            # Table#read_batches shortcut
            all = tbl.read_batches(pool: pool)
            begin
              DatasetSpecHelper.collect_i64_column(all, 0).should eq([1_i64, 2_i64, 3_i64, 4_i64] of Int64?)
              DatasetSpecHelper.collect_str_column(all, 1).should eq(["a", "b", "c", "d"] of String?)
            ensure
              all.each(&.release)
            end
          end

          # ParquetDataset partition pruning
          part_schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
          ])
          part_tasks = [
            Arrow::Dataset::ParquetFileTask.new(
              "tbl/part-1.parquet",
              store.head_size("tbl/part-1.parquet"),
              row_count: 2_i64,
              partition_values: {"region" => "us"} of String => String?,
            ),
            Arrow::Dataset::ParquetFileTask.new(
              "tbl/part-2.parquet",
              store.head_size("tbl/part-2.parquet"),
              row_count: 2_i64,
              partition_values: {"region" => "eu"} of String => String?,
            ),
          ]
          part_metrics = Arrow::Stats::ReadMetrics.new
          part_ds = Arrow::Dataset::ParquetDataset.new(store, part_tasks, schema: part_schema, metrics: part_metrics)
          pplan = part_ds.plan_scan(predicates: [Arrow::Predicate.eq("region", "eu")])
          pplan.file_count.should eq(1)
          pplan.pruned_files.should eq(1)
          part_metrics.files_pruned.should eq(1_i64)

          pbatches = pplan.read_batches(pool: pool)
          begin
            DatasetSpecHelper.collect_i64_column(pbatches, 0).should eq([3_i64, 4_i64] of Int64?)
            DatasetSpecHelper.collect_str_column(pbatches, 2).should eq(["eu", "eu"] of String?)
          ensure
            pbatches.each(&.release)
          end

          # WritableTable interface check
          wt : Arrow::Dataset::WritableTable = InMemoryWritableTable.new(b1.schema)
          wt.append([b1], pool: pool).should eq(2_i64)
          wt.append([b2], pool: pool).should eq(2_i64)
          wbatches = wt.read_batches(pool: pool)
          begin
            DatasetSpecHelper.collect_i64_column(wbatches, 0).compact.sort!.should eq([1_i64, 2_i64, 3_i64, 4_i64])
          ensure
            wbatches.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "handles empty plans, limit 0, 100%-deleted row groups, and LocalObjectStore narrow & wide scans" do
      DatasetSpecHelper.with_pool do |pool|
        DatasetSpecHelper.with_temp_dir do |dir|
          local = ::ObjectStore::LocalObjectStore.new(dir)
          wide_schema = Arrow::Schema.new([
            Arrow::Field.new("c0", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("c1", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("c2", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("c3", Arrow::DataType.int64, nullable: false),
          ])
          opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2)
          b = Arrow::RecordBatch.new(
            wide_schema,
            [
              Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool).as(Arrow::ColumnArray),
              Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64], pool: pool).as(Arrow::ColumnArray),
              Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64, 400_i64], pool: pool).as(Arrow::ColumnArray),
              Arrow::Int64Array.from_values([1000_i64, 2000_i64, 3000_i64, 4000_i64], pool: pool).as(Arrow::ColumnArray),
            ],
            4,
          )
          begin
            sz = DatasetSpecHelper.put_parquet(local, "wide.parquet", wide_schema, [b], pool, opts)

            # Empty plan and limit 0 return EmptyBatchStream with projected schema
            empty_plan = Arrow::Dataset::ParquetScanPlan.new(local, wide_schema, [] of Arrow::Dataset::ParquetFileTask, projection: [1, 3])
            es = empty_plan.open_stream(pool: pool)
            es.should be_a(Arrow::EmptyBatchStream)
            es.schema.fields.map(&.name).should eq(["c1", "c3"])
            es.collect_batches.should be_empty

            zero_plan = Arrow::Dataset::ParquetScanPlan.new(local, wide_schema, [Arrow::Dataset::ParquetFileTask.new("wide.parquet", sz)], limit: 0_i64)
            zs = zero_plan.open_stream(pool: pool)
            zs.should be_a(Arrow::EmptyBatchStream)
            zs.collect_batches.should be_empty

            # Narrow projection (1 of 4 cols -> streaming IO path on LocalObjectStore) + 100%-deleted first RG [0, 1]
            del_task = Arrow::Dataset::ParquetFileTask.new("wide.parquet", sz, row_count: 4_i64, deleted_positions: [0_i64, 1_i64])
            narrow_plan = Arrow::Dataset::ParquetScanPlan.new(local, wide_schema, [del_task], projection: [0])
            nb = narrow_plan.read_batches(pool: pool, parallel: false)
            begin
              DatasetSpecHelper.collect_i64_column(nb, 0).should eq([3_i64, 4_i64] of Int64?)
            ensure
              nb.each(&.release)
            end

            # Wide scan on LocalObjectStore via FileDataset & ParquetDataset
            fds = Arrow::Dataset::FileDataset.from_prefix(local, "", Arrow::Parquet::Format.new)
            pds = Arrow::Dataset::ParquetDataset.from_prefix(local, "")
            [fds.as(Arrow::Dataset::Table), pds.as(Arrow::Dataset::Table)].each do |t|
              bs = t.read_batches(pool: pool)
              begin
                DatasetSpecHelper.collect_i64_column(bs, 0).should eq([1_i64, 2_i64, 3_i64, 4_i64] of Int64?)
              ensure
                bs.each(&.release)
              end
            end
          ensure
            b.release
          end
        end
      end
    end

    it "synthesizes null and partition columns across all supported Arrow types with zero leaks" do
      DatasetSpecHelper.with_pool do |pool|
        fields = [
          Arrow::Field.new("c_null", Arrow::DataType.null, nullable: true),
          Arrow::Field.new("c_bool", Arrow::DataType.boolean, nullable: true),
          Arrow::Field.new("c_i8", Arrow::DataType.int8, nullable: true),
          Arrow::Field.new("c_i16", Arrow::DataType.int16, nullable: true),
          Arrow::Field.new("c_i32", Arrow::DataType.int32, nullable: true),
          Arrow::Field.new("c_i64", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("c_u8", Arrow::DataType.uint8, nullable: true),
          Arrow::Field.new("c_u16", Arrow::DataType.uint16, nullable: true),
          Arrow::Field.new("c_u32", Arrow::DataType.uint32, nullable: true),
          Arrow::Field.new("c_u64", Arrow::DataType.uint64, nullable: true),
          Arrow::Field.new("c_f32", Arrow::DataType.float32, nullable: true),
          Arrow::Field.new("c_f64", Arrow::DataType.float64, nullable: true),
          Arrow::Field.new("c_date", Arrow::DataType.date32, nullable: true),
          Arrow::Field.new("c_ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond), nullable: true),
          Arrow::Field.new("c_dur", Arrow::DataType.duration(Arrow::TimeUnit::Millisecond), nullable: true),
          Arrow::Field.new("c_dec", Arrow::DataType.decimal128(12, 2), nullable: true),
          Arrow::Field.new("c_str_in", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("c_str_out", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("c_bin_in", Arrow::DataType.binary_view, nullable: true),
          Arrow::Field.new("c_bin_out", Arrow::DataType.binary_view, nullable: true),
        ]
        schema = Arrow::Schema.new(fields)

        nb = Arrow::Dataset::ParquetScanHelpers.build_null_batch(schema, 4, pool)
        begin
          nb.row_count.should eq(4)
          nb.columns.each { |c| c.null_count.should eq(4) }
        ensure
          nb.release
        end

        pvals = {
          "c_null"    => nil,
          "c_bool"    => "true",
          "c_i8"      => "-5",
          "c_i16"     => "123",
          "c_i32"     => "4567",
          "c_i64"     => "890123456789",
          "c_u8"      => "250",
          "c_u16"     => "60000",
          "c_u32"     => "4000000000",
          "c_u64"     => "9000000000000",
          "c_f32"     => "1.25",
          "c_f64"     => "3.5",
          "c_date"    => "2026-01-01",
          "c_ts"      => "1700000000000000",
          "c_dur"     => "5000",
          "c_dec"     => "123.45",
          "c_str_in"  => "short",
          "c_str_out" => "this-string-exceeds-twelve-bytes",
          "c_bin_in"  => "abc",
          "c_bin_out" => "binary-payload-longer-than-12-bytes",
        } of String => String?

        pb = Arrow::Dataset::ParquetScanHelpers.build_null_batch(schema, 3, pool, partition_values: pvals)
        begin
          pb.row_count.should eq(3)
          pb[0].null_count.should eq(3)
          pb[1].as(Arrow::BooleanArray).to_a.should eq([true, true, true])
          pb[2].as(Arrow::Int8Array).to_a.should eq([-5_i8, -5_i8, -5_i8])
          pb[3].as(Arrow::Int16Array).to_a.should eq([123_i16, 123_i16, 123_i16])
          pb[4].as(Arrow::Int32Array).to_a.should eq([4567, 4567, 4567])
          pb[5].as(Arrow::Int64Array).to_a.should eq([890_123_456_789_i64, 890_123_456_789_i64, 890_123_456_789_i64])
          pb[6].as(Arrow::UInt8Array).to_a.should eq([250_u8, 250_u8, 250_u8])
          pb[7].as(Arrow::UInt16Array).to_a.should eq([60_000_u16, 60_000_u16, 60_000_u16])
          pb[8].as(Arrow::UInt32Array).to_a.should eq([4_000_000_000_u32, 4_000_000_000_u32, 4_000_000_000_u32])
          pb[9].as(Arrow::UInt64Array).to_a.should eq([9_000_000_000_000_u64, 9_000_000_000_000_u64, 9_000_000_000_000_u64])
          pb[10].as(Arrow::Float32Array).to_a.should eq([1.25_f32, 1.25_f32, 1.25_f32])
          pb[11].as(Arrow::Float64Array).to_a.should eq([3.5, 3.5, 3.5])
          pb[12].as(Arrow::Int32Array).to_a.should eq([20454, 20454, 20454])
          pb[13].as(Arrow::Int64Array).to_a.should eq([1_700_000_000_000_000_i64, 1_700_000_000_000_000_i64, 1_700_000_000_000_000_i64])
          pb[14].as(Arrow::Int64Array).to_a.should eq([5000_i64, 5000_i64, 5000_i64])
          pb[15].as(Arrow::Decimal128Array).to_a.should eq([12345_i128, 12345_i128, 12345_i128])
          pb[16].as(Arrow::Utf8ViewArray).to_a.should eq(["short", "short", "short"])
          pb[17].as(Arrow::Utf8ViewArray).to_a.should eq([
            "this-string-exceeds-twelve-bytes",
            "this-string-exceeds-twelve-bytes",
            "this-string-exceeds-twelve-bytes",
          ])
          pb[18].as(Arrow::BinaryViewArray).to_a.should eq(["abc".to_slice, "abc".to_slice, "abc".to_slice])
          pb[19].as(Arrow::BinaryViewArray).to_a.should eq([
            "binary-payload-longer-than-12-bytes".to_slice,
            "binary-payload-longer-than-12-bytes".to_slice,
            "binary-payload-longer-than-12-bytes".to_slice,
          ])
        ensure
          pb.release
        end
      end
    end

    it "drains parallel worker channels cleanly on early close across 16 files with zero leaks" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2)
        b = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64, 7_i64, 8_i64], ["a", "b", "c", "d", "e", "f", "g", "h"] of String?, pool)
        begin
          tasks = (0...16).map do |i|
            sz = DatasetSpecHelper.put_parquet(store, "many/f#{i}.parquet", b.schema, [b], pool, opts)
            Arrow::Dataset::ParquetFileTask.new("many/f#{i}.parquet", sz, row_count: 8_i64)
          end

          [false, true].each do |preserve_order|
            plan = Arrow::Dataset::ParquetScanPlan.new(store, b.schema, tasks, preserve_order: preserve_order)
            stream = plan.open_stream(pool: pool, parallel: true)
            first = stream.next_batch
            first.should_not be_nil
            first.not_nil!.release
            stream.close
            stream.next_batch.should be_nil
          end
        ensure
          b.release
        end
      end
    end
  end
end

describe "Decimal columns" do
  it "scans and prunes decimals, and rejects files whose scale differs from the table" do
    DatasetSpecHelper.with_pool do |pool|
      money = ->(precision : Int32, scale : Int32) do
        Arrow::Schema.new([Arrow::Field.new("price", Arrow::DataType.decimal128(precision, scale), nullable: true)])
      end
      store = ::ObjectStore::MemoryObjectStore.new
      column = Arrow::Decimal128Array.from_nullable([1050_i128, nil, -25_i128], 15, 2, pool: pool)
      batch = Arrow::RecordBatch.new(money.call(15, 2), [column] of Arrow::ColumnArray)
      size = DatasetSpecHelper.put_parquet(store, "d.parquet", batch.schema, [batch], pool)
      batch.release
      files = [Arrow::Dataset::ParquetFileTask.new(path: "d.parquet", size: size, row_count: 3_i64)]
      scan = ->(schema : Arrow::Schema, predicates : Array(Arrow::Predicate)) do
        values = [] of Int128?
        plan = Arrow::Dataset::ParquetScanPlan.new(store: store, full_schema: schema, files: files, predicates: predicates)
        stream = plan.open_stream(pool: pool, parallel: false)
        begin
          while b = stream.next_batch
            values.concat(b[0].as(Arrow::Decimal128Array).to_a)
            b.release
          end
        ensure
          stream.close
        end
        values
      end

      none = [] of Arrow::Predicate
      scan.call(money.call(15, 2), none).should eq([1050_i128, nil, -25_i128])
      scan.call(money.call(18, 2), none).should eq([1050_i128, nil, -25_i128])
      scan.call(money.call(15, 2), [Arrow::Predicate.gt("price", 2000_i128)]).should be_empty
      expect_raises(Arrow::SchemaError, /decimal scales must match/) { scan.call(money.call(15, 3), none) }
    end
  end
end
