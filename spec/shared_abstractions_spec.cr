require "./spec_helper"

private class SampleConflictError < Exception
  include Arrow::Dataset::ConflictError
end

private class SampleNotFoundError < Exception
  include Arrow::Dataset::NotFoundError
end

private class SampleAlreadyExistsError < Exception
  include Arrow::Dataset::AlreadyExistsError
end

private class FailingMidStream
  include Arrow::BatchStream

  getter schema : Arrow::Schema
  getter? closed : Bool = false
  @emitted : Bool = false
  @pool : Arrow::MemoryPool

  def initialize(@schema : Arrow::Schema, @pool : Arrow::MemoryPool)
  end

  def next_batch : Arrow::RecordBatch?
    unless @emitted
      @emitted = true
      return DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64], ["a", "b"] of String?, @pool)
    end
    raise "stream exploded"
  end

  def close : Nil
    @closed = true
  end
end

private class MockAppendableTable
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
    sz = Arrow::Dataset::ParquetIO.write_batches(@store, path, @schema, batches, pool: pool)
    rows = batches.sum(&.row_count.to_i64)
    @files << Arrow::Dataset::ParquetFileTask.new(path: path, size: sz, row_count: rows)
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

private class MockVersionedTable
  include Arrow::Dataset::VersionedTable

  getter schema : Arrow::Schema
  getter current_snapshot_id : Int64?
  getter pinned_snapshot_id : Int64?
  getter refresh_count : Int32 = 0
  @history : Array(Arrow::Dataset::SnapshotInfo)

  def initialize(
    @schema : Arrow::Schema,
    @history : Array(Arrow::Dataset::SnapshotInfo),
    @pinned_snapshot_id : Int64? = nil,
  )
    @current_snapshot_id = @pinned_snapshot_id || @history.last?.try(&.id)
  end

  def at_snapshot(snapshot_id : Int64) : self
    MockVersionedTable.new(@schema, @history, pinned_snapshot_id: snapshot_id)
  end

  def as_of(timestamp_ms : Int64) : self
    snap = @history.select { |s| (ts = s.timestamp_ms) && ts <= timestamp_ms }.last? ||
           raise SampleNotFoundError.new("No snapshot at #{timestamp_ms}")
    at_snapshot(snap.id)
  end

  def snapshot_history : Array(Arrow::Dataset::SnapshotInfo)
    @history.dup
  end

  def refresh : Nil
    @refresh_count += 1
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
      store: ::ObjectStore::MemoryObjectStore.new,
      full_schema: @schema,
      files: [] of Arrow::Dataset::ParquetFileTask,
      projection: resolve_projection(projection, columns),
      predicates: predicates,
      limit: limit,
      metrics: metrics,
      bloom_cache: bloom_cache,
    )
  end
end

private class MockCatalog
  include Arrow::Dataset::Catalog

  @tables = Hash({Array(String), String}, Arrow::Dataset::Table).new

  def register(ns : Array(String), name : String, table : Arrow::Dataset::Table) : Nil
    @tables[{ns, name}] = table
  end

  def list_namespaces : Array(Array(String))
    @tables.keys.map(&.[0]).uniq
  end

  def list_tables(namespace : Array(String)) : Array(String)
    @tables.keys.select { |k| k[0] == namespace }.map(&.[1])
  end

  def table_exists?(namespace : Array(String), name : String) : Bool
    @tables.has_key?({namespace, name})
  end

  def open_table(namespace : Array(String), name : String) : Arrow::Dataset::Table
    @tables[{namespace, name}]? || raise SampleNotFoundError.new("Missing table #{name}")
  end

  def drop_table(namespace : Array(String), name : String) : Nil
    @tables.delete({namespace, name}) || raise SampleNotFoundError.new("Missing table #{name}")
  end
end

describe "Arrow::Dataset shared lakehouse abstractions" do
  describe "Error marker modules & OCC.retry" do
    it "allows uniformly rescuing format-specific exceptions via Arrow::Dataset markers" do
      caught_conflict = false
      begin
        raise SampleConflictError.new("version clash")
      rescue Arrow::Dataset::ConflictError
        caught_conflict = true
      end
      caught_conflict.should be_true

      caught_not_found = false
      begin
        raise SampleNotFoundError.new("missing")
      rescue Arrow::Dataset::NotFoundError
        caught_not_found = true
      end
      caught_not_found.should be_true

      caught_exists = false
      begin
        raise SampleAlreadyExistsError.new("duplicate")
      rescue Arrow::Dataset::AlreadyExistsError
        caught_exists = true
      end
      caught_exists.should be_true
    end

    it "retries on ConflictError up to max_retries and propagates non-conflict errors immediately" do
      seen = [] of Int32
      result = Arrow::Dataset::OCC.retry(max_retries: 4, base_delay: Time::Span.zero) do |attempt|
        seen << attempt
        raise SampleConflictError.new("clash #{attempt}") if attempt < 2
        "committed-at-#{attempt}"
      end
      result.should eq("committed-at-2")
      seen.should eq([0, 1, 2])

      # Exhausting max_retries re-raises ConflictError
      attempts = 0
      expect_raises(SampleConflictError, "clash 3") do
        Arrow::Dataset::OCC.retry(max_retries: 3, base_delay: 10.microseconds) do |attempt|
          attempts += 1
          raise SampleConflictError.new("clash #{attempt}")
        end
      end
      attempts.should eq(4)

      # Non-conflict errors are not retried
      non_conflict_attempts = 0
      expect_raises(SampleNotFoundError) do
        Arrow::Dataset::OCC.retry(max_retries: 5, base_delay: Time::Span.zero) do |_attempt|
          non_conflict_attempts += 1
          raise SampleNotFoundError.new("nope")
        end
      end
      non_conflict_attempts.should eq(1)
    end
  end

  describe "Enhanced interfaces (Table#columns:, WritableTable#append_stream, VersionedTable, Catalog, SchemaEvolution)" do
    it "supports named columns: projection, per-call metrics/bloom_cache, and WritableTable#append_stream with zero leaks" do
      DatasetSpecHelper.with_pool do |pool|
        b1 = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64, 3_i64], ["a", "b", "c"] of String?, pool)
        b2 = DatasetSpecHelper.make_id_val_batch([4_i64, 5_i64], ["d", "e"] of String?, pool)
        begin
          wt = MockAppendableTable.new(b1.schema)
          wt.append([b1, b2], pool: pool).should eq(5_i64)

          # Named columns projection (reordered)
          call_metrics = Arrow::Stats::ReadMetrics.new
          call_bloom = Arrow::Stats::BloomFilterCache.new
          batches = wt.read_batches(columns: ["name", "id"], pool: pool, metrics: call_metrics, bloom_cache: call_bloom)
          begin
            batches.size.should eq(1)
            batches[0].schema.column_names.should eq(["name", "id"])
            DatasetSpecHelper.collect_str_column(batches, 0).should eq(["a", "b", "c", "d", "e"] of String?)
            DatasetSpecHelper.collect_i64_column(batches, 1).should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64] of Int64?)
            call_metrics.rows_read.should eq(5_i64)
            call_metrics.files_read.should eq(1_i64)
          ensure
            batches.each(&.release)
          end

          # Specifying both projection and columns raises ArgumentError
          expect_raises(ArgumentError) do
            wt.plan_scan(projection: [0], columns: ["id"])
          end

          # Unknown column raises Arrow::SchemaError
          expect_raises(Arrow::SchemaError) do
            wt.plan_scan(columns: ["nonexistent"])
          end

          # WritableTable#append_stream roundtrip and zero leaks
          dest = MockAppendableTable.new(b1.schema)
          appended = dest.append_stream(wt.scan(pool: pool), pool: pool)
          appended.should eq(5_i64)
          dest_batches = dest.read_batches(columns: ["id"], pool: pool)
          begin
            DatasetSpecHelper.collect_i64_column(dest_batches, 0).should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64] of Int64?)
          ensure
            dest_batches.each(&.release)
          end

          # Empty stream returns 0
          dest.append_stream(Arrow::EmptyBatchStream.new(b1.schema), pool: pool).should eq(0_i64)

          # Failing mid-stream releases already-collected batches and closes stream with zero leaks
          failing = FailingMidStream.new(b1.schema, pool)
          expect_raises(Exception, "stream exploded") do
            dest.append_stream(failing, pool: pool)
          end
          failing.closed?.should be_true
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "supports VersionedTable, SnapshotInfo, and Catalog interfaces" do
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
      history = [
        Arrow::Dataset::SnapshotInfo.new(1_i64, timestamp_ms: 1000_i64, parent_id: nil, operation: "create"),
        Arrow::Dataset::SnapshotInfo.new(2_i64, timestamp_ms: 2000_i64, parent_id: 1_i64, operation: "append"),
      ]
      vt : Arrow::Dataset::VersionedTable = MockVersionedTable.new(schema, history)
      vt.pinned?.should be_false
      vt.current_snapshot_id.should eq(2_i64)
      vt.snapshot_history.size.should eq(2)
      vt.snapshot_history[1].parent_id.should eq(1_i64)
      vt.snapshot_history[1].operation.should eq("append")

      pinned = vt.at_snapshot(1_i64)
      pinned.pinned?.should be_true
      pinned.pinned_snapshot_id.should eq(1_i64)

      as_of_tbl = vt.as_of(1500_i64)
      as_of_tbl.pinned?.should be_true
      as_of_tbl.pinned_snapshot_id.should eq(1_i64)

      vt.refresh

      cat = MockCatalog.new
      cat.register(["db", "main"], "events", vt)
      c : Arrow::Dataset::Catalog = cat
      c.list_namespaces.should eq([["db", "main"]])
      c.list_tables(["db", "main"]).should eq(["events"])
      c.table_exists?(["db", "main"], "events").should be_true
      c.open_table(["db", "main"], "events").schema.should eq(schema)
      c.drop_table(["db", "main"], "events")
      c.table_exists?(["db", "main"], "events").should be_false
    end

    it "validates SchemaEvolution.can_widen? rules accurately" do
      se = Arrow::Dataset::SchemaEvolution

      # Exact equality
      se.can_widen?(Arrow::DataType.int32, Arrow::DataType.int32).should be_true
      se.can_widen?(Arrow::DataType.utf8_view, Arrow::DataType.utf8_view).should be_true
      se.can_widen?(Arrow::DataType.decimal128(10, 2), Arrow::DataType.decimal128(10, 2)).should be_true

      # Signed integer widening
      se.can_widen?(Arrow::DataType.int8, Arrow::DataType.int16).should be_true
      se.can_widen?(Arrow::DataType.int8, Arrow::DataType.int32).should be_true
      se.can_widen?(Arrow::DataType.int8, Arrow::DataType.int64).should be_true
      se.can_widen?(Arrow::DataType.int16, Arrow::DataType.int32).should be_true
      se.can_widen?(Arrow::DataType.int16, Arrow::DataType.int64).should be_true
      se.can_widen?(Arrow::DataType.int32, Arrow::DataType.int64).should be_true
      se.can_widen?(Arrow::DataType.int64, Arrow::DataType.int32).should be_false
      se.can_widen?(Arrow::DataType.int32, Arrow::DataType.int16).should be_false
      se.can_widen?(Arrow::DataType.int16, Arrow::DataType.int8).should be_false
      se.can_widen?(Arrow::DataType.int32, Arrow::DataType.uint64).should be_false

      # Unsigned integer widening
      se.can_widen?(Arrow::DataType.uint8, Arrow::DataType.uint16).should be_true
      se.can_widen?(Arrow::DataType.uint8, Arrow::DataType.uint32).should be_true
      se.can_widen?(Arrow::DataType.uint8, Arrow::DataType.uint64).should be_true
      se.can_widen?(Arrow::DataType.uint16, Arrow::DataType.uint32).should be_true
      se.can_widen?(Arrow::DataType.uint16, Arrow::DataType.uint64).should be_true
      se.can_widen?(Arrow::DataType.uint32, Arrow::DataType.uint64).should be_true
      se.can_widen?(Arrow::DataType.uint64, Arrow::DataType.uint32).should be_false
      se.can_widen?(Arrow::DataType.uint32, Arrow::DataType.int64).should be_false

      # Float widening
      se.can_widen?(Arrow::DataType.float32, Arrow::DataType.float64).should be_true
      se.can_widen?(Arrow::DataType.float64, Arrow::DataType.float32).should be_false
      se.can_widen?(Arrow::DataType.int32, Arrow::DataType.float64).should be_true
      se.can_widen?(Arrow::DataType.int64, Arrow::DataType.float64).should be_false

      # Decimal128 precision widening at same scale
      se.can_widen?(Arrow::DataType.decimal128(10, 2), Arrow::DataType.decimal128(18, 2)).should be_true
      se.can_widen?(Arrow::DataType.decimal128(18, 2), Arrow::DataType.decimal128(10, 2)).should be_false
      se.can_widen?(Arrow::DataType.decimal128(10, 2), Arrow::DataType.decimal128(18, 3)).should be_true
      se.can_widen?(Arrow::DataType.decimal128(10, 2), Arrow::DataType.decimal128(10, 3)).should be_false
      se.can_widen?(Arrow::DataType.decimal128(10, 2), Arrow::DataType.decimal128(18, 1)).should be_false

      # Date32 -> Timestamp
      se.can_widen?(Arrow::DataType.date32, Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)).should be_true
      se.can_widen?(Arrow::DataType.date32, Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC")).should be_true
      se.can_widen?(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond), Arrow::DataType.date32).should be_false
    end
  end

  describe "FastParquetIO.read_small_file_into, ParquetIO, and StorePaths" do
    it "reads small files into reusable buffers across MemoryObjectStore and LocalObjectStore" do
      mem = ::ObjectStore::MemoryObjectStore.new
      mem.put("log/00.json", "{\"a\":1}".to_slice)
      buf = Bytes.empty
      slice, buf2 = Arrow::Dataset::FastParquetIO.read_small_file_into(mem, "log/00.json", buf)
      String.new(slice).should eq("{\"a\":1}")
      buf2.size.should eq(0)

      DatasetSpecHelper.with_temp_dir do |dir|
        local = ::ObjectStore::LocalObjectStore.new(dir)
        local.put("small.json", "hello-world".to_slice)
        local.put("empty.json", Bytes.empty)
        big_payload = "x" * 20_000
        local.put("bigger.json", big_payload.to_slice)

        reusable = Bytes.empty
        s1, reusable = Arrow::Dataset::FastParquetIO.read_small_file_into(local, "small.json", reusable)
        String.new(s1).should eq("hello-world")
        reusable.size.should be >= 8192

        s_empty, reusable = Arrow::Dataset::FastParquetIO.read_small_file_into(local, "empty.json", reusable)
        s_empty.size.should eq(0)

        s2, reusable = Arrow::Dataset::FastParquetIO.read_small_file_into(local, "bigger.json", reusable)
        String.new(s2).should eq(big_payload)
        reusable.size.should be >= 20_000

        expect_raises(::ObjectStore::NotFoundError) do
          Arrow::Dataset::FastParquetIO.read_small_file_into(local, "missing.json", reusable)
        end
      end
    end

    it "writes Parquet batches and collects TableStats via ParquetIO with zero leaks" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        b1 = DatasetSpecHelper.make_id_val_batch([10_i64, 20_i64], ["alpha", nil] of String?, pool)
        b2 = DatasetSpecHelper.make_id_val_batch([5_i64, 30_i64], ["zeta", "beta"] of String?, pool)
        begin
          sz, stats = Arrow::Dataset::ParquetIO.write_batches_with_stats(
            store,
            "data/part-0.parquet",
            b1.schema,
            [b1, b2],
            pool: pool,
          )
          sz.should eq(store.head_size("data/part-0.parquet"))
          stats.row_count.should eq(4_i64)
          stats.columns["id"].min.should eq(5_i64)
          stats.columns["id"].max.should eq(30_i64)
          stats.columns["id"].null_count.should eq(0_i64)
          stats.columns["name"].min.should eq("alpha")
          stats.columns["name"].max.should eq("zeta")
          stats.columns["name"].null_count.should eq(1_i64)

          ds = Arrow::Dataset::ParquetDataset.from_paths(store, ["data/part-0.parquet"])
          read = ds.read_batches(pool: pool)
          begin
            DatasetSpecHelper.collect_i64_column(read, 0).should eq([10_i64, 20_i64, 5_i64, 30_i64] of Int64?)
            DatasetSpecHelper.collect_str_column(read, 1).should eq(["alpha", nil, "zeta", "beta"] of String?)
          ensure
            read.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "normalizes paths and Hive partition prefixes via StorePaths" do
      sp = Arrow::Dataset::StorePaths
      sp.resolve("", "data/a.parquet").should eq("data/a.parquet")
      sp.resolve("/", "/data/a.parquet").should eq("data/a.parquet")
      sp.resolve("tbl/", "/data/a.parquet").should eq("tbl/data/a.parquet")
      # Not the same as "data/a.parquet", as a directory may have one of its own name in it.
      sp.resolve("tbl", "tbl/data/a.parquet").should eq("tbl/tbl/data/a.parquet")
      sp.resolve("/tbl/", "/tbl/data/a.parquet").should eq("/tbl/data/a.parquet")
      sp.resolve("/tbl/", "data/a.parquet").should eq("/tbl/data/a.parquet")
      sp.resolve("tbl", "tbl").should eq("tbl/tbl")
      sp.resolve("/tbl", "/tbl2/a.parquet").should eq("/tbl/tbl2/a.parquet")
      sp.resolve("tbl", "").should eq("tbl")
      sp.resolve("tbl", "tbl2/a.parquet").should eq("tbl/tbl2/a.parquet")

      sp.join("warehouse/", "/db/", "", "tbl", "/data/f.parquet").should eq("warehouse/db/tbl/data/f.parquet")
      sp.join("", "/").should eq("")
      sp.join("/", "tbl").should eq("tbl")
      sp.join("//data/lake/", "/db/", "f.parquet").should eq("/data/lake/db/f.parquet")
      sp.join("", "/db").should eq("db")

      sp.hive_partition_prefix({} of String => String).should eq("")
      sp.hive_partition_prefix({"region" => "us", "year" => "2026"}).should eq("region=us/year=2026/")
      sp.hive_partition_prefix({"region" => nil, "day" => "01"} of String => String?).should eq(
        "region=__HIVE_DEFAULT_PARTITION__/day=01/",
      )
    end
  end

  describe "PositionalDeletes writer" do
    it "writes deduplicated, sorted multi-file and single-file positional deletes and roundtrips with zero leaks" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        deletes = {
          "data/f1.parquet"    => [5_i64, 1_i64, 5_i64, 3_i64, 1_i64],
          "data/f2.parquet"    => [10_i64, 2_i64],
          "data/empty.parquet" => [] of Int64,
        }
        written_bytes, del_count = Arrow::Dataset::PositionalDeletes.write_parquet_delete_file(
          store,
          "deletes/pos-001.parquet",
          deletes,
          pool: pool,
        )
        written_bytes.should eq(store.head_size("deletes/pos-001.parquet"))
        del_count.should eq(5_i64)

        loaded = Arrow::Dataset::PositionalDeletes.load_parquet_delete_files(
          store,
          [{"deletes/pos-001.parquet", written_bytes}],
          pool: pool,
        )
        loaded["data/f1.parquet"].should eq([1_i64, 3_i64, 5_i64])
        loaded["data/f2.parquet"].should eq([2_i64, 10_i64])
        loaded.has_key?("data/empty.parquet").should be_false

        # Single-file convenience writer
        sz2, cnt2 = Arrow::Dataset::PositionalDeletes.write_single_file_deletes(
          store,
          "deletes/single.parquet",
          "data/f1.parquet",
          [9_i64, 4_i64, 4_i64, 0_i64],
          pool: pool,
        )
        sz2.should be > 0_i64
        cnt2.should eq(3_i64)
        single = Arrow::Dataset::PositionalDeletes.load_single_file_positions(
          store,
          [{"deletes/single.parquet", sz2}],
          pool: pool,
        )
        single.should eq([0_i64, 4_i64, 9_i64])

        # Empty deletes raise ArgumentError
        expect_raises(ArgumentError) do
          Arrow::Dataset::PositionalDeletes.write_parquet_delete_file(
            store,
            "deletes/empty.parquet",
            {"data/f1.parquet" => [] of Int64},
            pool: pool,
          )
        end
      end
    end
  end

  describe "FastJson primitives" do
    it "handles whitespace, keys, escaped & unicode strings, ints, floats, bools, string maps, skipping, and section lookups" do
      fj = Arrow::Dataset::FastJson

      # skip_ws & match_key? & read_key_span
      ws_s = "  \t\r\n\"hello\"".to_slice
      p0 = fj.skip_ws(ws_s.to_unsafe, 0, ws_s.size)
      p0.should eq(5)
      kspan = fj.read_key_span(ws_s.to_unsafe, p0, ws_s.size)
      kspan.should eq({6, 5, 12})
      fj.match_key?(ws_s.to_unsafe, 6, 5, "hello").should be_true
      fj.match_key?(ws_s.to_unsafe, 6, 5, "world").should be_false

      esc_key = "\"a\\\"b\"".to_slice
      fj.read_key_span(esc_key.to_unsafe, 0, esc_key.size).should be_nil

      # read_string (plain, chunked escapes, \uXXXX + surrogate pair)
      s_plain = "\"simple_value\"".to_slice
      fj.read_string(s_plain.to_unsafe, 0, s_plain.size).should eq({"simple_value", s_plain.size})

      s_esc = "\"line1\\nline2\\t\\\"q\\\"\\\\/\\r\\b\\f\"".to_slice
      fj.read_string(s_esc.to_unsafe, 0, s_esc.size).should eq({"line1\nline2\t\"q\"\\/\r\b\f", s_esc.size})

      s_uni = "\"caf\\u00e9 \\uD83D\\uDE00!\"".to_slice
      fj.read_string(s_uni.to_unsafe, 0, s_uni.size).should eq({"café 😀!", s_uni.size})

      s_bad = "\"unterminated".to_slice
      fj.read_string(s_bad.to_unsafe, 0, s_bad.size).should be_nil

      # read_nullable_string
      n_null = "null,".to_slice
      fj.read_nullable_string(n_null.to_unsafe, 0, n_null.size).should eq({nil, 4, true})
      n_str = "\"ok\"".to_slice
      fj.read_nullable_string(n_str.to_unsafe, 0, n_str.size).should eq({"ok", 4, true})
      n_bad = "123".to_slice
      fj.read_nullable_string(n_bad.to_unsafe, 0, n_bad.size).should eq({nil, 0, false})

      # read_i64 including Int64::MIN / Int64::MAX / overflow
      [
        {"0", 0_i64},
        {"-0", 0_i64},
        {"42", 42_i64},
        {"-42", -42_i64},
        {"9223372036854775807", Int64::MAX},
        {"-9223372036854775808", Int64::MIN},
      ].each do |(raw, expected)|
        sl = raw.to_slice
        fj.read_i64(sl.to_unsafe, 0, sl.size).should eq({expected, sl.size})
      end
      ["9223372036854775808", "-9223372036854775809", "99999999999999999999", "1.5", "1e5", "01", "-", ""].each do |bad|
        sl = bad.to_slice
        fj.read_i64(sl.to_unsafe, 0, sl.size).should be_nil
      end

      # read_nullable_i64
      fj.read_nullable_i64("null".to_slice.to_unsafe, 0, 4).should eq({nil, 4, true})
      fj.read_nullable_i64("-99".to_slice.to_unsafe, 0, 3).should eq({-99_i64, 3, true})
      fj.read_nullable_i64("abc".to_slice.to_unsafe, 0, 3).should eq({nil, 0, false})

      # read_f64
      [
        {"0", 0.0},
        {"-12.345", -12.345},
        {"1.25e-3", 0.00125},
        {"-3.5E+2", -350.0},
        {"1234567890123456.5", 1234567890123456.5},
      ].each do |(raw, expected)|
        sl = raw.to_slice
        res = fj.read_f64(sl.to_unsafe, 0, sl.size)
        res.should_not be_nil
        res.not_nil![0].should eq(expected)
        res.not_nil![1].should eq(sl.size)
      end
      ["1.", "1e", "1e+", "-", "abc"].each do |bad|
        sl = bad.to_slice
        fj.read_f64(sl.to_unsafe, 0, sl.size).should be_nil
      end

      # read_bool
      fj.read_bool("true,".to_slice.to_unsafe, 0, 5).should eq({true, 4})
      fj.read_bool("false}".to_slice.to_unsafe, 0, 6).should eq({false, 5})
      fj.read_bool("tru".to_slice.to_unsafe, 0, 3).should be_nil

      # read_string_map (preserves null as nil, NOT "null")
      smap = %({"region": "us-east", "empty": null, "literal_null": "null", "esc": "a\\nb"}).to_slice
      mres = fj.read_string_map(smap.to_unsafe, 0, smap.size)
      mres.should_not be_nil
      m, mend = mres.not_nil!
      mend.should eq(smap.size)
      m["region"].should eq("us-east")
      m.has_key?("empty").should be_true
      m["empty"].should be_nil
      m["literal_null"].should eq("null")
      m["esc"].should eq("a\nb")

      empty_map = "{ }".to_slice
      fj.read_string_map(empty_map.to_unsafe, 0, empty_map.size).should eq({ {} of String => String?, 3 })

      # skip_value (nested objects, arrays, strings with braces/quotes, primitives)
      nested = %({"a":[1,{"b":"}][\\"x"},true,null], "c": 42} tail).to_slice
      skip_end = fj.skip_value(nested.to_unsafe, 0, nested.size)
      skip_end.should eq(nested.size - 5)

      # find_object_section & find_field_value
      stats_json = %({"numRecords":100,"minValues":{"id":10,"name":"alice","nested":{"x":1}},"maxValues":{"id":90,"name":"zoe"},"nullCount":{"id":0}}).to_slice
      min_sec = fj.find_object_section(stats_json.to_unsafe, stats_json.size, "minValues")
      min_sec.should_not be_nil
      ms, me = min_sec.not_nil!
      id_val = fj.find_field_value(stats_json.to_unsafe, ms, me, "id")
      id_val.should_not be_nil
      String.new(stats_json[id_val.not_nil![0]...id_val.not_nil![1]]).should eq("10")

      name_val = fj.find_field_value(stats_json.to_unsafe, ms, me, "name")
      name_val.should_not be_nil
      String.new(stats_json[name_val.not_nil![0]...name_val.not_nil![1]]).should eq("\"alice\"")

      fj.find_field_value(stats_json.to_unsafe, ms, me, "missing").should be_nil
      # Non-object section returns nil
      fj.find_object_section(stats_json.to_unsafe, stats_json.size, "numRecords").should be_nil
      fj.find_object_section(stats_json.to_unsafe, stats_json.size, "absent").should be_nil
    end
  end

  describe "ParquetDataset ISO date/timestamp predicate normalization" do
    it "normalizes ISO-8601 date and timestamp string predicates for partition and row-group pruning" do
      DatasetSpecHelper.with_pool do |pool|
        store = ::ObjectStore::MemoryObjectStore.new
        file_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("event_date", Arrow::DataType.date32, nullable: false),
        ])
        full_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("event_date", Arrow::DataType.date32, nullable: false),
          Arrow::Field.new("part_date", Arrow::DataType.date32, nullable: true),
        ])

        d_jan = Arrow::Predicate.parse_partition_value("2026-01-15", Arrow::DataType.date32).as(Int32)
        d_aug = Arrow::Predicate.parse_partition_value("2026-08-20", Arrow::DataType.date32).as(Int32)

        b1 = Arrow::RecordBatch.new(
          file_schema,
          [
            Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool).as(Arrow::ColumnArray),
            Arrow::Int32Array.from_values([d_jan, d_jan], pool: pool, data_type: Arrow::DataType.date32).as(Arrow::ColumnArray),
          ],
          2,
        )
        b2 = Arrow::RecordBatch.new(
          file_schema,
          [
            Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool).as(Arrow::ColumnArray),
            Arrow::Int32Array.from_values([d_aug, d_aug], pool: pool, data_type: Arrow::DataType.date32).as(Arrow::ColumnArray),
          ],
          2,
        )
        begin
          sz1 = Arrow::Dataset::ParquetIO.write_batches(store, "p1.parquet", file_schema, [b1], pool: pool)
          sz2 = Arrow::Dataset::ParquetIO.write_batches(store, "p2.parquet", file_schema, [b2], pool: pool)

          tasks = [
            Arrow::Dataset::ParquetFileTask.new(
              "p1.parquet",
              sz1,
              row_count: 2_i64,
              partition_values: {"part_date" => "2026-01-01"} of String => String?,
            ),
            Arrow::Dataset::ParquetFileTask.new(
              "p2.parquet",
              sz2,
              row_count: 2_i64,
              partition_values: {"part_date" => "2026-08-01"} of String => String?,
            ),
          ]

          ds = Arrow::Dataset::ParquetDataset.new(store, tasks, schema: full_schema)

          # ISO string predicate prunes partition file p1
          plan_part = ds.plan_scan(predicates: [Arrow::Predicate.gte("part_date", "2026-06-01")], columns: ["id"])
          plan_part.file_count.should eq(1)
          plan_part.pruned_files.should eq(1)
          bs_part = plan_part.read_batches(pool: pool)
          begin
            DatasetSpecHelper.collect_i64_column(bs_part, 0).should eq([3_i64, 4_i64] of Int64?)
          ensure
            bs_part.each(&.release)
          end

          # ISO string predicate prunes Parquet row group inside p1 via normalized Date32 stats
          metrics = Arrow::Stats::ReadMetrics.new
          bs_rg = ds.read_batches(
            predicates: [Arrow::Predicate.gte("event_date", "2026-06-01")],
            columns: ["id"],
            pool: pool,
            metrics: metrics,
          )
          begin
            DatasetSpecHelper.collect_i64_column(bs_rg, 0).should eq([3_i64, 4_i64] of Int64?)
            metrics.row_groups_pruned.should eq(1_i64)
          ensure
            bs_rg.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end
  end
end
