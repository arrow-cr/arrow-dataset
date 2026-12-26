require "./spec_helper"

private alias DS = Arrow::Dataset

private def field(name : String, type : Arrow::DataType, nullable = true) : Arrow::Field
  Arrow::Field.new(name, type, nullable: nullable)
end

private def put(store : ObjectStore, path : String, name : String, col : Arrow::ColumnArray, pool : Arrow::MemoryPool) : DS::ParquetFileTask
  schema = Arrow::Schema.new([field(name, col.data_type)])
  batch = Arrow::RecordBatch.new(schema, [col] of Arrow::ColumnArray)
  size = DatasetSpecHelper.put_parquet(store, path, schema, [batch], pool)
  batch.release
  DS::ParquetFileTask.new(path: path, size: size, row_count: col.length.to_i64)
end

private def scan(store : ObjectStore, tasks : Array(DS::ParquetFileTask), schema : Arrow::Schema, pool : Arrow::MemoryPool, **options, &)
  batches = DS::ParquetDataset.new(store, tasks, schema: schema, preserve_order: true).read_batches(**options, pool: pool)
  begin
    yield batches
  ensure
    batches.each(&.release)
  end
end

# Files of this fail to close, after they were read well.
private class BadCloseStore < ObjectStore::LocalObjectStore
  def open_read_io(path : String) : IO
    Closing.new(super)
  end

  private class Closing < IO
    def initialize(@io : IO)
    end

    delegate read, seek, pos, to: @io

    def write(slice : Bytes) : Nil
      @io.write(slice)
    end

    def close : Nil
      @io.close
      raise IO::Error.new("cannot close")
    end
  end
end

describe "Dataset scan soundness" do
  it "ends, and frees everything, although files cannot be closed" do
    DatasetSpecHelper.with_pool do |pool|
      dir = File.join(Dir.tempdir, "arrow-dataset-close-#{Random::Secure.hex(6)}")
      Dir.mkdir_p(dir)
      begin
        store = BadCloseStore.new(dir)
        fields = {"a", "b", "c"}.map { |name| field(name, Arrow::DataType.int64) }.to_a
        columns = fields.map { Arrow::Int64Array.from_values(Array.new(100, &.to_i64), pool: pool).as(Arrow::ColumnArray) }
        batch = Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns)
        tasks = Array.new(4) { |i| DS::ParquetFileTask.new(path: "#{i}.parquet", size: DatasetSpecHelper.put_parquet(store, "#{i}.parquet", batch.schema, [batch], pool)) }
        batch.release
        {false, true}.each do |parallel|
          done = Channel(Exception?).new(1)
          spawn do
            DS::ParquetDataset.new(store, tasks).read_batches(columns: ["a"], pool: pool, parallel: parallel).each(&.release)
            done.send(nil)
          rescue ex
            done.send(ex)
          end
          select
          when error = done.receive
            # Threads may only notice after all rows arrived.
            (parallel ? {nil, "cannot close"} : {"cannot close"}).should contain(error.try(&.message))
          when timeout(20.seconds) then fail "the scan does not end"
          end
        end
        expect_raises(IO::Error, "cannot close") { Arrow::Parquet::Reader.read_all(store, "0.parquet", pool: pool) }
      ensure
        FileUtils.rm_rf(dir)
      end
    end
  end

  it "widens file columns to the table type and still prunes" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      dt = Arrow::DataType
      narrow = put(store, "a.parquet", "x", Arrow::Int32Array.from_nullable([1, nil, -3], pool: pool), pool)
      wide = put(store, "b.parquet", "x", Arrow::Int64Array.from_values([1_i64 << 40], pool: pool), pool)
      table = Arrow::Schema.new([field("x", dt.int64)])
      scan(store, [narrow, wide], table, pool) do |batches|
        DatasetSpecHelper.collect_i64_column(batches, 0).should eq([1, nil, -3, 1_i64 << 40])
      end
      scan(store, [narrow, wide], table, pool, predicates: [Arrow::Predicate.gt("x", 100_i64)]) do |batches|
        DatasetSpecHelper.collect_i64_column(batches, 0).should eq([1_i64 << 40])
      end

      float = put(store, "f.parquet", "x", Arrow::Float32Array.from_values([1.5_f32], pool: pool), pool)
      scan(store, [float], Arrow::Schema.new([field("x", dt.float64)]), pool) do |batches|
        batches[0][0].as(Arrow::Float64Array).to_a.should eq([1.5])
      end

      # Day numbers must not be compared with a predicate in microseconds.
      dates = Arrow::PrimitiveArray(Int32).from_nullable([20_000, nil], pool: pool, data_type: dt.date32)
      day = put(store, "d.parquet", "x", dates, pool)
      micros = 20_000_i64 * 86_400_000_000
      times = Arrow::Schema.new([field("x", dt.timestamp(Arrow::TimeUnit::Microsecond))])
      scan(store, [day], times, pool, predicates: [Arrow::Predicate.eq("x", micros)]) do |batches|
        DatasetSpecHelper.collect_i64_column(batches, 0).should eq([micros, nil])
      end
    end
  end

  it "raises for incompatible file types even when statistics would prune the file" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      dt = Arrow::DataType
      millis = Arrow::PrimitiveArray(Int64).from_nullable([1_700_000_000_000_i64], pool: pool, data_type: dt.timestamp(Arrow::TimeUnit::Millisecond))
      task = put(store, "t.parquet", "x", millis, pool)
      micros = Arrow::Schema.new([field("x", dt.timestamp(Arrow::TimeUnit::Microsecond))])
      later = Arrow::Predicate.gt("x", 1_600_000_000_000_000_i64)
      expect_raises(Arrow::SchemaError, "table schema") { scan(store, [task], micros, pool, predicates: [later]) { } }

      # A column used only for pruning must not drop the file either.
      other = Arrow::Schema.new([field("x", dt.timestamp(Arrow::TimeUnit::Microsecond)), field("y", dt.int32)])
      scan(store, [task], other, pool, predicates: [later], columns: ["y"]) { |batches| batches.sum(&.row_count).should eq(1) }

      money = Arrow::Decimal128Array.from_nullable([100_i128], 15, 2, pool: pool)
      priced = put(store, "m.parquet", "x", money, pool)
      expect_raises(Arrow::SchemaError, "decimal scales must match") do
        scan(store, [priced], Arrow::Schema.new([field("x", dt.decimal128(15, 3))]), pool, predicates: [Arrow::Predicate.gt("x", 500_i128)]) { }
      end
    end
  end

  it "raises for partition values that are not of the column type" do
    DatasetSpecHelper.with_pool do |pool|
      helpers = DS::ParquetScanHelpers
      year = field("year", Arrow::DataType.int32)
      expect_raises(Arrow::Error, "Invalid partition value") { helpers.build_partition_column(year, "20x6", 2, pool) }
      {nil, "", "__HIVE_DEFAULT_PARTITION__"}.each do |raw|
        col = helpers.build_partition_column(year, raw, 2, pool)
        col.null_count.should eq(2)
        col.release
      end
    end
  end

  it "matches IS NULL on partition values that read as NULL" do
    pool = Arrow::MemoryPool.new
    store = ObjectStore::MemoryObjectStore.new
    dt = Arrow::DataType
    file_schema = Arrow::Schema.new([Arrow::Field.new("a", dt.int32)])
    table = Arrow::Schema.new([Arrow::Field.new("a", dt.int32), Arrow::Field.new("p", dt.int32)])
    batch = Arrow::RecordBatch.new(file_schema, [Arrow::Int32Array.from_values([1, 2], pool: pool)] of Arrow::ColumnArray)
    size, _ = Arrow::Dataset::ParquetIO.write_batches_with_stats(store, "f.parquet", file_schema, [batch], pool: pool)
    batch.release
    is_null = Arrow::Predicate.is_null("p")
    {nil => 2, "" => 2, "__HIVE_DEFAULT_PARTITION__" => 2, "7" => 0}.each do |value, rows|
      task = Arrow::Dataset::ParquetFileTask.new(path: "f.parquet", size: size, partition_values: {"p" => value.as(String?)})
      dataset = Arrow::Dataset::ParquetDataset.new(store, [task], schema: table)
      {is_null => rows, Arrow::Predicate.is_not_null("p") => 2 - rows}.each do |predicate, expected|
        batches = dataset.plan_scan(predicates: [predicate]).read_batches(pool: pool)
        batches.sum(0, &.row_count).should eq(expected)
        batches.each(&.release)
      end
    end
    pool.live_allocations.should eq(0)
  end

  it "accepts limits beyond Int32" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      task = put(store, "a.parquet", "x", Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool), pool)
      schema = Arrow::Schema.new([field("x", Arrow::DataType.int64)])
      scan(store, [task], schema, pool, limit: Int64::MAX) { |batches| batches.sum(&.row_count).should eq(2) }
      files = DS::FileDataset.new(store, ["a.parquet"], Arrow::Parquet::Format.new)
      batches = files.read_batches(limit: Int64::MAX, pool: pool)
      batches.sum(&.row_count).should eq(2)
      batches.each(&.release)
    end
  end

  it "raises when a FileDataset file has its columns in other positions" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      { {"a.parquet", ["x", "y"]}, {"b.parquet", ["y", "x"]} }.each do |path, names|
        schema = Arrow::Schema.new(names.map { |name| field(name, Arrow::DataType.int64) })
        cols = names.map { |name| Arrow::Int64Array.from_values([name == "x" ? 1_i64 : 2_i64], pool: pool).as(Arrow::ColumnArray) }
        batch = Arrow::RecordBatch.new(schema, cols)
        DatasetSpecHelper.put_parquet(store, path, schema, [batch], pool)
        batch.release
      end
      files = DS::FileDataset.from_prefix(store, "", Arrow::Parquet::Format.new)
      stream = files.scan(columns: ["x"], pool: pool)
      stream.next_batch.not_nil!.release
      expect_raises(Arrow::SchemaError, "b.parquet") { stream.next_batch }
      stream.close
    end
  end

  it "raises for delete files it cannot interpret instead of keeping deleted rows" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      deletes = DS::PositionalDeletes
      narrow = put(store, "narrow.parquet", "pos", Arrow::Int32Array.from_values([1], pool: pool), pool)
      misnamed = put(store, "misnamed.parquet", "position", Arrow::Int64Array.from_values([1_i64], pool: pool), pool)
      [narrow, misnamed].each do |task|
        expect_raises(Arrow::SchemaError) { deletes.load_single_file_positions(store, [{task.path, task.size}], pool: pool) }
        expect_raises(Arrow::SchemaError) { deletes.load_parquet_delete_files(store, [{task.path, task.size}], pool: pool) }
      end
    end
  end

  it "reads NULL, not another column, when a mapped file column is absent" do
    table = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int64), Arrow::Field.new("b", Arrow::DataType.int64)])
    file = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int64), Arrow::Field.new("COL-B", Arrow::DataType.int64)])
    mapping = {"a" => "col-a", "b" => "col-b"}
    helpers = Arrow::Dataset::ParquetScanHelpers
    helpers.build_out_to_file_map(table, file, column_mapping: mapping).should eq({[-1, -1], false})
    helpers.build_out_to_file_map(table, file, column_mapping: mapping, case_insensitive: true).should eq({[-1, 1], true})
    helpers.build_out_to_file_map(table, file, column_mapping: {"b" => "COL-B"}).should eq({[0, 1], true})
  end
end

# One of its calls fails, those after it work again.
private class FlakyStore
  include ObjectStore

  getter inner = ObjectStore::MemoryObjectStore.new
  @calls = Atomic(Int32).new(0)
  @fail_at = 0

  def calls : Int32
    @calls.get
  end

  def fail_at(@fail_at : Int32) : Nil
    @calls.set(0)
  end

  private def count : Nil
    raise IO::Error.new("connection lost") if @calls.add(1) + 1 == @fail_at
  end

  def get(path : String) : Bytes
    count
    @inner.get(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    count
    @inner.get_range(path, offset, length)
  end

  def head(path : String) : ObjectStore::ObjectMeta
    count
    @inner.head(path)
  end

  def head_size(path : String) : Int64
    count
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @inner.list(prefix)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end

  def exists?(path : String) : Bool
    @inner.exists?(path)
  end
end

describe "Dataset streams that failed" do
  {"direct", "parallel", "multi"}.each do |kind|
    it "do not go on with later files (#{kind})" do
      DatasetSpecHelper.with_pool do |pool|
        store = FlakyStore.new
        tasks = Array.new(4) { |k| put(store, "#{k}.parquet", "x", Arrow::Int64Array.from_values(Array.new(10) { |i| (k * 10 + i).to_i64 }, pool: pool), pool) }
        schema = Arrow::Schema.new([field("x", Arrow::DataType.int64)])
        # Goes on after errors.
        rows = -> do
          sum = 0
          stream = if kind == "multi"
                     DS::FileDataset.new(store, tasks.map(&.path), Arrow::Parquet::Format.new, schema: schema).plan_scan.open_stream(pool: pool)
                   else
                     DS::ParquetDataset.new(store, tasks, schema: schema).plan_scan.open_stream(pool: pool, parallel: kind == "parallel")
                   end
          5.times do
            while batch = stream.next_batch
              sum += batch.row_count
              batch.release
            end
            break
          rescue IO::Error | Arrow::Error
            sum = -100
          end
          stream.close
          sum
        end
        store.fail_at(0)
        rows.call.should eq(40)
        calls = store.calls
        calls.should be >= 4
        (1..calls).each do |call|
          store.fail_at(call)
          # The first error comes again, instead of the rows of the next file.
          rows.call.should eq(-100)
        end
      end
    end
  end
end
