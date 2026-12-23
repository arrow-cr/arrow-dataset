require "spec"
require "file_utils"
require "../src/arrow-dataset"

module DatasetSpecHelper
  extend self

  def with_pool(& : Arrow::MemoryPool ->) : Nil
    pool = Arrow::MemoryPool.new
    begin
      yield pool
    ensure
      pool.used_bytes.should eq(0_i64)
      pool.live_allocations.should eq(0_i64)
    end
  end

  def write_parquet_bytes(
    schema : Arrow::Schema,
    batches : Array(Arrow::RecordBatch),
    pool : Arrow::MemoryPool,
    options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
  ) : Bytes
    io = IO::Memory.new
    Arrow::Parquet::Writer.write_batches(batches, schema, io, pool, options)
    io.to_slice.dup
  end

  def put_parquet(
    store : ::ObjectStore,
    path : String,
    schema : Arrow::Schema,
    batches : Array(Arrow::RecordBatch),
    pool : Arrow::MemoryPool,
    options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
  ) : Int64
    bytes = write_parquet_bytes(schema, batches, pool, options)
    store.put(path, bytes)
    bytes.size.to_i64
  end

  def make_id_val_batch(
    ids : Array(Int64),
    names : Array(String?),
    pool : Arrow::MemoryPool,
  ) : Arrow::RecordBatch
    schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
    ])
    c0 = Arrow::Int64Array.from_values(ids, pool: pool)
    c1 = Arrow::Utf8ViewArray.from_nullable(names, pool: pool)
    Arrow::RecordBatch.new(schema, [c0.as(Arrow::ColumnArray), c1.as(Arrow::ColumnArray)], ids.size)
  end

  def collect_i64_column(batches : Array(Arrow::RecordBatch), col_idx : Int32) : Array(Int64?)
    out = [] of Int64?
    batches.each do |b|
      col = b[col_idx].as(Arrow::Int64Array)
      sel = b.selection
      b.row_count.times do |i|
        pi = sel ? sel[i].to_i32 : i
        out << (col.null?(pi) ? nil : col.raw_value(pi))
      end
    end
    out
  end

  def collect_str_column(batches : Array(Arrow::RecordBatch), col_idx : Int32) : Array(String?)
    out = [] of String?
    batches.each do |b|
      col = b[col_idx].as(Arrow::Utf8ViewArray)
      sel = b.selection
      b.row_count.times do |i|
        pi = sel ? sel[i].to_i32 : i
        out << col[pi]
      end
    end
    out
  end

  def with_temp_dir(& : String ->) : Nil
    dir = File.join(Dir.tempdir, "arrow-dataset-spec-#{Process.pid}-#{Random.rand(1_000_000_000)}")
    Dir.mkdir_p(dir)
    begin
      yield dir
    ensure
      FileUtils.rm_rf(dir)
    end
  end
end
