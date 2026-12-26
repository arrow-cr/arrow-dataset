require "./spec_helper"

private alias DS = Arrow::Dataset
private alias T = Arrow::DataType
private alias Pred = Arrow::Predicate

private def ints(values : Array(Int64), pool) : Arrow::RecordBatch
  schema = Arrow::Schema.new([Arrow::Field.new("id", T.int64, nullable: false)])
  Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values(values, pool: pool)] of Arrow::ColumnArray)
end

private def put(store, path, batch, pool, options = Arrow::Parquet::WriterOptions.new) : Int64
  DatasetSpecHelper.put_parquet(store, path, batch.schema, [batch], pool, options)
ensure
  batch.release
end

private def int_rows(batches : Array(Arrow::RecordBatch), column = 0) : Array(Int64?)
  DatasetSpecHelper.collect_i64_column(batches, column)
ensure
  batches.each(&.release)
end

# A store that cannot tell versions of files apart.
private class UntaggedStore
  include ObjectStore

  @files = {} of String => Bytes

  def get(path : String) : Bytes
    @files[path]
  end

  def put(path : String, data : Bytes) : Nil
    @files[path] = data.dup
  end

  def list(prefix : String = "") : Array(String)
    @files.keys.select(&.starts_with?(prefix)).sort!
  end

  def exists?(path : String) : Bool
    @files.has_key?(path)
  end

  def delete(path : String) : Nil
    @files.delete(path)
  end
end

# Every way of scanning: whether in parallel, and whether in order.
private MODES = { {false, false}, {true, false}, {true, true} }

describe Arrow::Dataset::ParquetMetaCache do
  it "forgets the entries used longest ago when it gets too large" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      size = put(store, "a", ints([1_i64], pool), pool)
      meta = Arrow::Parquet::Reader.read_metadata(IO::Memory.new(store.get("a")))
      entry = DS::CachedParquetMeta.new(meta, meta.to_arrow_schema)

      cache = DS::ParquetMetaCache.new
      cache.put("a", size, entry)
      each = cache.bytes
      each.should be > 500
      cache = DS::ParquetMetaCache.new(max_bytes: each * 3 + 10)
      3.times { |i| cache.put(i.to_s, size, entry) }
      cache.get("0", size).should_not be_nil
      cache.put("3", size, entry)
      cache.size.should eq(3)
      cache.get("1", size).should be_nil
      cache.get("0", size).should_not be_nil
      cache.bytes.should eq(each * 3)

      # A file has one entry, for its latest version.
      cache.put("0", size + 1, entry)
      cache.size.should eq(3)
      cache.get("0", size).should be_nil
      cache.put("0", size, entry, "v1")
      cache.get("0", size).should be_nil
      cache.get("0", size, "v2").should be_nil
      cache.get("0", size, "v1").should_not be_nil

      DS::ParquetMetaCache.new(max_bytes: 10).tap(&.put("a", size, entry)).size.should eq(0)
    end
  end

  it "notices files that are replaced by others of the same size" do
    DatasetSpecHelper.with_pool do |pool|
      DatasetSpecHelper.with_temp_dir do |dir|
        [ObjectStore::MemoryObjectStore.new, ObjectStore::LocalObjectStore.new(dir), UntaggedStore.new].each do |store|
          options = Arrow::Parquet::WriterOptions.new(compression: :uncompressed, bloom_filter_columns: ["id"])
          2.times { |i| put(store, "t/#{i}.parquet", ints([1_i64, 9_i64], pool), pool, options) }
          bloom_cache = Arrow::Parquet::BloomFilterCache.new
          dataset = DS::ParquetDataset.from_prefix(store, "t", bloom_cache: bloom_cache)
          predicates = [Pred.eq("id", 5_i64)]
          MODES.each do |parallel, _|
            dataset.read_batches(pool: pool, predicates: predicates, parallel: parallel).size.should eq(0)
          end
          2.times { |i| put(store, "t/#{i}.parquet", ints([5_i64, 6_i64], pool), pool, options) }
          MODES.each do |parallel, _|
            int_rows(dataset.read_batches(pool: pool, predicates: predicates, parallel: parallel)).should eq([5, 6, 5, 6])
            int_rows(dataset.read_batches(pool: pool, parallel: parallel)).should eq([5, 6, 5, 6])
          end
        end
      end
    end
  end
end

describe Arrow::Dataset::PositionalDeletes do
  it "refuses positions that are out of order or repeated" do
    DatasetSpecHelper.with_pool do |pool|
      {[1_i64, 1_i64], [2_i64, 1_i64]}.each do |positions|
        expect_raises(Arrow::Error, "ascending") do
          DS::PositionalDeletes.apply(ints([1_i64, 2_i64, 3_i64], pool), 0_i64, positions, pool)
        end
      end
    end
  end
end

describe "Hive partitions" do
  it "encodes names and values like Spark" do
    values = {"a b" => "x=1/2", "t" => "12:30 100%", "n" => nil, "e" => "", "u" => "é\n"} of String => String?
    prefix = DS::StorePaths.hive_partition_prefix(values)
    prefix.should eq("a b=x%3D1%2F2/t=12%3A30 100%25/n=__HIVE_DEFAULT_PARTITION__/e=/u=é%0A/")
    DS::StorePaths.hive_partitions("#{prefix}part=0.parquet").should eq(values)
    # Other writers encode more, or nothing at all.
    DS::StorePaths.hive_partitions("k=%C3%A9%20x/v=50%/w=%FF/plain/f").should eq({"k" => "é x", "v" => "50%", "w" => "%FF"})
  end

  it "adds columns for directories, with types that fit all values" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      paths = {
        "sales/year=2023/day=2023-05-01/big=1/city=S%C3%A3o Paulo/a.parquet"                             => 1_i64,
        "sales/year=2024/day=2024-02-29/big=5000000000/city=__HIVE_DEFAULT_PARTITION__/b.parquet"        => 2_i64,
        "sales/year=2024/day=__HIVE_DEFAULT_PARTITION__/big=__HIVE_DEFAULT_PARTITION__/city=7/c.parquet" => 3_i64,
        "sales/_delta_log/x.checkpoint.parquet"                                                          => 100_i64,
        "sales/year=2024/_temporary/x.parquet"                                                           => 101_i64,
        "sales/.hidden.parquet"                                                                          => 102_i64,
        "sales_old/year=1999/x.parquet"                                                                  => 103_i64,
      }
      paths.each { |path, id| put(store, path, ints([id], pool), pool) }

      dataset = DS::ParquetDataset.from_prefix(store, "sales")
      dataset.schema.fields.map { |field| {field.name, field.data_type} }.should eq([
        {"id", T.int64}, {"year", T.int32}, {"day", T.date32}, {"big", T.int64}, {"city", T.utf8_view},
      ])
      MODES.each do |parallel, _|
        batches = dataset.read_batches(pool: pool, parallel: parallel).sort_by!(&.columns[0].as(Arrow::Int64Array).values_ptr[0])
        batches.map(&.columns[1].as(Arrow::Int32Array)[0]).should eq([2023, 2024, 2024])
        batches.map(&.columns[2].as(Arrow::Int32Array)[0]).should eq([19_478, 19_782, nil])
        batches.map(&.columns[4].as(Arrow::Utf8ViewArray)[0]).should eq(["São Paulo", nil, "7"])
        int_rows(batches, 3).should eq([1, 5_000_000_000, nil])
      end

      metrics = Arrow::Stats::ReadMetrics.new
      plan = dataset.plan_scan(columns: ["id"], predicates: [Pred.eq("year", 2024)], metrics: metrics)
      plan.pruned_files.should eq(1)
      int_rows(plan.read_batches(pool: pool)).compact.sort!.should eq([2, 3])
      int_rows(dataset.read_batches(predicates: [Pred.is_null("city")], pool: pool)).should eq([2])

      # Only columns of partitions, for which no data has to be read.
      years = dataset.read_batches(columns: ["year"], pool: pool)
      years.compact_map(&.columns[0].as(Arrow::Int32Array)[0]).sort!.should eq([2023, 2024, 2024])
      years.each(&.release)
    end
  end

  it "takes types from a schema, and can be turned off" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      2.times { |i| put(store, "t/n=0#{i}/m=1/f.parquet", ints([i.to_i64], pool), pool) }
      types = Arrow::Schema.new([Arrow::Field.new("n", T.utf8_view)])
      dataset = DS::ParquetDataset.from_prefix(store, "t/", partition_schema: types)
      dataset.schema.fields.map(&.data_type).should eq([T.int64, T.utf8_view, T.int32])
      batches = dataset.read_batches(columns: ["n"], predicates: [Pred.eq("n", "01")], pool: pool)
      batches.map(&.columns[0].as(Arrow::Utf8ViewArray)[0]).should eq(["01"])
      batches.each(&.release)

      DS::ParquetDataset.from_prefix(store, "t", hive: false).schema.column_names.should eq(["id"])
      whole = Arrow::Schema.new([Arrow::Field.new("m", T.int64), Arrow::Field.new("id", T.int64)])
      dataset = DS::ParquetDataset.from_prefix(store, "t", schema: whole)
      int_rows(dataset.read_batches(columns: ["m"], pool: pool)).should eq([1, 1])

      # A column that is also in the files keeps its type.
      DS::ParquetDataset.from_prefix(store, "t").schema.column_names.should eq(["id", "n", "m"])
      put(store, "u/id=00/f.parquet", ints([0_i64], pool), pool)
      DS::ParquetDataset.from_prefix(store, "u").schema.fields.map(&.data_type).should eq([T.int64])
    end
  end

  # What pyarrow, DuckDB and Spark do.
  it "takes a column from the directory although files have it too" do
    DatasetSpecHelper.with_pool do |pool|
      both = ->(ids : Array(Int64), years : Array(Int64)) do
        fields = [Arrow::Field.new("year", T.int64, nullable: false), Arrow::Field.new("id", T.int64, nullable: false)]
        columns = [Arrow::Int64Array.from_values(years, pool: pool), Arrow::Int64Array.from_values(ids, pool: pool)] of Arrow::ColumnArray
        Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns)
      end
      {true, false}.each do |first_has_it|
        store = ObjectStore::MemoryObjectStore.new
        put(store, "t/year=2023/a.parquet", first_has_it ? both.call([1_i64, 2_i64], [2030_i64, 2031_i64]) : ints([1_i64, 2_i64], pool), pool)
        put(store, "t/year=2024/b.parquet", first_has_it ? ints([3_i64], pool) : both.call([3_i64], [2030_i64]), pool)
        dataset = DS::ParquetDataset.from_prefix(store, "t")
        dataset.schema.field("year").data_type.should eq(first_has_it ? T.int64 : T.int32)
        MODES.each do |parallel, _|
          {nil => [[1, 2023], [2, 2023], [3, 2024]], 2023 => [[1, 2023], [2, 2023]], 2030 => [] of Array(Int32)}.each do |year, wanted|
            predicates = year ? [Pred.eq("year", year)] : [] of Pred
            batches = dataset.read_batches(columns: ["id", "year"], predicates: predicates, pool: pool, parallel: parallel)
            rows = batches.flat_map do |batch|
              Array.new(batch.row_count) { |i| batch.columns.map { |column| column.is_a?(Arrow::Int64Array) ? column[i] : column.as(Arrow::Int32Array)[i] } }
            end
            batches.each(&.release)
            rows.sort_by!(&.[0].not_nil!).should eq(wanted)
          end
        end
      end

      # A file that is in no such directory has only its own column.
      store = ObjectStore::MemoryObjectStore.new
      put(store, "t/a.parquet", both.call([1_i64], [2030_i64]), pool)
      put(store, "t/year=2024/b.parquet", ints([2_i64], pool), pool)
      dataset = DS::ParquetDataset.from_prefix(store, "t", preserve_order: true)
      int_rows(dataset.read_batches(columns: ["year"], predicates: [Pred.gt("year", 2020_i64)], pool: pool)).sort_by!(&.not_nil!).should eq([2024, 2030])

      # Types that the values are not of give way.
      put(store, "s/id=x/a.parquet", ints([1_i64], pool), pool)
      DS::ParquetDataset.from_prefix(store, "s").schema.fields.map(&.data_type).should eq([T.utf8_view])

      store = ObjectStore::MemoryObjectStore.new
      put(store, "t/year=2023/a.parquet", both.call([1_i64, 2_i64], [2030_i64, 2031_i64]), pool)
      put(store, "t/year=2024/b.parquet", both.call([3_i64], [2023_i64]), pool)
      dataset = DS::FileDataset.from_prefix(store, "t", Arrow::Parquet::Format.new(pool: pool))
      plan = dataset.plan_scan(columns: ["id", "year"], predicates: [Pred.eq("year", 2023_i64)])
      plan.pruned_files.should eq(1)
      int_rows(plan.read_batches(pool: pool)).should eq([1, 2])
      int_rows(dataset.read_batches(pool: pool)).should eq([2023, 2023, 2024])
      int_rows(dataset.read_batches(columns: ["year"], pool: pool)).should eq([2023, 2023, 2024])
    end
  end

  it "works for datasets of any format" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      3.times { |i| put(store, "t/k=#{i}/f.parquet", ints([10_i64 * i, 10_i64 * i + 1], pool), pool) }
      format = Arrow::Parquet::Format.new(pool: pool)
      dataset = DS::FileDataset.from_prefix(store, "t", format)
      dataset.schema.fields.map(&.data_type).should eq([T.int64, T.int32])
      batches = dataset.read_batches(pool: pool)
      batches.flat_map { |batch| Array.new(batch.row_count) { |i| batch.columns[1].as(Arrow::Int32Array)[i] } }.should eq([0, 0, 1, 1, 2, 2])
      int_rows(batches).should eq([0, 1, 10, 11, 20, 21])

      plan = dataset.plan_scan(columns: ["k", "id"], predicates: [Pred.gt("k", 0), Pred.gt("id", 11_i64)], limit: 1_i64)
      plan.pruned_files.should eq(1)
      int_rows(plan.read_batches(pool: pool), 1).should eq([20])
      only = dataset.read_batches(columns: ["k"], predicates: [Pred.eq("k", 2)], pool: pool)
      only.map(&.schema.column_names).should eq([["k"]])
      only.sum(&.row_count).should eq(2)
      only.each(&.release)
      schema = Arrow::Schema.new([Arrow::Field.new("k", T.utf8_view), Arrow::Field.new("id", T.int64)])
      int_rows(DS::FileDataset.from_prefix(store, "t", format, schema: schema).read_batches(pool: pool), 1).should eq([0, 1, 10, 11, 20, 21])
      DS::FileDataset.from_prefix(store, "t", format, hive: false).schema.column_names.should eq(["id"])
    end
  end
end

private def nested_batch(pool) : Arrow::RecordBatch
  struct_type = T.struct_type([{"x", T.int32}, {"s", T.utf8_view}])
  structs = Arrow::StructArray.new(["x", "s"], [
    Arrow::Int32Array.from_nullable([1, nil, 3], pool: pool), Arrow::Utf8ViewArray.from_nullable(["a", "b", nil], pool: pool),
  ] of Arrow::ColumnArray, 3, Arrow::ValidityBitmap.new_filled(3, true, pool: pool), struct_type)
  list = Arrow::ListArray.from_int64_lists([[1_i64, 2_i64], nil, [] of Int64], pool: pool)
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", T.int64), Arrow::Field.new("st", struct_type), Arrow::Field.new("li", list.data_type),
  ])
  Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([7_i64, 8_i64, 9_i64], pool: pool), structs, list] of Arrow::ColumnArray)
end

describe "Nested columns in a dataset" do
  it "adapts them to the table schema" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      2.times { |i| put(store, "t/#{i}.parquet", nested_batch(pool), pool) }
      wanted = T.struct_type([{"new", T.list(T.utf8_view)}, {"x", T.int64}])
      schema = Arrow::Schema.new([
        Arrow::Field.new("li", T.list(T.int64)), Arrow::Field.new("st", wanted), Arrow::Field.new("id", T.int64),
        Arrow::Field.new("map", T.map(T.utf8_view, T.int32)), Arrow::Field.new("other", wanted),
      ])
      dataset = DS::ParquetDataset.from_prefix(store, "t", schema: schema)
      MODES.each do |parallel, _|
        batches = dataset.read_batches(pool: pool, parallel: parallel, predicates: [Pred.gt("id", 1_i64)])
        batches.size.should eq(2)
        batches.each do |batch|
          batch.columns.map(&.data_type).should eq(schema.fields.map(&.data_type))
          st = batch.columns[1].as(Arrow::StructArray)
          x = st.child("x").as(Arrow::Int64Array)
          Array.new(3) { |i| x[i] }.should eq([1, nil, 3])
          st.child("new").null_count.should eq(3)
          batch.columns[0].as(Arrow::ListArray).value_range(0).should eq({0, 2})
          batch.columns[0].null?(1).should be_true
          batch.columns[3].null_count.should eq(3)
          batch.columns[4].null_count.should eq(3)
        end
        batches.each(&.release)
      end

      wrong = Arrow::Schema.new([Arrow::Field.new("st", T.struct_type([{"x", T.utf8_view}]))])
      expect_raises(Arrow::SchemaError, "st") { DS::ParquetDataset.from_prefix(store, "t", schema: wrong).read_batches(pool: pool) }
    end
  end

  it "reads only the parts that are asked for" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      put(store, "t/0.parquet", nested_batch(pool), pool)
      dataset = DS::ParquetDataset.from_prefix(store, "t")
      batches = dataset.read_batches(columns: ["li.element", "st.s"], pool: pool)
      batches[0].schema.fields.map(&.data_type).should eq([T.list(T.int64), T.struct_type([{"s", T.utf8_view}])])
      strings = batches[0].columns[1].as(Arrow::StructArray).child("s").as(Arrow::Utf8ViewArray)
      Array.new(3) { |i| strings[i] }.should eq(["a", "b", nil])
      batches.each(&.release)
      expect_raises(Arrow::SchemaError, "no part") { dataset.plan_scan(columns: ["st.y"]) }
      expect_raises(Arrow::SchemaError) { dataset.plan_scan(columns: ["nope"]) }
    end
  end
end

# Files with ascending `id`s in small pages, and which of their rows are deleted.
private def make_table(store, pool, random : Random, files : Int32, rows : Int32, options) : {Array(DS::ParquetFileTask), Set(Int64)}
  deleted = Set(Int64).new
  tasks = Array.new(files) do |f|
    ids = Array.new(rows) { |i| f.to_i64 * rows + i }
    size = put(store, "t/#{f}.parquet", ints(ids, pool), pool, options)
    share = [0.0, 0.02, 0.6].sample(random)
    positions = (0_i64...rows).select { |i| random.rand < share || (f == 1 && 100 <= i < 300) }.to_a
    positions.each { |position| deleted << ids[position] }
    DS::ParquetFileTask.new("t/#{f}.parquet", size, deleted_positions: positions)
  end
  {tasks, deleted}
end

describe "Scans" do
  it "return the same rows with deletes, skipped pages and any number of threads" do
    DatasetSpecHelper.with_pool do |pool|
      random = Random.new(3)
      DatasetSpecHelper.with_temp_dir do |dir|
        [ObjectStore::MemoryObjectStore.new, ObjectStore::LocalObjectStore.new(dir)].each do |store|
          options = Arrow::Parquet::WriterOptions.new(page_rows: 40, row_group_size: 200)
          tasks, deleted = make_table(store, pool, random, 7, 1_000, options)
          schema = Arrow::Schema.new([Arrow::Field.new("id", T.int64, nullable: false)])
          DS::DeleteMode.each do |mode|
            30.times do |i|
              first = random.rand(7_000).to_i64
              last = first + random.rand(2_000)
              predicates = i == 0 ? [] of Pred : [Pred.gte("id", first), Pred.lt("id", last)]
              wanted = (0_i64...7_000).reject(&.in?(deleted)).select { |id| i == 0 || first <= id < last }.to_a
              MODES.each do |parallel, ordered|
                plan = DS::ParquetScanPlan.new(store, schema, tasks, predicates: predicates, delete_mode: mode, preserve_order: ordered)
                rows = int_rows(plan.read_batches(pool: pool, parallel: parallel)).compact
                rows.size.should be < 3_000 unless i == 0
                rows = rows.select { |id| i == 0 || first <= id < last }
                rows.sort! if parallel && !ordered
                rows.should eq(wanted)
              end
            end
          end
        end
      end
    end
  end

  it "split up large row groups and files" do
    DatasetSpecHelper.with_pool do |pool|
      DatasetSpecHelper.with_temp_dir do |dir|
        store = ObjectStore::LocalObjectStore.new(dir)
        rows = 300_000
        fields = Array.new(5) { |c| Arrow::Field.new("c#{c}", T.int64) } + [Arrow::Field.new("gone", T.utf8_view)]
        columns = Array.new(5) { |c| Slice(Int64).new(rows) { |i| i.to_i64 * (c + 1) * 1_000_003 } }
        arrays = columns.map do |values|
          buffer = Arrow::AlignedBuffer.allocate(rows.to_i64 * 8, pool: pool)
          values.copy_to(buffer.as_ptr(Int64), rows)
          Arrow::Int64Array.new(buffer, rows).as(Arrow::ColumnArray)
        end
        batch = Arrow::RecordBatch.new(Arrow::Schema.new(fields[0, 5]), arrays)
        put(store, "big.parquet", batch, pool, Arrow::Parquet::WriterOptions.new(row_group_size: 200_000, compression: :uncompressed))
        dataset = DS::ParquetDataset.from_paths(store, ["big.parquet"], schema: Arrow::Schema.new(fields), preserve_order: true)
        {true, false}.each do |parallel|
          batches = dataset.read_batches(pool: pool, parallel: parallel)
          batches.map(&.row_count).should eq([200_000, 100_000])
          batches.each(&.columns[5].null_count.should(be >= 100_000))
          5.times do |c|
            read = batches.flat_map { |part| Slice.new(part.columns[c].as(Arrow::Int64Array).values_ptr, part.row_count).to_a }
            (read == columns[c].to_a).should be_true
          end
          batches.each(&.release)
        end
      end
    end
  end

  it "make up large numbers of rows in several batches" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      size = put(store, "f.parquet", ints([1_i64], pool), pool)
      schema = Arrow::Schema.new([Arrow::Field.new("p", T.boolean)])
      tasks = Array.new(2) { DS::ParquetFileTask.new("f.parquet", size, row_count: 2_500_000_i64, partition_values: {"p" => "true"} of String => String?) }
      MODES.each do |parallel, ordered|
        batches = DS::ParquetScanPlan.new(store, schema, tasks, preserve_order: ordered).read_batches(pool: pool, parallel: parallel)
        batches.sum(&.row_count).should eq(5_000_000)
        batches.max_of(&.row_count).should eq(1 << 20)
        batches.each(&.release)
      end
      limited = DS::ParquetScanPlan.new(store, schema, tasks, limit: 2_600_000_i64).read_batches(pool: pool)
      limited.sum(&.row_count).should eq(2_600_000)
      limited.each(&.release)
    end
  end

  it "raise when they are cancelled, however far they got" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      tasks, _ = make_table(store, pool, Random.new(1), 20, 100, Arrow::Parquet::WriterOptions.new(row_group_size: 10))
      schema = Arrow::Schema.new([Arrow::Field.new("id", T.int64, nullable: false)])
      format = Arrow::Parquet::Format.new(pool: pool)
      plans = MODES.map { |parallel, ordered| {DS::ParquetScanPlan.new(store, schema, tasks, preserve_order: ordered).as(DS::ScanPlan), parallel} }.to_a
      plans << {DS::FileScanPlan.new(store, format, schema, tasks.map(&.path)).as(DS::ScanPlan), false}
      plans.each do |plan, parallel|
        [0, 1, 40].each do |count|
          token = Arrow::CancellationToken.new
          stream = plan.open_stream(pool: pool, cancellation: token, parallel: parallel)
          count.times { stream.next_batch.not_nil!.release }
          token.cancel("enough")
          2.times { expect_raises(Arrow::CancelledError, "enough") { stream.next_batch } }
          stream.close
        end
        expired = Arrow::CancellationToken.new(timeout: 0.seconds)
        expect_raises(Arrow::TimeoutError) { plan.read_batches(pool: pool, cancellation: expired, parallel: parallel) }

        # Closing is no reason to raise, and neither is a token cancelled after the end.
        token = Arrow::CancellationToken.new
        stream = plan.open_stream(pool: pool, cancellation: token, parallel: parallel)
        stream.next_batch.not_nil!.release
        stream.close
        stream.next_batch.should be_nil
        token.cancelled?.should be_false
        stream = plan.open_stream(pool: pool, cancellation: token, parallel: parallel)
        while batch = stream.next_batch
          batch.release
        end
        token.cancel
        stream.next_batch.should be_nil
      end
    end
  end

  it "raise the error of any file and free everything" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      tasks, _ = make_table(store, pool, Random.new(1), 12, 100, Arrow::Parquet::WriterOptions.new(row_group_size: 10))
      damaged = store.get("t/9.parquet").dup
      damaged[40] ^= 0xFF
      store.put("t/9.parquet", damaged)
      schema = Arrow::Schema.new([Arrow::Field.new("id", T.int64, nullable: false)])
      MODES.each do |parallel, ordered|
        expect_raises(Arrow::Error) { DS::ParquetScanPlan.new(store, schema, tasks, preserve_order: ordered).read_batches(pool: pool, parallel: parallel) }
        missing = tasks + [DS::ParquetFileTask.new("t/none.parquet", 1_i64)]
        expect_raises(Exception) { DS::ParquetScanPlan.new(store, schema, missing, preserve_order: ordered).read_batches(pool: pool, parallel: parallel) }
        lost = tasks[0, 3].map { |task| DS::ParquetFileTask.new(task.path, task.size, delete_file_paths: [{"gone.parquet", 5_i64}]) }
        expect_raises(DS::MissingFileError, "gone.parquet") { DS::ParquetScanPlan.new(store, schema, lost, preserve_order: ordered).read_batches(pool: pool, parallel: parallel) }
      end
    end
  end
end
