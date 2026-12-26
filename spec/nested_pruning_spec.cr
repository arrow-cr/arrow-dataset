require "./spec_helper"

private alias DS = Arrow::Dataset
private alias P = Arrow::Predicate
private alias T = Arrow::DataType

private def field(name : String, type : T, id : Int32) : Arrow::Field
  Arrow::Field.new(name, type, metadata: {DS::SchemaMapping::FIELD_ID_KEY => id.to_s})
end

# Two row groups: `a` ascends from 0 and `b` descends from 1000, both also in `s`.
private def put(store, path : String, pool) : DS::ParquetFileTask
  size = 200
  values = ->(kind : Symbol) { Array.new(size) { |i| (kind == :up ? i : 1000 - i).to_i64 } }
  type = T.struct_type([field("a", T.int64, 2), field("b", T.int64, 3)])
  part = Arrow::StructArray.new(["a", "b"], ([
    Arrow::Int64Array.from_values(values.call(:up), pool: pool),
    Arrow::Int64Array.from_values(values.call(:down), pool: pool),
  ] of Arrow::ColumnArray), size, nil, type)
  schema = Arrow::Schema.new([field("s", type, 1), field("id", T.int64, 4)])
  batch = Arrow::RecordBatch.new(schema, [part, Arrow::Int64Array.from_values(values.call(:up), pool: pool)] of Arrow::ColumnArray)
  io = IO::Memory.new
  options = Arrow::Parquet::WriterOptions.new(row_group_size: 100, bloom_filter_columns: ["s.b"], write_page_index: false)
  Arrow::Parquet::Writer.write_batches([batch], schema, io, pool, options)
  batch.release
  store.put(path, io.to_slice)
  DS::ParquetFileTask.new(path: path, size: io.bytesize.to_i64)
end

private def pruned(store, tasks, schema, predicate : P, pool, mapping = nil, **options) : {Int32, Int64}
  metrics = Arrow::Stats::ReadMetrics.new
  tasks = tasks.map { |task| DS::ParquetFileTask.new(path: task.path, size: task.size, mapping: mapping) }
  dataset = DS::ParquetDataset.new(store, tasks, schema, **options)
  # The column in question need not be read.
  batches = dataset.read_batches(columns: ["id"], predicates: [predicate], pool: pool, metrics: metrics)
  {batches.sum(&.row_count), metrics.row_groups_pruned}
ensure
  batches.try(&.each(&.release))
end

describe "Dataset pruning by fields of structs" do
  it "skips row groups, however the table calls and orders the fields" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      tasks = {"1.parquet", "2.parquet"}.map { |path| put(store, path, pool) }.to_a
      same = Arrow::Schema.new([field("s", T.struct_type([field("a", T.int64, 2), field("b", T.int64, 3)]), 1), field("id", T.int64, 4)])
      pruned(store, tasks, same, P.lt("s.a", 50), pool).should eq({200, 2})
      pruned(store, tasks, same, P.eq("s.b", 950), pool).should eq({200, 2})
      pruned(store, tasks, same, P.gt("s.a", 500), pool).should eq({0, 4})
      # Literals get the type of the field.
      pruned(store, tasks, same, P.lt("s.a", "x"), pool).should eq({400, 0})

      # The names of the two fields changed places.
      swapped = Arrow::Schema.new([field("id", T.int64, 4), field("part", T.struct_type([field("a", T.int64, 3), field("b", T.int64, 2)]), 1)])
      by_id = DS::SchemaMapping.by_field_id
      pruned(store, tasks, swapped, P.lt("part.b", 50), pool, by_id).should eq({200, 2})
      pruned(store, tasks, swapped, P.lt("part.a", 850), pool, by_id).should eq({200, 2})
      # Neither what the file calls it nor what it lacks prunes anything.
      pruned(store, tasks, swapped, P.gt("s.a", 500), pool, by_id).should eq({400, 0})
      wider = Arrow::Schema.new([field("id", T.int64, 4), field("s", T.struct_type([field("a", T.float64, 2), field("new", T.int64, 9)]), 1)])
      pruned(store, tasks, wider, P.is_not_null("s.new"), pool, by_id).should eq({400, 0})
      pruned(store, tasks, wider, P.lt("s.a", 50), pool, by_id).should eq({400, 0})

      cased = Arrow::Schema.new([field("ID", T.int64, 4), field("S", T.struct_type([field("A", T.int64, 2)]), 1), field("id", T.int64, 4)])
      pruned(store, tasks, cased, P.lt("S.A", 50), pool, case_insensitive: true).should eq({200, 2})
    end
  end

  it "keeps the filters of a field apart from those of columns" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      tasks = [put(store, "1.parquet", pool)]
      cache = Arrow::Parquet::BloomFilterCache.new
      schema = Arrow::Schema.new([field("s", T.struct_type([field("b", T.int64, 3)]), 1), field("id", T.int64, 4)])
      2.times do
        pruned(store, tasks, schema, P.eq("s.b", 950), pool, bloom_cache: cache).should eq({100, 1})
      end
      {cache.size, cache.hits}.should eq({1, 1})
    end
  end
end
