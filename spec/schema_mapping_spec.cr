require "./spec_helper"

private alias DS = Arrow::Dataset
private alias PQ = Arrow::Parquet
private alias T = Arrow::DataType
private alias F = Arrow::Field
private alias M = DS::SchemaMapping
private alias Columns = Array(Arrow::ColumnArray)

private US = Arrow::TimeUnit::Microsecond

private def f(name : String, type : T, id : Int32? = nil, nullable = true) : F
  F.new(name, type, nullable: nullable, metadata: id ? {M::FIELD_ID_KEY => id.to_s} : nil)
end

private def number(column : Arrow::ColumnArray, i : Int32) : String
  {% for type in %w(Int8 Int16 Int32 Int64 UInt8 UInt16 UInt32 UInt64 Float16 Float32 Float64 Decimal128 Int256) %}
    return column[i].to_s if column.is_a?(Arrow::{{ type.id }}Array)
  {% end %}
  raise "unexpected #{column.class}"
end

# Shows the values of all kinds of columns that are used here.
private def show(column : Arrow::ColumnArray, i : Int32) : String
  return "null" if column.null?(i)
  case column
  when Arrow::StructArray
    "{#{column.data_type.struct_fields.map_with_index { |(name, _), k| "#{name}:#{show(column.child(k), i)}" }.join(",")}}"
  when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray
    first, last = column.value_range(i)
    "[#{(first...last).join(",") { |k| show(column.values, k) }}]"
  when Arrow::MapArray
    first, last = column.entry_range(i)
    "<#{(first...last).join(",") { |k| "#{show(column.keys, k)}=#{show(column.values, k)}" }}>"
  when Arrow::DictionaryArray                              then show(column.values, column.key_at(i))
  when Arrow::RunEndEncodedArray                           then show(column.values, column.physical_index(i))
  when Arrow::BinaryViewArray, Arrow::FixedSizeBinaryArray then column[i].not_nil!.hexstring
  when Arrow::Utf8ViewArray, Arrow::BooleanArray           then column[i].to_s
  else                                                          number(column, i)
  end
end

private def put(store, path : String, schema : Arrow::Schema, columns : Columns, pool, options = PQ::WriterOptions.new) : DS::ParquetFileTask
  batch = Arrow::RecordBatch.new(schema, columns)
  size = DS::ParquetIO.write_batches(store, path, schema, [batch], pool, options)
  batch.release
  DS::ParquetFileTask.new(path, size)
end

# Reads the file sequentially and in parallel, with rows picked, sliced and deleted.
private def scan(store, task, schema, pool, mapping = nil, predicates = [] of Arrow::Predicate, read_schema = nil, deleted = nil) : Array(String)
  results = [false, true].flat_map do |parallel|
    [DS::DeleteMode::Materialize, DS::DeleteMode::SelectionVector].map do |mode|
      task = DS::ParquetFileTask.new(task.path, task.size, deleted_positions: deleted, column_mapping: task.column_mapping, partition_values: task.partition_values)
      plan = DS::ParquetScanPlan.new(store, schema, [task, task], predicates: predicates, mapping: mapping, read_schema: read_schema, delete_mode: mode)
      rows = [] of String
      plan.read_batches(pool: pool, parallel: parallel).each do |batch|
        batch.schema.should eq(plan.schema)
        batch.columns.each(&.validate!(values: true))
        count = batch.columns[0].length
        picked = batch.selection.try { |selection| Array.new(selection.length) { |i| selection.indices_ptr[i].to_i32 } } || (0...count).to_a
        picked.each { |i| rows << batch.columns.join(" ") { |column| show(column, i) } }
        batch.release
      end
      rows.size.even?.should be_true
      rows[0, rows.size // 2].should eq(rows[rows.size // 2..])
      rows[0, rows.size // 2]
    end
  end
  results.uniq.size.should eq(1)
  results[0]
end

private def i64s(values, pool) : Arrow::ColumnArray
  Arrow::Int64Array.from_nullable(values.map(&.as(Int64?)), pool: pool)
end

private def texts(values, pool) : Arrow::ColumnArray
  Arrow::Utf8ViewArray.from_nullable(values.map(&.as(String?)), pool: pool)
end

private def offsets(values : Array(Int32), pool) : Arrow::AlignedBuffer
  buffer = Arrow::AlignedBuffer.allocate(values.size * 4_i64, pool: pool, zero: false)
  values.each_with_index { |value, i| buffer.as_ptr(Int32)[i] = value }
  buffer
end

# id: Int64, people: List<Struct<name, address: Struct<city, zip: Int32>>>, tags: Map<Utf8, Struct<a, b>>, with field IDs.
private def nested_file(store, pool, ids = true) : DS::ParquetFileTask
  id = ->(number : Int32) { ids ? number : nil }
  address = T.struct_type([f("city", T.utf8_view, id.call(6)), f("zip", T.int32, id.call(7))])
  person = T.struct_type([f("name", T.utf8_view, id.call(4)), f("address", address, id.call(5))])
  tag = T.struct_type([f("a", T.int64, id.call(11)), f("b", T.int64, id.call(12))])
  schema = Arrow::Schema.new([
    f("id", T.int64, id.call(1), nullable: false),
    f("people", T.list(f("element", person, id.call(3))), id.call(2)),
    f("tags", T.map(f("key", T.utf8_view, id.call(9), nullable: false), f("value", tag, id.call(10))), id.call(8)),
  ])
  zip = Arrow::Int32Array.from_nullable([1, nil, 3], pool: pool)
  cities = Arrow::StructArray.new(["city", "zip"], [texts(["Oslo", nil, "Bern"], pool), zip] of Arrow::ColumnArray, 3, nil, address)
  people = Arrow::StructArray.new(["name", "address"], [texts(["Ann", "Bo", "Cy"], pool), cities] of Arrow::ColumnArray, 3, nil, person)
  list = Arrow::ListArray.new(offsets([0, 2, 2, 3], pool), people, 3, nil, 0, schema[1].data_type)
  tags = Arrow::StructArray.new(["a", "b"], [i64s([1_i64, 2_i64], pool), i64s([10_i64, 20_i64], pool)] of Arrow::ColumnArray, 2, nil, tag)
  entries = Arrow::StructArray.new(["key", "value"], [texts(["x", "y"], pool), tags] of Arrow::ColumnArray, 2, nil, T.struct_type([schema[2].data_type.child_field(0), schema[2].data_type.child_field(1)]))
  map = Arrow::MapArray.new(offsets([0, 1, 1, 2], pool), entries, 3, nil, 0, schema[2].data_type)
  put(store, "nested#{ids}.parquet", schema, [i64s([1_i64, 2_i64, 3_i64], pool), list, map] of Arrow::ColumnArray, pool)
end

describe Arrow::Dataset::SchemaMapping do
  it "finds renamed, moved, added and dropped fields by ID at every level" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      # `city` and `zip` change places and names, `a` and `b` swap names, `name` is gone, and
      # there are new fields, one of which has the name of a dropped one.
      address = T.struct_type([f("city", T.int64, 7), f("place", T.utf8_view, 6), f("zip", T.utf8_view, 99)])
      person = T.struct_type([f("where", address, 5), f("name", T.int32, 98)])
      tag = T.struct_type([f("b", T.int64, 11), f("a", T.int64, 12), f("c", T.boolean, 97)])
      table = Arrow::Schema.new([
        f("attributes", T.map(f("key", T.utf8_view, 9, nullable: false), f("value", tag, 10)), 8),
        f("id", T.utf8_view, 50),
        f("persons", T.list(f("element", person, 3)), 2),
        f("key", T.int64, 1),
      ])
      by_id = [
        "<x={b:1,a:10,c:null}> null [{where:{city:1,place:Oslo,zip:null},name:null},{where:{city:null,place:null,zip:null},name:null}] 1",
        "<> null [] 2",
        "<y={b:2,a:20,c:null}> null [{where:{city:3,place:Bern,zip:null},name:null}] 3",
      ]
      scan(store, nested_file(store, pool), table, pool, M.by_field_id).should eq(by_id)
      scan(store, nested_file(store, pool), table, pool, M.by_field_id, deleted: [1_i64]).should eq([by_id[0], by_id[2]])

      # Without IDs in the file, the names that belong to them are used. What has none is not there.
      names = {1 => ["id"], 2 => ["gone", "people"], 5 => ["address"], 6 => ["city"], 7 => ["zip"], 8 => ["tags"], 11 => ["a"], 12 => ["b"]}
      scan(store, nested_file(store, pool, ids: false), table, pool, M.by_field_id(names)).should eq(by_id)
      # IDs in the file do not matter if names are asked for. What has none keeps the one in the table.
      names.merge!({50 => ["none"], 97 => ["none"], 98 => ["none"], 99 => ["none"]})
      scan(store, nested_file(store, pool), table, pool, M.by_mapped_name(names)).should eq(by_id)
      swapped = names.merge({11 => ["b"], 12 => ["a"]})
      scan(store, nested_file(store, pool), table, pool, M.by_mapped_name(swapped))[0].should start_with("<x={b:10,a:1,c:null}>")
    end
  end

  it "fills in default values at every level" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      inner = T.struct_type([f("n", T.int32, 21), f("none", T.utf8_view, 22)])
      person = T.struct_type([f("name", T.utf8_view, 4), f("rank", T.decimal128(9, 2), 23)])
      table = Arrow::Schema.new([
        f("persons", T.list(f("element", person, 3)), 2), f("added", inner, 20), f("plain", inner, 30), f("text", T.utf8_view, 24),
      ])
      mapping = M.by_field_id(defaults: {20 => "{}", 21 => "7", 23 => "1.50", 24 => ""})
      scan(store, nested_file(store, pool), table, pool, mapping).should eq([
        "[{name:Ann,rank:150},{name:Bo,rank:150}] {n:7,none:null} null ", "[] {n:7,none:null} null ", "[{name:Cy,rank:150}] {n:7,none:null} null ",
      ])
      # Also if nothing has to be read, with values of partitions first.
      task = nested_file(store, pool)
      only = Arrow::Schema.new([table[1], table[3]])
      scan(store, task, only, pool, mapping).should eq(["{n:7,none:null} "] * 3)
      task = DS::ParquetFileTask.new(task.path, task.size, partition_values: {"text" => "p"} of String => String?)
      scan(store, task, only, pool, mapping).should eq(["{n:7,none:null} p"] * 3)

      # What may not be null needs one.
      strict = Arrow::Schema.new([f("text", T.utf8_view, 24, nullable: false)])
      scan(store, task, strict, pool, M.by_field_id(defaults: {24 => "x"})).should eq(["p"] * 3)
      task = nested_file(store, pool)
      scan(store, task, strict, pool, M.by_field_id(defaults: {24 => "x"})).should eq(["x"] * 3)
      expect_raises(Arrow::SchemaError, "\"text\" may not be null") { scan(store, task, strict, pool, M.by_field_id) }
      inside = Arrow::Schema.new([f("persons", T.list(f("element", T.struct_type([f("name", T.utf8_view, 4), f("rank", T.int32, 23, nullable: false)]), 3)), 2)])
      expect_raises(Arrow::SchemaError, "\"rank\" may not be null") { scan(store, task, inside, pool, M.by_field_id) }

      bad = M.by_field_id(defaults: {24 => "x", 21 => "seven", 20 => "{}"})
      expect_raises(Arrow::Error, "seven") { scan(store, task, table, pool, bad) }
      expect_raises(Arrow::UnsupportedError, "added") { scan(store, task, table, pool, M.by_field_id(defaults: {20 => "[1]"})) }
    end
  end

  it "reads only the wanted parts, and says where a struct is null without any" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      type = T.struct_type([f("x", T.list(T.int64), 2), f("y", T.int32, 3)])
      lists = Arrow::ListArray.new(offsets([0, 1, 1, 2], pool), i64s([5_i64, 6_i64], pool), 3)
      validity = Arrow::ValidityBitmap.new_filled(3, true, pool: pool)
      validity.release
      builder = Arrow::ValidityBitmapBuilder.new(3, pool: pool)
      {true, false, true}.each { |valid| builder.append(valid) }
      column = Arrow::StructArray.new(["x", "y"], [lists, Arrow::Int32Array.from_values([1, 2, 3], pool: pool)] of Arrow::ColumnArray, 3, builder.finish, type)
      task = put(store, "s.parquet", Arrow::Schema.new([f("s", type, 1)]), [column] of Arrow::ColumnArray, pool)
      added = Arrow::Schema.new([f("s", T.struct_type([f("z", T.int32, 9)]), 1)])
      scan(store, task, added, pool, M.by_field_id).should eq(["{z:null}", "null", "{z:null}"])
      scan(store, task, added, pool, M.by_field_id(defaults: {9 => "4"})).should eq(["{z:4}", "null", "{z:4}"])
      # The same by name.
      scan(store, task, added, pool).should eq(["{z:null}", "null", "{z:null}"])
    end
  end

  it "does not prune by the statistics of another column" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      file = Arrow::Schema.new([f("a", T.int64, 1), f("b", T.int64, 2)])
      task = put(store, "ab.parquet", file, [i64s([1_i64], pool), i64s([100_i64], pool)] of Arrow::ColumnArray, pool)
      table = Arrow::Schema.new([f("b", T.int64, 1), f("a", T.int64, 3)])
      scan(store, task, table, pool, M.by_field_id, [Arrow::Predicate.eq("b", 1_i64)]).should eq(["1 null"])
      scan(store, task, table, pool, M.by_field_id, [Arrow::Predicate.eq("b", 100_i64)]).should be_empty
      # This `a` is another one than that in the file.
      scan(store, task, table, pool, M.by_field_id(defaults: {3 => "50"}), [Arrow::Predicate.eq("a", 50_i64)]).should eq(["1 50"])
      # A mapping by name works alike.
      mapped = DS::ParquetFileTask.new(task.path, task.size, column_mapping: {"b" => "a", "a" => "gone"})
      scan(store, mapped, table, pool, predicates: [Arrow::Predicate.eq("a", 50_i64)]).should eq(["1 null"])
    end
  end

  it "needs a reader for shredded Variants, and only for those" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      binary = ->(values : Array(String?)) { Arrow::BinaryViewArray.from_nullable(values.map(&.try(&.to_slice)), pool: pool).as(Arrow::ColumnArray) }
      plain = T.struct_type([f("metadata", T.binary_view, nullable: false), f("value", T.binary_view)])
      tagged = ->(type : T) { Arrow::Schema.new([F.new("v", type, metadata: {"ARROW:extension:name" => "arrow.parquet.variant", M::FIELD_ID_KEY => "1"})]) }
      whole = Arrow::StructArray.new(["metadata", "value"], [binary.call(["m"] of String?), binary.call(["v"] of String?)], 1, nil, plain)
      task = put(store, "plain.parquet", tagged.call(plain), [whole] of Arrow::ColumnArray, pool)
      scan(store, task, tagged.call(plain), pool, M.by_field_id).should eq(["{metadata:6d,value:76}"])

      shredded = T.struct_type([f("metadata", T.binary_view, nullable: false), f("value", T.binary_view), f("typed_value", T.int64)])
      column = Arrow::StructArray.new(["metadata", "value", "typed_value"], [
        binary.call(["m", "m"] of String?), binary.call(["v", nil] of String?), i64s([nil, 65_i64], pool),
      ], 2, nil, shredded)
      task = put(store, "shredded.parquet", tagged.call(shredded), [column] of Arrow::ColumnArray, pool)
      expect_raises(Arrow::UnsupportedError, "shredded Variant") { scan(store, task, tagged.call(plain), pool, M.by_field_id) }
      scan(store, task, tagged.call(shredded), pool, M.by_field_id).should eq(["{metadata:6d,value:76,typed_value:null}", "{metadata:6d,value:null,typed_value:65}"])

      reader = M::VariantReader.new do |found, type, memory|
        typed = found.child(2).as(Arrow::Int64Array)
        values = Array.new(found.length) { |i| typed[i].try { |value| Bytes[value] } || found.child(1).as(Arrow::BinaryViewArray)[i] }
        Arrow::StructArray.new(["metadata", "value"], [found.child(0).retain, Arrow::BinaryViewArray.from_nullable(values, pool: memory)] of Arrow::ColumnArray, found.length, nil, type).as(Arrow::ColumnArray)
      end
      scan(store, task, tagged.call(plain), pool, M.by_field_id(variant_reader: reader)).should eq(["{metadata:6d,value:76}", "{metadata:6d,value:41}"])
      # One that does something else is found out.
      expect_raises(Arrow::SchemaError, "Variant reader") do
        scan(store, task, tagged.call(plain), pool, M.by_name(variant_reader: M::VariantReader.new { |found, _, _| found.retain.as(Arrow::ColumnArray) }))
      end
    end
  end
end

describe "Scanning with too little memory" do
  it "releases all that it has" do
    store = ObjectStore::MemoryObjectStore.new
    flat = nested = nil
    DatasetSpecHelper.with_pool do |pool|
      ids = Arrow::Int32Array.from_values((0...30).to_a, pool: pool)
      flat = put(store, "flat.parquet", Arrow::Schema.new([f("id", T.int32, 1)]), [ids] of Arrow::ColumnArray, pool)
      nested = nested_file(store, pool)
    end
    address = T.struct_type([f("place", T.utf8_view, 6), f("zip", T.decimal128(12, 2), 7), f("new", T.utf8_view, 99)])
    people = T.list_view(f("element", T.struct_type([f("address", address, 5)]), 3))
    {
      {flat, [f("id", T.int32, 1), f("n", T.int32)]}, {flat, [f("id", T.decimal256(50, 2), 1), f("text", T.utf8_view, 99)]},
      {nested, [f("people", people, 2), f("s", T.struct_type([f("a", T.list(T.int8)), f("b", T.utf8_view, 99)]), 98)]},
    }.each do |file, fields|
      mapping = M.by_field_id(defaults: {98 => "{}", 99 => "longer than twelve bytes"})
      { {nil, false}, {[1_i64], false}, {[1_i64], true} }.each do |deleted, parallel|
        task = DS::ParquetFileTask.new(file.not_nil!.path, file.not_nil!.size, deleted_positions: deleted)
        [DS::DeleteMode::Materialize, DS::DeleteMode::SelectionVector].each do |mode|
          plan = DS::ParquetScanPlan.new(store, Arrow::Schema.new(fields), [task, task], mapping: mapping, delete_mode: mode)
          read = 0
          (64_i64..16_384_i64).step(parallel ? 448 : 64) do |limit|
            pool = Arrow::MemoryPool.new(limit_bytes: limit)
            stream = plan.open_stream(pool: pool, parallel: parallel)
            begin
              while batch = stream.next_batch
                read += 1
                batch.release
              end
            rescue Arrow::MemoryLimitError
            ensure
              stream.close
            end
            {limit, pool.used_bytes, pool.live_allocations}.should eq({limit, 0_i64, 0_i64})
          end
          read.should be > 1
        end
      end
    end
  end
end

describe "Reading a file with the types that a table has now" do
  it "widens numbers, decimals and dates, also in nested columns" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      int = Arrow::Int32Array.from_nullable([-7, nil], pool: pool)
      long = i64s([Int64::MIN, nil], pool)
      money = Arrow::Decimal128Array.from_nullable([-125_i128, nil], 9, 2, pool: pool)
      half = Arrow::Float16Array.from_nullable([Arrow::Float16.new(1.5), nil], pool: pool)
      real = Arrow::Float32Array.from_nullable([0.1_f32, nil], pool: pool)
      days = Arrow::Int32Array.from_nullable([-1, nil], pool: pool)
      day = Arrow::Int32Array.new(days.values.retain, 2, days.validity.try(&.retain), T.date32)
      days.release
      types = {"int" => T.int32, "long" => T.int64, "money" => T.decimal128(9, 2), "half" => T.float16, "real" => T.float32, "day" => T.date32}
      columns = [int, long, money, half, real, day] of Arrow::ColumnArray
      nested = Arrow::StructArray.new(types.keys, columns.map(&.retain), 2)
      schema = Arrow::Schema.new(types.map { |name, type| f(name, type) } + [f("s", nested.data_type)])
      task = put(store, "types.parquet", schema, columns + [nested] of Arrow::ColumnArray, pool)
      wide = "-0.10000000149011612".lchop('-')
      {
        {"int", T.int64, "-7"}, {"int", T.float64, "-7.0"}, {"int", T.decimal128(12, 2), "-700"}, {"int", T.decimal64(10, 0), "-7"},
        {"int", T.decimal256(50, 30), "-7#{"0" * 30}"}, {"long", T.decimal128(20, 1), "#{Int64::MIN}0"}, {"long", T.decimal256(60, 2), "#{Int64::MIN}00"},
        {"money", T.decimal128(20, 4), "-12500"}, {"money", T.decimal256(50, 2), "-125"}, {"money", T.decimal256(50, 5), "-125000"}, {"money", T.decimal64(18, 2), "-125"},
        {"half", T.float32, "1.5"}, {"half", T.float64, "1.5"}, {"real", T.float64, wide},
        {"day", T.timestamp(US), "-86400000000"}, {"day", T.timestamp(Arrow::TimeUnit::Millisecond), "-86400000"}, {"day", T.date64, "-86400000"},
      }.each do |name, type, shown|
        scan(store, task, Arrow::Schema.new([f(name, type)]), pool).should eq([shown, "null"])
        part = Arrow::Schema.new([f("s", T.struct_type([f("more", T.int8), f(name, type)]))])
        scan(store, task, part, pool).should eq(["{more:null,#{name}:#{shown}}", "{more:null,#{name}:null}"])
      end
      {
        {"int", T.int16}, {"int", T.decimal128(9, 0)}, {"int", T.utf8_view}, {"long", T.float64}, {"long", T.decimal128(18, 0)}, {"money", T.decimal128(9, 3)},
        {"money", T.decimal128(18, 1)}, {"real", T.float16}, {"day", T.int32},
      }.each do |name, type|
        expect_raises(Arrow::SchemaError, name) { scan(store, task, Arrow::Schema.new([f(name, type)]), pool) }
        expect_raises(Arrow::SchemaError, "s.#{name}") { scan(store, task, Arrow::Schema.new([f("s", T.struct_type([f(name, type)]))]), pool) }
      end
      late = Arrow::Schema.new([f("day", T.timestamp(Arrow::TimeUnit::Nanosecond))])
      far = put(store, "far.parquet", Arrow::Schema.new([f("day", T.date32)]), [Arrow::ColumnArray.empty(T.date32, pool)] of Arrow::ColumnArray, pool)
      scan(store, far, late, pool).should be_empty
    end
  end

  it "reads values as another type that is stored alike, whatever kind of list they are in" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      times = i64s([3_600_000_000_i64, 1_i64], pool).as(Arrow::Int64Array)
      time = Arrow::Int64Array.new(times.values.retain, 2, nil, T.time64(US))
      times.release
      fixed = Arrow::FixedSizeBinaryArray.from_values([Bytes[1, 2], Bytes[3, 4]], 2, pool: pool)
      list = Arrow::FixedSizeListArray.new(fixed.retain, 1, 2)
      schema = Arrow::Schema.new([f("time", time.data_type), f("fixed", fixed.data_type), f("list", list.data_type)])
      task = put(store, "alike.parquet", schema, [time, fixed, list] of Arrow::ColumnArray, pool)
      {
        [T.time64(US), T.fixed_size_binary(2), T.fixed_size_list(T.fixed_size_binary(2), 1)],
        [T.int64, T.binary_view, T.list(T.binary_view)],
        [T.int64, T.binary_view, T.list_view(T.fixed_size_binary(2))],
      }.each do |types|
        table = Arrow::Schema.new([f("time", types[0]), f("fixed", types[1]), f("list", types[2])])
        scan(store, task, table, pool).should eq(["3600000000 0102 [0102]", "1 0304 [0304]"])
      end
    end
  end

  it "reads INT96 timestamps in the unit of the table" do
    DatasetSpecHelper.with_pool do |pool|
      io = IO::Memory.new
      io.write("PAR1".to_slice)
      page = IO::Memory.new
      # The year 9999 does not fit into nanoseconds.
      { {0_i64, 2_440_588}, {1_000_i64, 5_373_484} }.each { |nanos, day| page.write_bytes(nanos, IO::ByteFormat::LittleEndian); page.write_bytes(day, IO::ByteFormat::LittleEndian) }
      start = io.pos.to_i64
      PQ::PageHeader.new(page.bytesize, page.bytesize, 2).write_thrift(PQ::Thrift::Writer.new(io))
      io.write(page.to_slice)
      size = io.pos.to_i64 - start
      chunk = PQ::ColumnChunkMeta.new(physical_type: PQ::PhysicalType::Int96, encodings: [PQ::Encoding::Plain], path_in_schema: ["at"], codec: PQ::Compression::Uncompressed,
        num_values: 2_i64, total_uncompressed_size: size, total_compressed_size: size, data_page_offset: start)
      elements = [PQ::SchemaElement.new("schema", num_children: 1), PQ::SchemaElement.new("at", PQ::PhysicalType::Int96, PQ::Repetition::Required)]
      footer = IO::Memory.new
      PQ::FileMetaData.new(elements, 2_i64, [PQ::RowGroupMeta.new([chunk], size, 2_i64)]).write_thrift(PQ::Thrift::Writer.new(footer))
      io.write(footer.to_slice)
      io.write_bytes(footer.bytesize, IO::ByteFormat::LittleEndian)
      io.write("PAR1".to_slice)
      store = ObjectStore::MemoryObjectStore.new
      store.put("int96.parquet", io.to_slice)
      task = DS::ParquetFileTask.new("int96.parquet", io.bytesize.to_i64)
      scan(store, task, Arrow::Schema.new([f("at", T.timestamp(US, "UTC"))]), pool).should eq(["0", "253402214400000001"])
      expect_raises(Arrow::Error, "64 bits") { scan(store, task, Arrow::Schema.new([f("at", T.timestamp(Arrow::TimeUnit::Nanosecond))]), pool) }
    end
  end
end

describe Arrow::Dataset::SchemaEvolution do
  it "knows what Delta and Iceberg allow" do
    se = DS::SchemaEvolution
    timestamp, instant = T.timestamp(US), T.timestamp(US, "UTC")
    # from, to, lossless, Delta, Iceberg
    {
      {T.int8, T.int16, true, true, false}, {T.int8, T.float64, true, true, false}, {T.int8, T.decimal128(10, 0), true, true, false},
      {T.int8, T.decimal128(5, 0), true, false, false}, {T.int32, T.int64, true, true, true}, {T.int32, T.float64, true, true, false},
      {T.int32, T.decimal128(12, 2), true, true, false}, {T.int32, T.decimal128(11, 2), false, false, false}, {T.int32, T.float32, false, false, false},
      {T.int64, T.decimal128(20, 0), true, true, false}, {T.int64, T.decimal128(19, 0), true, false, false}, {T.int64, T.decimal128(18, 0), false, false, false},
      {T.int64, T.float64, false, false, false}, {T.float32, T.float64, true, true, true}, {T.float64, T.float32, false, false, false},
      {T.decimal128(10, 2), T.decimal128(12, 2), true, true, true}, {T.decimal128(10, 2), T.decimal128(12, 4), true, true, false},
      {T.decimal128(10, 2), T.decimal128(12, 5), false, false, false}, {T.decimal32(9, 2), T.decimal256(40, 2), true, true, true},
      {T.date32, timestamp, true, true, true}, {T.date32, instant, true, false, false}, {T.date32, T.int32, false, false, false},
      {T.null, T.utf8_view, true, false, true}, {T.uint8, T.uint16, true, false, false}, {T.utf8_view, T.binary_view, false, false, false},
      {T.int32, T.int32, true, true, true},
    }.each do |from, to, lossless, delta, iceberg|
      {from.to_s, to.to_s, se.can_widen?(from, to), se.can_widen?(from, to, :delta), se.can_widen?(from, to, :iceberg)}.should eq({from.to_s, to.to_s, lossless, delta, iceberg})
    end
  end
end

describe "ColumnAdapter.constant and .nulls" do
  it "make columns of every type" do
    DatasetSpecHelper.with_pool do |pool|
      {
        {T.boolean, "true", "true"}, {T.int8, "-1", "-1"}, {T.uint64, "18446744073709551615", "18446744073709551615"}, {T.float32, "1.5", "1.5"},
        {T.float16, "-0.5", "-0.5"}, {T.utf8_view, "a string that is long", "a string that is long"}, {T.binary_view, "ab", "6162"},
        {T.date32, "1970-01-02", "1"}, {T.date64, "1970-01-02", "86400000"}, {T.timestamp(US), "1970-01-01 00:00:01", "1000000"},
        {T.time32, "00:00:01.5", "1500"}, {T.time64(US), "23:59:59.999999", "86399999999"}, {T.time64, "12:30", "45000000000000"},
        {T.time32(Arrow::TimeUnit::Second), "00:01:00.000", "60"}, {T.decimal32(9, 2), "-1.5", "-150"}, {T.decimal64(18, 0), "7", "7"},
        {T.decimal128(38, 2), "1", "100"}, {T.decimal256(20, 2), "1.25", "125"}, {T.decimal256(76, 3), "-#{"9" * 73}.5", "-#{"9" * 73}500"},
        {T.decimal256(50, 2), "1.25e3", "125000"}, {T.decimal256(50, 2), "-12500E-2", "-12500"}, {T.decimal256(76, 0), "1e75", "1#{"0" * 75}"}, {T.decimal256(50, 2), ".5", "50"},
        {T.decimal256(50, 2), "0e99999", "0"}, {T.decimal256(40, 1), "#{"1" * 39}0000e-4", "#{"1" * 39}0"},
        {T.fixed_size_binary(2), "ab", "6162"}, {T.fixed_size_binary(2), "00fF", "00ff"},
        {T.fixed_size_binary(16), "00112233-4455-6677-8899-aabbccddeeff", "00112233445566778899aabbccddeeff"},
        {T.dictionary(T.int32, T.utf8_view), "eu", "eu"}, {T.dictionary(T.int32, T.decimal256(40, 1)), "1.5", "15"},
        {T.run_end_encoded(T.time32), "00:00:01", "1000"}, {T.run_end_encoded(T.utf8_view, T.int64), "eu", "eu"},
        # Numbers mean the same as in predicates, which leave out files by them.
        {T.date64, "86400000", "86400000"}, {T.float16, "0.1", "0.099975586"}, {T.float64, "-0.0", "-0.0"}, {T.float32, "-0", "-0.0"},
      }.each do |type, text, shown|
        column = DS::ColumnAdapter.constant(type, text, 3, pool)
        {column.data_type, column.length, show(column, 0), show(column, 2)}.should eq({type, 3, shown, shown})
        column.release
      end
      {
        {T.time32, "24:00:00"}, {T.date64, "1970-01-01 12:00:00"}, {T.dictionary(T.int32, T.int8), "300"}, {T.time32, "00:00:00.0001"}, {T.time64, "noon"}, {T.decimal32(9, 2), "1.555"}, {T.decimal256(40, 2), "1.555"},
        {T.decimal256(40, 2), "1" * 39}, {T.decimal256(40, 2), "1e38"}, {T.decimal256(40, 2), "1e-3"}, {T.decimal256(40, 2), "1e"}, {T.decimal256(40, 2), "."}, {T.decimal256(40, 2), "1e999999999999"}, {T.fixed_size_binary(2), "abc"}, {T.fixed_size_binary(2), "zzzz"}, {T.float16, "x"}, {T.null, "1"}, {T.list(T.int32), "[]"},
      }.each { |type, text| expect_raises(Arrow::Error, text) { DS::ColumnAdapter.constant(type, text, 1, pool) } }

      [
        T.null, T.boolean, T.int8, T.float16, T.time32, T.time64, T.date64, T.decimal32, T.decimal64, T.decimal128, T.decimal256, T.fixed_size_binary(3), T.utf8_view, T.interval,
        T.list(T.int32), T.list_view(T.int32), T.fixed_size_list(T.fixed_size_binary(1), 2), T.map(T.utf8_view, T.time32), T.dictionary(T.int32, T.utf8_view),
        T.run_end_encoded(T.utf8_view), T.run_end_encoded(T.int8, T.int16),
        T.struct_type([f("a", T.float16, nullable: false), f("b", T.list(T.decimal256(50, 2)))]),
      ].each do |type|
        column = DS::ColumnAdapter.nulls(type, 3, pool)
        column.validate!(values: true)
        {column.data_type, column.length, column.null_count}.should eq({type, 3, 3})
        column.release
      end
    end
  end
end
