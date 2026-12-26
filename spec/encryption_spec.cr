require "./spec_helper"
require "arrow-parquet/encryption"

private alias PQ = Arrow::Parquet
private alias DS = Arrow::Dataset

private def key(i : Int32) : Bytes
  "0123456789abcde#{i}".to_slice
end

private def encrypted(i : Int32, **options) : PQ::WriterOptions
  PQ::WriterOptions.new(encryption: PQ::FileEncryption.new(key(i), **options), page_rows: 10)
end

private def ids(plan : DS::ParquetScanPlan | DS::ParquetDataset, pool, **options) : Array(Int64)
  batches = plan.read_batches(**options, pool: pool)
  begin
    DatasetSpecHelper.collect_i64_column(batches, 0).compact.sort!
  ensure
    batches.each(&.release)
  end
end

describe "Encrypted Parquet files" do
  it "scans files that have keys of their own, also for their deletes" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      deletes = "deletes.parquet"
      DS::PositionalDeletes.write_parquet_delete_file(store, deletes, {"part-1" => [0_i64, 7_i64]}, pool, encrypted(9))
      delete_size = store.head_size(deletes)
      tasks = Array.new(4) do |i|
        batch = DatasetSpecHelper.make_id_val_batch(Array.new(50) { |k| 100_i64 * i + k }, Array(String?).new(50, "x#{i}"), pool)
        size = DatasetSpecHelper.put_parquet(store, "part-#{i}", batch.schema, [batch], pool, encrypted(i))
        batch.release
        DS::ParquetFileTask.new(
          path: "part-#{i}", size: size, decryption: PQ::FileDecryption.new(key(i)),
          delete_file_paths: i == 1 ? [{deletes, delete_size}] : nil,
          delete_decryptions: {deletes => PQ::FileDecryption.new(key(9)).as(PQ::Decryption)},
        )
      end
      dataset = DS::ParquetDataset.new(store, tasks)
      wanted = Array.new(4) { |i| Array.new(50) { |k| 100_i64 * i + k } }.flatten - [100_i64, 107_i64]
      2.times { ids(dataset, pool).should eq(wanted) }
      ids(dataset, pool, predicates: [Arrow::Predicate.eq("id", 215_i64)]).should eq((210_i64...220_i64).to_a)

      by_file = DS::PositionalDeletes.load_parquet_delete_files(store, [{deletes, delete_size}], pool, decryption: PQ::FileDecryption.new(key(9)))
      by_file.should eq({"part-1" => [0_i64, 7_i64]})
      expect_raises(Arrow::Error) { DS::PositionalDeletes.load_single_file_positions(store, [deletes], pool) }
    end
  end

  it "does not pass on cached footers to those with other keys" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      batch = DatasetSpecHelper.make_id_val_batch([1_i64, 2_i64], ["a", "b"] of String?, pool)
      DatasetSpecHelper.put_parquet(store, "t/a.parquet", batch.schema, [batch], pool, encrypted(1, column_keys: {"name" => key(2)}))
      batch.release

      cache = DS::ParquetMetaCache.new
      full = PQ::FileDecryption.new(key(1), {"name" => key(2)})
      {false, true}.each do |hive|
        dataset = DS::ParquetDataset.from_prefix(store, "t", meta_cache: cache, hive: hive, decryption: full)
        ids(dataset, pool).should eq([1, 2])
      end
      partial = DS::ParquetDataset.from_paths(store, ["t/a.parquet"], meta_cache: cache, decryption: PQ::FileDecryption.new(key(1)))
      ids(partial, pool, columns: ["id"]).should eq([1, 2])
      expect_raises(Arrow::UnsupportedError, /name is encrypted/) { partial.read_batches(pool: pool) }
      expect_raises(Arrow::UnsupportedError, /file is encrypted/) { DS::ParquetDataset.from_paths(store, ["t/a.parquet"], meta_cache: cache) }
      ids(DS::ParquetDataset.from_paths(store, ["t/a.parquet"], meta_cache: cache, decryption: full), pool).should eq([1, 2])
    end
  end
end

describe Arrow::Dataset::PositionalDeletes do
  it "refuses files with fewer positions than rows" do
    DatasetSpecHelper.with_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      DS::PositionalDeletes.write_parquet_delete_file(store, "d", {"f" => [1_i64, 2_i64]}, pool)
      bytes = store.get("d")
      meta = PQ::Reader.read_metadata_from_bytes(bytes)
      group = meta.row_groups[0]
      damaged = PQ::FileMetaData.new(meta.schema_elements, 100_000_i64, [PQ::RowGroupMeta.new(group.columns, group.total_byte_size, 100_000_i64)])
      footer = IO::Memory.new
      damaged.write_thrift(PQ::Thrift::Writer.new(footer))
      file = IO::Memory.new
      file.write(bytes)
      file.write(footer.to_slice)
      file.write_bytes(footer.bytesize, IO::ByteFormat::LittleEndian)
      file.write("PAR1".to_slice)
      store.put("e", file.to_slice)
      files = [{"e", file.bytesize.to_i64}]
      expect_raises(Arrow::Error, /2 values in 100000 rows/) { DS::PositionalDeletes.load_single_file_positions(store, files, pool) }
      expect_raises(Arrow::Error, /2 values in 100000 rows/) { DS::PositionalDeletes.load_parquet_delete_files(store, files, pool) }
    end
  end
end
