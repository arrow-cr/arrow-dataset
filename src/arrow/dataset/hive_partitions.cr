module Arrow
  module Dataset
    # Finds the files of a dataset and the values in Hive-style directory names such as
    # `year=2024/region=eu`, which stand for columns that the files may not have. If a file
    # does have one of them, the name of the directory counts, as for Spark, DuckDB and pyarrow.
    #
    # ```
    # found = Arrow::Dataset::HivePartitions.discover(store, "sales", [".parquet"])
    # found[0].path                                                                    # => "sales/year=2024/region=eu/part-0.parquet"
    # found[0].values                                                                  # => {"year" => "2024", "region" => "eu"}
    # Arrow::Dataset::HivePartitions.fields(found.map(&.values)).map(&.data_type.to_s) # => ["Int32", "Utf8View"]
    # ```
    module HivePartitions
      extend self

      # A file and the values in the names of its directories.
      record FoundFile, path : String, values : Hash(String, String?)

      # Lists the files below `prefix` with one of `extensions`, in order. Like other
      # readers, this leaves out files and directories whose names start with `_` or `.`,
      # such as logs and unfinished writes.
      def discover(store : ::ObjectStore, prefix : String, extensions : Array(String)) : Array(FoundFile)
        base = prefix.strip('/')
        paths = store.list(prefix).select { |path| extensions.any? { |extension| path.downcase.ends_with?(extension) } }
        # The prefix may be a directory, or also match others that start with its name.
        inside = base.empty? ? paths : paths.select(&.lstrip('/').starts_with?("#{base}/"))
        paths = inside unless inside.empty?
        found = paths.compact_map do |path|
          relative = path.lstrip('/')
          relative = relative[base.size..].lchop('/') if !base.empty? && relative.starts_with?("#{base}/")
          FoundFile.new(path, StorePaths.hive_partitions(relative)) unless hidden?(relative)
        end
        found.sort_by!(&.path)
      end

      private def hidden?(path : String) : Bool
        path.split('/').any? { |name| name.starts_with?('.') || (name.starts_with?('_') && !name.includes?('=')) }
      end

      # Returns a nullable field for each partition column in `values`. Its type is the
      # one in `schema` if that has it, or else the first of `Int32`, `Int64`, `Date32`
      # and `Utf8View` that all values are of.
      def fields(values : Array(Hash(String, String?)), schema : Arrow::Schema? = nil) : Array(Arrow::Field)
        columns = {} of String => Array(String)
        values.each do |row|
          row.each do |name, value|
            texts = columns[name] ||= [] of String
            texts << value if value && texts.last? != value
          end
        end
        columns.map do |name, texts|
          given = schema.try { |types| types.index_of?(name).try { |index| types[index].data_type } }
          Arrow::Field.new(name, given || infer_type(texts.uniq), nullable: true)
        end
      end

      private def infer_type(values : Array(String)) : Arrow::DataType
        types = [Arrow::DataType.int32, Arrow::DataType.int64, Arrow::DataType.date32]
        return Arrow::DataType.utf8_view if values.empty?
        types.find { |type| values.all? { |value| literal?(value, type) } } || Arrow::DataType.utf8_view
      end

      private def literal?(value : String, type : Arrow::DataType) : Bool
        pattern = type.kind.date32? ? /\A\d{4}-\d\d-\d\d\z/ : /\A-?\d+\z/
        value.matches?(pattern) && !Arrow::Predicate.parse_partition_value(value, type).nil?
      end

      # Whether a file with these partition `values` cannot have rows that match all of
      # `predicates`.
      def excluded?(values : Hash(String, String?), predicates : Array(Arrow::Predicate), schema : Arrow::Schema, rows : Int64 = 1_i64) : Bool
        typed = ParquetScanHelpers.typed_partition_nulls(values, schema)
        Arrow::Stats::Pruner.can_prune_all?(predicates, rows, {} of String => Arrow::Stats::ColumnStats, typed, schema)
      end

      # Returns the schema of a dataset whose files have the columns of `schema`, and whose
      # directories have `values`. Columns that are in both take their values from the
      # directories. They keep their place and also their type, unless `types` has another
      # one or some value is not of it.
      def merge_schema(schema : Arrow::Schema, values : Array(Hash(String, String?)), types : Arrow::Schema? = nil) : Arrow::Schema
        fitting = schema.fields.select do |field|
          values.all? { |row| row[field.name]?.try { |text| !Arrow::Predicate.parse_partition_value(text, field.data_type).nil? } != false }
        end
        known = (types.try(&.fields) || [] of Arrow::Field) + fitting.reject { |field| types.try(&.index_of?(field.name)) }
        fields = fields(values, Arrow::Schema.new(known))
        merged = schema.fields.map do |field|
          partition = fields.find(&.name.== field.name) || next field
          metadata = field.metadata if partition.data_type == field.data_type
          Arrow::Field.new(field.name, partition.data_type, nullable: true, metadata: metadata)
        end
        extend_schema(Arrow::Schema.new(merged, schema.metadata), fields)
      end

      # Returns `schema` with those of `fields` that it does not have.
      def extend_schema(schema : Arrow::Schema, fields : Array(Arrow::Field)) : Arrow::Schema
        missing = fields.reject { |field| schema.index_of?(field.name) }
        missing.empty? ? schema : Arrow::Schema.new(schema.fields + missing, schema.metadata)
      end
    end
  end
end
