module Arrow
  module Dataset
    # Turns columns as they are in a file into the types that a table has: wider
    # numbers, added or removed struct fields, and columns that a file lacks.
    #
    # ```
    # from = Arrow::DataType.struct_type([{"x", Arrow::DataType.int32}])
    # to = Arrow::DataType.struct_type([{"x", Arrow::DataType.int64}, {"y", Arrow::DataType.utf8_view}])
    # Arrow::Dataset::ColumnAdapter.convertible?(from, to) # => true
    # converted = Arrow::Dataset::ColumnAdapter.convert(column, to, pool)
    # ```
    module ColumnAdapter
      extend self

      # Whether `#convert` can turn values of type `from` into `to` without loss.
      def convertible?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        return true if from == to
        return same_representation?(from, to) || SchemaEvolution.can_widen?(from, to) unless from.kind == to.kind && to.nested?
        case to.kind
        when .list?, .list_view?, .fixed_size_list?
          from.fixed_size == to.fixed_size && convertible?(from.list_element_type, to.list_element_type)
        when .map? then convertible?(from.map_key_type, to.map_key_type) && convertible?(from.map_value_type, to.map_value_type)
        when .struct?
          stored = from.struct_fields.to_h
          to.struct_fields.all? { |name, type| stored[name]?.try { |found| convertible?(found, type) } != false }
        else false
        end
      end

      # Returns `schema` with only `columns`, which may also name parts of nested ones by
      # their `Arrow::Parquet::SchemaNode#dotted_path`. Raises `Arrow::SchemaError` for
      # one that does not exist.
      #
      # ```
      # schema.fields.map(&.to_s) # => ["id: Int64", "address: Struct<city: Utf8View, zip: Int32>"]
      # part = Arrow::Dataset::ColumnAdapter.project(schema, ["address.city"])
      # part.fields.map(&.to_s) # => ["address: Struct<city: Utf8View>"]
      # ```
      def project(schema : Arrow::Schema, columns : Array(String)) : Arrow::Schema
        # The parts of each column, or none for all of it.
        wanted = {} of String => Array(String)
        columns.each do |column|
          name = schema.column_names.select { |found| column == found || column.starts_with?("#{found}.") }.max_by?(&.size)
          raise Arrow::SchemaError.new("Column #{column.inspect} not found in #{schema.column_names}") unless name
          parts = wanted[name]?
          if column == name
            wanted[name] = [] of String
          elsif parts.nil?
            wanted[name] = [column[name.size + 1..]]
          elsif !parts.empty?
            parts << column[name.size + 1..]
          end
        end
        fields = wanted.map do |name, parts|
          field = schema[schema.index_of(name)]
          field.with_data_type(part_of(field.data_type, parts, name))
        end
        Arrow::Schema.new(fields, schema.metadata)
      end

      private def part_of(type : Arrow::DataType, paths : Array(String), at : String) : Arrow::DataType
        return type if paths.empty?
        children = case type.kind
                   when .struct? then type.child_fields.not_nil!.map { |child| {child.name, child} }
                   when .list?, .list_view?, .fixed_size_list?
                     [{Arrow::Parquet::SchemaTree::ELEMENT_NAME, type.child_field}]
                   when .map? then [{"key", type.child_field(0)}, {"value", type.child_field(1)}]
                   else            [] of {String, Arrow::Field}
                   end
        inner = {} of String => Array(String)
        whole = Set(String).new
        paths.each do |path|
          name = children.map(&.[0]).select { |found| path == found || path.starts_with?("#{found}.") }.max_by?(&.size)
          raise Arrow::SchemaError.new("Column #{at.inspect} has no part #{path.inspect}") unless name
          rest = inner[name] ||= [] of String
          path == name ? whole << name : rest << path[name.size + 1..]
        end
        kept = children.compact_map do |name, child|
          if parts = inner[name]?
            whole.includes?(name) ? child : child.with_data_type(part_of(child.data_type, parts, "#{at}.#{name}"))
          elsif type.map?
            child
          end
        end
        case type.kind
        when .struct?          then Arrow::DataType.struct_type(kept)
        when .list?            then Arrow::DataType.list(kept[0])
        when .list_view?       then Arrow::DataType.list_view(kept[0])
        when .fixed_size_list? then Arrow::DataType.fixed_size_list(kept[0], type.fixed_list_size)
        else                        Arrow::DataType.map(kept[0], kept[1], type.keys_sorted?)
        end
      end

      # Whether values of both types, which are not nested, are stored alike, so that
      # only the label differs.
      def same_representation?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        from.kind == to.kind && !to.nested? && from.time_unit == to.time_unit && from.scale == to.scale
      end

      # Converts `col` to the type `to` and releases it. Fields of structs are matched
      # by name, and null where `col` does not have them.
      def convert(col : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::ColumnArray
        convert(col, to, pool, nil)
      end

      # :nodoc:
      # Converts what was read of `source` to the type of the table and releases it.
      def convert(col : Arrow::ColumnArray, source : FieldSource, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        source.exact? ? col : convert(col, source.field.data_type, pool, source)
      end

      private def convert(col : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool, source : FieldSource?) : Arrow::ColumnArray
        from = col.data_type
        return col if from == to && (source.nil? || source.exact? || source.parts.empty?)
        begin
          if (reader = source.try(&.variant_reader)) && col.is_a?(Arrow::StructArray)
            return read_variant(col, to, pool, reader)
          end
          case col
          when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray
            return convert_list(col, to, pool, source) if from.kind == to.kind && from.fixed_size == to.fixed_size
          when Arrow::MapArray
            return convert_map(col, to, pool, source) if to.map?
          when Arrow::StructArray
            return convert_struct(col, to, pool, source) if to.struct?
          else
            return convert_values(col, to, pool) unless to.nested?
          end
          raise Arrow::UnsupportedError.new("Cannot convert #{from} to #{to}")
        ensure
          col.release
        end
      end

      private def part(col : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool, source : FieldSource?, index : Int32) : Arrow::ColumnArray
        convert(col.retain, to, pool, source.try(&.parts[index]))
      end

      private def read_variant(col : Arrow::StructArray, to : Arrow::DataType, pool : Arrow::MemoryPool, reader : SchemaMapping::VariantReader) : Arrow::ColumnArray
        read = reader.call(col, to, pool)
        return read if read.length == col.length && read.data_type == to
        found = "#{read.length} values of #{read.data_type}"
        read.release
        raise Arrow::SchemaError.new("The Variant reader made #{found} of #{col.length} that should be #{to}")
      end

      private def convert_list(col : L, to : Arrow::DataType, pool : Arrow::MemoryPool, source : FieldSource?) : Arrow::ColumnArray forall L
        values = part(col.values, to.list_element_type, pool, source, 0)
        validity = col.validity.try(&.retain)
        guard(values, validity) do
          case col
          when Arrow::ListArray
            offsets = col.offsets.retain
            guard(offsets) { Arrow::ListArray.new(offsets, values, col.length, validity, col.offset, to) }
          when Arrow::ListViewArray
            offsets, sizes = col.offsets.retain, col.sizes.retain
            guard(offsets, sizes) { Arrow::ListViewArray.new(offsets, sizes, values, col.length, validity, to) }
          else
            Arrow::FixedSizeListArray.new(values, to.fixed_list_size, col.length, validity, to)
          end
        end
      end

      private def convert_map(col : Arrow::MapArray, to : Arrow::DataType, pool : Arrow::MemoryPool, source : FieldSource?) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          columns = [
            handles.add(part(col.keys, to.map_key_type, pool, source, 0)), handles.add(part(col.values, to.map_value_type, pool, source, 1)),
          ] of Arrow::ColumnArray
          type = Arrow::DataType.struct_type([to.child_field(0), to.child_field(1)])
          entries = handles.add(Arrow::StructArray.new([to.map_key_name, to.map_value_name], columns, columns[0].length, nil, type))
          Arrow::MapArray.new(handles.add(col.offsets.retain), entries, col.length, handles.add(col.validity.try(&.retain)), col.offset, to)
        end
      end

      private def convert_struct(col : Arrow::StructArray, to : Arrow::DataType, pool : Arrow::MemoryPool, source : FieldSource?) : Arrow::ColumnArray
        names = col.data_type.struct_fields.map(&.[0])
        Arrow::Handles.collect do |handles|
          children = to.struct_fields.map_with_index do |(name, type), i|
            child = if source
                      field = source.parts[i]
                      field.node ? part(col.child(field.position), type, pool, source, i) : field.synthesize(col.length, pool)
                    elsif at = names.index(name)
                      convert(col.child(at).retain, type, pool)
                    else
                      nulls(type, col.length, pool)
                    end
            handles.add(child).as(Arrow::ColumnArray)
          end
          Arrow::StructArray.new(to.struct_fields.map(&.[0]), children, col.length, handles.add(col.validity.try(&.retain)), to)
        end
      end

      private def convert_values(col : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return nulls(to, col.length, pool) if col.data_type.null?
        case to.kind
        when .int16?             then widen(col, Int16, to, 1, pool)
        when .int32?             then widen(col, Int32, to, 1, pool)
        when .int64?, .duration? then widen(col, Int64, to, 1, pool)
        when .uint16?            then widen(col, UInt16, to, 1, pool)
        when .uint32?            then widen(col, UInt32, to, 1, pool)
        when .uint64?            then widen(col, UInt64, to, 1, pool)
        when .float32?           then widen(col, Float32, to, 1, pool)
        when .float64?           then widen(col, Float64, to, 1, pool)
        when .decimal32?         then widen_decimals(col, Int32, to, pool)
        when .decimal64?         then widen_decimals(col, Int64, to, pool)
        when .decimal128?        then widen_decimals(col, Int128, to, pool)
        when .decimal256?        then widen_decimals(col, Arrow::Int256, to, pool)
        when .timestamp?
          return widen(col, Int64, to, 1, pool) unless col.data_type.kind.date32?
          per_second = case to.time_unit
                       when Arrow::TimeUnit::Second      then 1_i64
                       when Arrow::TimeUnit::Millisecond then 1_000_i64
                       when Arrow::TimeUnit::Microsecond then 1_000_000_i64
                       else                                   1_000_000_000_i64
                       end
          widen(col, Int64, to, per_second * 86_400, pool)
        else
          raise Arrow::UnsupportedError.new("Cannot convert #{col.data_type} to #{to}")
        end
      end

      private def widen(
        col : Arrow::ColumnArray,
        type : T.class,
        to : Arrow::DataType,
        factor : Int,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray forall T
        buf = Arrow::AlignedBuffer.allocate(col.length.to_i64 * sizeof(T), pool: pool, zero: false)
        dst = buf.as_ptr(T)
        begin
          case col
          when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array, Arrow::UInt8Array,
               Arrow::UInt16Array, Arrow::UInt32Array, Arrow::Float32Array
            src = col.values_ptr
            col.length.times { |i| dst[i] = col.null?(i) ? T.zero : T.new(src[i]) * factor }
          when Arrow::Float16Array
            src = col.values_ptr
            col.length.times { |i| dst[i] = col.null?(i) ? T.zero : T.new(src[i].to_f32) }
          else
            raise Arrow::UnsupportedError.new("Cannot convert #{col.data_type} to #{to}")
          end
          Arrow::PrimitiveArray(T).new(buf, col.length, col.validity.try(&.retain), to)
        rescue ex
          buf.release
          raise ex.is_a?(OverflowError) ? Arrow::Error.new("Value of #{col.data_type} does not fit #{to}") : ex
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Converts whole numbers and decimals to decimals with at least as many digits
      # after the point.
      private def widen_decimals(col : Arrow::ColumnArray, type : T.class, to : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        from = col.data_type
        digits = to.decimal_scale.to_i32 - (from.decimal? ? from.decimal_scale.to_i32 : 0)
        raise Arrow::UnsupportedError.new("Cannot convert #{from} to #{to}") if digits < 0
        factor = decimal(T, Arrow::Int256.pow10(digits))
        buffer = Arrow::AlignedBuffer.allocate(col.length.to_i64 * sizeof(T), pool: pool, zero: false)
        guard(buffer) do
          dst = buffer.as_ptr(T)
          case col
          when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array, Arrow::UInt8Array, Arrow::UInt16Array,
               Arrow::UInt32Array, Arrow::UInt64Array, Arrow::Decimal128Array, Arrow::Int256Array
            src = col.values_ptr
            col.length.times { |i| dst[i] = col.null?(i) ? T.zero : decimal(T, src[i]) * factor }
          else
            raise Arrow::UnsupportedError.new("Cannot convert #{from} to #{to}")
          end
          validity = col.validity.try(&.retain)
          guard(validity) do
            {% if T == Int128 %}
              Arrow::Decimal128Array.new(buffer, col.length, validity, to)
            {% else %}
              Arrow::PrimitiveArray(T).new(buffer, col.length, validity, to)
            {% end %}
          end
        end
      rescue ex : OverflowError
        raise Arrow::Error.new("Value of #{col.data_type} does not fit #{to}", cause: ex)
      ensure
        Arrow.keep_alive(buffer, col)
      end

      private def decimal(type : Arrow::Int256.class, value) : Arrow::Int256
        value.is_a?(Arrow::Int256) ? value : Arrow::Int256.new(value)
      end

      private def decimal(type : T.class, value) : T forall T
        return T.new(value) unless value.is_a?(Arrow::Int256)
        narrow = value.to_i128!
        raise OverflowError.new unless Arrow::Int256.new(narrow) == value
        T.new(narrow)
      end

      # Returns `length` nulls of type `dt`.
      def nulls(dt : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::ColumnArray
        case dt.kind
        when .null?  then Arrow::NullColumnArray.new(length)
        when .int8?  then null_values(Int8, dt, length, pool)
        when .int16? then null_values(Int16, dt, length, pool)
        when .int32?, .date32?, .time32?, .decimal32?
          null_values(Int32, dt, length, pool)
        when .int64?, .timestamp?, .duration?, .date64?, .time64?, .decimal64?
          null_values(Int64, dt, length, pool)
        when .uint8?   then null_values(UInt8, dt, length, pool)
        when .uint16?  then null_values(UInt16, dt, length, pool)
        when .uint32?  then null_values(UInt32, dt, length, pool)
        when .uint64?  then null_values(UInt64, dt, length, pool)
        when .float32? then null_values(Float32, dt, length, pool)
        when .float64? then null_values(Float64, dt, length, pool)
        when .boolean?
          values = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
          guard(values) { Arrow::BooleanArray.new(values, none_valid(length, pool), length) }
        when .decimal128?
          with_zeros(length.to_i64 * sizeof(Int128), pool) { |zeros| Arrow::Decimal128Array.new(zeros, length, none_valid(length, pool), dt) }
        when .utf8_view?
          with_zeros(length.to_i64 * sizeof(Arrow::StringView), pool) do |views|
            Arrow::Utf8ViewArray.new(views, [] of Arrow::AlignedBuffer, length, none_valid(length, pool))
          end
        when .binary_view?
          with_zeros(length.to_i64 * sizeof(Arrow::StringView), pool) do |views|
            Arrow::BinaryViewArray.new(views, [] of Arrow::AlignedBuffer, length, none_valid(length, pool))
          end
        when .interval?
          width = dt.primitive_byte_width || raise Arrow::UnsupportedError.new("Cannot synthesize null column for type #{dt}")
          with_zeros(length.to_i64 * width, pool) { |zeros| Arrow::IntervalArray.new(zeros, length, none_valid(length, pool), dt) }
        when .struct?
          Arrow::Handles.collect do |handles|
            children = dt.struct_fields.map { |_, child| handles.add(nulls(child, length, pool)).as(Arrow::ColumnArray) }
            Arrow::StructArray.new(dt.struct_fields.map(&.[0]), children, length, handles.add(none_valid(length, pool)), dt)
          end
        when .dictionary?
          Arrow::Handles.collect do |handles|
            keys = handles.add(null_values(Int32, Arrow::DataType.int32, length, pool)).as(Arrow::Int32Array)
            values = handles.add(Arrow::ColumnArray.empty(dt.dict_value_type, pool))
            Arrow::DictionaryArray.new(keys, values, handles.add(none_valid(length, pool)), dt)
          end
        when .run_end_encoded?
          Literals.one_run(nulls(dt.run_value_type, Math.min(length, 1), pool), dt, length, pool)
        when .union?
          raise Arrow::UnsupportedError.new("Cannot synthesize null column for type #{dt}")
        else
          repeat(Arrow::ColumnArray.empty(dt, pool), -1, length, pool)
        end
      end

      # Returns `length` times row `row` of `array`, or a null for -1. Releases `array`.
      private def repeat(array : Arrow::ColumnArray, row : Int32, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        Arrow::Parquet::Gather.pick(array, Array(Int32).new(length, row), pool)
      ensure
        array.release
      end

      # Returns `length` times the value of type `dt` that is written as `text`. Numbers,
      # dates and so on are as in `Arrow::Predicate.parse_partition_value`. Times are like
      # `12:30:00.25`, and binary values of a fixed size have their bytes, twice as many
      # hexadecimal digits, or the usual form of a UUID. Raises `Arrow::Error` if `text` is
      # no such value.
      #
      # ```
      # column = Arrow::Dataset::ColumnAdapter.constant(Arrow::DataType.int32, "42", 3, pool)
      # column.as(Arrow::Int32Array).to_a # => [42, 42, 42]
      # column.release
      # ```
      def constant(dt : Arrow::DataType, text : String, length : Int32, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::ColumnArray
        Literals.constant(dt, text, length, pool) || raise Arrow::Error.new("Invalid value #{text.inspect} of type #{dt}")
      end

      private def null_values(type : T.class, dt : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        with_zeros(length.to_i64 * sizeof(T), pool) { |values| Arrow::PrimitiveArray(T).new(values, length, none_valid(length, pool), dt) }
      end

      private def none_valid(length : Int32, pool : Arrow::MemoryPool) : Arrow::ValidityBitmap
        Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
      end

      private def with_zeros(bytes : Int64, pool : Arrow::MemoryPool, & : Arrow::AlignedBuffer -> T) : T forall T
        buffer = Arrow::AlignedBuffer.allocate(bytes, pool: pool, zero: true)
        guard(buffer) { yield buffer }
      end

      # Releases all that is `owned` if the block raises.
      private def guard(*owned, & : -> T) : T forall T
        yield
      rescue ex
        owned.each(&.try(&.release))
        raise ex
      end
    end
  end
end
