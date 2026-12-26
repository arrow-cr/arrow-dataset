module Arrow
  module Dataset
    # Columns that have the same value, given as text, in every row.
    #
    # :nodoc:
    module Literals
      extend self

      # Returns `length` rows of the value that is written as `text`, or `nil` if `dt` has
      # no such value. See `ColumnAdapter.constant`.
      def constant(dt : Arrow::DataType, text : String, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray?
        case dt.kind
        when .time32?
          return time(text, dt).try { |value| filled(Int32, dt, value.to_i32, length, pool) }
        when .time64?
          return time(text, dt).try { |value| filled(Int64, dt, value, length, pool) }
        when .date64?
          millis = Arrow::Predicate.parse_partition_value(text, dt)
          return millis.is_a?(Int64) && millis % MILLIS_PER_DAY == 0 ? filled(Int64, dt, millis, length, pool) : nil
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          return decimals(dt, text, length, pool)
        when .float16?
          value = Arrow::Predicate.parse_partition_value(text, dt)
          return value.is_a?(Float32) ? filled(Arrow::Float16, dt, Arrow::Float16.new(value), length, pool) : nil
        when .fixed_size_binary?
          return fixed(text, dt.fixed_byte_width).try { |bytes| fixed_binary(bytes, dt, length, pool) }
        when .dictionary?
          raise Arrow::UnsupportedError.new("Only dictionaries with Int32 keys can be made, not #{dt}") unless dt.dict_index_type.kind.int32?
          return constant(dt.dict_value_type, text, 1, pool).try { |entry| one_entry(entry, dt, length, pool) }
        when .run_end_encoded?
          return constant(dt.run_value_type, text, Math.min(length, 1), pool).try { |run| one_run(run, dt, length, pool) }
        end

        parsed = Arrow::Predicate.parse_partition_value(text, dt)
        return nil if parsed.nil?
        case dt.kind
        when .boolean?
          values = Arrow::ValidityBitmap.new_filled(length, parsed.as(Bool), pool: pool)
          Arrow::BooleanArray.new(values, nil, length)
        when .int8?            then filled(Int8, dt, parsed.as(Int8), length, pool)
        when .int16?           then filled(Int16, dt, parsed.as(Int16), length, pool)
        when .int32?, .date32? then filled(Int32, dt, parsed.as(Int32), length, pool)
        when .int64?, .timestamp?, .duration?
          filled(Int64, dt, parsed.as(Int64), length, pool)
        when .uint8?   then filled(UInt8, dt, parsed.as(UInt8), length, pool)
        when .uint16?  then filled(UInt16, dt, parsed.as(UInt16), length, pool)
        when .uint32?  then filled(UInt32, dt, parsed.as(UInt32), length, pool)
        when .uint64?  then filled(UInt64, dt, parsed.as(UInt64), length, pool)
        when .float32? then filled(Float32, dt, parsed.as(Float32), length, pool)
        when .float64? then filled(Float64, dt, parsed.as(Float64), length, pool)
        when .utf8_view?
          views, buffers = filled_views(parsed.as(String).to_slice, length, pool)
          Arrow::Utf8ViewArray.new(views, buffers, length, nil)
        when .binary_view?
          views, buffers = filled_views(parsed.as(Bytes), length, pool)
          Arrow::BinaryViewArray.new(views, buffers, length, nil)
        end
      end

      private MILLIS_PER_DAY = 86_400_000_i64

      # Returns a dictionary of only `value`, which is released, that all rows refer to.
      private def one_entry(value : Arrow::ColumnArray, dt : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          handles.add(value)
          keys = handles.add(filled(Int32, Arrow::DataType.int32, 0, length, pool)).as(Arrow::Int32Array)
          Arrow::DictionaryArray.new(keys, value, nil, dt)
        end
      end

      # Returns a single run of `value`, which is released, or none for no rows.
      def one_run(value : Arrow::ColumnArray, dt : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          handles.add(value)
          type = dt.run_end_type
          ends = case type.kind
                 when .int16?
                   raise Arrow::UnsupportedError.new("#{length} rows are too many for #{dt}") if length > Int16::MAX
                   filled(Int16, type, length.to_i16, value.length, pool)
                 when .int32? then filled(Int32, type, length, value.length, pool)
                 else              filled(Int64, type, length.to_i64, value.length, pool)
                 end
          Arrow::RunEndEncodedArray.new(handles.add(ends).as(Arrow::ColumnArray), value, length, 0, dt)
        end
      end

      # Returns the time of day in the unit of `dt`, or `nil` if it is not exactly one.
      private def time(text : String, dt : Arrow::DataType) : Int64?
        match = text.strip.match(/\A(\d\d):(\d\d)(?::(\d\d)(?:\.(\d{1,9}))?)?\z/) || return nil
        hours, minutes, seconds = match[1].to_i64, match[2].to_i64, match[3]?.try(&.to_i64) || 0_i64
        return nil if hours > 23 || minutes > 59 || seconds > 59
        nanos = (match[4]? || "").ljust(9, '0').to_i64
        total = ((hours * 60 + minutes) * 60 + seconds) * 1_000_000_000 + nanos
        step = case dt.time_unit
               when Arrow::TimeUnit::Second      then 1_000_000_000_i64
               when Arrow::TimeUnit::Millisecond then 1_000_000_i64
               when Arrow::TimeUnit::Microsecond then 1_000_i64
               else                                   1_i64
               end
        total % step == 0 ? total // step : nil
      end

      private def decimals(dt : Arrow::DataType, text : String, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray?
        precision, scale = dt.decimal_precision.to_i32, dt.decimal_scale.to_i32
        if precision <= 38
          value = Arrow::Predicate.parse_partition_value(text, Arrow::DataType.decimal128(precision, scale)).as?(Int128) || return nil
          return case dt.kind
          when .decimal32?  then filled(Int32, dt, value.to_i32, length, pool)
          when .decimal64?  then filled(Int64, dt, value.to_i64, length, pool)
          when .decimal256? then filled(Arrow::Int256, dt, Arrow::Int256.new(value), length, pool)
          else
            values = buffer(Int128, value, length, pool)
            Arrow::Decimal128Array.new(values, length, nil, dt)
          end
        end
        wide_decimal(text.strip, precision, scale).try { |wide| filled(Arrow::Int256, dt, wide, length, pool) }
      end

      # Reads the same numbers as `Predicate#normalize_for_schema` does for other decimals.
      private def wide_decimal(text : String, precision : Int32, scale : Int32) : Arrow::Int256?
        match = text.match(/\A([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?\z/) || return nil
        fraction = match[3]? || ""
        return nil if match[2].empty? && fraction.empty?
        exponent = match[4]?.try { |power| power.to_i32? || return nil } || 0
        return nil unless -100_000 <= exponent <= 100_000

        digits = (match[2] + fraction).lstrip('0')
        return Arrow::Int256.zero if digits.empty?
        # How many zeros are missing at the end, or have to be there to be left out.
        zeros = scale + exponent - fraction.size
        return nil if digits.size + zeros > precision
        if zeros >= 0
          digits += "0" * zeros
        else
          return nil if -zeros >= digits.size || !digits[zeros..].each_char.all?('0')
          digits = digits[0...zeros]
        end
        value = Arrow::Int256.zero
        ten = Arrow::Int256.new(10)
        digits.each_char { |digit| value = value * ten + Arrow::Int256.new(digit.to_i) }
        match[1] == "-" ? -value : value
      end

      private def fixed(text : String, width : Int32) : Bytes?
        return text.to_slice if text.bytesize == width
        digits = width == 16 && text.matches?(/\A[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}\z/) ? text.delete('-') : text
        digits.bytesize == width * 2 ? digits.hexbytes? : nil
      end

      private def fixed_binary(bytes : Bytes, dt : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        values = Arrow::AlignedBuffer.allocate(length.to_i64 * bytes.size, pool: pool, zero: false)
        length.times { |i| bytes.copy_to(values.data_ptr + i.to_i64 * bytes.size, bytes.size) }
        Arrow::FixedSizeBinaryArray.new(values, length, nil, dt)
      end

      private def filled(type : T.class, dt : Arrow::DataType, value : T, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        Arrow::PrimitiveArray(T).new(buffer(T, value, length, pool), length, nil, dt)
      end

      private def buffer(type : T.class, value : T, length : Int32, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer forall T
        values = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(T), pool: pool, zero: false)
        # `Slice#fill` would turn -0.0 into 0.0.
        target = values.as_ptr(T)
        length.times { |i| target[i] = value }
        values
      end

      private def filled_views(bytes : Bytes, length : Int32, pool : Arrow::MemoryPool) : {Arrow::AlignedBuffer, Array(Arrow::AlignedBuffer)}
        return {buffer(Arrow::StringView, Arrow::StringView.make_inline(bytes.to_unsafe, bytes.size), length, pool), [] of Arrow::AlignedBuffer} if bytes.size <= Arrow::StringView::INLINE_MAX_LEN
        data = Arrow::AlignedBuffer.allocate(bytes.size.to_i64, pool: pool, zero: false)
        bytes.copy_to(data.data_ptr, bytes.size)
        begin
          {buffer(Arrow::StringView, Arrow::StringView.make_outline(bytes.to_unsafe, bytes.size, 0, 0), length, pool), [data]}
        rescue ex
          data.release
          raise ex
        end
      ensure
        Arrow.keep_alive(data)
      end
    end
  end
end
