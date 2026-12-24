module Arrow
  module Dataset
    # Zero-allocation byte-pointer JSON scanning and primitive parsing helpers
    # shared by lakehouse metadata and transaction-log fast paths (`arrow-delta`,
    # `arrow-ducklake`, etc.).
    #
    # All functions operate directly on a `(Pointer(UInt8), pos, n)` buffer
    # without constructing intermediate `String` or `JSON::Any` objects, returning
    # `nil` (or `ok = false`) on malformed or unsupported syntax so callers can
    # cleanly fall back to `JSON::PullParser`.
    #
    # ```
    # raw = %({"minValues":{"id":10},"maxValues":{"id":99}}).to_slice
    # ptr = raw.to_unsafe
    # if sec = Arrow::Dataset::FastJson.find_object_section(ptr, raw.size, "minValues")
    #   if val = Arrow::Dataset::FastJson.find_field_value(ptr, sec[0], sec[1], "id")
    #     min_id, _ = Arrow::Dataset::FastJson.read_i64(ptr, val[0], val[1]).not_nil!
    #   end
    # end
    # ```
    module FastJson
      extend self

      private POW10 = {
        1.0,
        1e1,
        1e2,
        1e3,
        1e4,
        1e5,
        1e6,
        1e7,
        1e8,
        1e9,
        1e10,
        1e11,
        1e12,
        1e13,
        1e14,
        1e15,
      }

      @[AlwaysInline]
      private def ws_byte?(b : UInt8) : Bool
        b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\n'.ord.to_u8 || b == '\r'.ord.to_u8
      end

      # Advances past ASCII JSON whitespace (`' '`, `'\t'`, `'\n'`, `'\r'`) starting at `pos`.
      @[AlwaysInline]
      def skip_ws(ptr : Pointer(UInt8), pos : Int32, n : Int32) : Int32
        i = pos
        while i < n && ws_byte?(ptr[i])
          i += 1
        end
        i
      end

      # Compares the byte slice `[key_start, key_start + key_len)` against `expected` without allocating.
      @[AlwaysInline]
      def match_key?(ptr : Pointer(UInt8), key_start : Int32, key_len : Int32, expected : String) : Bool
        return false unless key_len == expected.bytesize
        return true if key_len == 0
        Arrow::AlignedLibC.memcmp((ptr + key_start).as(Void*), expected.to_unsafe.as(Void*), key_len.to_u64) == 0
      end

      # Reads an unescaped JSON object key string starting at `ptr[pos] == '"'`.
      # Returns `{key_start, key_len, next_pos}` where `next_pos` is immediately
      # after the closing `'"'`, or `nil` if invalid or containing escapes.
      @[AlwaysInline]
      def read_key_span(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {Int32, Int32, Int32}?
        return nil unless pos < n && ptr[pos] == '"'.ord.to_u8
        ks = pos + 1
        ke = ks
        while ke < n
          b = ptr[ke]
          return {ks, ke - ks, ke + 1} if b == '"'.ord.to_u8
          return nil if b == '\\'.ord.to_u8 || b < 0x20_u8
          ke += 1
        end
        nil
      end

      # Reads a JSON string starting at `ptr[pos] == '"'`, fast-pathing unescaped
      # strings and chunk-copying escape sequences via `memcpy`. Handles `\uXXXX`
      # including UTF-16 surrogate pairs. Returns `{string, next_pos}` or `nil`.
      def read_string(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {String, Int32}?
        return nil unless pos < n && ptr[pos] == '"'.ord.to_u8
        start = pos + 1
        i = start
        has_escape = false

        while i < n
          b = ptr[i]
          if b == '"'.ord.to_u8
            unless has_escape
              return {String.new(Bytes.new(ptr + start, i - start)), i + 1}
            end
            out_str = unescape_string(ptr, start, i)
            return nil unless out_str
            return {out_str, i + 1}
          elsif b == '\\'.ord.to_u8
            has_escape = true
            return nil if i + 1 >= n
            i += 2
          elsif b < 0x20_u8
            return nil
          else
            i += 1
          end
        end
        nil
      end

      # Reads a JSON string or `null` literal. Returns `{value, next_pos, ok}`.
      @[AlwaysInline]
      def read_nullable_string(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {String?, Int32, Bool}
        if pos + 4 <= n && ptr[pos] == 'n'.ord.to_u8 && match_key?(ptr, pos, 4, "null")
          return {nil, pos + 4, true}
        end
        if res = read_string(ptr, pos, n)
          {res[0], res[1], true}
        else
          {nil, pos, false}
        end
      end

      # Reads a JSON 64-bit signed integer with exact overflow checking across
      # `Int64::MIN..Int64::MAX`. Returns `{value, next_pos}` or `nil`.
      def read_i64(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {Int64, Int32}?
        i = pos
        return nil if i >= n
        neg = false
        if ptr[i] == '-'.ord.to_u8
          neg = true
          i += 1
          return nil if i >= n
        end

        start = i
        if ptr[i] == '0'.ord.to_u8
          i += 1
          if i < n && ptr[i] >= '0'.ord.to_u8 && ptr[i] <= '9'.ord.to_u8
            return nil
          end
          if i < n && (ptr[i] == '.'.ord.to_u8 || ptr[i] == 'e'.ord.to_u8 || ptr[i] == 'E'.ord.to_u8)
            return nil
          end
          return {0_i64, i}
        end

        acc = 0_u64
        while i < n
          b = ptr[i]
          break if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          return nil if acc > 922337203685477580_u64
          acc = acc * 10_u64 + (b - '0'.ord.to_u8).to_u64
          i += 1
        end
        return nil if i == start
        if i < n && (ptr[i] == '.'.ord.to_u8 || ptr[i] == 'e'.ord.to_u8 || ptr[i] == 'E'.ord.to_u8)
          return nil
        end

        val = if neg
                return {Int64::MIN, i} if acc == 9223372036854775808_u64
                return nil if acc > 9223372036854775807_u64
                -(acc.to_i64)
              else
                return nil if acc > 9223372036854775807_u64
                acc.to_i64
              end
        {val, i}
      end

      # Reads a JSON 64-bit signed integer or `null`. Returns `{value, next_pos, ok}`.
      @[AlwaysInline]
      def read_nullable_i64(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {Int64?, Int32, Bool}
        if pos + 4 <= n && ptr[pos] == 'n'.ord.to_u8 && match_key?(ptr, pos, 4, "null")
          return {nil, pos + 4, true}
        end
        if res = read_i64(ptr, pos, n)
          {res[0], res[1], true}
        else
          {nil, pos, false}
        end
      end

      # Reads a JSON floating-point number (integers, decimals, and scientific
      # notation). Uses a zero-allocation exact IEEE-754 fast path for common
      # decimals and falls back to `String#to_f64?` for exponents or >15 digits.
      def read_f64(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {Float64, Int32}?
        i = pos
        return nil if i >= n

        neg = false
        if ptr[i] == '-'.ord.to_u8
          neg = true
          i += 1
          return nil if i >= n
        end

        int_start = i
        mantissa = 0_u64
        sig_digits = 0
        fast_ok = true

        if ptr[i] == '0'.ord.to_u8
          i += 1
          if i < n && ptr[i] >= '0'.ord.to_u8 && ptr[i] <= '9'.ord.to_u8
            return nil
          end
        else
          while i < n
            b = ptr[i]
            break if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
            if fast_ok
              if sig_digits < 15
                mantissa = mantissa * 10_u64 + (b - '0'.ord.to_u8).to_u64
                sig_digits += 1
              else
                fast_ok = false
              end
            end
            i += 1
          end
        end
        return nil if i == int_start

        frac_digits = 0
        if i < n && ptr[i] == '.'.ord.to_u8
          i += 1
          frac_start = i
          while i < n
            b = ptr[i]
            break if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
            if fast_ok
              if sig_digits < 15 && frac_digits < 15
                mantissa = mantissa * 10_u64 + (b - '0'.ord.to_u8).to_u64
                sig_digits += 1 if mantissa > 0_u64
                frac_digits += 1
              else
                fast_ok = false
              end
            end
            i += 1
          end
          return nil if i == frac_start
        end

        if i < n && (ptr[i] == 'e'.ord.to_u8 || ptr[i] == 'E'.ord.to_u8)
          fast_ok = false
          i += 1
          if i < n && (ptr[i] == '+'.ord.to_u8 || ptr[i] == '-'.ord.to_u8)
            i += 1
          end
          exp_start = i
          while i < n && ptr[i] >= '0'.ord.to_u8 && ptr[i] <= '9'.ord.to_u8
            i += 1
          end
          return nil if i == exp_start
        end

        if fast_ok
          val = mantissa.to_f64 / POW10[frac_digits]
          val = -val if neg
          return {val, i}
        end

        token = String.new(Bytes.new(ptr + pos, i - pos))
        parsed = token.to_f64?
        return nil unless parsed
        {parsed, i}
      end

      # Reads a JSON boolean literal (`true` or `false`). Returns `{value, next_pos}` or `nil`.
      @[AlwaysInline]
      def read_bool(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {Bool, Int32}?
        if pos + 4 <= n && match_key?(ptr, pos, 4, "true")
          {true, pos + 4}
        elsif pos + 5 <= n && match_key?(ptr, pos, 5, "false")
          {false, pos + 5}
        else
          nil
        end
      end

      # Reads a JSON object mapping string keys to nullable string values,
      # preserving JSON `null` as Crystal `nil` (never the literal string `"null"`).
      def read_string_map(ptr : Pointer(UInt8), pos : Int32, n : Int32) : {Hash(String, String?), Int32}?
        return nil unless pos < n && ptr[pos] == '{'.ord.to_u8
        i = skip_ws(ptr, pos + 1, n)
        return nil if i >= n

        map = Hash(String, String?).new
        return {map, i + 1} if ptr[i] == '}'.ord.to_u8

        loop do
          kres = read_string(ptr, i, n)
          return nil unless kres
          key, i = kres

          i = skip_ws(ptr, i, n)
          return nil unless i < n && ptr[i] == ':'.ord.to_u8
          i = skip_ws(ptr, i + 1, n)
          return nil if i >= n

          val, ni, ok = read_nullable_string(ptr, i, n)
          return nil unless ok
          map[key] = val

          i = skip_ws(ptr, ni, n)
          return nil if i >= n
          if ptr[i] == ','.ord.to_u8
            i = skip_ws(ptr, i + 1, n)
            return nil if i >= n
          elsif ptr[i] == '}'.ord.to_u8
            return {map, i + 1}
          else
            return nil
          end
        end
      end

      # Skips any JSON value starting at `ptr[pos]`. Returns the byte offset
      # immediately following the value, or `nil` on malformed/truncated input.
      def skip_value(ptr : Pointer(UInt8), pos : Int32, n : Int32) : Int32?
        return nil if pos >= n
        b = ptr[pos]
        if b == '"'.ord.to_u8
          ke = skip_string_end(ptr, pos, n)
          ke < 0 ? nil : ke + 1
        elsif b == '{'.ord.to_u8 || b == '['.ord.to_u8
          depth = 1
          i = pos + 1
          while i < n && depth > 0
            c = ptr[i]
            if c == '"'.ord.to_u8
              ke = skip_string_end(ptr, i, n)
              return nil if ke < 0
              i = ke + 1
            elsif c == '{'.ord.to_u8 || c == '['.ord.to_u8
              depth += 1
              i += 1
            elsif c == '}'.ord.to_u8 || c == ']'.ord.to_u8
              depth -= 1
              i += 1
            else
              i += 1
            end
          end
          depth == 0 ? i : nil
        else
          i = pos
          while i < n
            c = ptr[i]
            break if c == ','.ord.to_u8 || c == '}'.ord.to_u8 || c == ']'.ord.to_u8 || ws_byte?(c)
            i += 1
          end
          i > pos ? i : nil
        end
      end

      # Finds the `{start, end}` half-open byte range of a top-level nested JSON
      # object value keyed by `key` (e.g. `"minValues"` or `"maxValues"` in Delta
      # stats JSON). Returns `nil` if absent or if the value is not a JSON object.
      def find_object_section(ptr : Pointer(UInt8), n : Int32, key : String) : {Int32, Int32}?
        i = skip_ws(ptr, 0, n)
        return nil unless i < n && ptr[i] == '{'.ord.to_u8
        if res = find_field_value(ptr, i, n, key)
          vs, ve = res
          return {vs, ve} if vs < ve && ptr[vs] == '{'.ord.to_u8
        end
        nil
      end

      # Finds the raw `{start, end}` half-open byte range of the value for `key`
      # inside a JSON object located within `[start_pos, end_pos)` (where
      # `ptr[start_pos] == '{'`). Returns `nil` if absent or malformed.
      def find_field_value(ptr : Pointer(UInt8), start_pos : Int32, end_pos : Int32, key : String) : {Int32, Int32}?
        return nil unless start_pos < end_pos && ptr[start_pos] == '{'.ord.to_u8
        i = start_pos + 1
        while i < end_pos
          i = skip_ws(ptr, i, end_pos)
          return nil if i >= end_pos || ptr[i] == '}'.ord.to_u8
          if ptr[i] == ','.ord.to_u8
            i = skip_ws(ptr, i + 1, end_pos)
          end
          return nil unless i < end_pos && ptr[i] == '"'.ord.to_u8

          ks = i + 1
          ke = skip_string_end(ptr, i, end_pos)
          return nil if ke < 0
          klen = ke - ks

          i = skip_ws(ptr, ke + 1, end_pos)
          return nil unless i < end_pos && ptr[i] == ':'.ord.to_u8
          i = skip_ws(ptr, i + 1, end_pos)
          return nil if i >= end_pos

          vs = i
          ve = skip_value(ptr, vs, end_pos)
          return nil unless ve

          if match_key?(ptr, ks, klen, key)
            return {vs, ve}
          end

          i = ve
        end
        nil
      end

      @[AlwaysInline]
      private def skip_string_end(ptr : Pointer(UInt8), quote_pos : Int32, limit : Int32) : Int32
        i = quote_pos + 1
        while i < limit
          b = ptr[i]
          if b == '"'.ord.to_u8
            return i
          elsif b == '\\'.ord.to_u8
            return -1 if i + 1 >= limit
            i += 2
          else
            i += 1
          end
        end
        -1
      end

      private def unescape_string(ptr : Pointer(UInt8), start : Int32, stop : Int32) : String?
        max_len = stop - start
        String.new(max_len) do |out_buf|
          wp = out_buf
          seg = start
          p = start
          while p < stop
            if ptr[p] == '\\'.ord.to_u8
              if p > seg
                chunk = p - seg
                Arrow::AlignedLibC.memcpy(wp.as(Void*), (ptr + seg).as(Void*), chunk.to_u64)
                wp += chunk
              end
              p += 1
              return nil if p >= stop
              esc = ptr[p]
              case esc
              when '"'.ord.to_u8, '\\'.ord.to_u8, '/'.ord.to_u8
                wp.value = esc
                wp += 1
                p += 1
              when 'n'.ord.to_u8
                wp.value = '\n'.ord.to_u8
                wp += 1
                p += 1
              when 'r'.ord.to_u8
                wp.value = '\r'.ord.to_u8
                wp += 1
                p += 1
              when 't'.ord.to_u8
                wp.value = '\t'.ord.to_u8
                wp += 1
                p += 1
              when 'b'.ord.to_u8
                wp.value = '\b'.ord.to_u8
                wp += 1
                p += 1
              when 'f'.ord.to_u8
                wp.value = '\f'.ord.to_u8
                wp += 1
                p += 1
              when 'u'.ord.to_u8
                return nil if p + 4 >= stop
                code = parse_hex4(ptr, p + 1)
                return nil if code < 0
                p += 5
                cp = code.to_u32
                if cp >= 0xD800_u32 && cp <= 0xDBFF_u32
                  # High surrogate must be followed by \uXXXX low surrogate
                  return nil unless p + 5 < stop && ptr[p] == '\\'.ord.to_u8 && ptr[p + 1] == 'u'.ord.to_u8
                  low = parse_hex4(ptr, p + 2)
                  return nil unless low >= 0xDC00 && low <= 0xDFFF
                  cp = 0x10000_u32 + (((cp - 0xD800_u32) << 10) | (low.to_u32 - 0xDC00_u32))
                  p += 6
                elsif cp >= 0xDC00_u32 && cp <= 0xDFFF_u32
                  return nil
                end
                wp = encode_utf8(wp, cp)
              else
                return nil
              end
              seg = p
            else
              p += 1
            end
          end
          if stop > seg
            chunk = stop - seg
            Arrow::AlignedLibC.memcpy(wp.as(Void*), (ptr + seg).as(Void*), chunk.to_u64)
            wp += chunk
          end
          {(wp - out_buf).to_i32, 0}
        end
      end

      @[AlwaysInline]
      private def parse_hex4(ptr : Pointer(UInt8), pos : Int32) : Int32
        val = 0
        4.times do |k|
          b = ptr[pos + k]
          d = if b >= '0'.ord.to_u8 && b <= '9'.ord.to_u8
                (b - '0'.ord.to_u8).to_i32
              elsif b >= 'a'.ord.to_u8 && b <= 'f'.ord.to_u8
                (b - 'a'.ord.to_u8 + 10).to_i32
              elsif b >= 'A'.ord.to_u8 && b <= 'F'.ord.to_u8
                (b - 'A'.ord.to_u8 + 10).to_i32
              else
                return -1
              end
          val = (val << 4) | d
        end
        val
      end

      @[AlwaysInline]
      private def encode_utf8(wp : Pointer(UInt8), cp : UInt32) : Pointer(UInt8)
        if cp < 0x80_u32
          wp.value = cp.to_u8
          wp + 1
        elsif cp < 0x800_u32
          wp[0] = (0xC0_u32 | (cp >> 6)).to_u8
          wp[1] = (0x80_u32 | (cp & 0x3F_u32)).to_u8
          wp + 2
        elsif cp < 0x10000_u32
          wp[0] = (0xE0_u32 | (cp >> 12)).to_u8
          wp[1] = (0x80_u32 | ((cp >> 6) & 0x3F_u32)).to_u8
          wp[2] = (0x80_u32 | (cp & 0x3F_u32)).to_u8
          wp + 3
        else
          wp[0] = (0xF0_u32 | (cp >> 18)).to_u8
          wp[1] = (0x80_u32 | ((cp >> 12) & 0x3F_u32)).to_u8
          wp[2] = (0x80_u32 | ((cp >> 6) & 0x3F_u32)).to_u8
          wp[3] = (0x80_u32 | (cp & 0x3F_u32)).to_u8
          wp + 4
        end
      end
    end
  end
end
