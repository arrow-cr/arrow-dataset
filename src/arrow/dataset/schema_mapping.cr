module Arrow
  module Dataset
    # Says how the fields of a table, at any level of nesting, are found in its files.
    #
    # By default that is by name. Table formats whose columns can be renamed give each
    # field an ID instead, which both the table schema and the files have in the metadata
    # of their fields, under `FIELD_ID_KEY`. What a file does not have is null, or the
    # default value in `#defaults`. A field that may not be null needs one: without it,
    # reading such a file raises `Arrow::SchemaError`.
    #
    # ```
    # id = Arrow::Dataset::SchemaMapping::FIELD_ID_KEY
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("renamed", Arrow::DataType.int64, metadata: {id => "1"}),
    #   Arrow::Field.new("added", Arrow::DataType.int32, metadata: {id => "7"}),
    # ])
    # mapping = Arrow::Dataset::SchemaMapping.by_field_id(defaults: {7 => "42"})
    # plan = Arrow::Dataset::ParquetScanPlan.new(store, schema, tasks, mapping: mapping)
    # ```
    struct SchemaMapping
      # Key of the field metadata that has the ID of a field, as `arrow-parquet` reads it.
      FIELD_ID_KEY = Arrow::Parquet::SchemaElement::FIELD_ID_KEY

      # Turns a shredded Variant column of a file, of any layout, into one of the given
      # type. It must not release the column, and returns one that the caller releases.
      alias VariantReader = Proc(Arrow::StructArray, Arrow::DataType, Arrow::MemoryPool, Arrow::ColumnArray)

      # What identifies a field.
      enum Match : UInt8
        # Its name in the table.
        Name
        # Its field ID, or its name if a file has no IDs at all.
        FieldId
        # The names that `SchemaMapping#names` has for its field ID.
        MappedName
      end

      # What identifies a field.
      getter match : Match

      # Names that a field with some ID has in the files.
      getter names : Hash(Int32, Array(String))?

      # Values of fields that a file does not have, by field ID. They are written like
      # partition values; see `ParquetScanHelpers.build_partition_column`. The one of a
      # struct may be `"{}"`, whose fields then have the defaults of their own.
      getter defaults : Hash(Int32, String)?

      # Reads shredded Variant columns. Without one, they can only be read as they are.
      getter variant_reader : VariantReader?

      # :nodoc:
      def initialize(@match : Match, @names = nil, @defaults = nil, @variant_reader = nil)
      end

      # Finds fields by the name that they have in the table.
      def self.by_name(defaults : Hash(Int32, String)? = nil, variant_reader : VariantReader? = nil) : SchemaMapping
        new(Match::Name, nil, defaults, variant_reader)
      end

      # Finds fields by ID, as Apache Iceberg asks for. In a file without any field IDs,
      # these are found by one of their `names`, or by that in the table if there is no
      # such mapping.
      def self.by_field_id(
        names : Hash(Int32, Array(String))? = nil,
        defaults : Hash(Int32, String)? = nil,
        variant_reader : VariantReader? = nil,
      ) : SchemaMapping
        new(Match::FieldId, names, defaults, variant_reader)
      end

      # Finds fields only by the `names` that belong to their ID, as in Delta tables with
      # column mapping by name, or by that in the table for those without one.
      def self.by_mapped_name(
        names : Hash(Int32, Array(String)),
        defaults : Hash(Int32, String)? = nil,
        variant_reader : VariantReader? = nil,
      ) : SchemaMapping
        new(Match::MappedName, names, defaults, variant_reader)
      end

      # Returns the ID of a `field`, if it has one.
      def self.field_id(field : Arrow::Field) : Int32?
        field.metadata.try(&.[FIELD_ID_KEY]?).try(&.to_i32?)
      end

      # Returns the default value of `field`, if any.
      def default_of(field : Arrow::Field) : String?
        defaults = @defaults || return nil
        SchemaMapping.field_id(field).try { |id| defaults[id]? }
      end
    end

    # Where a field of a table comes from in one file: which part of which column to read,
    # and how to turn that into the type that the table has.
    #
    # :nodoc:
    class FieldSource
      # Finds the fields of a table in one file.
      struct Finder
        getter mapping : SchemaMapping

        def initialize(
          @mapping : SchemaMapping,
          tree : Arrow::Parquet::SchemaTree,
          @column_mapping : Hash(String, String)? = nil,
          @case_insensitive : Bool = false,
        )
          @by_id = @mapping.match.field_id? && tree.fields.any? { |field| Finder.ids?(field) }
        end

        # Whether the node or any below it has a field ID.
        protected def self.ids?(node : Arrow::Parquet::SchemaNode) : Bool
          !node.field_id.nil? || node.children.any? { |child| ids?(child) }
        end

        # The same without field IDs or names of columns.
        def by_name : Finder
          copy = self
          copy.mapping = SchemaMapping.by_name
          copy
        end

        protected def mapping=(@mapping)
          @by_id = false
          @column_mapping = nil
        end

        # Returns which of the `nodes` is `field`. Columns may have a name of their own.
        def find(field : Arrow::Field, nodes : Array(Arrow::Parquet::SchemaNode), column : Bool) : Int32?
          if column && (name = @column_mapping.try(&.[field.name]?))
            # A mapped column is only ever looked up by its file name: a file column that
            # happens to carry the table name holds some other column's data.
            return named(name, nodes)
          end
          return named(field.name, nodes) if @mapping.match.name?
          id = SchemaMapping.field_id(field)
          if @by_id
            return id ? nodes.index { |node| node.field_id == id } : nil
          end
          names = @mapping.names
          known = id.try { |number| names.try(&.[number]?) }
          return known.each { |other| named(other, nodes).try { |at| return at } } if known
          # A mapping that lacks a field says that files without IDs do not have it.
          return nil if names && id && @mapping.match.field_id?
          named(field.name, nodes)
        end

        private def named(name : String, nodes : Array(Arrow::Parquet::SchemaNode)) : Int32?
          found = nodes.index { |node| node.name == name }
          return found if found || !@case_insensitive
          nodes.index { |node| node.name.compare(name, case_insensitive: true) == 0 }
        end
      end

      # Field of the table.
      getter field : Arrow::Field
      # Position of the column in the file, or -1 if the file does not have it.
      getter index : Int32
      # What to read, or `nil` if the file does not have it.
      getter node : Arrow::Parquet::SchemaNode?
      # Position of a struct field among those that are read.
      getter position = -1
      # The same for all that the type of the table contains.
      getter parts : Array(FieldSource)
      # Value of a field that the file does not have.
      getter default : String?
      # What puts together a shredded Variant.
      getter variant_reader : SchemaMapping::VariantReader?
      # Whether what is read needs no conversion.
      getter? exact : Bool

      protected def initialize(@field, @index, @node, @parts = [] of FieldSource, @default = nil, @variant_reader = nil, @exact = false)
      end

      protected setter position

      # Returns the sources of all fields in `schema`. Raises `Arrow::SchemaError` for a
      # column of the file that cannot be turned into the type of the table.
      def self.all(schema : Arrow::Schema, tree : Arrow::Parquet::SchemaTree, finder : Finder) : Array(FieldSource)
        schema.fields.map { |field| find(field, tree.fields, finder, field.name, true) }
      end

      # Returns only the positions of the columns, without looking at their types.
      def self.indices(schema : Arrow::Schema, tree : Arrow::Parquet::SchemaTree, finder : Finder) : Array(Int32)
        schema.fields.map { |field| finder.find(field, tree.fields, true) || -1 }
      end

      private def self.find(field : Arrow::Field, nodes : Array(Arrow::Parquet::SchemaNode), finder : Finder, path : String, column : Bool = false) : FieldSource
        if at = finder.find(field, nodes, column)
          return build(field, nodes[at], finder, at, path, column)
        end
        missing(field, finder, path)
      end

      private def self.missing(field : Arrow::Field, finder : Finder, path : String) : FieldSource
        default = finder.mapping.default_of(field)
        parts = [] of FieldSource
        if default && field.data_type.struct?
          raise Arrow::UnsupportedError.new("The default of struct #{path.inspect} must be {}, not #{default}") unless default.strip == "{}"
          parts = field.data_type.child_fields.not_nil!.map { |child| missing(child, finder, "#{path}.#{child.name}") }
        end
        new(field, -1, nil, parts, default)
      end

      private def self.build(field : Arrow::Field, node : Arrow::Parquet::SchemaNode, finder : Finder, index : Int32, path : String, column : Bool) : FieldSource
        to = field.data_type
        case
        when node.leaf?
          type = read_type(node, to, column)
          raise mismatch(path, node.data_type, to) if type.nil?
          source = type == node.data_type ? node : node.retyped(type)
          new(field, index, source, exact: type == to)
        when node.variant? && shredded?(node) && to.struct? && to.struct_fields.none? { |name, _| name == "typed_value" }
          reader = finder.mapping.variant_reader || raise Arrow::UnsupportedError.new(
            "Column #{path.inspect} is a shredded Variant in the Parquet file; SchemaMapping#variant_reader is needed to read it as #{to}")
          new(field, index, node, variant_reader: reader)
        when node.struct? && to.struct?
          build_struct(field, node, node.variant? ? finder.by_name : finder, index, path)
        when node.list? && to.list_like?
          element = to.child_field
          part = build(element, node.children[0], finder, 0, "#{path}.element", false)
          child = part.node.not_nil!
          stored = child.field(element.name)
          type = case to.kind
                 when .fixed_size_list? then Arrow::DataType.fixed_size_list(stored, to.fixed_list_size)
                 when .list_view?       then Arrow::DataType.list_view(stored)
                 else                        Arrow::DataType.list(stored)
                 end
          new(field, index, node.retyped(type, [child]), [part], exact: part.exact? && type == to)
        when node.map? && to.map?
          fields = {to.child_field(0), to.child_field(1)}
          parts = fields.map_with_index { |entry, i| build(entry, node.children[i], finder, i, "#{path}.#{i == 0 ? "key" : "value"}", false) }.to_a
          kept = parts.map(&.node.not_nil!)
          type = Arrow::DataType.map(kept[0].field(fields[0].name), kept[1].field(fields[1].name), to.keys_sorted?)
          new(field, index, node.retyped(type, kept), parts, exact: parts.all?(&.exact?) && type == to)
        else
          raise mismatch(path, node.data_type, to)
        end
      end

      private def self.build_struct(field : Arrow::Field, node : Arrow::Parquet::SchemaNode, finder : Finder, index : Int32, path : String) : FieldSource
        to = field.data_type
        parts = to.child_fields.not_nil!.map { |child| find(child, node.children, finder, "#{path}.#{child.name}") }
        kept = parts.select(&.node).uniq!(&.index).sort_by!(&.index)
        parts.each { |part| part.position = kept.index! { |other| other.index == part.index } if part.node }
        if kept.size < parts.count(&.node)
          raise Arrow::SchemaError.new("Fields of #{path.inspect} in the table are the same one in the Parquet file")
        end
        children = kept.map(&.node.not_nil!)
        # Some field has to tell where the struct is null.
        children = [witness(node.children[0])] if children.empty?
        type = Arrow::DataType.struct_type(children.map(&.field))
        exact = type == to && parts.each_with_index.all? { |part, i| part.exact? && part.position == i }
        new(field, index, node.retyped(type, children), parts, exact: exact)
      end

      # Returns the least of `node` that can be read.
      private def self.witness(node : Arrow::Parquet::SchemaNode) : Arrow::Parquet::SchemaNode
        found = node.select { |leaf| leaf.leaf_index == node.leaf_index } || node
        neutral(found)
      end

      # Its values do not matter, so they need not be of a type that is known.
      private def self.neutral(node : Arrow::Parquet::SchemaNode) : Arrow::Parquet::SchemaNode
        return node.retyped(Arrow::DataType.null) if node.leaf?
        children = node.children.map { |child| neutral(child) }
        type = if node.struct?
                 Arrow::DataType.struct_type(children.map(&.field))
               elsif node.map?
                 # Keys may not be null, but there need not be any.
                 Arrow::DataType.map(children[0].field("key"), children[1].field("value"))
               else
                 Arrow::DataType.list(children[0].field("element"))
               end
        node.retyped(type, children)
      end

      private def self.shredded?(node : Arrow::Parquet::SchemaNode) : Bool
        node.children.any?(&.name.== "typed_value")
      end

      # Returns the type to read a leaf as, which can be converted to `to`, or `nil`.
      private def self.read_type(node : Arrow::Parquet::SchemaNode, to : Arrow::DataType, column : Bool) : Arrow::DataType?
        from = node.data_type
        return to if from == to
        return to if readable_as?(node, from, to)
        # Earlier versions wrote lists as JSON strings.
        return to if column && from.kind.utf8_view? && to.list?
        # Decimals are read as widely as needed at once.
        ColumnAdapter.convertible?(from, to) ? from : nil
      end

      # Whether the values of a leaf can be read as `to` right away, although the file
      # suggests another type.
      private def self.readable_as?(node : Arrow::Parquet::SchemaNode, from : Arrow::DataType, to : Arrow::DataType) : Bool
        return false if to.nested?
        physical = node.element.physical_type || return false
        fits = case to.kind
               when .timestamp?         then physical.int96? || ColumnAdapter.same_representation?(from, to)
               when .date32?            then from.kind.date64?
               when .date64?            then from.kind.date32?
               when .float32?           then from.kind.float16?
               when .int32?             then from.kind.time32?
               when .int64?             then from.kind.time64?
               when .binary_view?       then from.kind.fixed_size_binary?
               when .fixed_size_binary? then from.kind.fixed_size_binary? && from.fixed_byte_width == to.fixed_byte_width
               when .decimal32?, .decimal64?, .decimal128?, .decimal256?
                 from.decimal? && from.decimal_scale == to.decimal_scale
               else ColumnAdapter.same_representation?(from, to)
               end
        fits && Arrow::Parquet::SchemaElement.stored_as?(to, physical)
      end

      private def self.mismatch(path : String, from : Arrow::DataType, to : Arrow::DataType) : Arrow::SchemaError
        hint = "; decimal scales must match, or leave as many digits in front of the point" if from.decimal? && to.decimal?
        Arrow::SchemaError.new("Column #{path.inspect} is #{from} in the Parquet file but #{to} in the table schema#{hint}")
      end

      # Returns `length` values of a field that the file does not have.
      def synthesize(length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        type = @field.data_type
        default = @default
        if default.nil?
          return ColumnAdapter.nulls(type, length, pool) if @field.nullable? || length == 0
          raise Arrow::SchemaError.new("Column #{@field.name.inspect} may not be null, but the Parquet file does not have it, and there is no default value")
        end
        return ColumnAdapter.constant(type, default, length, pool) unless type.struct?
        Arrow::Handles.collect do |handles|
          children = @parts.map { |part| handles.add(part.synthesize(length, pool)).as(Arrow::ColumnArray) }
          Arrow::StructArray.new(type.struct_fields.map(&.[0]), children, length, nil, type)
        end
      end
    end
  end
end
