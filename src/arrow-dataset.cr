require "sync"
require "wait_group"
require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-file"
require "arrow-parquet"
require "object-store"

require "./arrow/dataset/errors"
require "./arrow/dataset/interfaces"
require "./arrow/dataset/fast_json"
require "./arrow/dataset/parquet_io"
require "./arrow/dataset/positional_deletes"
require "./arrow/dataset/parquet_scan"

module Arrow
  module Dataset
    VERSION = "0.1.0"
  end
end
