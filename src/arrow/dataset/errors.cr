module Arrow
  module Dataset
    # Marker module mixed into optimistic-concurrency conflict exceptions across
    # lakehouse table formats (`arrow-delta`, `arrow-iceberg`, `arrow-ducklake`)
    # so callers can uniformly `rescue Arrow::Dataset::ConflictError`.
    #
    # ```
    # begin
    #   # commit against Delta, Iceberg, or DuckLake
    # rescue ex : Arrow::Dataset::ConflictError
    #   # handle concurrent modification conflict uniformly
    # end
    # ```
    module ConflictError
    end

    # Marker module mixed into missing-table / missing-object / missing-snapshot
    # exceptions across lakehouse table formats.
    #
    # ```
    # begin
    #   catalog.open_table(["analytics"], "missing_table")
    # rescue ex : Arrow::Dataset::NotFoundError
    #   puts "Table not found: #{ex.message}"
    # end
    # ```
    module NotFoundError
    end

    # Raised when a file that belongs to a table, such as one that lists deleted rows, does
    # not exist. Its `cause` is the error of the store.
    class MissingFileError < Arrow::Error
      include NotFoundError
    end

    # Marker module mixed into duplicate-table / duplicate-namespace / duplicate-commit
    # exceptions across lakehouse table formats.
    #
    # ```
    # begin
    #   # create table or namespace in Delta, Iceberg, or DuckLake
    # rescue ex : Arrow::Dataset::AlreadyExistsError
    #   # handle already-existing resource uniformly
    # end
    # ```
    module AlreadyExistsError
    end

    # Shared Optimistic Concurrency Control (OCC) retry loop for lakehouse commits.
    #
    # ```
    # version = Arrow::Dataset::OCC.retry(max_retries: 5, base_delay: 2.milliseconds) do |attempt|
    #   # reload metadata when attempt > 0 and attempt atomic commit
    #   attempt.to_i64
    # end
    # ```
    module OCC
      # Executes the block up to `max_retries + 1` times, yielding the 0-based
      # `attempt` index. Rescues any exception including `Arrow::Dataset::ConflictError`
      # and retries with linear jittered backoff (`base_delay * (attempt + 1)` plus
      # up to 25% jitter) until `attempt >= max_retries`, at which point the
      # conflict exception is re-raised.
      def self.retry(
        max_retries : Int32 = 5,
        base_delay : Time::Span = 1.millisecond,
        & : Int32 -> T
      ) : T forall T
        retries = max_retries < 0 ? 0 : max_retries
        attempt = 0
        loop do
          begin
            return yield attempt
          rescue ex : Exception
            # Named as an exception, since a program need not have a class with the module.
            raise ex unless ex.is_a?(ConflictError) && attempt < retries
            if base_delay > Time::Span.zero
              backoff = base_delay * (attempt + 1)
              jitter_ns = (base_delay.total_nanoseconds * Random.rand(0.0..0.25)).to_i64
              sleep(backoff + jitter_ns.nanoseconds)
            end
            attempt += 1
          end
        end
      end
    end
  end
end
