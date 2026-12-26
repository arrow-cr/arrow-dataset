module Arrow
  module Dataset
    {% if flag?(:execution_context) %}
      # Parallel `Arrow::BatchStream` over Parquet files. Row groups of all files, and
      # the columns of large row groups, are decoded at the same time by the threads of
      # `ParallelScanContext`.
      #
      # Files come in no fixed order, unless `preserve_order` is given. At any time,
      # there are at most about as many decoded row groups in memory as threads.
      #
      # Closing the stream, or reading it to its end, never cancels the caller's token.
      #
      # ```
      # stream = Arrow::Dataset::ParallelParquetStream.spawn(
      #   store: store,
      #   full_schema: schema,
      #   out_schema: schema,
      #   files: tasks,
      #   pool: pool,
      # )
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      class ParallelParquetStream
        include Arrow::BatchStream

        # Files up to this size are read at once and decoded by a single thread.
        SMALL_FILE_BYTES = 1_i64 * 1024 * 1024
        # Uncompressed size of the columns that are worth to be given to another thread.
        PART_BYTES = 4_i64 * 1024 * 1024

        # Whether a scan of `files` can use more than one thread.
        def self.worthwhile?(files : Array(ParquetFileTask)) : Bool
          files.size > 1 || files.any? { |file| file.size > SMALL_FILE_BYTES }
        end

        # Projected output `Arrow::Schema` emitted by this stream.
        getter schema : Arrow::Schema

        # A row group to decode, or a batch that needs no decoding.
        private class Job
          getter file : Int32
          getter index : Int32
          getter group : {Arrow::Parquet::RowGroupMeta, Int64}?
          # `nil` for no rows.
          property batch : Arrow::RecordBatch? = nil
          property? done = false

          property rows : Slice(UInt32)? = nil
          # Columns decoded so far, and how many parts are still missing.
          getter columns : Array(Arrow::ColumnArray?)
          property missing = 0

          def initialize(@file, @index, columns : Int32, @group = nil)
            @columns = Array(Arrow::ColumnArray?).new(columns, nil)
          end

          def release : Nil
            @batch.try(&.release)
            @batch = nil
            @columns.each(&.try(&.release))
            @columns.fill(nil)
          end
        end

        # Some columns of a row group that one worker decodes.
        private record Part, job : Job, columns : Range(Int32, Int32)

        # A file whose row groups anyone may decode.
        private record OpenFile, task : ParquetFileTask, scan : PreparedFileScan, bytes : Bytes?

        # What a worker does next.
        private alias Work = Part | Job | Int32

        # What each worker keeps for itself.
        private class Worker
          getter scratch : ScanScratch
          @file = -1
          @io : IO? = nil

          def initialize
            @scratch = ParquetScratchPool.acquire
          end

          # Returns a handle to file number `index`, opening it unless it was used last.
          def io(index : Int32, & : -> IO) : IO
            if (io = @io) && @file == index
              return io
            end
            keep(index, yield)
          end

          def keep(index : Int32, io : IO) : IO
            previous = @io
            @file = index
            @io = io
            previous.try(&.close)
            io
          end

          def finish : Nil
            @io.try(&.close)
          ensure
            ParquetScratchPool.release(@scratch)
          end
        end

        # Starts workers in `pctx` (or `ParallelScanContext.resolve`) that decode
        # `files`, and returns the stream of their results.
        def self.spawn(
          store : ::ObjectStore,
          full_schema : Arrow::Schema,
          out_schema : Arrow::Schema,
          files : Array(ParquetFileTask),
          projection : Array(Int32)? = nil,
          predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
          limit : Int64? = nil,
          pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
          meta_cache : ParquetMetaCache? = nil,
          bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
          metrics : Arrow::Stats::ReadMetrics? = nil,
          cancellation : Arrow::CancellationToken? = nil,
          delete_mode : DeleteMode = DeleteMode::SelectionVector,
          preserve_order : Bool = false,
          case_insensitive : Bool = false,
          pctx : Fiber::ExecutionContext::Parallel? = nil,
          mapping : SchemaMapping? = nil,
        ) : ParallelParquetStream
          ctx = pctx || ParallelScanContext.resolve || raise Arrow::Error.new("ParallelScanContext unavailable")
          bytes = files.sum(0_i64) { |file| Math.max(file.size, 0_i64) }
          useful = Math.max(files.size.to_i64, bytes // (SMALL_FILE_BYTES // 4) + 1)
          workers = Math.min(useful, Math.min(ctx.capacity, ParallelScanContext::MAX_WORKERS)).to_i32
          stream = new(
            store, full_schema, out_schema, files, projection, predicates, limit, pool, meta_cache, bloom_cache,
            metrics, cancellation, delete_mode, preserve_order, case_insensitive, workers, mapping,
          )
          stream.start(ctx)
          stream
        end

        # Number of batches that may wait for the caller on top of those in the works.
        @window : Int32
        @narrow_projection : Bool

        protected def initialize(
          @store : ::ObjectStore,
          @full_schema : Arrow::Schema,
          @schema : Arrow::Schema,
          @files : Array(ParquetFileTask),
          projection : Array(Int32)?,
          @predicates : Array(Arrow::Predicate),
          @limit : Int64?,
          @pool : Arrow::MemoryPool,
          @meta_cache : ParquetMetaCache?,
          @bloom_cache : Arrow::Parquet::BloomFilterCache?,
          @metrics : Arrow::Stats::ReadMetrics?,
          @cancellation : Arrow::CancellationToken?,
          @delete_mode : DeleteMode,
          @preserve_order : Bool,
          @case_insensitive : Bool,
          @workers : Int32,
          @mapping : SchemaMapping?,
        )
          @window = @workers * 2
          @narrow_projection = projection ? projection.size * 2 < @full_schema.size : false
          @finished = WaitGroup.new(@workers)

          # Everything below is only accessed while holding the lock.
          @lock = Sync::Mutex.new
          @work = Sync::ConditionVariable.new(@lock)
          @results = Sync::ConditionVariable.new(@lock)
          @open = {} of Int32 => OpenFile
          # Jobs of each file, once that is known.
          @jobs = Array(Array(Job)?).new(@files.size, nil)
          @waiting_jobs = Deque(Job).new
          @waiting_parts = Deque(Part).new
          @done_jobs = Deque(Job).new
          @next_file = 0
          # Files being opened, and jobs that are not waiting but not taken by the caller either.
          @opening = 0
          @active = 0
          @unfinished = 0
          @error = nil.as(Exception?)
          @stopped = false
          @cancelled = false
          # Position of the caller when the order is preserved.
          @head_file = 0
          @head_job = 0

          # These belong to the caller.
          @emitted = 0_i64
          @closed = false
          @failure = nil.as(Exception?)
        end

        protected def start(ctx : Fiber::ExecutionContext::Parallel) : Nil
          @workers.times { ctx.spawn { run_worker } }
          ctx.scale_up(to: Math.min(ctx.capacity, @workers))
        end

        private def run_worker : Nil
          worker = Worker.new
          begin
            while work = next_work
              case work
              in Int32 then open_file(worker, work)
              in Job   then start_job(worker, work)
              in Part  then decode(worker, work)
              end
            end
          rescue ex
            fail(ex)
          ensure
            # Whatever happens, `#close` waits for this.
            begin
              worker.finish
            rescue ex
              fail(ex)
            ensure
              @finished.done
            end
          end
        end

        private def fail(error : Exception) : Nil
          @lock.synchronize do
            @error ||= error
            stop
          end
        end

        # Wakes up everybody to finish. Needs the lock.
        private def stop : Nil
          @stopped = true
          @work.broadcast
          @results.broadcast
        end

        # Waits for something to do. Returns `nil` when all is done.
        private def next_work : Work?
          @lock.synchronize do
            loop do
              return nil if @stopped
              if @cancellation.try(&.cancelled?)
                @cancelled = true
                stop
                return nil
              end
              if part = @waiting_parts.shift?
                return part
              elsif job = next_job
                @active += 1
                return job
              elsif @waiting_jobs.empty? && @next_file < @files.size && room_for?(@next_file, 0)
                file = @next_file
                @next_file += 1
                @opening += 1
                return file
              elsif @next_file == @files.size && @opening == 0 && @unfinished == 0
                return nil
              end
              @work.wait
            end
          end
        end

        # Takes the job to do first, if there is room for its result. Needs the lock.
        private def next_job : Job?
          return nil if @waiting_jobs.empty?
          at = 0
          if @preserve_order
            # Files may be opened in another order.
            @waiting_jobs.each_with_index do |job, i|
              best = @waiting_jobs[at]
              at = i if {job.file, job.index} < {best.file, best.index}
            end
          end
          job = @waiting_jobs[at]
          return nil unless room_for?(job.file, job.index)
          @waiting_jobs.delete_at(at)
        end

        # The caller may be waiting for the first file and job, so there always is room
        # for that one. Needs the lock.
        private def room_for?(file : Int32, job : Int32) : Bool
          @active + @opening < @window || (@preserve_order && file == @head_file && job <= @head_job)
        end

        private def open_file(worker : Worker, index : Int32) : Nil
          task = @files[index]
          scan = ParquetScanHelpers.prepare_file_scan(
            store: @store,
            out_schema: @schema,
            task: task,
            predicates: @predicates,
            pool: @pool,
            scratch: worker.scratch,
            narrow_projection: @narrow_projection,
            meta_cache: @meta_cache,
            bloom_cache: @bloom_cache,
            metrics: @metrics,
            case_insensitive: @case_insensitive,
            table_schema: @full_schema,
            whole_file_bytes: SMALL_FILE_BYTES,
            mapping: @mapping,
          )
          case scan.status
          in .empty?           then add_jobs(index, [] of Job)
          in .synthesize_only? then add_jobs(index, synthesize(index, task, scan))
          in .ready?
            io = scan.io.not_nil!
            bytes = io.to_slice if io.is_a?(IO::Memory)
            worker.keep(index, io)
            jobs = scan.rgs.not_nil!.map_with_index { |group, i| Job.new(index, i, @schema.size, group) }
            file = OpenFile.new(task, scan, bytes)
            if bytes && !scan.owned_io? && !@store.is_a?(::ObjectStore::MemoryObjectStore)
              # Only this worker has the contents, until it reads something else.
              begin
                jobs.each { |job| decode_at_once(io, worker, file, job) unless @lock.synchronize { @stopped } }
              rescue ex
                jobs.each(&.release)
                raise ex
              end
              add_jobs(index, jobs)
            else
              add_jobs(index, jobs, file)
            end
          end
        end

        private def synthesize(index : Int32, task : ParquetFileTask, scan : PreparedFileScan) : Array(Job)
          rows = PositionalDeletes.surviving_row_count(scan.synthesized_rows, scan.file_deletes)
          jobs = [] of Job
          begin
            while rows > 0
              size = Math.min(rows, ParquetScanHelpers::MAX_SYNTHESIZED_ROWS).to_i32
              job = Job.new(index, jobs.size, 0)
              jobs << job
              job.batch = ParquetScanHelpers.build_null_batch(@schema, size, @pool, partition_values: task.partition_values, sources: scan.sources)
              job.done = true
              @metrics.try(&.record_rows_read(size))
              rows -= size
            end
          rescue ex
            jobs.each(&.release)
            raise ex
          end
          jobs
        end

        # Announces the jobs of a file, which are already done if `file` is not given.
        private def add_jobs(index : Int32, jobs : Array(Job), file : OpenFile? = nil) : Nil
          @lock.synchronize do
            @opening -= 1
            @jobs[index] = jobs
            if file
              @open[index] = file
              @unfinished += jobs.size
              jobs.each { |job| @waiting_jobs << job }
            else
              jobs.each { |job| job.batch ? (@active += 1) : (job.done = true) }
              @done_jobs.concat(jobs.select(&.batch)) unless @preserve_order
            end
            @work.broadcast
            @results.signal
          end
        end

        private def decode_at_once(io : IO, worker : Worker, file : OpenFile, job : Job) : Nil
          rows, group = plan(io, file, job)
          job.done = true
          return if rows && rows.empty?
          batch = ParquetScanHelpers.decode_row_group(
            io, group, @schema, file.scan.sources, @pool, worker.scratch.reader,
            partition_values: file.task.partition_values, selection: rows,
          )
          job.batch = finish_batch(file, job, batch)
        end

        # Decides which rows of a row group to read.
        private def plan(io : IO, file : OpenFile, job : Job) : {Slice(UInt32)?, Arrow::Parquet::RowGroupMeta}
          group, start = job.group.not_nil!
          rows = file.scan.rows_to_read(io, group, start)
          job.rows = rows
          {rows, group}
        end

        # Applies deletes to the decoded `batch` and counts it.
        private def finish_batch(file : OpenFile, job : Job, batch : Arrow::RecordBatch) : Arrow::RecordBatch?
          @metrics.try(&.record_row_groups_read(1))
          unless job.rows
            batch = PositionalDeletes.apply(batch, job.group.not_nil![1], file.scan.file_deletes, @pool, mode: @delete_mode)
          end
          @metrics.try(&.record_rows_read(batch.row_count)) if batch
          batch
        end

        private def file_of(job : Job) : OpenFile
          @lock.synchronize { @open[job.file] }
        end

        private def io_for(worker : Worker, file : OpenFile, job : Job) : IO
          worker.io(job.file) do
            file.bytes.try { |bytes| IO::Memory.new(bytes, writable: false).as(IO) } || @store.open_read_io(file.task.path)
          end
        end

        # Splits up the job among workers and does the first part.
        private def start_job(worker : Worker, job : Job) : Nil
          file = file_of(job)
          rows, group = plan(io_for(worker, file, job), file, job)
          return finish_job(job, nil) if rows && rows.empty?

          parts = split(file, group, rows)
          job.missing = parts.size
          if parts.size > 1
            @lock.synchronize do
              parts.each(within: 1..) { |columns| @waiting_parts << Part.new(job, columns) }
              @work.broadcast
            end
          end
          decode(worker, Part.new(job, parts[0]))
        end

        # Groups columns so that decoding each group is about as much work.
        private def split(file : OpenFile, group : Arrow::Parquet::RowGroupMeta, rows : Slice(UInt32)?) : Array(Range(Int32, Int32))
          sources = file.scan.sources
          parts = [] of Range(Int32, Int32)
          first = 0
          bytes = 0_i64
          sources.each_with_index do |source, i|
            source.node.try(&.each_leaf { |leaf| bytes += Math.max(group.columns[leaf.leaf_index].total_uncompressed_size, 0_i64) })
            next if bytes < PART_BYTES && i + 1 < sources.size
            parts << (first...i + 1)
            first = i + 1
            bytes = 0_i64
          end
          parts << (0...0) if parts.empty?
          parts
        end

        private def decode(worker : Worker, part : Part) : Nil
          job = part.job
          file = file_of(job)
          io = io_for(worker, file, job)
          scan = file.scan
          group = job.group.not_nil![0]
          part.columns.each do |i|
            job.columns[i] = ParquetScanHelpers.decode_column(
              io, group, scan.sources[i], @pool, worker.scratch.reader, file.task.partition_values, job.rows,
            )
          end
          last = @lock.synchronize { (job.missing -= 1) == 0 }
          return unless last

          columns = job.columns.map(&.not_nil!)
          count = job.rows.try(&.size) || group.num_rows.to_i32
          batch = Arrow::RecordBatch.new(@schema, columns, count, nil)
          job.columns.fill(nil)
          finish_job(job, finish_batch(file, job, batch))
        end

        # Hands the result of a job to the caller.
        private def finish_job(job : Job, batch : Arrow::RecordBatch?) : Nil
          @lock.synchronize do
            job.batch = batch
            job.rows = nil
            job.done = true
            @unfinished -= 1
            if batch
              @done_jobs << job unless @preserve_order
            else
              @active -= 1
            end
            @work.broadcast if batch.nil? || @unfinished == 0
            @results.signal
          end
        end

        # Returns the next batch, or `nil` after the last one. Raises
        # `Arrow::CancelledError` if the scan was cancelled before that. After an error, all
        # further calls raise the same.
        def next_batch : Arrow::RecordBatch?
          # Going on after an error would leave out rows.
          @failure.try { |error| raise error }
          begin
            take_batch
          rescue ex
            @failure = ex
            close
            raise ex
          end
        end

        private def take_batch : Arrow::RecordBatch?
          return nil if @closed
          @cancellation.try(&.check!)
          limit = @limit
          if limit && @emitted >= limit
            close
            return nil
          end

          batch = nil
          @lock.synchronize do
            loop do
              break if @stopped
              if job = take_job
                batch = job.batch
                job.batch = nil
                @active -= 1
                @work.signal
                break
              end
              break if exhausted?
              @results.wait
            end
          end

          unless batch
            error = @error
            close
            raise error if error
            @cancellation.try(&.check!) if @cancelled
            return nil
          end

          batch = ParquetScanHelpers.first_rows(batch, limit - @emitted) if limit
          @emitted += batch.row_count
          batch
        end

        # Takes a finished job with a batch. Needs the lock.
        private def take_job : Job?
          return @done_jobs.shift? unless @preserve_order
          moved = false
          while jobs = @jobs[@head_file]?
            if @head_job == jobs.size
              @head_file += 1
              @head_job = 0
              moved = true
              next
            end
            job = jobs[@head_job]
            break unless job.done?
            @head_job += 1
            moved = true
            next unless job.batch
            @work.broadcast
            return job
          end
          # Workers without room may go on, now that the caller waits for something else.
          @work.broadcast if moved
          nil
        end

        # Whether there will be no more results. Needs the lock.
        private def exhausted? : Bool
          return @head_file == @files.size if @preserve_order
          @next_file == @files.size && @opening == 0 && @unfinished == 0 && @done_jobs.empty?
        end

        # Stops all workers and frees what they produced.
        def close : Nil
          return if @closed
          @closed = true
          @lock.synchronize { stop }
          @finished.wait
          @jobs.each(&.try(&.each(&.release)))
          @jobs.clear
          @open.clear
        end
      end
    {% end %}
  end
end
