module LavinMQ
  record AckInterval, start : UInt32, stop : UInt32, count : UInt32

  # Compact disjoint sorted interval set for tracking acknowledged byte ranges
  # `[start, stop)` inside a single MessageStore segment.
  #
  # Common FIFO consumers extend `@intervals.last` in O(1) with zero heap allocations.
  # Out-of-order consumers merge cleanly in O(log K) across at most K unacked holes.
  class CompactAckSet
    getter intervals : Array(AckInterval)
    getter total_count : UInt32 = 0_u32
    getter total_bytes : UInt32 = 0_u32

    def initialize
      @intervals = Array(AckInterval).new(1)
    end

    def initialize(initial_capacity : Int32)
      @intervals = Array(AckInterval).new(initial_capacity)
    end

    def empty? : Bool
      @total_count.zero?
    end

    def add(start : UInt32, stop : UInt32, count : UInt32 = 1_u32) : Bool
      return false if stop <= start || count.zero?

      if @intervals.empty?
        @intervals << AckInterval.new(start, stop, count)
        @total_count &+= count
        @total_bytes &+= (stop - start)
        return true
      end

      last_idx = @intervals.size - 1
      last = @intervals[last_idx]
      if last.stop == start
        @intervals[last_idx] = AckInterval.new(last.start, stop, last.count &+ count)
        @total_count &+= count
        @total_bytes &+= (stop - start)
        return true
      elsif last.stop < start
        @intervals << AckInterval.new(start, stop, count)
        @total_count &+= count
        @total_bytes &+= (stop - start)
        return true
      end

      insert_non_tail(start, stop, count)
    end

    private def insert_non_tail(start : UInt32, stop : UInt32, count : UInt32) : Bool
      idx = @intervals.bsearch_index { |iv| iv.stop >= start }
      unless idx
        @intervals << AckInterval.new(start, stop, count)
        @total_count &+= count
        @total_bytes &+= (stop - start)
        return true
      end

      iv = @intervals[idx]
      # Already covered (idempotent replay)
      return false if iv.start <= start && stop <= iv.stop

      if stop < iv.start
        @intervals.insert(idx, AckInterval.new(start, stop, count))
        @total_count &+= count
        @total_bytes &+= (stop - start)
        return true
      end

      if stop == iv.start
        @intervals[idx] = AckInterval.new(start, iv.stop, iv.count &+ count)
        @total_count &+= count
        @total_bytes &+= (stop - start)
        return true
      end

      if iv.stop == start
        if idx + 1 < @intervals.size
          nxt = @intervals[idx + 1]
          if nxt.start == stop
            @intervals[idx] = AckInterval.new(iv.start, nxt.stop, iv.count &+ count &+ nxt.count)
            @intervals.delete_at(idx + 1)
            @total_count &+= count
            @total_bytes &+= (stop - start)
            return true
          elsif stop < nxt.start
            @intervals[idx] = AckInterval.new(iv.start, stop, iv.count &+ count)
            @total_count &+= count
            @total_bytes &+= (stop - start)
            return true
          end
        else
          @intervals[idx] = AckInterval.new(iv.start, stop, iv.count &+ count)
          @total_count &+= count
          @total_bytes &+= (stop - start)
          return true
        end
      end

      false
    end

    def includes?(pos : UInt32) : Bool
      return false if @intervals.empty?
      if @intervals.size == 1
        iv = @intervals[0]
        return iv.start <= pos && pos < iv.stop
      end
      iv = @intervals.bsearch { |item| item.stop > pos }
      return false unless iv
      iv.start <= pos
    end

    # Prunes all acknowledged ranges reaching at or past `data_end`.
    # Returns `{changed, clip_start, clip_stop, clip_count}`.
    def prune_beyond(data_end : UInt32, mfile : MFile? = nil) : {Bool, UInt32, UInt32, UInt32}
      return {false, 0_u32, 0_u32, 0_u32} if @intervals.empty?
      last = @intervals.last
      return {false, 0_u32, 0_u32, 0_u32} if last.stop <= data_end

      clip_start = 0_u32
      clip_stop = 0_u32
      clip_count = 0_u32

      while !@intervals.empty? && @intervals.last.start >= data_end
        @intervals.pop
      end

      if !@intervals.empty? && @intervals.last.stop > data_end
        straddler = @intervals.pop
        if mf = mfile
          clip_start, clip_stop, clip_count = clip_straddler(mf, straddler.start, data_end)
          @intervals << AckInterval.new(clip_start, clip_stop, clip_count) if clip_count > 0
        end
      end

      recompute_totals!
      {true, clip_start, clip_stop, clip_count}
    end

    private def clip_straddler(mf : MFile, start_pos : UInt32, data_end : UInt32) : {UInt32, UInt32, UInt32}
      mf.pos = start_pos
      new_stop = start_pos
      cnt = 0_u32
      begin
        while mf.pos < data_end
          bs = BytesMessage.skip(mf)
          break if mf.pos > data_end || bs <= 0
          new_stop = mf.pos.to_u32
          cnt &+= 1_u32
        end
      rescue IO::EOFError | IndexError | OverflowError | AMQ::Protocol::Error
      end
      return {start_pos, new_stop, cnt} if cnt > 0 && new_stop > start_pos
      {0_u32, 0_u32, 0_u32}
    end

    def apply_prune(data_end : UInt32, clip_start : UInt32, clip_stop : UInt32, clip_count : UInt32) : Nil
      while !@intervals.empty? && @intervals.last.start >= data_end
        @intervals.pop
      end
      if !@intervals.empty? && @intervals.last.stop > data_end
        @intervals.pop
        if clip_count > 0 && clip_stop > clip_start && clip_stop <= data_end
          @intervals << AckInterval.new(clip_start, clip_stop, clip_count)
        end
      end
      recompute_totals!
    end

    def dup_set : CompactAckSet
      copy = CompactAckSet.new(@intervals.size)
      @intervals.each { |iv| copy.intervals << iv }
      copy.set_totals(@total_count, @total_bytes)
      copy
    end

    protected def set_totals(count : UInt32, bytes : UInt32) : Nil
      @total_count = count
      @total_bytes = bytes
    end

    private def recompute_totals! : Nil
      cnt = 0_u32
      bytes = 0_u32
      @intervals.each do |iv|
        cnt &+= iv.count
        bytes &+= (iv.stop - iv.start)
      end
      @total_count = cnt
      @total_bytes = bytes
    end
  end
end
