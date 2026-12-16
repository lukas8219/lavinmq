require "digest/crc32"
require "./config"
require "./filesystem"
require "./compact_ack_set"

module LavinMQ
  class AckStore
    Log = LavinMQ::Log.for "ack_store"

    DIR_NAME     = "ack_wal"
    PAGE_SIZE    = 4096
    HEADER_SIZE  =   28
    MAX_PAYLOAD  = PAGE_SIZE - HEADER_SIZE
    PAGE_MAGIC   = 0x4C57414C_u32 # "LWAL"
    PAGE_VERSION =          1_u16
    FLAG_ACTIVE  =          0_u16
    FLAG_SEALED  =          1_u16

    SNAP_FILENAME = "ack_snapshot.bin"
    SNAP_MAGIC    = 0x4C41434B_u32 # "LACK"
    SNAP_VERSION  =          1_u16

    OP_REGISTER_STORE  = 1_u8
    OP_ACK_RANGE_BATCH = 2_u8
    OP_SEG_UNLINKED    = 3_u8
    OP_STORE_DELETED   = 4_u8
    OP_PRUNE_ACKS      = 5_u8

    private struct StagingOp
      getter op : UInt8
      getter store_id : UInt32
      getter seg_id : UInt32
      getter start_pos : UInt32
      getter stop_pos : UInt32
      getter count : UInt32
      getter clip_start : UInt32
      getter clip_stop : UInt32
      getter path : String?

      def initialize(@op : UInt8, @store_id : UInt32, @seg_id : UInt32 = 0_u32,
                     @start_pos : UInt32 = 0_u32, @stop_pos : UInt32 = 0_u32, @count : UInt32 = 0_u32,
                     @clip_start : UInt32 = 0_u32, @clip_stop : UInt32 = 0_u32, @path : String? = nil)
      end
    end

    private enum RepKind
      RegisterFile
      Append
      ReplaceFile
      DeleteFile
      Barrier
    end

    private struct ReplicationOp
      getter kind : RepKind
      getter path : String
      getter offset : Int64
      getter len : Int64
      getter data : Bytes
      getter barrier : ::Channel(Nil)?

      def initialize(@kind : RepKind, @path : String, @offset : Int64 = 0_i64, @len : Int64 = 0_i64,
                     @data : Bytes = Bytes.empty, @barrier : ::Channel(Nil)? = nil)
      end
    end

    {% unless flag?(:release) %}
      property fail_writes_for_spec : Bool = false
    {% end %}

    @data_dir : String
    @wal_dir : String
    @replicator : Clustering::Replicator?

    @registry_lock = Mutex.new(:unchecked)
    @next_store_id : UInt32 = 1_u32
    @path_to_id = Hash(String, UInt32).new
    @id_to_path = Hash(UInt32, String).new
    @deleted_store_ids = Set(UInt32).new
    @recovered_acks = Hash(String, Hash(UInt32, CompactAckSet)).new
    @recovered_unlinked_segments = Hash(String, Set(UInt32)).new
    @recovered_deleted_dirs = Set(String).new

    @staging_lock = Mutex.new(:unchecked)
    @active_staging = Array(StagingOp).new(1024)
    @swapped_staging = Array(StagingOp).new(1024)
    @waiters = Array(::Channel(Nil)).new(16)
    @swapped_waiters = Array(::Channel(Nil)).new(16)
    @checkpoint_waiters = Array(::Channel(Nil)).new(4)
    @swapped_checkpoint_waiters = Array(::Channel(Nil)).new(4)

    @wake_ch = ::Channel(Bool).new(1)
    @done_ch = ::Channel(Nil).new(1)
    @closed = Atomic(Bool).new(false)

    @rep_ch : ::Channel(ReplicationOp)? = nil
    @rep_done_ch : ::Channel(Nil)? = nil

    # Commit-thread-private WAL & snapshot state
    @wal_fd : Int32 = -1
    @current_wal_seg_id : UInt32 = 1_u32
    @current_wal_path : String = ""
    @tail_page_buf = Bytes.new(PAGE_SIZE, 0_u8)
    @tail_page_idx : Int64 = 0_i64
    @tail_page_seq : UInt32 = 0_u32
    @tail_payload_len : Int32 = 0
    @checkpoint_wal_seg_id : UInt32 = 1_u32
    @bytes_since_checkpoint : UInt64 = 0_u64

    @ckpt_paths = Hash(UInt32, String).new
    @ckpt_state = Hash(UInt32, Hash(UInt32, CompactAckSet)).new
    @batch_ack_groups = Hash(UInt64, Array(AckInterval)).new
    @batch_ack_keys = Array(UInt64).new(64)

    # Atomic telemetry
    @bytes_written_total = Atomic(UInt64).new(0_u64)
    @flushes_total = Atomic(UInt64).new(0_u64)
    @reused_tail_pages_total = Atomic(UInt64).new(0_u64)
    @checkpoints_total = Atomic(UInt64).new(0_u64)
    @snapshot_bytes = Atomic(UInt64).new(0_u64)
    @active_segments = Atomic(UInt64).new(1_u64)
    @unflushed_ops = Atomic(UInt64).new(0_u64)

    def bytes_written_total : UInt64
      @bytes_written_total.get(:relaxed)
    end

    def flushes_total : UInt64
      @flushes_total.get(:relaxed)
    end

    def reused_tail_pages_total : UInt64
      @reused_tail_pages_total.get(:relaxed)
    end

    def checkpoints_total : UInt64
      @checkpoints_total.get(:relaxed)
    end

    def snapshot_bytes : UInt64
      @snapshot_bytes.get(:relaxed)
    end

    def active_segments : UInt64
      @active_segments.get(:relaxed)
    end

    def unflushed_ops : UInt64
      @unflushed_ops.get(:relaxed)
    end

    def wal_dir : String
      @wal_dir
    end

    def initialize(@data_dir : String, @replicator : Clustering::Replicator? = nil)
      @wal_dir = File.join(@data_dir, DIR_NAME)
      FileSystem.mkdir_p(@wal_dir)
      if replicator = @replicator
        rep_ch = ::Channel(ReplicationOp).new(4096)
        rep_done = ::Channel(Nil).new(1)
        @rep_ch = rep_ch
        @rep_done_ch = rep_done
        spawn(name: "AckStore replication relay") { replication_relay_loop(replicator, rep_ch, rep_done) }
      end
      recover!
      Fiber::ExecutionContext::Isolated.new("AckStore commit loop") { commit_loop }
    end

    def register_store(msg_dir : String) : UInt32
      rel = relative_dir(msg_dir)
      store_id = 0_u32
      created = false
      @registry_lock.synchronize do
        if existing = @path_to_id[rel]?
          store_id = existing
        else
          store_id = @next_store_id
          @next_store_id &+= 1_u32
          @path_to_id[rel] = store_id
          @id_to_path[store_id] = rel
          created = true
        end
      end
      if created
        enqueue_op(StagingOp.new(OP_REGISTER_STORE, store_id, path: rel))
      end
      store_id
    end

    def take_recovered_acks(msg_dir : String) : Hash(UInt32, CompactAckSet)?
      rel = relative_dir(msg_dir)
      @registry_lock.synchronize do
        @recovered_acks.delete(rel)
      end
    end

    def segment_unlinked_or_deleted?(rel_dir : String, seg_id : UInt32) : Bool
      @registry_lock.synchronize do
        return true if @recovered_deleted_dirs.includes?(rel_dir)
        if segs = @recovered_unlinked_segments[rel_dir]?
          return true if segs.includes?(seg_id)
        end
        if sid = @path_to_id[rel_dir]?
          return true if @deleted_store_ids.includes?(sid)
        end
        false
      end
    end

    def record_ack(store_id : UInt32, seg_id : UInt32, start_pos : UInt32, stop_pos : UInt32, count : UInt32 = 1_u32) : Nil
      return if store_id == 0_u32
      enqueue_op(StagingOp.new(OP_ACK_RANGE_BATCH, store_id, seg_id, start_pos, stop_pos, count))
    end

    def record_segment_unlinked(store_id : UInt32, seg_id : UInt32) : Nil
      return if store_id == 0_u32
      enqueue_op(StagingOp.new(OP_SEG_UNLINKED, store_id, seg_id))
    end

    def record_prune_acks(store_id : UInt32, seg_id : UInt32, data_end : UInt32,
                          clip_start : UInt32 = 0_u32, clip_stop : UInt32 = 0_u32, clip_count : UInt32 = 0_u32) : Nil
      return if store_id == 0_u32
      enqueue_op(StagingOp.new(OP_PRUNE_ACKS, store_id, seg_id, data_end, clip_stop, clip_count, clip_start, clip_stop))
    end

    def record_store_deleted(store_id : UInt32, msg_dir : String) : Nil
      rel = relative_dir(msg_dir)
      prefix = "#{rel}/"
      @registry_lock.synchronize do
        @recovered_acks.delete(rel)
        @recovered_acks.reject! { |k, _| k.starts_with?(prefix) }
        @path_to_id.reject! do |k, v|
          if k == rel || k.starts_with?(prefix)
            @id_to_path.delete(v)
            @deleted_store_ids << v
            true
          else
            false
          end
        end
        @deleted_store_ids << store_id if store_id != 0_u32
      end
      enqueue_op(StagingOp.new(OP_STORE_DELETED, store_id)) if store_id != 0_u32
    end

    def tombstone_path(dir : String) : Nil
      rel = relative_dir(dir)
      prefix = "#{rel}/"
      removed_ids = Array(UInt32).new
      @registry_lock.synchronize do
        @recovered_acks.delete(rel)
        @recovered_acks.reject! { |k, _| k.starts_with?(prefix) }
        @path_to_id.reject! do |k, v|
          if k == rel || k.starts_with?(prefix)
            @id_to_path.delete(v)
            @deleted_store_ids << v
            removed_ids << v
            true
          else
            false
          end
        end
      end
      removed_ids.each do |id|
        enqueue_op(StagingOp.new(OP_STORE_DELETED, id))
      end
    end

    def flush_sync : Nil
      return if @closed.get(:acquire)
      ch = ::Channel(Nil).new
      @staging_lock.synchronize do
        return if @closed.get(:acquire)
        @waiters << ch
      end
      begin
        @wake_ch.try_send(true)
      rescue ::Channel::ClosedError
      end
      ch.receive?
    end

    def checkpoint_now! : Nil
      return if @closed.get(:acquire)
      ch = ::Channel(Nil).new
      @staging_lock.synchronize do
        return if @closed.get(:acquire)
        @checkpoint_waiters << ch
      end
      begin
        @wake_ch.try_send(true)
      rescue ::Channel::ClosedError
      end
      ch.receive?
    end

    def close : Nil
      return if @closed.swap(true, :acquire_release)
      @wake_ch.close
      @done_ch.receive?
      if rep_ch = @rep_ch
        rep_ch.close
        @rep_done_ch.try &.receive?
      end
    end

    private def relative_dir(dir : String) : String
      if dir == @data_dir
        "."
      elsif dir.starts_with?("#{@data_dir}/")
        dir.lchop("#{@data_dir}/")
      else
        dir
      end
    end

    private def enqueue_op(op : StagingOp) : Nil
      return if @closed.get(:acquire)
      was_empty = false
      @staging_lock.synchronize do
        return if @closed.get(:acquire)
        was_empty = @active_staging.empty?
        @active_staging << op
        @unflushed_ops.add(1_u64, :relaxed)
      end
      @wake_ch.try_send(true) if was_empty
    rescue ::Channel::ClosedError
    end

    private def wal_path_for(seg_id : UInt32) : String
      File.join(@wal_dir, "wal.#{seg_id.to_s.rjust(10, '0')}.log")
    end

    private def relay_rep(op : ReplicationOp) : Nil
      if ch = @rep_ch
        ch.send(op)
      end
    rescue ::Channel::ClosedError
    end

    private def replication_relay_loop(replicator : Clustering::Replicator, ch : ::Channel(ReplicationOp), done : ::Channel(Nil)) : Nil
      while op = ch.receive?
        case op.kind
        in .register_file?
          replicator.register_file(op.path)
        in .append?
          replicator.append_bytes(op.path, op.data, op.offset)
        in .replace_file?
          replicator.replace_file(op.path)
        in .delete_file?
          replicator.delete_file(op.path)
        in .barrier?
          op.barrier.try &.close
        end
      end
    ensure
      done.try_send(nil) rescue nil
    end

    private def open_wal_segment(seg_id : UInt32, *, sync_register : Bool = false) : Nil
      close_wal_fd
      path = wal_path_for(seg_id)
      flags = LibC::O_RDWR | LibC::O_CREAT | LibC::O_TRUNC | LibC::O_CLOEXEC
      fd, errno = Fiber.syscall do
        {LibC.open(path.check_no_null_byte, flags, 0o644), Errno.value}
      end
      raise IO::Error.from_os_error("open(#{path})", errno) if fd < 0
      begin
        seg_size = Config.instance.ack_wal_segment_size.to_i64
        seg_size = PAGE_SIZE.to_i64 if seg_size < PAGE_SIZE
        keep_size = !@replicator.nil?
        FileSystem.preallocate(fd, seg_size, keep_size: keep_size)
        FileSystem.fsync_fd(fd) if Config.instance.sync?
        FileSystem.fsync_dir(@wal_dir)
      rescue ex
        LibC.close(fd)
        raise ex
      end
      @wal_fd = fd
      @current_wal_seg_id = seg_id
      @current_wal_path = path
      @tail_page_idx = 0_i64
      @tail_page_seq = 0_u32
      @tail_payload_len = 0
      @tail_page_buf.fill(0_u8)
      if replicator = @replicator
        if sync_register
          replicator.register_file(path)
        else
          relay_rep(ReplicationOp.new(RepKind::RegisterFile, path))
        end
      end
    end

    private def close_wal_fd : Nil
      if @wal_fd >= 0
        LibC.close(@wal_fd)
        @wal_fd = -1
      end
    end

    private def pages_per_segment : Int64
      seg_size = Config.instance.ack_wal_segment_size.to_i64
      Math.max(1_i64, seg_size // PAGE_SIZE)
    end

    private def pending_work? : Bool
      @staging_lock.synchronize do
        !@active_staging.empty? || !@waiters.empty? || !@checkpoint_waiters.empty?
      end
    end

    private def need_immediate_flush? : Bool
      return true if @closed.get(:acquire) || !@replicator.nil?
      @staging_lock.synchronize do
        !@waiters.empty? || !@checkpoint_waiters.empty? || @active_staging.size >= 1024
      end
    end

    private def wait_coalesce_window : Nil
      remaining = Config.instance.ack_wal_flush_interval_ms
      while remaining > 0
        break if need_immediate_flush?
        step = Math.min(remaining, 1)
        sleep step.milliseconds
        remaining -= step
      end
    end

    private def commit_loop : Nil
      loop do
        has_work = pending_work?
        break if @closed.get(:acquire) && !has_work
        unless has_work
          @wake_ch.receive?
          next
        end
        wait_coalesce_window
        drain_once
      end
    rescue ex
      Log.fatal(exception: ex) { "AckStore commit loop failed: #{ex.message}" }
      exit 1
    ensure
      close_wal_fd
      @done_ch.try_send(nil) rescue nil
    end

    private def drain_once : Nil
      @staging_lock.synchronize do
        @active_staging, @swapped_staging = @swapped_staging, @active_staging
        @waiters, @swapped_waiters = @swapped_waiters, @waiters
        @checkpoint_waiters, @swapped_checkpoint_waiters = @swapped_checkpoint_waiters, @checkpoint_waiters
      end

      ops = @swapped_staging
      do_ckpt = !@swapped_checkpoint_waiters.empty?

      unless ops.empty?
        write_ops_to_wal(ops)
        apply_ops_to_ckpt_state(ops)
        @unflushed_ops.sub(ops.size.to_u64, :relaxed)
        ops.clear
      end

      if do_ckpt || @bytes_since_checkpoint >= Config.instance.ack_wal_checkpoint_bytes.to_u64
        run_checkpoint
      end

      if @replicator && (!@swapped_waiters.empty? || !@swapped_checkpoint_waiters.empty?)
        barrier = ::Channel(Nil).new(1)
        relay_rep(ReplicationOp.new(RepKind::Barrier, "", barrier: barrier))
        barrier.receive?
      end

      @swapped_checkpoint_waiters.each(&.close)
      @swapped_checkpoint_waiters.clear
      @swapped_waiters.each(&.close)
      @swapped_waiters.clear
    end

    private def write_ops_to_wal(ops : Array(StagingOp)) : Nil
      dirty_fd = false
      i = 0
      n = ops.size
      while i < n
        op = ops[i]
        if op.op == OP_ACK_RANGE_BATCH
          i = flush_coalesced_range_run(ops, i, n)
          dirty_fd = true
        else
          write_control_record(op)
          dirty_fd = true
          i += 1
        end
      end
      finish_wal_batch_flush(dirty_fd)
    end

    private def flush_coalesced_range_run(ops : Array(StagingOp), start_idx : Int32, total : Int32) : Int32
      j = start_idx
      @batch_ack_keys.clear
      while j < total && ops[j].op == OP_ACK_RANGE_BATCH
        aop = ops[j]
        group_key = (aop.store_id.to_u64 << 32) | aop.seg_id.to_u64
        arr = @batch_ack_groups[group_key]? || (@batch_ack_groups[group_key] = Array(AckInterval).new(4))
        @batch_ack_keys << group_key if arr.empty?
        append_coalesced_interval(arr, aop.start_pos, aop.stop_pos, aop.count)
        j += 1
      end
      @batch_ack_keys.each do |gk|
        store_id = (gk >> 32).to_u32
        seg_id = (gk & 0xFFFF_FFFF_u64).to_u32
        if ranges = @batch_ack_groups[gk]?
          write_ack_range_records(store_id, seg_id, ranges)
          ranges.clear
        end
      end
      j
    end

    private def append_coalesced_interval(arr : Array(AckInterval), start_pos : UInt32, stop_pos : UInt32, count : UInt32) : Nil
      if !arr.empty? && arr.last.stop == start_pos
        last_idx = arr.size - 1
        last = arr[last_idx]
        arr[last_idx] = AckInterval.new(last.start, stop_pos, last.count &+ count)
      else
        arr << AckInterval.new(start_pos, stop_pos, count)
      end
    end

    private def finish_wal_batch_flush(dirty_fd : Bool) : Nil
      return unless dirty_fd
      flush_tail_page(seal: !@replicator.nil?) if @tail_payload_len > 0
      FileSystem.fdatasync(@wal_fd) if Config.instance.sync? && @wal_fd >= 0
      @flushes_total.add(1_u64, :relaxed)
    end

    private def write_ack_range_records(store_id : UInt32, seg_id : UInt32, ranges : Array(AckInterval)) : Nil
      idx = 0
      total = ranges.size
      while idx < total
        # OP_ACK_RANGE_BATCH header is 11 bytes + 12 bytes per interval
        avail = MAX_PAYLOAD - @tail_payload_len
        if avail < 23
          advance_tail_page
          avail = MAX_PAYLOAD
        end
        max_fit = (avail - 11) // 12
        chunk_count = Math.min(total - idx, max_fit)
        off = HEADER_SIZE + @tail_payload_len
        @tail_page_buf[off] = OP_ACK_RANGE_BATCH
        IO::ByteFormat::LittleEndian.encode(store_id, @tail_page_buf[off + 1, 4])
        IO::ByteFormat::LittleEndian.encode(seg_id, @tail_page_buf[off + 5, 4])
        IO::ByteFormat::LittleEndian.encode(chunk_count.to_u16, @tail_page_buf[off + 9, 2])
        r_off = off + 11
        chunk_count.times do |k|
          iv = ranges[idx + k]
          entry_off = r_off + k * 12
          IO::ByteFormat::LittleEndian.encode(iv.start, @tail_page_buf[entry_off, 4])
          IO::ByteFormat::LittleEndian.encode(iv.stop, @tail_page_buf[entry_off + 4, 4])
          IO::ByteFormat::LittleEndian.encode(iv.count, @tail_page_buf[entry_off + 8, 4])
        end
        @tail_payload_len += 11 + chunk_count * 12
        idx += chunk_count
        advance_tail_page if idx < total
      end
    end

    private def write_control_record(op : StagingOp) : Nil
      rec_len = case op.op
                when OP_REGISTER_STORE
                  7 + (op.path || "").bytesize
                when OP_SEG_UNLINKED
                  9
                when OP_STORE_DELETED
                  5
                when OP_PRUNE_ACKS
                  25
                else
                  raise "Unknown AckStore op: #{op.op}"
                end
      raise "AckStore control record exceeds page size: #{rec_len}" if rec_len > MAX_PAYLOAD

      advance_tail_page if @tail_payload_len + rec_len > MAX_PAYLOAD

      off = HEADER_SIZE + @tail_payload_len
      @tail_page_buf[off] = op.op
      IO::ByteFormat::LittleEndian.encode(op.store_id, @tail_page_buf[off + 1, 4])
      case op.op
      when OP_REGISTER_STORE
        rel = op.path || ""
        IO::ByteFormat::LittleEndian.encode(rel.bytesize.to_u16, @tail_page_buf[off + 5, 2])
        @tail_page_buf[off + 7, rel.bytesize].copy_from(rel.to_slice)
      when OP_SEG_UNLINKED
        IO::ByteFormat::LittleEndian.encode(op.seg_id, @tail_page_buf[off + 5, 4])
      when OP_PRUNE_ACKS
        IO::ByteFormat::LittleEndian.encode(op.seg_id, @tail_page_buf[off + 5, 4])
        IO::ByteFormat::LittleEndian.encode(op.start_pos, @tail_page_buf[off + 9, 4])
        IO::ByteFormat::LittleEndian.encode(op.clip_start, @tail_page_buf[off + 13, 4])
        IO::ByteFormat::LittleEndian.encode(op.clip_stop, @tail_page_buf[off + 17, 4])
        IO::ByteFormat::LittleEndian.encode(op.count, @tail_page_buf[off + 21, 4])
      end
      @tail_payload_len += rec_len
    end

    private def advance_tail_page : Nil
      flush_tail_page(seal: true) if @tail_payload_len > 0
      if @tail_page_seq > 0
        @tail_page_idx += 1
        @tail_page_seq = 0_u32
        @tail_payload_len = 0
        @tail_page_buf.fill(0_u8)
      end
      if @tail_page_idx >= pages_per_segment
        FileSystem.fdatasync(@wal_fd) if Config.instance.sync? && @wal_fd >= 0
        open_wal_segment(@current_wal_seg_id + 1_u32)
        @active_segments.add(1_u64, :relaxed)
      end
    end

    private def flush_tail_page(*, seal : Bool) : Nil
      return if @tail_payload_len <= 0
      open_wal_segment(@current_wal_seg_id) if @wal_fd < 0

      @tail_page_seq &+= 1_u32
      reused = @tail_page_seq > 1_u32
      flags = seal ? FLAG_SEALED : FLAG_ACTIVE
      IO::ByteFormat::LittleEndian.encode(PAGE_MAGIC, @tail_page_buf[0, 4])
      IO::ByteFormat::LittleEndian.encode(PAGE_VERSION, @tail_page_buf[4, 2])
      IO::ByteFormat::LittleEndian.encode(flags, @tail_page_buf[6, 2])
      IO::ByteFormat::LittleEndian.encode(@current_wal_seg_id, @tail_page_buf[8, 4])
      IO::ByteFormat::LittleEndian.encode(@tail_page_idx.to_u32, @tail_page_buf[12, 4])
      IO::ByteFormat::LittleEndian.encode(@tail_page_seq, @tail_page_buf[16, 4])
      IO::ByteFormat::LittleEndian.encode(@tail_payload_len.to_u32, @tail_page_buf[20, 4])

      crc = Digest::CRC32.initial
      crc = Digest::CRC32.update(@tail_page_buf[0, 24], crc)
      crc = Digest::CRC32.update(@tail_page_buf[HEADER_SIZE, @tail_payload_len], crc)
      IO::ByteFormat::LittleEndian.encode(crc, @tail_page_buf[24, 4])

      unused = PAGE_SIZE - (HEADER_SIZE + @tail_payload_len)
      @tail_page_buf[HEADER_SIZE + @tail_payload_len, unused].fill(0_u8) if unused > 0

      byte_off = @tail_page_idx * PAGE_SIZE
      FileSystem.pwrite_full(@wal_fd, @tail_page_buf, byte_off)
      @bytes_written_total.add(PAGE_SIZE.to_u64, :relaxed)
      @bytes_since_checkpoint &+= PAGE_SIZE.to_u64
      @reused_tail_pages_total.add(1_u64, :relaxed) if reused

      if @replicator
        relay_rep(ReplicationOp.new(RepKind::Append, @current_wal_path, byte_off, PAGE_SIZE.to_i64, @tail_page_buf.dup))
        @tail_page_idx += 1
        @tail_page_seq = 0_u32
        @tail_payload_len = 0
        @tail_page_buf.fill(0_u8)
        if @tail_page_idx >= pages_per_segment
          FileSystem.fdatasync(@wal_fd) if Config.instance.sync? && @wal_fd >= 0
          open_wal_segment(@current_wal_seg_id + 1_u32)
          @active_segments.add(1_u64, :relaxed)
        end
      end
    end

    private def apply_ops_to_ckpt_state(ops : Array(StagingOp)) : Nil
      ops.each do |op|
        case op.op
        when OP_REGISTER_STORE
          if p = op.path
            @ckpt_paths[op.store_id] = p
          end
        when OP_ACK_RANGE_BATCH
          seg_map = (@ckpt_state[op.store_id] ||= Hash(UInt32, CompactAckSet).new)
          set = (seg_map[op.seg_id] ||= CompactAckSet.new)
          set.add(op.start_pos, op.stop_pos, op.count)
        when OP_SEG_UNLINKED
          @ckpt_state[op.store_id]?.try(&.delete(op.seg_id))
        when OP_STORE_DELETED
          @ckpt_paths.delete(op.store_id)
          @ckpt_state.delete(op.store_id)
          @registry_lock.synchronize { @deleted_store_ids.delete(op.store_id) }
        when OP_PRUNE_ACKS
          if set = @ckpt_state[op.store_id]?.try(&.[op.seg_id]?)
            set.apply_prune(op.start_pos, op.clip_start, op.clip_stop, op.count)
          end
        end
      end
    end

    private def live_store_ids_snapshot : Array(UInt32)
      deleted_copy = @registry_lock.synchronize { @deleted_store_ids.dup }
      ids = Array(UInt32).new(@ckpt_paths.size)
      @ckpt_paths.each_key do |store_id|
        next if deleted_copy.includes?(store_id)
        ids << store_id
      end
      ids
    end

    private def run_checkpoint : Nil
      old_seg_id = @current_wal_seg_id
      new_seg_id = old_seg_id + 1_u32
      open_wal_segment(new_seg_id)

      next_id = @registry_lock.synchronize { @next_store_id }
      write_snapshot(new_seg_id, next_id)
      @checkpoint_wal_seg_id = new_seg_id

      wal_files = Dir.glob(File.join(@wal_dir, "wal.*.log"))
      wal_files.each do |wp|
        base = File.basename(wp)
        next unless base.starts_with?("wal.") && base.ends_with?(".log")
        sid = base[4, 10].to_u32? || next
        if sid <= old_seg_id
          File.delete?(wp)
          relay_rep(ReplicationOp.new(RepKind::DeleteFile, wp)) if @replicator
        end
      end

      @bytes_since_checkpoint = 0_u64
      @checkpoints_total.add(1_u64, :relaxed)
      @active_segments.set(1_u64, :relaxed)
    end

    private def write_snapshot(wal_seg_id : UInt32, next_store_id : UInt32) : Nil
      snap_path = File.join(@wal_dir, SNAP_FILENAME)
      tmp_path = File.join(@wal_dir, "#{SNAP_FILENAME}.tmp")
      live_ids = live_store_ids_snapshot

      io = IO::Memory.new(1024 + live_ids.size * 64)
      io.write_bytes(SNAP_MAGIC, IO::ByteFormat::LittleEndian)
      io.write_bytes(SNAP_VERSION, IO::ByteFormat::LittleEndian)
      io.write_bytes(wal_seg_id, IO::ByteFormat::LittleEndian)
      io.write_bytes(next_store_id, IO::ByteFormat::LittleEndian)
      io.write_bytes(live_ids.size.to_u32, IO::ByteFormat::LittleEndian)

      live_ids.each do |store_id|
        rel = @ckpt_paths[store_id]
        io.write_bytes(store_id, IO::ByteFormat::LittleEndian)
        io.write_bytes(rel.bytesize.to_u16, IO::ByteFormat::LittleEndian)
        io.write(rel.to_slice)
        segs = @ckpt_state[store_id]?
        if segs && !segs.empty?
          io.write_bytes(segs.size.to_u32, IO::ByteFormat::LittleEndian)
          segs.each do |seg_id, compact_set|
            ivs = compact_set.intervals
            io.write_bytes(seg_id, IO::ByteFormat::LittleEndian)
            io.write_bytes(ivs.size.to_u32, IO::ByteFormat::LittleEndian)
            ivs.each do |iv|
              io.write_bytes(iv.start, IO::ByteFormat::LittleEndian)
              io.write_bytes(iv.stop, IO::ByteFormat::LittleEndian)
              io.write_bytes(iv.count, IO::ByteFormat::LittleEndian)
            end
          end
        else
          io.write_bytes(0_u32, IO::ByteFormat::LittleEndian)
        end
      end

      body = io.to_slice
      crc = Digest::CRC32.checksum(body)
      File.open(tmp_path, "w") do |f|
        f.write(body)
        f.write_bytes(crc, IO::ByteFormat::LittleEndian)
        f.flush
        FileSystem.fdatasync(f.fd) if Config.instance.sync?
      end
      FileSystem.durable_rename(tmp_path, snap_path)
      @snapshot_bytes.set(File.size(snap_path).to_u64, :relaxed)
      relay_rep(ReplicationOp.new(RepKind::ReplaceFile, snap_path)) if @replicator
    end

    private def recover! : Nil
      File.delete?(File.join(@wal_dir, "#{SNAP_FILENAME}.tmp"))

      id_paths = Hash(UInt32, String).new
      recovered_by_id = Hash(UInt32, Hash(UInt32, CompactAckSet)).new
      @checkpoint_wal_seg_id = 1_u32

      snap_path = File.join(@wal_dir, SNAP_FILENAME)
      if File.exists?(snap_path)
        @replicator.try &.register_file(snap_path)
        @snapshot_bytes.set(File.size(snap_path).to_u64, :relaxed)
        if parsed = read_snapshot(snap_path)
          @checkpoint_wal_seg_id, loaded_next, id_paths, recovered_by_id = parsed
          @next_store_id = Math.max(@next_store_id, loaded_next)
        end
      end

      wal_paths = Dir.glob(File.join(@wal_dir, "wal.*.log")).sort!
      max_seg_id = @checkpoint_wal_seg_id - 1_u32
      wal_count = 0_u64

      wal_paths.each do |wp|
        base = File.basename(wp)
        next unless base.starts_with?("wal.") && base.ends_with?(".log")
        seg_id = base[4, 10].to_u32? || next
        max_seg_id = Math.max(max_seg_id, seg_id)
        if seg_id < @checkpoint_wal_seg_id
          File.delete?(wp)
          next
        end
        wal_count &+= 1_u64
        @replicator.try &.register_file(wp)
        replay_wal_file(wp, seg_id, id_paths, recovered_by_id)
      end

      install_recovered_state(id_paths, recovered_by_id)

      next_seg = Math.max(@checkpoint_wal_seg_id, max_seg_id + 1_u32)
      @current_wal_seg_id = next_seg
      open_wal_segment(next_seg, sync_register: true)
      @active_segments.set(wal_count + 1_u64, :relaxed)
    end

    private def install_recovered_state(id_paths : Hash(UInt32, String),
                                        recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Nil
      @registry_lock.synchronize do
        id_paths.each do |id, rel|
          @path_to_id[rel] = id
          @id_to_path[id] = rel
          @ckpt_paths[id] = rel
          @next_store_id = Math.max(@next_store_id, id + 1_u32)
        end
        recovered_by_id.each do |id, segs_map|
          next unless rel = id_paths[id]?
          next if segs_map.empty?
          rec_segs = Hash(UInt32, CompactAckSet).new(initial_capacity: segs_map.size)
          ckpt_segs = Hash(UInt32, CompactAckSet).new(initial_capacity: segs_map.size)
          segs_map.each do |seg, set|
            next if set.empty?
            rec_segs[seg] = set
            ckpt_segs[seg] = set.dup_set
          end
          unless rec_segs.empty?
            @recovered_acks[rel] = rec_segs
            @ckpt_state[id] = ckpt_segs
          end
        end
      end
    end

    private def read_snapshot(snap_path : String) : {UInt32, UInt32, Hash(UInt32, String), Hash(UInt32, Hash(UInt32, CompactAckSet))}?
      raw = File.read(snap_path).to_slice
      return if raw.size < 22
      crc_off = raw.size - 4
      expected_crc = IO::ByteFormat::LittleEndian.decode(UInt32, raw[crc_off, 4])
      actual_crc = Digest::CRC32.checksum(raw[0, crc_off])
      return unless expected_crc == actual_crc

      io = IO::Memory.new(raw[0, crc_off])
      magic = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      version = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
      return unless magic == SNAP_MAGIC && version == SNAP_VERSION
      ckpt_wal_seg = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      next_id = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      store_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)

      paths = Hash(UInt32, String).new(initial_capacity: store_count.to_i)
      state = Hash(UInt32, Hash(UInt32, CompactAckSet)).new(initial_capacity: store_count.to_i)

      store_count.times do
        store_id = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        plen = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        pbuf = Bytes.new(plen.to_i)
        io.read_fully(pbuf)
        paths[store_id] = String.new(pbuf)
        seg_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        if seg_count > 0
          state[store_id] = read_snapshot_segments(io, seg_count)
        end
      end
      {ckpt_wal_seg, next_id, paths, state}
    rescue
      nil
    end

    private def read_snapshot_segments(io : IO::Memory, seg_count : UInt32) : Hash(UInt32, CompactAckSet)
      segs = Hash(UInt32, CompactAckSet).new(initial_capacity: seg_count.to_i)
      seg_count.times do
        seg_id = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        iv_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        cset = CompactAckSet.new(iv_count.to_i)
        iv_count.times do
          s = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
          e = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
          c = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
          cset.add(s, e, c)
        end
        segs[seg_id] = cset unless cset.empty?
      end
      segs
    end

    private def replay_wal_file(wp : String, expected_seg_id : UInt32,
                                id_paths : Hash(UInt32, String),
                                recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Nil
      page_buf = Bytes.new(PAGE_SIZE)
      File.open(wp, "r") do |f|
        file_size = f.size
        page_idx = 0_u32
        while page_idx.to_i64 * PAGE_SIZE + PAGE_SIZE <= file_size
          nread = f.read_fully?(page_buf)
          break unless nread == PAGE_SIZE
          magic = IO::ByteFormat::LittleEndian.decode(UInt32, page_buf[0, 4])
          version = IO::ByteFormat::LittleEndian.decode(UInt16, page_buf[4, 2])
          break unless magic == PAGE_MAGIC && version == PAGE_VERSION
          seg_id = IO::ByteFormat::LittleEndian.decode(UInt32, page_buf[8, 4])
          pidx = IO::ByteFormat::LittleEndian.decode(UInt32, page_buf[12, 4])
          payload_len = IO::ByteFormat::LittleEndian.decode(UInt32, page_buf[20, 4])
          stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, page_buf[24, 4])
          break unless seg_id == expected_seg_id && pidx == page_idx && payload_len <= MAX_PAYLOAD

          crc = Digest::CRC32.initial
          crc = Digest::CRC32.update(page_buf[0, 24], crc)
          crc = Digest::CRC32.update(page_buf[HEADER_SIZE, payload_len.to_i], crc)
          break unless crc == stored_crc

          apply_payload_records(page_buf[HEADER_SIZE, payload_len.to_i], id_paths, recovered_by_id)
          page_idx &+= 1_u32
        end
      end
    end

    private def apply_payload_records(payload : Bytes,
                                      id_paths : Hash(UInt32, String),
                                      recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Nil
      off = 0
      lim = payload.size
      while off < lim
        next_off = apply_single_payload_op(payload[off], payload, off, lim, id_paths, recovered_by_id)
        break unless next_off
        off = next_off
      end
    end

    private def apply_single_payload_op(op : UInt8, payload : Bytes, off : Int32, lim : Int32,
                                        id_paths : Hash(UInt32, String),
                                        recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Int32?
      case op
      when OP_REGISTER_STORE
        replay_register_store(payload, off, lim, id_paths, recovered_by_id)
      when OP_ACK_RANGE_BATCH
        replay_ack_range_batch(payload, off, lim, recovered_by_id)
      when OP_SEG_UNLINKED
        replay_seg_unlinked(payload, off, lim, id_paths, recovered_by_id)
      when OP_STORE_DELETED
        replay_store_deleted(payload, off, lim, id_paths, recovered_by_id)
      when OP_PRUNE_ACKS
        replay_prune_acks(payload, off, lim, recovered_by_id)
      end
    end

    private def replay_register_store(payload : Bytes, off : Int32, lim : Int32,
                                      id_paths : Hash(UInt32, String),
                                      recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Int32?
      return if off + 7 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      plen = IO::ByteFormat::LittleEndian.decode(UInt16, payload[off + 5, 2]).to_i
      return if off + 7 + plen > lim
      rel = String.new(payload[off + 7, plen])
      @recovered_deleted_dirs.delete(rel)
      id_paths[id] = rel
      recovered_by_id[id] ||= Hash(UInt32, CompactAckSet).new
      off + 7 + plen
    end

    private def replay_seg_unlinked(payload : Bytes, off : Int32, lim : Int32,
                                    id_paths : Hash(UInt32, String),
                                    recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Int32?
      return if off + 9 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      seg = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4])
      recovered_by_id[id]?.try(&.delete(seg))
      if rel = id_paths[id]?
        (@recovered_unlinked_segments[rel] ||= Set(UInt32).new) << seg
      end
      off + 9
    end

    private def replay_store_deleted(payload : Bytes, off : Int32, lim : Int32,
                                     id_paths : Hash(UInt32, String),
                                     recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Int32?
      return if off + 5 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      if rel = id_paths.delete(id)
        @recovered_deleted_dirs << rel
        @recovered_unlinked_segments.delete(rel)
      end
      recovered_by_id.delete(id)
      off + 5
    end

    private def replay_ack_range_batch(payload : Bytes, off : Int32, lim : Int32,
                                       recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Int32?
      return if off + 11 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      seg = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4])
      cnt = IO::ByteFormat::LittleEndian.decode(UInt16, payload[off + 9, 2]).to_i
      return if off + 11 + cnt * 12 > lim
      seg_map = (recovered_by_id[id] ||= Hash(UInt32, CompactAckSet).new)
      cset = (seg_map[seg] ||= CompactAckSet.new)
      r_off = off + 11
      cnt.times do |k|
        entry_off = r_off + k * 12
        s = IO::ByteFormat::LittleEndian.decode(UInt32, payload[entry_off, 4])
        e = IO::ByteFormat::LittleEndian.decode(UInt32, payload[entry_off + 4, 4])
        c = IO::ByteFormat::LittleEndian.decode(UInt32, payload[entry_off + 8, 4])
        cset.add(s, e, c)
      end
      off + 11 + cnt * 12
    end

    private def replay_prune_acks(payload : Bytes, off : Int32, lim : Int32,
                                  recovered_by_id : Hash(UInt32, Hash(UInt32, CompactAckSet))) : Int32?
      return if off + 25 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      seg = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4])
      data_end = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 9, 4])
      clip_start = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 13, 4])
      clip_stop = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 17, 4])
      clip_count = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 21, 4])
      recovered_by_id[id]?.try(&.[seg]?.try(&.apply_prune(data_end, clip_start, clip_stop, clip_count)))
      off + 25
    end
  end
end
