require "digest/crc32"
require "./config"
require "./filesystem"

module LavinMQ
  class AckWAL
    Log = LavinMQ::Log.for "ack_wal"

    DIR_NAME     = "ack_wal"
    PAGE_SIZE    = 4096
    HEADER_SIZE  =   28
    MAX_PAYLOAD  = PAGE_SIZE - HEADER_SIZE
    PAGE_MAGIC   = 0x4C57414C_u32 # "LWAL"
    PAGE_VERSION =          1_u16
    FLAG_ACTIVE  =          0_u16
    FLAG_SEALED  =          1_u16

    META_FILENAME = "checkpoint.meta"
    META_MAGIC    = 0x4C414D54_u32 # "LAMT"
    META_VERSION  =          1_u16

    OP_REGISTER_STORE = 1_u8
    OP_ACK_BATCH      = 2_u8
    OP_SEG_UNLINKED   = 3_u8
    OP_STORE_DELETED  = 4_u8
    OP_PRUNE_ACKS     = 5_u8

    private struct StagingOp
      getter op : UInt8
      getter store_id : UInt32
      getter seg_id : UInt32
      getter val : UInt32
      getter path : String?

      def initialize(@op : UInt8, @store_id : UInt32, @seg_id : UInt32 = 0_u32, @val : UInt32 = 0_u32, @path : String? = nil)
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
    @recovered_acks = Hash(String, Hash(UInt32, Array(UInt32))).new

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

    # Commit-thread-private WAL & checkpoint state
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
    @ckpt_pending = Hash(UInt32, Hash(UInt32, Array(UInt32))).new
    @ckpt_dirty_segs = Set({UInt32, UInt32}).new
    @batch_ack_groups = Hash(UInt64, Array(UInt32)).new
    @batch_ack_keys = Array(UInt64).new(64)

    # Atomic telemetry
    @bytes_written_total = Atomic(UInt64).new(0_u64)
    @flushes_total = Atomic(UInt64).new(0_u64)
    @reused_tail_pages_total = Atomic(UInt64).new(0_u64)
    @checkpoints_total = Atomic(UInt64).new(0_u64)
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
        spawn(name: "AckWAL replication relay") { replication_relay_loop(replicator, rep_ch, rep_done) }
      end
      recover!
      Fiber::ExecutionContext::Isolated.new("AckWAL commit loop") { commit_loop }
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
        enqueue_op(StagingOp.new(OP_REGISTER_STORE, store_id, 0_u32, 0_u32, rel))
      end
      store_id
    end

    def take_recovered_acks(msg_dir : String) : Hash(UInt32, Array(UInt32))?
      rel = relative_dir(msg_dir)
      @registry_lock.synchronize do
        @recovered_acks.delete(rel)
      end
    end

    def record_ack(store_id : UInt32, seg_id : UInt32, position : UInt32) : Nil
      return if store_id == 0_u32
      enqueue_op(StagingOp.new(OP_ACK_BATCH, store_id, seg_id, position))
    end

    def record_segment_unlinked(store_id : UInt32, seg_id : UInt32) : Nil
      return if store_id == 0_u32
      enqueue_op(StagingOp.new(OP_SEG_UNLINKED, store_id, seg_id))
    end

    def record_prune_acks(store_id : UInt32, seg_id : UInt32, max_valid_pos : UInt32) : Nil
      return if store_id == 0_u32
      enqueue_op(StagingOp.new(OP_PRUNE_ACKS, store_id, seg_id, max_valid_pos))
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

    private def acks_path_for(rel_path : String, seg_id : UInt32) : String
      dir = rel_path == "." ? @data_dir : File.join(@data_dir, rel_path)
      File.join(dir, "acks.#{seg_id.to_s.rjust(10, '0')}")
    end

    private def msgs_path_for(rel_path : String, seg_id : UInt32) : String
      dir = rel_path == "." ? @data_dir : File.join(@data_dir, rel_path)
      File.join(dir, "msgs.#{seg_id.to_s.rjust(10, '0')}")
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
      Log.fatal(exception: ex) { "AckWAL commit loop failed: #{ex.message}" }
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
        if op.op == OP_ACK_BATCH
          i = flush_coalesced_ack_run(ops, i, n)
          dirty_fd = true
        else
          write_control_record(op)
          dirty_fd = true
          i += 1
        end
      end
      finish_wal_batch_flush(dirty_fd)
    end

    private def flush_coalesced_ack_run(ops : Array(StagingOp), start_idx : Int32, total : Int32) : Int32
      j = start_idx
      @batch_ack_keys.clear
      while j < total && ops[j].op == OP_ACK_BATCH
        aop = ops[j]
        group_key = (aop.store_id.to_u64 << 32) | aop.seg_id.to_u64
        arr = @batch_ack_groups[group_key]? || (@batch_ack_groups[group_key] = Array(UInt32).new(8))
        @batch_ack_keys << group_key if arr.empty?
        arr << aop.val
        j += 1
      end
      @batch_ack_keys.each do |gk|
        store_id = (gk >> 32).to_u32
        seg_id = (gk & 0xFFFF_FFFF_u64).to_u32
        if positions = @batch_ack_groups[gk]?
          write_ack_batch_records(store_id, seg_id, positions)
          positions.clear
        end
      end
      j
    end

    private def finish_wal_batch_flush(dirty_fd : Bool) : Nil
      return unless dirty_fd
      flush_tail_page(seal: !@replicator.nil?) if @tail_payload_len > 0
      FileSystem.fdatasync(@wal_fd) if Config.instance.sync? && @wal_fd >= 0
      @flushes_total.add(1_u64, :relaxed)
    end

    private def write_ack_batch_records(store_id : UInt32, seg_id : UInt32, positions : Array(UInt32)) : Nil
      idx = 0
      total = positions.size
      while idx < total
        # Minimum record header for OP_ACK_BATCH is 11 bytes + 4 bytes per position
        avail = MAX_PAYLOAD - @tail_payload_len
        if avail < 15
          advance_tail_page
          avail = MAX_PAYLOAD
        end
        max_fit = (avail - 11) // 4
        chunk_count = Math.min(total - idx, max_fit)
        off = HEADER_SIZE + @tail_payload_len
        @tail_page_buf[off] = OP_ACK_BATCH
        IO::ByteFormat::LittleEndian.encode(store_id, @tail_page_buf[off + 1, 4])
        IO::ByteFormat::LittleEndian.encode(seg_id, @tail_page_buf[off + 5, 4])
        IO::ByteFormat::LittleEndian.encode(chunk_count.to_u16, @tail_page_buf[off + 9, 2])
        pos_off = off + 11
        chunk_count.times do |k|
          IO::ByteFormat::LittleEndian.encode(positions[idx + k], @tail_page_buf[pos_off + k * 4, 4])
        end
        @tail_payload_len += 11 + chunk_count * 4
        idx += chunk_count
        if idx < total
          advance_tail_page
        end
      end
    end

    private def write_control_record(op : StagingOp) : Nil
      rec_len = case op.op
                when OP_REGISTER_STORE
                  path_bytes = (op.path || "").bytesize
                  7 + path_bytes
                when OP_SEG_UNLINKED
                  9
                when OP_STORE_DELETED
                  5
                when OP_PRUNE_ACKS
                  13
                else
                  raise "Unknown AckWAL op: #{op.op}"
                end
      raise "AckWAL control record exceeds page size: #{rec_len}" if rec_len > MAX_PAYLOAD

      if @tail_payload_len + rec_len > MAX_PAYLOAD
        advance_tail_page
      end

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
        IO::ByteFormat::LittleEndian.encode(op.val, @tail_page_buf[off + 9, 4])
      end
      @tail_payload_len += rec_len
    end

    private def advance_tail_page : Nil
      if @tail_payload_len > 0
        flush_tail_page(seal: true)
      end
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
      if @wal_fd < 0
        open_wal_segment(@current_wal_seg_id)
      end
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
        when OP_ACK_BATCH
          seg_map = (@ckpt_pending[op.store_id] ||= Hash(UInt32, Array(UInt32)).new)
          arr = (seg_map[op.seg_id] ||= Array(UInt32).new(16))
          arr << op.val
          @ckpt_dirty_segs << {op.store_id, op.seg_id}
        when OP_SEG_UNLINKED
          @ckpt_pending[op.store_id]?.try(&.delete(op.seg_id))
          @ckpt_dirty_segs.delete({op.store_id, op.seg_id})
        when OP_STORE_DELETED
          @ckpt_paths.delete(op.store_id)
          if segs = @ckpt_pending.delete(op.store_id)
            segs.each_key { |seg_id| @ckpt_dirty_segs.delete({op.store_id, seg_id}) }
          end
          @registry_lock.synchronize { @deleted_store_ids.delete(op.store_id) }
        when OP_PRUNE_ACKS
          if arr = @ckpt_pending[op.store_id]?.try(&.[op.seg_id]?)
            arr.reject! { |p| p >= op.val }
            @ckpt_dirty_segs.delete({op.store_id, op.seg_id}) if arr.empty?
          end
        end
      end
    end

    private def store_deleted?(store_id : UInt32) : Bool
      @registry_lock.synchronize { @deleted_store_ids.includes?(store_id) }
    end

    private def flush_dirty_segment(pair : {UInt32, UInt32}) : Nil
      store_id, seg_id = pair
      if store_deleted?(store_id)
        @ckpt_dirty_segs.delete(pair)
        return
      end
      rel_path = @ckpt_paths[store_id]?
      unless rel_path
        @ckpt_dirty_segs.delete(pair)
        return
      end
      pending = @ckpt_pending[store_id]?.try(&.[seg_id]?)
      if pending.nil? || pending.empty?
        @ckpt_dirty_segs.delete(pair)
        return
      end

      msgs_path = msgs_path_for(rel_path, seg_id)
      unless File.exists?(msgs_path)
        @ckpt_pending[store_id]?.try(&.delete(seg_id))
        @ckpt_dirty_segs.delete(pair)
        return
      end

      acks_path = acks_path_for(rel_path, seg_id)
      merged = merge_positions_with_existing_file(acks_path, pending)
      dir = File.dirname(acks_path)
      tmp_path = File.join(dir, "tmp.acks.#{seg_id.to_s.rjust(10, '0')}")
      begin
        File.open(tmp_path, "w") do |f|
          buf = Bytes.new(sizeof(UInt32))
          merged.each do |pos|
            IO::ByteFormat::SystemEndian.encode(pos, buf)
            f.write(buf)
          end
          f.flush
          FileSystem.fdatasync(f.fd) if Config.instance.sync?
        end
        if store_deleted?(store_id) || !File.exists?(msgs_path)
          File.delete?(tmp_path)
          @ckpt_pending[store_id]?.try(&.delete(seg_id))
          @ckpt_dirty_segs.delete(pair)
          return
        end
        FileSystem.durable_rename(tmp_path, acks_path)
        relay_rep(ReplicationOp.new(RepKind::ReplaceFile, acks_path)) if @replicator
        pending.clear
        @ckpt_dirty_segs.delete(pair)
      rescue File::NotFoundError
        File.delete?(tmp_path)
        @ckpt_dirty_segs.delete(pair)
      end
    end

    private def run_checkpoint : Nil
      old_seg_id = @current_wal_seg_id
      new_seg_id = old_seg_id + 1_u32
      open_wal_segment(new_seg_id)

      # Flush dirty per-queue acks.<seg> files safely before advancing checkpoint.meta
      @ckpt_dirty_segs.to_a.each { |pair| flush_dirty_segment(pair) }

      # Write checkpoint.meta atomically with new_seg_id
      next_id = @registry_lock.synchronize { @next_store_id }
      write_checkpoint_meta(new_seg_id, next_id, @ckpt_paths)
      @checkpoint_wal_seg_id = new_seg_id

      # Unlink recycled WAL segments <= old_seg_id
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

    private def merge_positions_with_existing_file(acks_path : String, pending : Array(UInt32)) : Array(UInt32)
      seen = Set(UInt32).new(pending.size)
      if File.exists?(acks_path)
        begin
          File.open(acks_path, "r") do |f|
            loop do
              pos = UInt32.from_io(f, IO::ByteFormat::SystemEndian)
              break if pos.zero?
              seen << pos
            rescue IO::EOFError
              break
            end
          end
        rescue File::NotFoundError
        end
      end
      pending.each { |p| seen << p unless p.zero? }
      arr = seen.to_a
      arr.sort!
      arr
    end

    private def write_checkpoint_meta(wal_seg_id : UInt32, next_store_id : UInt32, paths : Hash(UInt32, String)) : Nil
      meta_path = File.join(@wal_dir, META_FILENAME)
      tmp_path = File.join(@wal_dir, "#{META_FILENAME}.tmp")
      io = IO::Memory.new
      io.write_bytes(META_MAGIC, IO::ByteFormat::LittleEndian)
      io.write_bytes(META_VERSION, IO::ByteFormat::LittleEndian)
      io.write_bytes(wal_seg_id, IO::ByteFormat::LittleEndian)
      io.write_bytes(next_store_id, IO::ByteFormat::LittleEndian)
      io.write_bytes(paths.size.to_u32, IO::ByteFormat::LittleEndian)
      paths.each do |id, rel|
        io.write_bytes(id, IO::ByteFormat::LittleEndian)
        io.write_bytes(rel.bytesize.to_u16, IO::ByteFormat::LittleEndian)
        io.write(rel.to_slice)
      end
      body = io.to_slice
      crc = Digest::CRC32.checksum(body)
      File.open(tmp_path, "w") do |f|
        f.write(body)
        f.write_bytes(crc, IO::ByteFormat::LittleEndian)
        f.flush
        FileSystem.fdatasync(f.fd) if Config.instance.sync?
      end
      FileSystem.durable_rename(tmp_path, meta_path)
      if @replicator
        relay_rep(ReplicationOp.new(RepKind::ReplaceFile, meta_path))
      end
    end

    private def recover! : Nil
      File.delete?(File.join(@wal_dir, "#{META_FILENAME}.tmp"))

      id_paths = Hash(UInt32, String).new
      @checkpoint_wal_seg_id = 1_u32
      meta_path = File.join(@wal_dir, META_FILENAME)
      if File.exists?(meta_path)
        @replicator.try &.register_file(meta_path)
        if parsed = read_checkpoint_meta(meta_path)
          @checkpoint_wal_seg_id, loaded_next, id_paths = parsed
          @next_store_id = Math.max(@next_store_id, loaded_next)
        end
      end

      recovered_by_id = Hash(UInt32, Hash(UInt32, Set(UInt32))).new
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

      @registry_lock.synchronize do
        id_paths.each do |id, rel|
          @path_to_id[rel] = id
          @id_to_path[id] = rel
          @next_store_id = Math.max(@next_store_id, id + 1_u32)
        end
        recovered_by_id.each do |id, segs_set|
          next unless rel = id_paths[id]?
          next if segs_set.empty?
          seg_arrays = Hash(UInt32, Array(UInt32)).new
          ckpt_seg_map = Hash(UInt32, Array(UInt32)).new
          segs_set.each do |seg, set|
            next if set.empty?
            arr = set.to_a.sort!
            seg_arrays[seg] = arr
            ckpt_seg_map[seg] = arr.dup
            @ckpt_dirty_segs << {id, seg}
          end
          unless seg_arrays.empty?
            @recovered_acks[rel] = seg_arrays
            @ckpt_pending[id] = ckpt_seg_map
          end
        end
        id_paths.each { |id, rel| @ckpt_paths[id] = rel }
      end

      next_seg = Math.max(@checkpoint_wal_seg_id, max_seg_id + 1_u32)
      @current_wal_seg_id = next_seg
      open_wal_segment(next_seg, sync_register: true)
      @active_segments.set(wal_count + 1_u64, :relaxed)
    end

    private def read_checkpoint_meta(meta_path : String) : {UInt32, UInt32, Hash(UInt32, String)}?
      raw = File.read(meta_path).to_slice
      return if raw.size < 22
      crc_off = raw.size - 4
      expected_crc = IO::ByteFormat::LittleEndian.decode(UInt32, raw[crc_off, 4])
      actual_crc = Digest::CRC32.checksum(raw[0, crc_off])
      return unless expected_crc == actual_crc

      io = IO::Memory.new(raw[0, crc_off])
      magic = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      version = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
      return unless magic == META_MAGIC && version == META_VERSION
      ckpt_wal_seg = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      next_id = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      paths = Hash(UInt32, String).new(initial_capacity: count.to_i)
      count.times do
        id = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        plen = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        pbuf = Bytes.new(plen.to_i)
        io.read_fully(pbuf)
        paths[id] = String.new(pbuf)
      end
      {ckpt_wal_seg, next_id, paths}
    rescue
      nil
    end

    private def replay_wal_file(wp : String, expected_seg_id : UInt32,
                                id_paths : Hash(UInt32, String),
                                recovered_by_id : Hash(UInt32, Hash(UInt32, Set(UInt32)))) : Nil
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
                                      recovered_by_id : Hash(UInt32, Hash(UInt32, Set(UInt32)))) : Nil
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
                                        recovered_by_id : Hash(UInt32, Hash(UInt32, Set(UInt32)))) : Int32?
      case op
      when OP_REGISTER_STORE
        replay_register_store(payload, off, lim, id_paths, recovered_by_id)
      when OP_ACK_BATCH
        replay_ack_batch(payload, off, lim, recovered_by_id)
      when OP_SEG_UNLINKED
        return if off + 9 > lim
        id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
        seg = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4])
        recovered_by_id[id]?.try(&.delete(seg))
        off + 9
      when OP_STORE_DELETED
        return if off + 5 > lim
        id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
        id_paths.delete(id)
        recovered_by_id.delete(id)
        off + 5
      when OP_PRUNE_ACKS
        return if off + 13 > lim
        id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
        seg = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4])
        max_pos = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 9, 4])
        recovered_by_id[id]?.try(&.[seg]?.try(&.reject! { |p| p >= max_pos }))
        off + 13
      end
    end

    private def replay_register_store(payload : Bytes, off : Int32, lim : Int32,
                                      id_paths : Hash(UInt32, String),
                                      recovered_by_id : Hash(UInt32, Hash(UInt32, Set(UInt32)))) : Int32?
      return if off + 7 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      plen = IO::ByteFormat::LittleEndian.decode(UInt16, payload[off + 5, 2]).to_i
      return if off + 7 + plen > lim
      rel = String.new(payload[off + 7, plen])
      id_paths[id] = rel
      recovered_by_id[id] ||= Hash(UInt32, Set(UInt32)).new
      off + 7 + plen
    end

    private def replay_ack_batch(payload : Bytes, off : Int32, lim : Int32,
                                 recovered_by_id : Hash(UInt32, Hash(UInt32, Set(UInt32)))) : Int32?
      return if off + 11 > lim
      id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
      seg = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4])
      cnt = IO::ByteFormat::LittleEndian.decode(UInt16, payload[off + 9, 2]).to_i
      return if off + 11 + cnt * 4 > lim
      seg_map = (recovered_by_id[id] ||= Hash(UInt32, Set(UInt32)).new)
      set = (seg_map[seg] ||= Set(UInt32).new(cnt))
      p_off = off + 11
      cnt.times do |k|
        set << IO::ByteFormat::LittleEndian.decode(UInt32, payload[p_off + k * 4, 4])
      end
      off + 11 + cnt * 4
    end
  end
end
