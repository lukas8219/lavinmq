require "digest/crc32"
require "./config"
require "./filesystem"
require "./mfile"
require "./schema"
require "./ack_store"

module LavinMQ
  # Short-lived, fixed-size 3-slot write-only confirm ring buffer for small
  # (< confirm_journal_max_bytes) and fanout confirmed publishes.
  #
  # Preserves LavinMQ's strict per-queue storage isolation:
  # - Consumers ALWAYS read from each queue's own `msgs.<seg_id>` files.
  # - Fanout payloads are deduplicated once in the journal record and fan out
  #   into per-queue page cache while skipping immediate per-segment fsyncs.
  # - Large single-queue payloads (>= confirm_journal_max_bytes) bypass the
  #   journal directly to per-queue Two-Pass Sync.
  # - Stalled queues never block slot rotation: a background Slot Flusher runs
  #   Two-Pass sync_file_range + fdatasync (or collateral-free syncfs above
  #   syncfs_threshold) on each rotated slot's dirty segments and advances
  #   `ring.meta`, allowing the slot to be overwritten without stalling drains.
  class ConfirmJournal
    Log = LavinMQ::Log.for "confirm_journal"

    DIR_NAME   = "confirm_journal"
    NUM_SLOTS  = 3
    RING_FILES = {"ring.0.log", "ring.1.log", "ring.2.log"}
    META_FILE  = "ring.meta"
    DIRS_FILE  = "dirs.log"

    PAGE_SIZE         = 4096
    HEADER_SIZE       =   28
    MAX_PAYLOAD       = PAGE_SIZE - HEADER_SIZE
    FRAME_MAGIC       = 0x4C434A50_u32 # "LCJP"
    FRAME_VER         =          1_u16
    META_MAGIC        = 0x4C434A4D_u32 # "LCJM"
    META_VER          =          1_u16
    OP_PUBLISH        =           1_u8
    OP_INVALIDATE_DIR =           2_u8
    MAX_OPEN_FDS      =            512

    struct Target
      getter wfile : MFile
      getter dir_id : UInt32
      getter seg_id : UInt32
      getter pos : UInt32

      def initialize(@wfile : MFile, @dir_id : UInt32, @seg_id : UInt32, @pos : UInt32)
      end
    end

    private record FlushTask, slot : Int32, epoch : UInt64, files : Array(MFile)
    private record ReplayTarget, dir_id : UInt32, seg_id : UInt32, pos : UInt32
    private record ReplayRecord, epoch : UInt64, page_seq : UInt32, payload : Bytes

    @data_dir : String
    @journal_dir : String
    @replicator : Clustering::Replicator?
    @ack_store : AckStore?

    @closed = Atomic(Bool).new(false)
    @dir_lock = Mutex.new(:unchecked)
    @dirs_fd : Int32 = -1
    @dirs_offset : Int64 = 0_i64
    @next_dir_id : UInt32 = 1_u32
    @dir_to_id = Hash(String, UInt32).new
    @id_to_rel_dir = Hash(UInt32, String).new

    @staging_lock = Mutex.new(:unchecked)
    @staging_io = IO::Memory.new(65_536)
    @swapped_io = IO::Memory.new(65_536)
    @staged_files = Set(MFile).new
    @swapped_files = Set(MFile).new

    @flush_lock = Mutex.new(:unchecked)
    @ring_fds : StaticArray(Int32, 3) = StaticArray[-1, -1, -1]
    @slot_direct_io : StaticArray(Bool, 3) = StaticArray[false, false, false]
    @direct_io_enabled = Atomic(Bool).new(false)
    @direct_io_fallback_logged = false
    @active_slot : Int32 = 0
    @active_epoch : UInt64 = 1_u64
    @active_offset : Int64 = 0_i64
    @active_page_seq : UInt32 = 0_u32
    @tail_buf = Bytes.empty
    @frame_buf = Bytes.empty
    @tail_payload_len : Int32 = 0
    @active_opened_at : Time::Instant = Time.instant
    @active_dirty_files = Set(MFile).new

    @slot_state_lock = Mutex.new(:unchecked)
    @slot_busy : StaticArray(Bool, 3) = StaticArray[false, false, false]
    @slot_waiters = StaticArray(::Channel(Nil)?, 3).new(nil)

    @flusher_ch = ::Channel(FlushTask).new(NUM_SLOTS + 2)
    @flusher_done_ch = ::Channel(Nil).new(1)
    @timer_stop_ch = ::Channel(Nil).new(1)
    @timer_done_ch = ::Channel(Nil).new(1)

    @open_file_fds = Array(Int32).new(64)
    @open_dir_fds = Array(Int32).new(16)

    @rounds_total = Atomic(UInt64).new(0_u64)
    @bytes_written_total = Atomic(UInt64).new(0_u64)
    @bypassed_total = Atomic(UInt64).new(0_u64)
    @rotations_total = Atomic(UInt64).new(0_u64)

    def rounds_total : UInt64
      @rounds_total.get(:relaxed)
    end

    def bytes_written_total : UInt64
      @bytes_written_total.get(:relaxed)
    end

    def bypassed_total : UInt64
      @bypassed_total.get(:relaxed)
    end

    def rotations_total : UInt64
      @rotations_total.get(:relaxed)
    end

    def direct_io_enabled? : Bool
      @direct_io_enabled.get(:relaxed)
    end

    def record_bypassed : Nil
      @bypassed_total.add(1_u64, :relaxed)
    end

    def initialize(@data_dir : String, @replicator : Clustering::Replicator? = nil, @ack_store : AckStore? = nil)
      @journal_dir = File.join(@data_dir, DIR_NAME)
      recover!
      spawn(name: "ConfirmJournal flush timer") { timer_loop }
      Fiber::ExecutionContext::Isolated.new("ConfirmJournal slot flusher") { slot_flusher_loop }
    end

    def finalize : Nil
      free_buffers
    end

    def active? : Bool
      Config.instance.confirm_journal? && Config.instance.sync? && @replicator.nil? && !@closed.get(:acquire)
    end

    def has_pending? : Bool
      @staging_lock.synchronize { @staging_io.pos > 0 }
    end

    def register_dir(msg_dir : String) : UInt32
      rel = relative_dir(msg_dir)
      @dir_lock.synchronize do
        if id = @dir_to_id[rel]?
          return id
        end
        id = @next_dir_id
        @next_dir_id &+= 1_u32
        @dir_to_id[rel] = id
        @id_to_rel_dir[id] = rel
        append_dir_record(id, rel)
        id
      end
    end

    def invalidate_dir(dir_id : UInt32) : Nil
      return if dir_id == 0_u32 || !active?
      @staging_lock.synchronize do
        io = @staging_io
        io.write_byte(OP_INVALIDATE_DIR)
        io.write_bytes(dir_id, IO::ByteFormat::LittleEndian)
      end
    end

    def append_publish(msg : Message, targets : Array(Target)) : Nil
      return if targets.empty?
      msg_bytesize = msg.bytesize
      @staging_lock.synchronize do
        io = @staging_io
        io.write_byte(OP_PUBLISH)
        io.write_bytes(msg_bytesize.to_u32, IO::ByteFormat::LittleEndian)
        io.write_bytes(targets.size.to_u32, IO::ByteFormat::LittleEndian)
        targets.each do |t|
          io.write_bytes(t.dir_id, IO::ByteFormat::LittleEndian)
          io.write_bytes(t.seg_id, IO::ByteFormat::LittleEndian)
          io.write_bytes(t.pos, IO::ByteFormat::LittleEndian)
          @staged_files.add(t.wfile)
        end
        msg.to_io(io, IO::ByteFormat::SystemEndian)
        msg.body_io.seek(-msg.bodysize.to_i64, IO::Seek::Current)
      end
    end

    # Called by Persister#drain during confirmed flush rounds.
    def flush_pending_to_ring! : Bool
      @flush_lock.synchronize do
        return false if @closed.get(:acquire)
        flush_staged_locked
      end
    end

    # Blocks until all buffered journal data and dirty per-queue segments are
    # durable on disk and `ring.meta` is advanced past the active epoch.
    def flush_all_slots_sync : Nil
      @flush_lock.synchronize do
        return if @closed.get(:acquire)
        flush_staged_locked
        rotate_active_slot_locked if @active_offset > 0_i64 || @tail_payload_len > 0
      end
      NUM_SLOTS.times { |i| wait_slot_idle(i) }
    end

    def close : Nil
      return if @closed.swap(true, :acquire_release)
      @timer_stop_ch.close
      @timer_done_ch.receive?
      @flush_lock.synchronize do
        flush_staged_locked
        rotate_active_slot_locked if @active_offset > 0_i64 || @tail_payload_len > 0
      end
      @flusher_ch.close
      @flusher_done_ch.receive?
      close_fds_on_shutdown
    end

    private def close_fds_on_shutdown : Nil
      @ring_fds.each_index do |i|
        fd = @ring_fds[i]
        if fd >= 0
          LibC.close(fd)
          @ring_fds[i] = -1
        end
        @slot_direct_io[i] = false
      end
      @direct_io_enabled.set(false, :relaxed)
      @dir_lock.synchronize do
        if @dirs_fd >= 0
          LibC.close(@dirs_fd)
          @dirs_fd = -1
        end
      end
      free_buffers
    end

    private def alloc_page_aligned_buf(size : Int32) : Bytes
      aligned = ((size + PAGE_SIZE - 1) // PAGE_SIZE) * PAGE_SIZE
      ptr = LibC.mmap(Pointer(Void).null, LibC::SizeT.new(aligned),
        LibC::PROT_READ | LibC::PROT_WRITE,
        LibC::MAP_PRIVATE | LibC::MAP_ANON, -1, LibC::OffT.new(0))
      raise RuntimeError.from_errno("mmap(#{aligned})") if ptr == LibC::MAP_FAILED
      Bytes.new(ptr.as(Pointer(UInt8)), aligned)
    end

    private def free_page_aligned_buf(buf : Bytes) : Nil
      return if buf.empty?
      LibC.munmap(buf.to_unsafe.as(Pointer(Void)), LibC::SizeT.new(buf.size))
    end

    private def free_buffers : Nil
      unless @tail_buf.empty?
        free_page_aligned_buf(@tail_buf)
        @tail_buf = Bytes.empty
      end
      unless @frame_buf.empty?
        free_page_aligned_buf(@frame_buf)
        @frame_buf = Bytes.empty
      end
    end

    private def ensure_aligned_buffers_locked : Nil
      @tail_buf = alloc_page_aligned_buf(PAGE_SIZE) if @tail_buf.empty?
      @frame_buf = alloc_page_aligned_buf(65_536) if @frame_buf.empty?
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

    private def ensure_journal_ready_locked : Nil
      ensure_aligned_buffers_locked
      return if @ring_fds[0] >= 0
      FileSystem.mkdir_p(@journal_dir)
      seg_size = ring_segment_size
      NUM_SLOTS.times do |i|
        path = File.join(@journal_dir, RING_FILES[i])
        fd = open_ring_fd(path, seg_size, i)
        @ring_fds[i] = fd
      end
      @direct_io_enabled.set(@slot_direct_io.all?, :relaxed)
      FileSystem.fsync_dir(@journal_dir) if Config.instance.sync?
      @active_opened_at = Time.instant
    end

    private def open_ring_fd(path : String, seg_size : Int64, slot_idx : Int32) : Int32
      existed = File.exists?(path)
      flags = LibC::O_RDWR | LibC::O_CREAT | LibC::O_CLOEXEC
      fd, errno = Fiber.syscall do
        {LibC.open(path.check_no_null_byte, flags, 0o644), Errno.value}
      end
      raise IO::Error.from_os_error("open(#{path})", errno) if fd < 0
      @slot_direct_io[slot_idx] = false
      begin
        if !existed || file_fd_size(fd) < seg_size
          FileSystem.prezero_file(fd, seg_size)
          FileSystem.fsync_fd(fd) if Config.instance.sync?
        end
        {% if flag?(:linux) %}
          if Config.instance.confirm_journal_direct_io? && Config.instance.sync?
            dflags = LibC::O_RDWR | LibC::O_CLOEXEC | LibC::O_DIRECT | LibC::O_DSYNC
            dfd, derr = Fiber.syscall do
              {LibC.open(path.check_no_null_byte, dflags, 0o644), Errno.value}
            end
            if dfd >= 0
              LibC.close(fd)
              @slot_direct_io[slot_idx] = true
              return dfd
            elsif derr == Errno::EINVAL || derr == Errno::EOPNOTSUPP || derr == Errno::EPERM
              unless @direct_io_fallback_logged
                @direct_io_fallback_logged = true
                Log.warn { "ConfirmJournal O_DIRECT|O_DSYNC unsupported on #{path} (#{derr}), falling back to buffered I/O" }
              end
            else
              raise IO::Error.from_os_error("open(#{path}, O_DIRECT|O_DSYNC)", derr)
            end
          end
        {% end %}
        fd
      rescue ex
        LibC.close(fd)
        raise ex
      end
    end

    private def file_fd_size(fd : Int32) : Int64
      st = uninitialized LibC::Stat
      ret, errno = Fiber.syscall { {LibC.fstat(fd, pointerof(st)), Errno.value} }
      raise IO::Error.from_os_error("fstat", errno) if ret != 0
      st.st_size.to_i64
    end

    private def ensure_dirs_fd : Int32
      return @dirs_fd if @dirs_fd >= 0
      FileSystem.mkdir_p(@journal_dir)
      path = File.join(@journal_dir, DIRS_FILE)
      flags = LibC::O_RDWR | LibC::O_CREAT | LibC::O_CLOEXEC
      fd, errno = Fiber.syscall do
        {LibC.open(path.check_no_null_byte, flags, 0o644), Errno.value}
      end
      raise IO::Error.from_os_error("open(#{path})", errno) if fd < 0
      @dirs_offset = file_fd_size(fd)
      @dirs_fd = fd
      FileSystem.fsync_dir(@journal_dir) if Config.instance.sync?
      fd
    end

    private def append_dir_record(id : UInt32, rel : String) : Nil
      fd = ensure_dirs_fd
      rel_bytes = rel.to_slice
      rec = Bytes.new(4 + 2 + rel_bytes.size + 4)
      IO::ByteFormat::LittleEndian.encode(id, rec[0, 4])
      IO::ByteFormat::LittleEndian.encode(rel_bytes.size.to_u16, rec[4, 2])
      rel_bytes.copy_to(rec[6, rel_bytes.size])
      crc = Digest::CRC32.checksum(rec[0, 6 + rel_bytes.size])
      IO::ByteFormat::LittleEndian.encode(crc, rec[6 + rel_bytes.size, 4])
      FileSystem.pwrite_full(fd, rec, @dirs_offset)
      @dirs_offset &+= rec.size.to_i64
      FileSystem.fdatasync(fd) if Config.instance.sync?
    end

    private def ring_segment_size : Int64
      sz = Config.instance.confirm_journal_segment_size.to_i64
      Math.max(PAGE_SIZE.to_i64 * 4, (sz // PAGE_SIZE) * PAGE_SIZE)
    end

    private def flush_interval : Time::Span
      ms = Math.max(1, Config.instance.confirm_journal_flush_interval_ms)
      ms.milliseconds
    end

    private def flush_staged_locked : Bool
      @staging_lock.synchronize do
        if @staging_io.pos == 0
          return false
        end
        @staging_io, @swapped_io = @swapped_io, @staging_io
        @staging_io.clear
        @staged_files, @swapped_files = @swapped_files, @staged_files
        @staged_files.clear
      end

      payload = @swapped_io.to_slice
      if payload.empty?
        @swapped_io.clear
        return false
      end

      ensure_journal_ready_locked
      rotate_if_needed_locked(payload.size)
      @swapped_files.each { |f| @active_dirty_files.add(f) }
      @swapped_files.clear

      write_frame_to_active_slot_locked(payload)
      @swapped_io.clear
      @rounds_total.add(1_u64, :relaxed)
      true
    end

    private def rotate_if_needed_locked(incoming_payload_len : Int32) : Nil
      return if @active_offset == 0_i64 && @tail_payload_len == 0
      seg_size = ring_segment_size
      time_due = (Time.instant - @active_opened_at) >= flush_interval
      fits_tail = incoming_payload_len <= MAX_PAYLOAD && @tail_payload_len > 0 &&
                  (@tail_payload_len + incoming_payload_len <= MAX_PAYLOAD)
      next_bytes = fits_tail ? 0_i64 : aligned_frame_bytes(incoming_payload_len)
      head_advance = @tail_payload_len > 0 && !fits_tail ? PAGE_SIZE.to_i64 : 0_i64
      if time_due || (@active_offset + head_advance + next_bytes > seg_size)
        rotate_active_slot_locked
      end
    end

    private def aligned_frame_bytes(payload_len : Int32) : Int64
      raw = HEADER_SIZE + payload_len
      (((raw + PAGE_SIZE - 1) // PAGE_SIZE) * PAGE_SIZE).to_i64
    end

    private def write_frame_to_active_slot_locked(payload : Bytes) : Nil
      fd = @ring_fds[@active_slot]
      if payload.size <= MAX_PAYLOAD && (@tail_payload_len == 0 || @tail_payload_len + payload.size <= MAX_PAYLOAD)
        write_subpage_tail_locked(fd, payload)
      else
        seal_tail_page_if_present_locked
        write_full_aligned_frame_locked(fd, payload)
      end
      FileSystem.fdatasync(fd) if Config.instance.sync? && !@slot_direct_io[@active_slot]
    end

    private def write_subpage_tail_locked(fd : Int32, payload : Bytes) : Nil
      if @tail_payload_len == 0
        @active_opened_at = Time.instant if @active_offset == 0_i64
        @tail_buf.fill(0_u8)
      end
      payload.copy_to(@tail_buf[HEADER_SIZE + @tail_payload_len, payload.size])
      @tail_payload_len += payload.size
      encode_frame_header(@tail_buf, @active_epoch, @active_page_seq, @tail_payload_len)
      unused = PAGE_SIZE - (HEADER_SIZE + @tail_payload_len)
      @tail_buf[HEADER_SIZE + @tail_payload_len, unused].fill(0_u8) if unused > 0
      FileSystem.pwrite_full(fd, @tail_buf, @active_offset)
      @bytes_written_total.add(PAGE_SIZE.to_u64, :relaxed)
    end

    private def seal_tail_page_if_present_locked : Nil
      return if @tail_payload_len == 0
      @active_offset &+= PAGE_SIZE.to_i64
      @active_page_seq &+= 1_u32
      @tail_payload_len = 0
      @tail_buf.fill(0_u8)
    end

    private def ensure_frame_buf(min_size : Int32) : Bytes
      if @frame_buf.size < min_size
        new_buf = alloc_page_aligned_buf(min_size)
        old_buf = @frame_buf
        @frame_buf = new_buf
        free_page_aligned_buf(old_buf)
      end
      @frame_buf
    end

    private def write_full_aligned_frame_locked(fd : Int32, payload : Bytes) : Nil
      @active_opened_at = Time.instant if @active_offset == 0_i64
      frame_len = aligned_frame_bytes(payload.size).to_i
      buf = ensure_frame_buf(frame_len)
      payload.copy_to(buf[HEADER_SIZE, payload.size])
      trailing = frame_len - (HEADER_SIZE + payload.size)
      buf[HEADER_SIZE + payload.size, trailing].fill(0_u8) if trailing > 0
      encode_frame_header(buf, @active_epoch, @active_page_seq, payload.size)
      FileSystem.pwrite_full(fd, buf[0, frame_len], @active_offset)
      @active_offset &+= frame_len.to_i64
      @active_page_seq &+= 1_u32
      @bytes_written_total.add(frame_len.to_u64, :relaxed)
    end

    private def encode_frame_header(buf : Bytes, epoch : UInt64, page_seq : UInt32, payload_len : Int32) : Nil
      IO::ByteFormat::LittleEndian.encode(FRAME_MAGIC, buf[0, 4])
      IO::ByteFormat::LittleEndian.encode(FRAME_VER, buf[4, 2])
      IO::ByteFormat::LittleEndian.encode(0_u16, buf[6, 2])
      IO::ByteFormat::LittleEndian.encode(epoch, buf[8, 8])
      IO::ByteFormat::LittleEndian.encode(page_seq, buf[16, 4])
      IO::ByteFormat::LittleEndian.encode(payload_len.to_u32, buf[20, 4])
      crc = Digest::CRC32.initial
      crc = Digest::CRC32.update(buf[0, 24], crc)
      crc = Digest::CRC32.update(buf[HEADER_SIZE, payload_len], crc)
      IO::ByteFormat::LittleEndian.encode(crc, buf[24, 4])
    end

    private def rotate_active_slot_locked : Nil
      old_slot = @active_slot
      old_epoch = @active_epoch
      files = @active_dirty_files.to_a
      @active_dirty_files.clear

      @tail_payload_len = 0
      @tail_buf.fill(0_u8)

      next_slot = (old_slot + 1) % NUM_SLOTS
      wait_slot_idle(next_slot)

      @slot_state_lock.synchronize { @slot_busy[old_slot] = true }
      @flusher_ch.send(FlushTask.new(old_slot, old_epoch, files))

      @active_slot = next_slot
      @active_epoch &+= 1_u64
      @active_offset = 0_i64
      @active_page_seq = 0_u32
      @active_opened_at = Time.instant
      @rotations_total.add(1_u64, :relaxed)
    end

    private def slot_busy?(slot : Int32) : Bool
      @slot_state_lock.synchronize { @slot_busy[slot] }
    end

    private def wait_slot_idle(slot : Int32) : Nil
      waiter = @slot_state_lock.synchronize do
        return unless @slot_busy[slot]
        ch = ::Channel(Nil).new(1)
        @slot_waiters[slot] = ch
        ch
      end
      waiter.receive?
    end

    private def timer_loop : Nil
      step = Math.max(50, Config.instance.confirm_journal_flush_interval_ms // 2)
      loop do
        select
        when @timer_stop_ch.receive?
          break
        when timeout(step.milliseconds)
          next unless active?
          @flush_lock.synchronize do
            next if @closed.get(:acquire)
            next_slot = (@active_slot + 1) % NUM_SLOTS
            if (@active_offset > 0_i64 || @tail_payload_len > 0) &&
               (Time.instant - @active_opened_at >= flush_interval) &&
               !slot_busy?(next_slot)
              rotate_active_slot_locked
            end
          end
        end
      end
    ensure
      @timer_done_ch.try_send(nil) rescue nil
    end

    private def slot_flusher_loop : Nil
      while task = @flusher_ch.receive?
        flush_slot_task(task)
      end
    rescue ex
      Log.fatal(exception: ex) { "ConfirmJournal slot flusher failed: #{ex.message}" }
      exit 1
    ensure
      @flusher_done_ch.try_send(nil) rescue nil
    end

    private def flush_slot_task(task : FlushTask) : Nil
      if Config.instance.sync? && !task.files.empty?
        threshold = Config.instance.syncfs_threshold
        if threshold > 0 && task.files.size > threshold
          task.files.each &.take_created!
          File.open(@data_dir) { |dir| FileSystem.syncfs(dir.fd) }
        else
          sync_dirty_mfiles_two_pass(task.files)
        end
      end
      write_ring_meta(task.epoch) if Config.instance.sync? || File.exists?(@journal_dir)
    ensure
      mark_slot_finished(task.slot)
    end

    private def mark_slot_finished(slot : Int32) : Nil
      waiter = @slot_state_lock.synchronize do
        @slot_busy[slot] = false
        w = @slot_waiters[slot]
        @slot_waiters[slot] = nil
        w
      end
      waiter.try &.close
    end

    private def sync_dirty_mfiles_two_pass(files : Array(MFile)) : Nil
      dirs = Set(String).new
      files.each { |f| dirs << File.dirname(f.path) if f.take_created! }
      {% if flag?(:linux) %}
        begin
          files.each do |file|
            next if file.deleted?
            queue_mfile_for_flush(file.path)
          end
          flush_open_file_chunk
          dirs.each do |dir|
            queue_dir_for_flush(dir)
          end
          flush_open_dir_chunk
        rescue ex : IO::Error | RuntimeError
          raise ex unless FileSystem.out_of_file_descriptors?(ex)
          Log.warn { "Out of file descriptors during ConfirmJournal two-pass sync, falling back to syncfs" }
          File.open(@data_dir) { |dir| FileSystem.syncfs(dir.fd) }
        ensure
          close_fd_list(@open_file_fds)
          close_fd_list(@open_dir_fds)
        end
      {% else %}
        files.each { |f| f.fsync unless f.deleted? }
        dirs.each { |d| File.open(d, &.fsync) rescue nil }
      {% end %}
    end

    {% if flag?(:linux) %}
      private def queue_mfile_for_flush(path : String) : Nil
        fd, errno = Fiber.syscall do
          {LibC.open(path.check_no_null_byte, LibC::O_RDONLY | LibC::O_CLOEXEC), Errno.value}
        end
        if fd < 0
          return if errno == Errno::ENOENT
          raise IO::Error.from_os_error("open(#{path})", errno)
        end
        FileSystem.sync_file_range_write(fd)
        @open_file_fds << fd
        flush_open_file_chunk if @open_file_fds.size >= MAX_OPEN_FDS
      end

      private def queue_dir_for_flush(dir : String) : Nil
        fd, errno = Fiber.syscall do
          {LibC.open(dir.check_no_null_byte, LibC::O_RDONLY | LibC::O_CLOEXEC), Errno.value}
        end
        if fd < 0
          return if errno == Errno::ENOENT
          raise IO::Error.from_os_error("open(#{dir})", errno)
        end
        @open_dir_fds << fd
        flush_open_dir_chunk if @open_dir_fds.size >= MAX_OPEN_FDS
      end

      private def flush_open_file_chunk : Nil
        return if @open_file_fds.empty?
        begin
          @open_file_fds.each { |fd| FileSystem.fdatasync(fd) }
        ensure
          close_fd_list(@open_file_fds)
        end
      end

      private def flush_open_dir_chunk : Nil
        return if @open_dir_fds.empty?
        begin
          @open_dir_fds.each { |fd| FileSystem.fsync_fd(fd) }
        ensure
          close_fd_list(@open_dir_fds)
        end
      end

      private def close_fd_list(fds : Array(Int32)) : Nil
        fds.each { |fd| LibC.close(fd) if fd >= 0 }
        fds.clear
      end
    {% end %}

    private def write_ring_meta(flushed_epoch : UInt64) : Nil
      return unless Dir.exists?(@journal_dir)
      meta_path = File.join(@journal_dir, META_FILE)
      tmp_path = File.join(@journal_dir, "#{META_FILE}.tmp")
      buf = Bytes.new(20)
      IO::ByteFormat::LittleEndian.encode(META_MAGIC, buf[0, 4])
      IO::ByteFormat::LittleEndian.encode(META_VER, buf[4, 2])
      IO::ByteFormat::LittleEndian.encode(0_u16, buf[6, 2])
      IO::ByteFormat::LittleEndian.encode(flushed_epoch, buf[8, 8])
      crc = Digest::CRC32.checksum(buf[0, 16])
      IO::ByteFormat::LittleEndian.encode(crc, buf[16, 4])

      File.open(tmp_path, "w") do |f|
        f.write(buf)
        f.flush
        FileSystem.fdatasync(f.fd) if Config.instance.sync?
      end
      FileSystem.durable_rename(tmp_path, meta_path)
    end

    private def read_ring_meta(meta_path : String) : UInt64
      return 0_u64 unless File.exists?(meta_path)
      raw = File.read(meta_path).to_slice
      return 0_u64 if raw.size < 20
      magic = IO::ByteFormat::LittleEndian.decode(UInt32, raw[0, 4])
      ver = IO::ByteFormat::LittleEndian.decode(UInt16, raw[4, 2])
      return 0_u64 unless magic == META_MAGIC && ver == META_VER
      expected_crc = IO::ByteFormat::LittleEndian.decode(UInt32, raw[16, 4])
      return 0_u64 unless Digest::CRC32.checksum(raw[0, 16]) == expected_crc
      IO::ByteFormat::LittleEndian.decode(UInt64, raw[8, 8])
    rescue
      0_u64
    end

    private def load_dirs_log : Nil
      path = File.join(@journal_dir, DIRS_FILE)
      return unless File.exists?(path)
      raw = File.read(path).to_slice
      off = 0
      lim = raw.size
      while off + 10 <= lim
        id = IO::ByteFormat::LittleEndian.decode(UInt32, raw[off, 4])
        rlen = IO::ByteFormat::LittleEndian.decode(UInt16, raw[off + 4, 2]).to_i
        break if off + 6 + rlen + 4 > lim
        expected = IO::ByteFormat::LittleEndian.decode(UInt32, raw[off + 6 + rlen, 4])
        break unless Digest::CRC32.checksum(raw[off, 6 + rlen]) == expected
        rel = String.new(raw[off + 6, rlen])
        @dir_to_id[rel] = id
        @id_to_rel_dir[id] = rel
        @next_dir_id = Math.max(@next_dir_id, id + 1_u32)
        off += 6 + rlen + 4
      end
    end

    private def recover! : Nil
      return unless Dir.exists?(@journal_dir)
      File.delete?(File.join(@journal_dir, "#{META_FILE}.tmp"))
      flushed_epoch = read_ring_meta(File.join(@journal_dir, META_FILE))
      load_dirs_log

      records = Array(ReplayRecord).new
      max_epoch = flushed_epoch
      RING_FILES.each do |rf|
        rp = File.join(@journal_dir, rf)
        next unless File.exists?(rp)
        max_epoch = scan_ring_file(rp, flushed_epoch, max_epoch, records)
      end

      unless records.empty?
        records.sort! do |a, b|
          cmp = a.epoch <=> b.epoch
          cmp != 0 ? cmp : (a.page_seq <=> b.page_seq)
        end
        replay_records(records)
      end

      if max_epoch > flushed_epoch
        write_ring_meta(max_epoch)
      end
      @active_epoch = max_epoch + 1_u64
    end

    private def scan_ring_file(path : String, flushed_epoch : UInt64, max_epoch : UInt64,
                               records : Array(ReplayRecord)) : UInt64
      raw = File.read(path).to_slice
      off = 0
      lim = raw.size
      slot_epoch = 0_u64
      expected_seq = 0_u32
      while off + PAGE_SIZE <= lim
        magic = IO::ByteFormat::LittleEndian.decode(UInt32, raw[off, 4])
        ver = IO::ByteFormat::LittleEndian.decode(UInt16, raw[off + 4, 2])
        break unless magic == FRAME_MAGIC && ver == FRAME_VER
        epoch = IO::ByteFormat::LittleEndian.decode(UInt64, raw[off + 8, 8])
        seq = IO::ByteFormat::LittleEndian.decode(UInt32, raw[off + 16, 4])
        plen = IO::ByteFormat::LittleEndian.decode(UInt32, raw[off + 20, 4]).to_i
        crc = IO::ByteFormat::LittleEndian.decode(UInt32, raw[off + 24, 4])
        break if epoch <= flushed_epoch || plen == 0 || off + HEADER_SIZE + plen > lim
        slot_epoch = epoch if seq == 0_u32
        break unless epoch == slot_epoch && seq == expected_seq

        actual_crc = Digest::CRC32.initial
        actual_crc = Digest::CRC32.update(raw[off, 24], actual_crc)
        actual_crc = Digest::CRC32.update(raw[off + HEADER_SIZE, plen], actual_crc)
        break unless actual_crc == crc

        records << ReplayRecord.new(epoch, seq, raw[off + HEADER_SIZE, plen].dup)
        max_epoch = Math.max(max_epoch, epoch)
        expected_seq &+= 1_u32
        off += aligned_frame_bytes(plen).to_i
      end
      max_epoch
    end

    private def replay_records(records : Array(ReplayRecord)) : Nil
      cuts = collect_invalidations(records)
      touched_files = Hash(String, Int32).new
      touched_dirs = Set(String).new
      highest_segs = Hash(String, UInt32).new
      begin
        records.each_with_index do |rec, rec_idx|
          replay_payload(rec.payload, rec_idx, cuts, touched_files, touched_dirs, highest_segs)
        end
        if Config.instance.sync?
          touched_files.each_value { |fd| FileSystem.fdatasync(fd) }
          touched_dirs.each { |d| FileSystem.fsync_dir(d) }
        end
      ensure
        touched_files.each_value { |fd| LibC.close(fd) if fd >= 0 }
      end
    end

    private def collect_invalidations(records : Array(ReplayRecord)) : Hash(UInt32, Tuple(Int32, Int32))
      cuts = Hash(UInt32, Tuple(Int32, Int32)).new
      records.each_with_index do |rec, rec_idx|
        payload = rec.payload
        off = 0
        lim = payload.size
        while off < lim
          case payload[off]
          when OP_PUBLISH
            break if off + 9 > lim
            msg_len = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4]).to_i
            tcount = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4]).to_i
            msg_off = off + 9 + tcount * 12
            break if msg_off + msg_len > lim
            off = msg_off + msg_len
          when OP_INVALIDATE_DIR
            break if off + 5 > lim
            dir_id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4])
            cuts[dir_id] = {rec_idx, off}
            off += 5
          else
            break
          end
        end
      end
      cuts
    end

    private def replay_payload(payload : Bytes, rec_idx : Int32, cuts : Hash(UInt32, Tuple(Int32, Int32)),
                               touched_files : Hash(String, Int32),
                               touched_dirs : Set(String), highest_segs : Hash(String, UInt32)) : Nil
      off = 0
      lim = payload.size
      while off < lim
        case payload[off]
        when OP_PUBLISH
          break if off + 9 > lim
          msg_len = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 1, 4]).to_i
          tcount = IO::ByteFormat::LittleEndian.decode(UInt32, payload[off + 5, 4]).to_i
          targets_off = off + 9
          msg_off = targets_off + tcount * 12
          break if msg_off + msg_len > lim

          replay_publish_targets(payload, targets_off, tcount, payload[msg_off, msg_len],
            rec_idx, off, cuts, touched_files, touched_dirs, highest_segs)
          off = msg_off + msg_len
        when OP_INVALIDATE_DIR
          break if off + 5 > lim
          off += 5
        else
          break
        end
      end
    end

    private def replay_publish_targets(payload : Bytes, targets_off : Int32, tcount : Int32,
                                       msg_bytes : Bytes, rec_idx : Int32, op_off : Int32,
                                       cuts : Hash(UInt32, Tuple(Int32, Int32)),
                                       touched_files : Hash(String, Int32),
                                       touched_dirs : Set(String),
                                       highest_segs : Hash(String, UInt32)) : Nil
      tcount.times do |i|
        toff = targets_off + i * 12
        dir_id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[toff, 4])
        if cut = cuts[dir_id]?
          next if rec_idx < cut[0] || (rec_idx == cut[0] && op_off < cut[1])
        end
        seg_id = IO::ByteFormat::LittleEndian.decode(UInt32, payload[toff + 4, 4])
        pos = IO::ByteFormat::LittleEndian.decode(UInt32, payload[toff + 8, 4])
        replay_target(ReplayTarget.new(dir_id, seg_id, pos), msg_bytes, touched_files, touched_dirs, highest_segs)
      end
    end

    private def replay_target(target : ReplayTarget, msg_bytes : Bytes,
                              touched_files : Hash(String, Int32),
                              touched_dirs : Set(String),
                              highest_segs : Hash(String, UInt32)) : Nil
      rel_dir = @id_to_rel_dir[target.dir_id]?
      return unless rel_dir
      qdir = rel_dir == "." ? @data_dir : File.join(@data_dir, rel_dir)
      return unless Dir.exists?(qdir)
      if ack_store = @ack_store
        return if ack_store.segment_unlinked_or_deleted?(rel_dir, target.seg_id)
      end

      seg_path = File.join(qdir, "msgs.#{target.seg_id.to_s.rjust(10, '0')}")
      if !File.exists?(seg_path)
        highest = highest_seg_in_dir(qdir, highest_segs)
        return if highest > target.seg_id
      end

      fd = open_replay_fd(seg_path, qdir, touched_files, touched_dirs)
      fsize = file_fd_size(fd)
      ensure_segment_header(fd, fsize)
      if segment_already_has_message?(fd, fsize, target.pos, msg_bytes.size)
        return
      end
      FileSystem.pwrite_full(fd, msg_bytes, target.pos.to_i64)
    end

    private def highest_seg_in_dir(qdir : String, cache : Hash(String, UInt32)) : UInt32
      if cached = cache[qdir]?
        return cached
      end
      highest = 0_u32
      Dir.each_child(qdir) do |child|
        next unless child.starts_with?("msgs.")
        if sid = child.lchop("msgs.").to_u32?
          highest = sid if sid > highest
        end
      end
      cache[qdir] = highest
    end

    private def open_replay_fd(seg_path : String, qdir : String,
                               touched_files : Hash(String, Int32),
                               touched_dirs : Set(String)) : Int32
      if fd = touched_files[seg_path]?
        return fd
      end
      existed = File.exists?(seg_path)
      flags = LibC::O_RDWR | LibC::O_CREAT | LibC::O_CLOEXEC
      fd, errno = Fiber.syscall do
        {LibC.open(seg_path.check_no_null_byte, flags, 0o644), Errno.value}
      end
      raise IO::Error.from_os_error("open(#{seg_path})", errno) if fd < 0
      touched_files[seg_path] = fd
      touched_dirs << qdir unless existed
      fd
    end

    private def ensure_segment_header(fd : Int32, fsize : Int64) : Nil
      ver_buf = Bytes.new(4)
      if fsize >= 4
        pread_exact(fd, ver_buf, 0_i64)
        ver = IO::ByteFormat::SystemEndian.decode(Int32, ver_buf)
        return unless ver == 0
      end
      IO::ByteFormat::SystemEndian.encode(SchemaVersion::VERSIONS[:message], ver_buf)
      FileSystem.pwrite_full(fd, ver_buf, 0_i64)
    end

    private def segment_already_has_message?(fd : Int32, fsize : Int64, pos : UInt32, msg_len : Int32) : Bool
      return false if fsize < pos.to_i64 + msg_len.to_i64
      ts_buf = Bytes.new(8)
      pread_exact(fd, ts_buf, pos.to_i64)
      ts = IO::ByteFormat::SystemEndian.decode(Int64, ts_buf)
      ts != 0_i64
    end

    private def pread_exact(fd : Int32, buf : Bytes, offset : Int64) : Nil
      read_bytes = 0
      total = buf.size
      ptr = buf.to_unsafe
      while read_bytes < total
        ret, errno = Fiber.syscall do
          {LibC.pread(fd, ptr + read_bytes, LibC::SizeT.new(total - read_bytes), LibC::OffT.new(offset + read_bytes)), Errno.value}
        end
        if ret < 0
          next if errno == Errno::EINTR
          raise IO::Error.from_os_error("pread", errno)
        end
        break if ret == 0
        read_bytes += ret.to_i
      end
    end
  end
end
