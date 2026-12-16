require "./config"
require "./mfile"
require "../stdlib/libc"

module LavinMQ
  # Durable variants of directory entry changes. Data written through a file
  # isn't reachable after a crash until its directory entry is on disk too, so
  # renames and newly created directories fsync the directory they changed.
  # The fsyncs are skipped when `sync` is disabled.
  module FileSystem
    # Whether `ex` is a failed syscall for lack of a free file descriptor,
    # either in this process (EMFILE) or system wide (ENFILE)
    def self.out_of_file_descriptors?(ex : Exception) : Bool
      ex.is_a?(SystemError) && ex.os_error.in?(Errno::EMFILE, Errno::ENFILE)
    end

    def self.syncfs(fd : Int32) : Nil
      {% if flag?(:linux) %}
        ret, errno = Fiber.syscall do
          {LibC.syncfs(fd), Errno.value}
        end
        raise IO::Error.from_os_error("syncfs", errno) if ret != 0
      {% else %}
        LibC.sync
      {% end %}
    end

    def self.fdatasync(fd : Int32) : Nil
      ret, errno = Fiber.syscall do
        {LibC.fdatasync(fd), Errno.value}
      end
      raise IO::Error.from_os_error("fdatasync", errno) if ret != 0
    end

    def self.fsync_fd(fd : Int32) : Nil
      ret, errno = Fiber.syscall do
        {LibC.fsync(fd), Errno.value}
      end
      raise IO::Error.from_os_error("fsync", errno) if ret != 0
    end

    def self.pwrite_full(fd : Int32, slice : Bytes, offset : Int64) : Nil
      written = 0
      total = slice.size
      ptr = slice.to_unsafe
      while written < total
        ret, errno = Fiber.syscall do
          {LibC.pwrite(fd, ptr + written, LibC::SizeT.new(total - written), LibC::OffT.new(offset + written)), Errno.value}
        end
        if ret < 0
          next if errno == Errno::EINTR
          raise IO::Error.from_os_error("pwrite", errno)
        end
        raise IO::Error.new("pwrite returned 0 bytes") if ret == 0
        written += ret.to_i
      end
    end

    def self.prezero_file(fd : Int32, size : Int64) : Nil
      return if size <= 0
      chunk = Bytes.new(65_536, 0_u8)
      offset = 0_i64
      while offset < size
        n = Math.min(chunk.size.to_i64, size - offset).to_i
        pwrite_full(fd, chunk[0, n], offset)
        offset &+= n.to_i64
      end
    end

    def self.preallocate(fd : Int32, size : Int64, keep_size : Bool = false) : Nil
      {% if flag?(:linux) %}
        mode = keep_size ? LibC::FALLOC_FL_KEEP_SIZE : 0
        loop do
          ret, errno = Fiber.syscall do
            {LibC.fallocate(fd, mode, 0, LibC::OffT.new(size)), Errno.value}
          end
          return if ret == 0
          next if errno == Errno::EINTR
          if errno == Errno::EOPNOTSUPP || errno == Errno::ENOSYS
            break
          end
          raise IO::Error.from_os_error("fallocate", errno)
        end
      {% end %}
      return if keep_size
      ret, errno = Fiber.syscall do
        {LibC.ftruncate(fd, LibC::OffT.new(size)), Errno.value}
      end
      raise IO::Error.from_os_error("ftruncate", errno) if ret != 0
    end

    def self.sync_file_range_write(fd : Int32) : Nil
      {% if flag?(:linux) %}
        ret, errno = Fiber.syscall do
          {LibC.sync_file_range(fd, 0, 0, LibC::SYNC_FILE_RANGE_WRITE), Errno.value}
        end
        if ret != 0 && errno != Errno::EINVAL && errno != Errno::ENOSYS && errno != Errno::ESPIPE
          raise IO::Error.from_os_error("sync_file_range", errno)
        end
      {% end %}
    end

    def self.fsync_dir(path : String) : Nil
      return unless Config.instance.sync?
      File.open(path, &.fsync)
    end

    def self.durable_rename(source : String, destination : String) : Nil
      File.open(source, &.fsync) if Config.instance.sync?
      File.rename(source, destination)
      fsync_rename_dirs(source, destination)
    end

    # Renames the open file in place, so the caller can keep using it under
    # its new path
    def self.durable_rename(source : File | MFile, destination : String) : Nil
      source.flush if source.is_a?(File)
      source.fsync if Config.instance.sync?
      source_path = source.path
      source.rename(destination)
      fsync_rename_dirs(source_path, destination)
    end

    # Atomically replaces `path` with what the block writes, via a tmp file
    def self.replace(path : String, & : File ->) : Nil
      tmp_path = "#{path}.tmp"
      begin
        File.open(tmp_path, "w") do |file|
          yield file
          durable_rename(file, path)
        end
      ensure
        File.delete?(tmp_path)
      end
    end

    # Like `Dir.mkdir_p`, but also fsyncs the parent of each created directory
    def self.mkdir_p(path : String) : Nil
      mkdir_p(path) { |parent| fsync_dir(parent) }
    end

    # Like `Dir.mkdir_p`, but yields the parent of each created directory,
    # outermost first, for the caller to make its new entry durable
    def self.mkdir_p(path : String, & : String ->) : Nil
      return if Dir.exists?(path)
      missing = [path]
      parent = File.dirname(path)
      until Dir.exists?(parent)
        missing << parent
        parent = File.dirname(parent)
      end
      missing.reverse_each do |dir|
        begin
          Dir.mkdir(dir)
        rescue File::AlreadyExistsError
          next
        end
        yield File.dirname(dir)
      end
    end

    private def self.fsync_rename_dirs(source : String, destination : String) : Nil
      return unless Config.instance.sync?
      source_dir = File.dirname(source)
      destination_dir = File.dirname(destination)
      fsync_dir(destination_dir)
      fsync_dir(source_dir) unless source_dir == destination_dir
    end
  end
end
