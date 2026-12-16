# No PR yet
lib LibC
  {% if flag?(:linux) %}
    SYNC_FILE_RANGE_WAIT_BEFORE = 1_u32
    SYNC_FILE_RANGE_WRITE       = 2_u32
    SYNC_FILE_RANGE_WAIT_AFTER  = 4_u32

    fun get_phys_pages : Int32
    fun syncfs(fd : Int) : Int
    fun sync_file_range(fd : Int, offset : OffT, nbytes : OffT, flags : UInt) : Int
  {% end %}

  fun sync : Void
  fun getpagesize : Int32

  {% if flag?(:darwin) %}
    SC_PHYS_PAGES = 200
  {% elsif flag?(:freebsd) || flag?(:dragonfly) || flag?(:netbsd) %}
    SC_PHYS_PAGES = 121
  {% elsif flag?(:openbsd) %}
    SC_PHYS_PAGES = 500
  {% end %}
end
