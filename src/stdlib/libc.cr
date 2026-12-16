# No PR yet
lib LibC
  {% if flag?(:linux) %}
    FALLOC_FL_KEEP_SIZE = 0x01

    fun get_phys_pages : Int32
    fun syncfs(fd : Int) : Int
    fun fallocate(fd : Int, mode : Int, offset : OffT, len : OffT) : Int
  {% end %}

  fun sync : Void
  fun getpagesize : Int32
  fun pwrite(fd : Int, buf : Void*, n : SizeT, offset : OffT) : SSizeT

  {% if flag?(:darwin) %}
    SC_PHYS_PAGES = 200
  {% elsif flag?(:freebsd) || flag?(:dragonfly) || flag?(:netbsd) %}
    SC_PHYS_PAGES = 121
  {% elsif flag?(:openbsd) %}
    SC_PHYS_PAGES = 500
  {% end %}
end
