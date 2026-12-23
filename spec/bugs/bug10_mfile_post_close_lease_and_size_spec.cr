require "../spec_helper"

describe "Bug 10: MFile#lease after close and non-atomic @size" do
  # Note on @size (src/lavinmq/mfile.cr:37,272,297-298):
  # @size is a non-atomic Int64 updated by #write outside @mapping_lock while
  # #msync reads @size under @mapping_lock on the Persister thread (data race
  # without atomic release/acquire ordering or shared locking). Kept as a note
  # rather than a type/timing assertion to avoid brittle or flaky specs.
  it "does not grant a lease after close has unmapped the buffer" do
    with_datadir do |data_dir|
      path = File.join(data_dir, "seg.bin")
      mfile = MFile.new(path, 4096)
      mfile.write("hello".to_slice)
      mfile.close
      mfile.closed?.should be_true

      # MFile#lease (src/lavinmq/mfile.cr:177-180) increments @leases without
      # checking @close_requested or @closed, handing out a lease on an already
      # munmap'd buffer (SIGSEGV hazard). Rescue IO::Error | RuntimeError so a
      # future guard passes.
      begin
        mfile.lease
      rescue IO::Error | RuntimeError
      end

      mfile.@leases.get.should eq 0
    end
  end
end
