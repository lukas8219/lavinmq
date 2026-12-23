require "../spec_helper"

describe "Bug 09: MFile#close(truncate_to_size: true) with active lease and size 0" do
  it "truncates a zero-size leased file instead of leaking full capacity" do
    with_datadir do |dir|
      path = File.join(dir, "empty_leased.seg")
      mfile = MFile.new(path, 8192)
      mfile.size.should eq 0
      File.size(path).should eq 8192

      mfile.lease
      mfile.close(truncate_to_size: true)
      mfile.release_lease

      mfile.closed?.should be_true
      File.size(path).should eq 0
    end
  end
end
