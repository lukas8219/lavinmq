require "../spec_helper"

private class HookedMFile < MFile
  getter pre_truncated = Channel(Nil).new(1)
  getter continue_close = Channel(Nil).new(1)

  def truncate(new_capacity) : Nil
    super
    @pre_truncated.send(nil)
    select
    when @continue_close.receive
    when timeout(2.seconds)
      raise "timed out waiting to continue close after pre-truncate"
    end
  end
end

describe MFile do
  it "does not truncate a replacement file at the same path when the last lease drops mid-close" do
    with_datadir do |data_dir|
      path = File.join(data_dir, "segment")
      tmp_path = File.join(data_dir, "segment.tmp")

      mfile = HookedMFile.new(path, 4096)
      mfile.write(Bytes.new(10, 'a'.ord.to_u8))
      mfile.lease

      done = Channel(Exception?).new(1)
      spawn do
        err : Exception? = nil
        begin
          mfile.close(truncate_to_size: true)
        rescue ex
          err = ex
        ensure
          done.send(err)
        end
      end

      select
      when mfile.pre_truncated.receive
      when timeout(2.seconds)
        raise "timed out waiting for pre-truncate"
      end

      File.write(tmp_path, Bytes.new(200, 'b'.ord.to_u8))
      File.rename(tmp_path, path)
      mfile.release_lease
      mfile.continue_close.send(nil)

      select
      when err = done.receive
        raise err if err
      when timeout(2.seconds)
        raise "timed out waiting for close to finish"
      end

      mfile.closed?.should be_true
      File.size(path).should eq 200
    end
  end
end
