require "../spec_helper"

private class FailingDeleteStore < LavinMQ::MessageStore
  property? fail_on_delete = false

  def delete(sp) : Nil
    if @fail_on_delete
      raise LavinMQ::MessageStore::Error.new(@segments[sp.segment], cause: IO::Error.new("spec: injected ack write failure"))
    end
    super(sp)
  end
end

describe LavinMQ::MessageStore do
  it "does not leak bytesize for unlinked middle segments when purge_all fails on delete" do
    with_datadir do |data_dir|
      orig_segment_size = LavinMQ::Config.instance.segment_size
      LavinMQ::Config.instance.segment_size = 4096
      store = FailingDeleteStore.new(data_dir, nil, durable: true)
      begin
        body = "x" * 1024
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, body.bytesize.to_u64, IO::Memory.new(body))
        sps = Array(LavinMQ::SegmentPosition).new

        # Push enough messages to create 3 segments: rfile, a middle unread segment, and wfile.
        while sps.map(&.segment).uniq!.size < 3
          sps << store.push(msg)
        end
        sps << store.push(msg)

        segs = sps.map(&.segment).uniq!.sort!
        segs.size.should eq 3
        rfile_seg, middle_seg, _wfile_seg = segs

        middle_path = File.join(data_dir, "msgs.#{middle_seg.to_s.rjust(10, '0')}")
        File.exists?(middle_path).should be_true

        remaining_sps = sps.reject { |sp| sp.segment == middle_seg }
        remaining_bytes = remaining_sps.sum(&.bytesize.to_u64)
        first_sp = sps.find! { |sp| sp.segment == rfile_seg }

        store.fail_on_delete = true
        expect_raises(LavinMQ::MessageStore::Error) do
          store.purge_all
        end

        # The middle unread segment was unlinked before delete raised in the rfile/wfile loop.
        File.exists?(middle_path).should be_false
        # shift? already popped first_sp before delete raised.
        store.size.should eq(remaining_sps.size - 1)
        # On buggy main, purge_all decrements @size without @bytesize for middle unread segments
        # and does not reach @bytesize = 0 when delete raises, leaking the unlinked segment's bytes.
        store.bytesize.should eq(remaining_bytes - first_sp.bytesize)
      ensure
        store.close
        LavinMQ::Config.instance.segment_size = orig_segment_size
      end
    end
  end
end
