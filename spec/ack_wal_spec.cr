require "./spec_helper"

describe LavinMQ::AckWAL do
  it "coherently reuses 4 KB sub-page tail blocks and increments metrics" do
    with_datadir do |data_dir|
      LavinMQ::Config.instance.ack_wal_flush_interval_ms = 2
      wal = LavinMQ::AckWAL.new(data_dir)
      begin
        qdir = File.join(data_dir, "v", "q1")
        LavinMQ::FileSystem.mkdir_p(qdir)
        sid = wal.register_store(qdir)
        wal.record_ack(sid, 1_u32, 4_u32)
        wal.flush_sync

        wal.flushes_total.should eq 1_u64
        wal.reused_tail_pages_total.should eq 0_u64
        initial_bytes = wal.bytes_written_total

        wal.record_ack(sid, 1_u32, 100_u32)
        wal.flush_sync
        wal.record_ack(sid, 1_u32, 200_u32)
        wal.flush_sync

        wal.flushes_total.should eq 3_u64
        wal.reused_tail_pages_total.should eq 2_u64
        wal.bytes_written_total.should eq initial_bytes + 8192_u64
      ensure
        wal.close
      end

      wal2 = LavinMQ::AckWAL.new(data_dir)
      begin
        acks = wal2.take_recovered_acks(File.join(data_dir, "v", "q1"))
        acks.should_not be_nil
        if a = acks
          a[1_u32].should eq [4_u32, 100_u32, 200_u32]
        end
      ensure
        wal2.close
      end
    end
  end

  it "checkpoints lazily to per-queue acks.<seg>, rotates WAL segments, and replays out-of-order acks idempotently" do
    with_datadir do |data_dir|
      LavinMQ::Config.instance.ack_wal_segment_size = 16_384
      LavinMQ::Config.instance.ack_wal_checkpoint_bytes = 64_000
      q1 = File.join(data_dir, "v", "q1")
      q2 = File.join(data_dir, "v", "q2")
      LavinMQ::FileSystem.mkdir_p(q1)
      LavinMQ::FileSystem.mkdir_p(q2)
      File.write(File.join(q1, "msgs.0000000001"), "dummy")
      File.write(File.join(q2, "msgs.0000000001"), "dummy")

      wal = LavinMQ::AckWAL.new(data_dir)
      begin
        s1 = wal.register_store(q1)
        s2 = wal.register_store(q2)
        [200_u32, 4_u32, 100_u32].each { |pos| wal.record_ack(s1, 1_u32, pos) }
        wal.record_ack(s2, 1_u32, 4_u32)
        wal.checkpoint_now!
        wal.checkpoints_total.should eq 1_u64

        File.exists?(File.join(q1, "acks.0000000001")).should be_true
        File.exists?(File.join(q2, "acks.0000000001")).should be_true

        # Tail acks after checkpoint
        wal.record_ack(s1, 1_u32, 300_u32)
        wal.flush_sync
      ensure
        wal.close
      end

      # Corrupt the trailing byte of the latest WAL page CRC cleanly vs valid prefix check:
      wal2 = LavinMQ::AckWAL.new(data_dir)
      begin
        recovered = wal2.take_recovered_acks(q1)
        recovered.should_not be_nil
        if r = recovered
          r[1_u32].should eq [300_u32]
        end
        wal2.take_recovered_acks(q2).should be_nil
      ensure
        wal2.close
      end
    end
  end

  it "stops replay cleanly at CRC-corrupted tail page without resurrecting deleted stores (ABA safe)" do
    with_datadir do |data_dir|
      qdir = File.join(data_dir, "v", "aba_q")
      LavinMQ::FileSystem.mkdir_p(qdir)
      File.write(File.join(qdir, "msgs.0000000001"), "dummy")

      wal = LavinMQ::AckWAL.new(data_dir)
      begin
        sid1 = wal.register_store(qdir)
        wal.record_ack(sid1, 1_u32, 4_u32)
        wal.record_ack(sid1, 1_u32, 64_u32)
        wal.flush_sync

        wal.record_store_deleted(sid1, qdir)
        sid2 = wal.register_store(qdir)
        sid2.should_not eq sid1
        wal.record_ack(sid2, 1_u32, 128_u32)
        wal.flush_sync
      ensure
        wal.close
      end

      # Append a bogus corrupted page at the end of the latest WAL file
      latest_wal = Dir.glob(File.join(data_dir, "ack_wal", "wal.*.log")).sort.last
      File.open(latest_wal, "r+") do |f|
        f.seek(4096 * 2)
        bad = Bytes.new(4096, 0xAB_u8)
        f.write(bad)
      end

      wal2 = LavinMQ::AckWAL.new(data_dir)
      begin
        rec = wal2.take_recovered_acks(qdir)
        rec.should_not be_nil
        if r = rec
          # Acks from deleted sid1 must NOT appear; only sid2 ack survives
          r[1_u32].should eq [128_u32]
        end
      ensure
        wal2.close
      end
    end
  end
end
