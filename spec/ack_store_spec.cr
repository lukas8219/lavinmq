require "./spec_helper"

describe LavinMQ::AckStore do
  it "coalesces contiguous FIFO ranges in WAL, checkpoints to single ack_snapshot.bin, and replays idempotently" do
    with_datadir do |data_dir|
      LavinMQ::Config.instance.ack_wal_flush_interval_ms = 2
      qdir = File.join(data_dir, "v", "q1")
      LavinMQ::FileSystem.mkdir_p(qdir)

      store = LavinMQ::AckStore.new(data_dir)
      begin
        sid = store.register_store(qdir)
        store.record_ack(sid, 1_u32, 4_u32, 104_u32)
        store.record_ack(sid, 1_u32, 104_u32, 204_u32)
        store.record_ack(sid, 1_u32, 304_u32, 404_u32) # hole [204, 304)
        store.checkpoint_now!
        store.checkpoints_total.should eq 1_u64
        store.snapshot_bytes.should be > 0_u64
        File.exists?(File.join(data_dir, "ack_wal", "ack_snapshot.bin")).should be_true

        # Uncheckpointed tail fill bridging hole [204, 304)
        store.record_ack(sid, 1_u32, 204_u32, 304_u32)
        store.flush_sync
      ensure
        store.close
      end

      store2 = LavinMQ::AckStore.new(data_dir)
      begin
        rec = store2.take_recovered_acks(qdir)
        rec.should_not be_nil
        if r = rec
          cset = r[1_u32]
          cset.intervals.should eq [LavinMQ::AckInterval.new(4_u32, 404_u32, 4_u32)]
          cset.total_count.should eq 4_u32
          cset.total_bytes.should eq 400_u32
        end
      ensure
        store2.close
      end
    end
  end

  it "produces zero per-queue acks.* files and zero acks.* mmap VMAs across 100 durable queues" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        100.times do |i|
          q = ch.queue("zero-vma-q-#{i}", durable: true)
          q.publish_confirm("msg-#{i}")
          msg = q.get(no_ack: false).should_not be_nil
          msg.ack
        end
        s.persister.sync
        s.ack_store.checkpoint_now!

        ack_files = Dir.glob(File.join(s.data_dir, "**", "acks.*"))
        ack_files.should be_empty

        {% if flag?(:linux) %}
          maps_text = File.read("/proc/self/maps")
          acks_vmas = maps_text.lines.select { |l| l.includes?("#{s.data_dir}/") && l.includes?("/acks.") }
          acks_vmas.should be_empty
        {% end %}
      end
    end
  end

  it "migrates legacy per-queue acks.<seg> files seamlessly and deletes them" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("legacy-ack-q", durable: true)
        3.times { |i| q.publish_confirm("m#{i}") }
      end
      queue = s.vhosts["/"].queue("legacy-ack-q").as(LavinMQ::AMQP::Queue)
      msg_dir = queue.@msg_store.@msg_dir
      mfile = queue.@msg_store.@segments[1_u32]
      seg_size = mfile.size
      msg_len = ((seg_size - 4) // 3).to_u32
      data_dir = s.data_dir
      s.stop

      # Simulate an unmigrated legacy acks.0000000001 file containing msg 0 and msg 2
      legacy_acks = File.join(msg_dir, "acks.0000000001")
      File.open(legacy_acks, "w") do |f|
        f.write_bytes(4_u32, IO::ByteFormat::SystemEndian)
        f.write_bytes(4_u32 + msg_len * 2, IO::ByteFormat::SystemEndian)
      end

      restart_server(s)
      q2 = s.vhosts["/"].queue("legacy-ack-q")
      q2.message_count.should eq 1
      File.exists?(legacy_acks).should be_false
      with_channel(s) do |ch|
        got = ch.basic_get("legacy-ack-q", no_ack: true).should_not be_nil
        got.body_io.to_s.should eq "m1"
      end
    end
  end
end
