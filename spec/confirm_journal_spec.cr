require "./spec_helper"

# Re-exec child mode for true SIGKILL crash-recovery testing with ConfirmJournal enabled
if cj_crash_dir = ENV["LAVINMQ_CJ_CRASH_CHILD_DIR"]?
  ready_file = ENV["LAVINMQ_CJ_CRASH_READY_FILE"]
  seg_size = ENV.fetch("LAVINMQ_CJ_SEG_SIZE", "4096").to_i
  ring_seg_size = ENV.fetch("LAVINMQ_CJ_RING_SEG_SIZE", "65536").to_i
  flush_ms = ENV.fetch("LAVINMQ_CJ_FLUSH_MS", "2000").to_i

  config = LavinMQ::Config.new
  config.data_dir = cj_crash_dir
  config.segment_size = seg_size
  config.confirm_journal = true
  config.confirm_journal_segment_size = ring_seg_size
  config.confirm_journal_flush_interval_ms = flush_ms
  LavinMQ::Config.instance = config

  tcp_server = TCPServer.new("127.0.0.1", 0)
  port = tcp_server.local_address.port
  srv = LavinMQ::Server.new(config)
  srv.amqp_server.bind_tcp(tcp_server)
  spawn(name: "cj-crash-child-amqp") { srv.amqp_server.listen }

  File.write("#{ready_file}.tmp", port.to_s)
  File.rename("#{ready_file}.tmp", ready_file)

  loop { sleep 1.second }
end

private def confirm_journal_config(data_dir : String, segment_size : Int32 = 512 * 1024,
                                   ring_seg_size : Int32 = 65_536,
                                   flush_interval_ms : Int32 = 1000) : LavinMQ::Config
  LavinMQ::Config.new.tap do |c|
    c.data_dir = data_dir
    c.segment_size = segment_size
    c.confirm_journal = true
    c.confirm_journal_segment_size = ring_seg_size
    c.confirm_journal_flush_interval_ms = flush_interval_ms
    c.sync = true
  end
end

private def confirm_journal_dir_bytes(data_dir : String) : Int64
  jdir = File.join(data_dir, "confirm_journal")
  return 0_i64 unless Dir.exists?(jdir)
  Dir.glob(File.join(jdir, "*")).sum(0_i64) { |p| File.size(p).to_i64 }
end

private def cj_queue_dir(s : LavinMQ::Server, queue_name : String) : String
  File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest(queue_name))
end

private def wait_cj_child_ready(ready_file : String) : Int32
  deadline = Time.instant + 20.seconds
  while Time.instant < deadline
    if File.exists?(ready_file)
      return File.read(ready_file).to_i
    end
    sleep 20.milliseconds
  end
  fail "ConfirmJournal child did not become ready within 20s"
end

private def cj_wait_confirms(ch) : Nil
  ch.wait_for_confirms.should be_true
  ch.queue_declare("__cj_sync_barrier__", passive: false, durable: false, exclusive: true, auto_delete: true)
end

private def cj_setup_crash_state(port : Int32) : Nil
  client = AMQP::Client.new("amqp://guest:guest@127.0.0.1:#{port}").connect
  begin
    ch = client.channel
    ch.confirm_select
    props = AMQ::Protocol::Properties.new(delivery_mode: 2_u8)

    # 1. Purge scenario: old msgs invalidated by OP_INVALIDATE_DIR, new ones survive
    ch.queue_declare("purged-q", durable: true)
    5.times do |i|
      ch.basic_publish("stale-#{i}", "", "purged-q", props: props)
    end
    cj_wait_confirms(ch)
    ch.queue_purge("purged-q")
    2.times do |i|
      ch.basic_publish("after-purge-#{i}", "", "purged-q", props: props)
    end
    cj_wait_confirms(ch)

    # 2. Delete + re-declare at exact same path scenario
    ch.queue_declare("del-q", durable: true)
    5.times do |i|
      ch.basic_publish("deleted-#{i}", "", "del-q", props: props)
    end
    cj_wait_confirms(ch)
    ch.queue_delete("del-q")
    ch.queue_declare("del-q", durable: true)
    3.times do |i|
      ch.basic_publish("after-del-#{i}", "", "del-q", props: props)
    end
    cj_wait_confirms(ch)

    # 3. 10-queue fanout deduplicated in ConfirmJournal
    ch.exchange_declare("cj-fanout", "fanout", durable: true)
    10.times do |qi|
      qname = "fanout-q-#{qi}"
      ch.queue_declare(qname, durable: true)
      ch.queue_bind(qname, "cj-fanout", "")
    end
    15.times do |mi|
      ch.basic_publish("fanout-msg-#{mi}-#{"a" * 180}", "cj-fanout", "", props: props)
    end
    cj_wait_confirms(ch)

    # 4. Multi-segment acked + GC'd prefix + surviving tail in acked-q (4096 B segments)
    ch.queue_declare("acked-q", durable: true)
    pad = "p" * 700
    10.times do |mi|
      ch.basic_publish("acked-#{mi}:#{pad}", "", "acked-q", props: props)
    end
    cj_wait_confirms(ch)

    6.times do
      msg = ch.basic_get("acked-q", no_ack: false)
      msg.should_not be_nil
      msg.try &.ack
    end
    ch.queue_declare("__cj_ack_barrier__", passive: false, durable: false, exclusive: true, auto_delete: true)
    sleep 80.milliseconds
  ensure
    client.close rescue nil
  end
end

private def cj_verify_recovered_queues(s : LavinMQ::Server) : Nil
  vhost = s.vhosts["/"]
  vhost.queue("purged-q").message_count.should eq 2
  vhost.queue("del-q").message_count.should eq 3
  vhost.queue("acked-q").message_count.should eq 4
  10.times { |qi| vhost.queue("fanout-q-#{qi}").message_count.should eq 15 }

  tcp = TCPServer.new("127.0.0.1", 0)
  port = tcp.local_address.port
  s.amqp_server.bind_tcp(tcp)
  spawn { s.amqp_server.listen }

  client = AMQP::Client.new("amqp://guest:guest@127.0.0.1:#{port}").connect
  begin
    ch = client.channel
    2.times do |i|
      msg = ch.basic_get("purged-q", no_ack: true)
      msg.should_not be_nil
      msg.try(&.body_io.to_s).should eq "after-purge-#{i}"
    end
    ch.basic_get("purged-q", no_ack: true).should be_nil

    3.times do |i|
      msg = ch.basic_get("del-q", no_ack: true)
      msg.should_not be_nil
      msg.try(&.body_io.to_s).should eq "after-del-#{i}"
    end
    ch.basic_get("del-q", no_ack: true).should be_nil

    (6...10).each do |expected_idx|
      msg = ch.basic_get("acked-q", no_ack: true)
      msg.should_not be_nil
      prefix = msg.try(&.body_io.to_s.split(":")[0])
      prefix.should eq "acked-#{expected_idx}"
    end
    ch.basic_get("acked-q", no_ack: true).should be_nil
  ensure
    client.close rescue nil
  end
end

describe LavinMQ::ConfirmJournal do
  it "deduplicates 20-queue fanout confirmed publishes and persists across restart" do
    cfg = confirm_journal_config(LavinMQ::Config.instance.data_dir)
    with_amqp_server(config: cfg) do |s|
      with_channel(s) do |ch|
        ch.confirm_select
        ex = ch.exchange("fanout-20", type: "fanout", durable: true)
        20.times do |qi|
          q = ch.queue("fan-q-#{qi}", durable: true)
          q.bind(ex.name, "")
        end

        props = AMQ::Protocol::Properties.new(delivery_mode: 2_u8)
        8.times do |i|
          body = "fanout-#{i}-#{"f" * 190}"
          ch.basic_publish(body, ex.name, "", props: props)
        end
        cj_wait_confirms(ch)

        s.confirm_journal.rounds_total.should be > 0_u64
        # Without fanout dedup: 20 queues * 4096 B pages * 8 = 655,360 B minimum.
        # Journal coalesces fanout targets once per frame into far fewer 4 KB pages.
        s.confirm_journal.bytes_written_total.should be < 65_536_u64
      end

      restart_server(s)
      20.times do |qi|
        s.vhosts["/"].queue("fan-q-#{qi}").message_count.should eq 8
      end
    end
  end

  it "bypasses ConfirmJournal for payloads >= confirm_journal_max_bytes" do
    cfg = confirm_journal_config(LavinMQ::Config.instance.data_dir)
    with_amqp_server(config: cfg) do |s|
      with_channel(s) do |ch|
        q = ch.queue("large-bypass-q", durable: true)
        q.publish_confirm("L" * 5000)

        s.confirm_journal.bypassed_total.should eq 1_u64
        sync = s.persister.last_sync.should_not be_nil
        sync.paths.should contain File.join(cj_queue_dir(s, "large-bypass-q"), "msgs.0000000001")
      end

      restart_server(s)
      s.vhosts["/"].queue("large-bypass-q").message_count.should eq 1
      with_channel(s) do |ch|
        msg = ch.basic_get("large-bypass-q", no_ack: true)
        msg.should_not be_nil
        msg.try(&.body_io.to_s.bytesize).should eq 5000
      end
    end
  end

  it "rotates bounded 3-slot ring without stalled consumers blocking reclamation" do
    ring_seg_size = 65_536
    cfg = confirm_journal_config(LavinMQ::Config.instance.data_dir,
      ring_seg_size: ring_seg_size, flush_interval_ms: 200)
    with_amqp_server(config: cfg) do |s|
      with_channel(s) do |ch|
        ch.confirm_select
        stalled = ch.queue("stalled-poison-q", durable: true)
        active = ch.queue("active-q", durable: true)
        props = AMQ::Protocol::Properties.new(delivery_mode: 2_u8)

        20.times { |i| stalled.publish_confirm("stalled-#{i}-#{"s" * 280}") }

        # Consume active-q continuously while driving 320 x 2 KB confirmed publishes (> 640 KB across 3 slots)
        ch.basic_consume(active.name, no_ack: false, block: false, &.ack)
        payload = "A" * 2048
        16.times do
          20.times do
            ch.basic_publish(payload, "", active.name, props: props)
          end
          cj_wait_confirms(ch)
        end

        s.confirm_journal.rotations_total.should be >= 3_u64
        File.exists?(File.join(cfg.data_dir, "confirm_journal", "ring.2.log")).should be_true
        confirm_journal_dir_bytes(cfg.data_dir).should be <= (3 * ring_seg_size + 65_536).to_i64
        stalled.message_count.should eq 20
      end
    end
  end

  it "checkpoints rotated slot via syncfs when dirty segment count exceeds syncfs_threshold" do
    ring_seg_size = 65_536
    cfg = confirm_journal_config(LavinMQ::Config.instance.data_dir,
      ring_seg_size: ring_seg_size, flush_interval_ms: 150)
    cfg.syncfs_threshold = 4
    with_amqp_server(config: cfg) do |s|
      with_channel(s) do |ch|
        ch.confirm_select
        ex = ch.exchange("cj-syncfs-fanout", type: "fanout", durable: true)
        12.times do |i|
          q = ch.queue("cj-syncfs-q-#{i}", durable: true)
          q.bind(ex.name, "")
        end
        props = AMQ::Protocol::Properties.new(delivery_mode: 2_u8)
        4.times do |i|
          ch.basic_publish("slot-syncfs-#{i}-#{"z" * 180}", ex.name, "", props: props)
        end
        cj_wait_confirms(ch)
        s.confirm_journal.flush_all_slots_sync
      end
      restart_server(s)
      12.times do |i|
        s.vhosts["/"].queue("cj-syncfs-q-#{i}").message_count.should eq 4
      end
    end
  end

  it "recovers un-rotated ring frames cleanly on SIGKILL without resurrecting purged/deleted/GCd state" do
    exe = Process.executable_path
    pending!("Process.executable_path unavailable") unless exe

    data_dir = "/tmp/lavinmq-cj-sigkill-#{Random.rand(1_000_000)}"
    FileUtils.mkdir_p(data_dir)
    ready_file = File.join(data_dir, "child.ready")

    proc = Process.new(
      exe,
      env: {
        "LAVINMQ_CJ_CRASH_CHILD_DIR"  => data_dir,
        "LAVINMQ_CJ_CRASH_READY_FILE" => ready_file,
        "LAVINMQ_CJ_SEG_SIZE"         => "4096",
        "LAVINMQ_CJ_RING_SEG_SIZE"    => "65536",
        "LAVINMQ_CJ_FLUSH_MS"         => "5000",
      },
      output: Process::Redirect::Close,
      error: Process::Redirect::Inherit
    )

    begin
      port = wait_cj_child_ready(ready_file)
      File.delete?(ready_file)
      cj_setup_crash_state(port)
      proc.signal(Signal::KILL)
      status = proc.wait
      status.success?.should be_false
    ensure
      proc.signal(Signal::KILL) rescue nil unless proc.terminated?
    end

    LavinMQ::Config.instance = confirm_journal_config(data_dir, segment_size: 4096, ring_seg_size: 65_536, flush_interval_ms: 5000)
    recovered = LavinMQ::Server.new(LavinMQ::Config.instance)
    begin
      cj_verify_recovered_queues(recovered)
    ensure
      recovered.close
      FileUtils.rm_rf(data_dir)
    end
  end

  it "respects confirm_journal_direct_io = false without opening O_DIRECT" do
    cfg = confirm_journal_config(LavinMQ::Config.instance.data_dir)
    cfg.confirm_journal_direct_io = false
    with_amqp_server(config: cfg) do |s|
      with_channel(s) do |ch|
        q = ch.queue("dio-off-q", durable: true)
        3.times { |i| q.publish_confirm("buffered-#{i}") }
        s.confirm_journal.direct_io_enabled?.should be_false
      end
      restart_server(s)
      s.vhosts["/"].queue("dio-off-q").message_count.should eq 3
    end
  end

  it "handles O_DIRECT|O_DSYNC subpage tail reuse, multipage frames, and recovery cleanly" do
    base_dir = Dir.exists?("/overlay/lavinmq-bench") ? "/overlay/lavinmq-bench/cj_spec_dio_#{Random.rand(1_000_000)}" : File.tempname("lavinmq", "cjdio")
    FileUtils.mkdir_p(base_dir)
    begin
      cfg = confirm_journal_config(base_dir, ring_seg_size: 65_536, flush_interval_ms: 5000)
      cfg.confirm_journal_direct_io = true
      with_amqp_server(config: cfg) do |s|
        with_channel(s) do |ch|
          ch.confirm_select
          q = ch.queue("dio-q", durable: true)
          # 1) Sub-page tail reuse (2 tiny publishes)
          q.publish_confirm("subpage-1")
          q.publish_confirm("subpage-2")
          # 2) Multi-page frame (> 4096 bytes batched payload of < 4 KB messages)
          props = AMQ::Protocol::Properties.new(delivery_mode: 2_u8)
          10.times { |i| ch.basic_publish("batch-#{i}-#{"x" * 1024}", "", q.name, props: props) }
          cj_wait_confirms(ch)
          if Dir.exists?("/overlay/lavinmq-bench")
            s.confirm_journal.direct_io_enabled?.should be_true
          end
        end
        restart_server(s)
        s.vhosts["/"].queue("dio-q").message_count.should eq 12
      end
    ensure
      FileUtils.rm_rf(base_dir)
    end
  end
end
