require "./spec_helper"

# Re-exec child mode for true SIGKILL crash-recovery testing without post-thread fork UB
if crash_child_dir = ENV["LAVINMQ_CRASH_CHILD_DIR"]?
  ready_file = ENV["LAVINMQ_CRASH_READY_FILE"]
  seg_size = ENV.fetch("LAVINMQ_CRASH_SEG_SIZE", "4096").to_i
  ckpt_bytes = ENV["LAVINMQ_CRASH_CKPT_BYTES"]?.try(&.to_i)

  config = LavinMQ::Config.new
  config.data_dir = crash_child_dir
  config.segment_size = seg_size
  config.ack_wal_checkpoint_bytes = ckpt_bytes if ckpt_bytes && config.responds_to?(:ack_wal_checkpoint_bytes=)
  config.ack_wal_segment_size = 65_536 if config.responds_to?(:ack_wal_segment_size=)
  LavinMQ::Config.instance = config

  tcp_server = TCPServer.new("127.0.0.1", 0)
  port = tcp_server.local_address.port
  srv = LavinMQ::Server.new(config)
  srv.amqp_server.bind_tcp(tcp_server)
  spawn(name: "crash-child-amqp") { srv.amqp_server.listen }

  File.write("#{ready_file}.tmp", port.to_s)
  File.rename("#{ready_file}.tmp", ready_file)

  loop { sleep 1.second }
end

describe "Durability and Ack Crash Recovery (SIGKILL)" do
  it "recovers exact queue depths, out-of-order acks, and segment GC state after SIGKILL" do
    exe = Process.executable_path
    pending!("Process.executable_path unavailable") unless exe

    data_dir = "/tmp/lavinmq-sigkill-spec-#{Random.rand(1_000_000)}"
    FileUtils.mkdir_p(data_dir)
    ready_file = File.join(data_dir, "child.ready")

    proc = Process.new(
      exe,
      env: {
        "LAVINMQ_CRASH_CHILD_DIR"  => data_dir,
        "LAVINMQ_CRASH_READY_FILE" => ready_file,
        "LAVINMQ_CRASH_SEG_SIZE"   => "4096",
        "LAVINMQ_CRASH_CKPT_BYTES" => "16384",
      },
      output: Process::Redirect::Close,
      error: Process::Redirect::Inherit
    )

    begin
      port = 0
      deadline = Time.instant + 20.seconds
      while Time.instant < deadline
        if File.exists?(ready_file)
          port = File.read(ready_file).to_i
          break
        end
        sleep 20.milliseconds
      end
      port.should be > 0
      File.delete?(ready_file)

      client = AMQP::Client.new("amqp://guest:guest@127.0.0.1:#{port}").connect
      begin
        ch = client.channel
        ch.confirm_select
        payload_pad = "x" * 400 # forces multiple 4KB segments per queue with 20 msgs

        # 1. Partial prefix ack (0..14 acked, 15..19 unacked) -> triggers segment GC + active tail
        # 2. Out-of-order holes (evens + 1 acked, odds>=3 unacked)
        # 3. Fully acked (0..19 acked) -> triggers full queue GC
        num_queues = 48
        confirmed = Atomic(Int32).new(0)
        num_queues.times do |qi|
          q = ch.queue("crash-q-#{qi}", durable: true)
          20.times do |mi|
            body = "q#{qi}:m#{mi}:#{payload_pad}"
            ch.basic_publish(body, "", q.name, props: AMQ::Protocol::Properties.new(delivery_mode: 2_u8)) do |ok|
              confirmed.add(1) if ok
            end
          end
        end
        c_deadline = Time.instant + 15.seconds
        until confirmed.get >= num_queues * 20 || Time.instant >= c_deadline
          sleep 10.milliseconds
        end
        confirmed.get.should eq num_queues * 20

        ch.prefetch(32)
        delivered = Array(Array(AMQP::Client::DeliverMessage)).new(num_queues) { Array(AMQP::Client::DeliverMessage).new }
        done_wg = Atomic(Int32).new(0)

        num_queues.times do |qi|
          ch.basic_consume("crash-q-#{qi}", no_ack: false, block: false) do |msg|
            delivered[qi] << msg
            done_wg.add(1) if delivered[qi].size == 20
          end
        end

        wait_deadline = Time.instant + 15.seconds
        until done_wg.get >= num_queues || Time.instant >= wait_deadline
          sleep 10.milliseconds
        end
        done_wg.get.should eq num_queues

        num_queues.times do |qi|
          msgs = delivered[qi]
          if qi < 16
            15.times { |mi| msgs[mi].ack }
          elsif qi < 32
            # Out-of-order pattern: ack evens + msg 1
            msgs[1].ack
            20.times { |mi| msgs[mi].ack if mi.even? }
          else
            # Full drain
            20.times { |mi| msgs[mi].ack }
          end
        end

        # Synchronous AMQP barrier ensures server processed all preceding basic.ack frames
        ch.queue("crash-sync-barrier", durable: true)
        # Allow group commit flush interval (>5ms) + OS page writeback margin
        sleep 100.milliseconds
      ensure
        # Close client cleanly before SIGKILL or kill immediately
        client.close rescue nil
      end

      proc.signal(Signal::KILL)
      status = proc.wait
      status.success?.should be_false
    ensure
      proc.signal(Signal::KILL) rescue nil unless proc.terminated?
    end

    # Restart server cleanly on the crashed data_dir
    LavinMQ::Config.instance = LavinMQ::Config.new.tap do |c|
      c.data_dir = data_dir
      c.segment_size = 4096
    end
    recovered_srv = LavinMQ::Server.new(LavinMQ::Config.instance)
    begin
      vhost = recovered_srv.vhosts["/"]
      48.times do |qi|
        q = vhost.queue("crash-q-#{qi}")
        if qi < 16
          q.message_count.should eq 5
        elsif qi < 32
          # 0,2,4,6,8,10,12,14,16,18 (10) + 1 (1) = 11 acked -> 9 remain (3,5,7,9,11,13,15,17,19)
          q.message_count.should eq 9
        else
          q.message_count.should eq 0
        end
      end

      # Verify exact surviving bodies via AMQP consume after recovery
      tcp2 = TCPServer.new("127.0.0.1", 0)
      port2 = tcp2.local_address.port
      recovered_srv.amqp_server.bind_tcp(tcp2)
      spawn { recovered_srv.amqp_server.listen }

      c2 = AMQP::Client.new("amqp://guest:guest@127.0.0.1:#{port2}").connect
      begin
        ch2 = c2.channel
        (0...16).each do |qi|
          got = [] of Int32
          5.times do
            m = ch2.basic_get("crash-q-#{qi}", no_ack: true).should_not be_nil
            tag = m.body_io.to_s.split(":")[1].lchop("m").to_i
            got << tag
          end
          got.should eq [15, 16, 17, 18, 19]
          ch2.basic_get("crash-q-#{qi}", no_ack: true).should be_nil
        end
        (16...32).each do |qi|
          got = [] of Int32
          9.times do
            m = ch2.basic_get("crash-q-#{qi}", no_ack: true).should_not be_nil
            tag = m.body_io.to_s.split(":")[1].lchop("m").to_i
            got << tag
          end
          got.should eq [3, 5, 7, 9, 11, 13, 15, 17, 19]
          ch2.basic_get("crash-q-#{qi}", no_ack: true).should be_nil
        end
      ensure
        c2.close rescue nil
      end
    ensure
      recovered_srv.close
      FileUtils.rm_rf(data_dir)
    end
  end
end
