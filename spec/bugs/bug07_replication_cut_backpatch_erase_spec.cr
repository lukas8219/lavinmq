require "../spec_helper"
require "../../src/lavinmq/clustering/replication/client"
require "../../src/lavinmq/clustering/replication/server"

private class PausingBodyIO < IO
  def initialize(data : String, @entered : Channel(Nil), @resume : Channel(Nil))
    @data = data.to_slice
    @pos = 0
    @paused = false
  end

  def read(slice : Bytes) : Int32
    return 0 if @pos >= @data.bytesize
    unless @paused
      @paused = true
      # Message#to_io(MFile) has already written the 0i64 timestamp placeholder
      # and headers (advancing mfile.size past pos) before calling IO.copy here.
      @entered.send(nil)
      select
      when @resume.receive
      when timeout(1.second)
        raise IO::TimeoutError.new("timed out waiting to resume body read")
      end
    end
    n = Math.min(slice.bytesize, @data.bytesize - @pos)
    slice.copy_from(@data.to_unsafe + @pos, n)
    @pos += n
    n
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("PausingBodyIO is read-only")
  end
end

describe "bug07: replication full_sync cut during Message#to_io backpatch" do
  it "follower recovers all messages when synced while leader is mid-Message#to_io" do
    leader_dir = LavinMQ::Config.instance.data_dir
    leader_msg_dir = File.join(leader_dir, "msgstore")
    Dir.mkdir_p(leader_msg_dir)

    follower_dir = File.tempname("lavinmq-bug07-follower")
    Dir.mkdir_p(follower_dir)
    follower_msg_dir = File.join(follower_dir, "msgstore")

    config = LavinMQ::Config.instance
    replicator = LavinMQ::Clustering::Replication::Server.new(config, NullCoordinator.new, 0)
    tcp_server = TCPServer.new("127.0.0.1", 0)
    port = tcp_server.local_address.port
    spawn(name: "bug07 repli server") { replicator.listen(tcp_server) }

    follower_done = WaitGroup.new(1)
    entered_body = Channel(Nil).new(1)
    resume_body = Channel(Nil).new(1)
    push_done = Channel(Exception?).new(1)

    begin
      store = LavinMQ::MessageStore.new(leader_msg_dir, replicator, durable: true)
      begin
        # Message 1 is completely written before the follower connects.
        store.push(LavinMQ::Message.new("", "q", "msg-1"))

        # Message 2 pauses inside IO.copy while writing its body: at that point
        # 0i64 sits at msg2_pos and mfile.size has already advanced past msg2_pos.
        body = "paused-message-body"
        paused_msg = LavinMQ::Message.new(
          RoughTime.unix_ms,
          "",
          "q",
          AMQ::Protocol::Properties.new,
          body.bytesize.to_u64,
          PausingBodyIO.new(body, entered_body, resume_body)
        )
        msg2_pos = 4i64 + LavinMQ::Message.new("", "q", "msg-1").bytesize

        spawn(name: "bug07 pausing push") do
          store.push(paused_msg)
          push_done.send(nil)
        rescue ex
          push_done.send(ex)
        end

        select
        when entered_body.receive
        when timeout(1.second)
          fail "push fiber never entered PausingBodyIO#read"
        end

        # While message 2 is paused before write_at(msg2_pos, @timestamp), a real
        # follower performs full_sync(cut). The cut lands strictly past msg2_pos
        # (inside msg2), so the follower receives 0i64 at msg2_pos and records
        # cut as its synced baseline.
        follower_config = config.dup
        follower_config.data_dir = follower_dir
        follower_config.metrics_http_port = -1
        client = LavinMQ::Clustering::Replication::Client.new(follower_config, 1, replicator.password)
        begin
          spawn(name: "bug07 follower") do
            client.follow("127.0.0.1", port)
            follower_done.done
          end

          wait_for { replicator.followers.first?.try &.synced? }

          # Unblock message 2 so write_at backpatches the timestamp on the leader
          # and replicator.append fires. Follower#already_synced skips [msg2_pos..cut)
          # (including the backpatched timestamp) and only sends the body tail.
          resume_body.send(nil)
          select
          when err = push_done.receive
            raise err if err
          when timeout(1.second)
            fail "push fiber did not finish after resuming body read"
          end

          # Message 3 is appended completely after message 2, proving the 0i64
          # sentinel also hides subsequent replicated messages on failover.
          store.push(LavinMQ::Message.new("", "q", "msg-3"))

          wait_for { replicator.followers.first?.try { |f| f.synced? && f.lag_in_bytes == 0 } }
          replicator.wait_for_acks(2.seconds).should be_true
        ensure
          resume_body.try_send(nil)
          client.close
          follower_done.wait
        end
      ensure
        store.close
      end
      replicator.close
      tcp_server.close

      leader_seg = File.join(leader_msg_dir, "msgs.0000000001")
      follower_seg = File.join(follower_msg_dir, "msgs.0000000001")
      leader_ts = File.open(leader_seg) do |f|
        f.seek(msg2_pos)
        f.read_bytes(Int64, IO::ByteFormat::SystemEndian)
      end
      follower_ts = File.open(follower_seg) do |f|
        f.seek(msg2_pos)
        f.read_bytes(Int64, IO::ByteFormat::SystemEndian)
      end
      leader_ts.should_not eq(0i64)

      follower_store = LavinMQ::MessageStore.new(follower_msg_dir, nil, durable: true)
      begin
        follower_store.size.should eq(3u32),
          "follower truncated segment at pos=#{msg2_pos} (follower_ts=#{follower_ts}, leader_ts=#{leader_ts}): expected 3 messages, got #{follower_store.size}"
      ensure
        follower_store.close
      end
    ensure
      resume_body.try_send(nil)
      replicator.close
      tcp_server.close
      FileUtils.rm_rf(follower_dir)
    end
  end
end
