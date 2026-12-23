require "../spec_helper"
require "../../src/lavinmq/clustering/replication/server"
require "lz4"

# Regression spec for premature ISR admission in Replication::Server#sync_and_serve.
# The leader calls update_isr immediately after follower.full_sync(cut) flushes
# LZ4 bytes to TCP, before the follower persists them via sync_to_disk or sends
# any durability acknowledgment.
module Bug06PrematureIsr
  class SpyCoordinator
    include LavinMQ::Clustering::Coordinator

    @lock = Mutex.new
    @isr = Set(Int32).new

    def initialize(@follower_id : Int32, @admitted : Channel(Set(Int32)))
    end

    def update_isr(synced_node_ids : Set(Int32)) : Nil
      snapshot = synced_node_ids.dup
      @lock.synchronize { @isr = snapshot }
      @admitted.try_send(snapshot) if snapshot.includes?(@follower_id)
    end

    def isr : Set(Int32)
      @lock.synchronize { @isr.dup }
    end

    def password : String
      "bug06-isr-secret"
    end
  end

  def self.read_file_list(lz4 : IO) : Array(String)
    sha1_size = Digest::SHA1.new.digest_size
    files = Array(String).new
    loop do
      len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
      break if len.zero?
      files << lz4.read_string(len)
      lz4.skip(sha1_size)
    end
    files
  end
end

describe "BUG-06: Replication::Server premature update_isr before follower durability ack" do
  it "does not admit a joining follower to the ISR before it acks the full-sync snapshot" do
    with_datadir do |data_dir|
      snapshot_name = "snapshot.dat"
      snapshot_payload = "durable-snapshot-payload"
      snapshot_path = File.join(data_dir, snapshot_name)
      File.write(snapshot_path, snapshot_payload)

      config = LavinMQ::Config.instance.dup
      config.data_dir = data_dir

      follower_id = 7
      admitted = Channel(Set(Int32)).new(1)
      coordinator = Bug06PrematureIsr::SpyCoordinator.new(follower_id, admitted)
      server = LavinMQ::Clustering::Replication::Server.new(config, coordinator, 0)
      server.register_file(snapshot_path)

      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "bug06 replication server spec")

      client_io = TCPSocket.new("localhost", tcp_server.local_address.port)
      client_io.read_timeout = 2.seconds
      client_io.write LavinMQ::Clustering::Start
      client_io.write_bytes server.password.bytesize.to_u8, IO::ByteFormat::LittleEndian
      client_io.write server.password.to_slice
      client_io.flush
      client_io.read_byte.should eq 0_u8
      client_io.write_bytes follower_id, IO::ByteFormat::LittleEndian
      client_io.flush

      lz4 = Compress::LZ4::Reader.new(client_io)

      # Pass 1 (bulk sync): drain file list and request no files.
      Bug06PrematureIsr.read_file_list(lz4)
      client_io.write_bytes 0_i32, IO::ByteFormat::LittleEndian
      client_io.flush

      # Pass 2 (final capped sync): request the snapshot file, read the flushed
      # LZ4 bytes from TCP, and pause without running sync_to_disk or sending
      # any durability acknowledgment back to the leader.
      pass2_files = Bug06PrematureIsr.read_file_list(lz4)
      pass2_files.should contain snapshot_name
      client_io.write_bytes snapshot_name.bytesize.to_i32, IO::ByteFormat::LittleEndian
      client_io.write snapshot_name.to_slice
      client_io.write_bytes 0_i32, IO::ByteFormat::LittleEndian
      client_io.flush

      received_size = lz4.read_bytes Int64, IO::ByteFormat::LittleEndian
      received_size.should eq snapshot_payload.bytesize.to_i64
      received_bytes = Bytes.new(received_size)
      lz4.read_fully(received_bytes)
      String.new(received_bytes).should eq snapshot_payload

      # No sync_to_disk and no ack bytes have been sent by the follower.
      # The follower must NOT be in the ISR yet.
      select
      when isr = admitted.receive
        isr.should_not contain(follower_id),
          "follower #{follower_id} was admitted to ISR (#{isr.inspect}) immediately after full_sync flushed LZ4 bytes, before any durability ack or sync_to_disk"
      when timeout(300.milliseconds)
      end
      coordinator.isr.should_not contain(follower_id)
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
    end
  end
end
