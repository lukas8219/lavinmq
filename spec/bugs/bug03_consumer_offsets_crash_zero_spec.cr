require "../spec_helper"

describe LavinMQ::AMQP::ConsumerOffsets do
  it "does not embed a 0x00 sentinel on crash recovery that erases post-crash commits" do
    with_datadir do |data_dir|
      path = File.join(data_dir, "consumer_offsets")
      min_size = LavinMQ::AMQP::ConsumerOffsets::MIN_FILE_SIZE

      co = LavinMQ::AMQP::ConsumerOffsets.new(data_dir, min_size, nil)
      co.store("c1", 2_i64) { 1_i64 }
      co.close

      # Simulate a SIGKILL leaving a zero-filled sparse tail at file capacity.
      File.open(path, "r+", &.truncate(min_size))

      # On buggy main, restore_positions advances past the 0x00 byte before breaking
      # and resizes the file to 12 instead of 11, burying subsequent commits.
      co = LavinMQ::AMQP::ConsumerOffsets.new(data_dir, min_size, nil)
      begin
        co.store("c1", 5_i64) { 1_i64 }
      ensure
        co.close
      end

      co = LavinMQ::AMQP::ConsumerOffsets.new(data_dir, min_size, nil)
      begin
        co.last_offset_by_tag("c1").should eq 5_i64
      ensure
        co.close
      end
    end
  end

  it "discards a torn EOF record instead of leaving a dangling position" do
    with_datadir do |data_dir|
      path = File.join(data_dir, "consumer_offsets")
      min_size = LavinMQ::AMQP::ConsumerOffsets::MIN_FILE_SIZE

      # ShortString("c1") followed by only 3 of the 8 offset bytes.
      File.write(path, Bytes[2, 'c'.ord.to_u8, '1'.ord.to_u8, 1, 2, 3])

      co = LavinMQ::AMQP::ConsumerOffsets.new(data_dir, min_size, nil)
      begin
        co.last_offset_by_tag("c1").should be_nil
      ensure
        co.close
      end
    end
  end
end
