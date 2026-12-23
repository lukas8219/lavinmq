require "../spec_helper"

describe "BUG-02: stream consumer prefetch offset loss" do
  it "restarts from the next unacked offset after reconnect with prefetch > 1" do
    queue_name = Random::Secure.hex
    tag = Random::Secure.hex
    q_args = AMQP::Client::Arguments.new({"x-queue-type": "stream"})
    c_args = AMQP::Client::Arguments.new({
      "x-stream-offset":                    0,
      "x-stream-automatic-offset-tracking": "true",
    })

    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue(queue_name, args: q_args)
        3.times { |i| q.publish "m#{i + 1}" }
      end

      stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)

      with_channel(s) do |ch|
        ch.prefetch 3
        q = ch.queue(queue_name, args: q_args)
        deliveries = Channel(AMQP::Client::DeliverMessage).new(3)
        q.subscribe(no_ack: false, tag: tag, args: c_args) do |msg|
          deliveries.send msg
        end

        received = Array.new(3) { deliveries.receive }
        received.map { |msg| msg.properties.headers.try &.["x-stream-offset"].as(Int64) }.should eq [1_i64, 2_i64, 3_i64]

        # Ack only message 1, leaving messages 2 and 3 unacked
        received.first.ack
        wait_for { stream.stream_msg_store.last_offset_by_consumer_tag(tag) != nil }
      end

      with_channel(s) do |ch|
        q = ch.queue(queue_name, args: q_args)
        q.publish "sentinel"
      end

      with_channel(s) do |ch|
        ch.prefetch 1
        q = ch.queue(queue_name, args: q_args)
        deliveries = Channel(AMQP::Client::DeliverMessage).new(1)
        q.subscribe(no_ack: false, tag: tag, args: c_args) do |msg|
          deliveries.send msg
        end

        msg = deliveries.receive
        msg.properties.headers.try(&.["x-stream-offset"].as(Int64)).should eq 2_i64
      end
    end
  end
end
