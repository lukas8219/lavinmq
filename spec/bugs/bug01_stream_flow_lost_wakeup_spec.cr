require "../spec_helper"

describe "Bug 01: StreamConsumer lost wakeup across channel flow" do
  stream_args = AMQP::Client::Arguments.new({"x-queue-type" => "stream"})

  it "wakes an empty-stream consumer after flow(false), publishes past prefetch, flow(true), and another publish" do
    with_amqp_server do |s|
      queue_name = "bug01-empty-#{Random::Secure.hex(6)}"
      with_channel(s) do |ch|
        with_channel(s) do |pub_ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: stream_args)
          pub_q = pub_ch.queue(queue_name, args: stream_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(8)

          q.subscribe(no_ack: false) do |msg|
            msgs.send msg
          end

          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          sc = wait_for { stream.consumers.first?.as?(LavinMQ::AMQP::StreamConsumer) }

          ch.flow(false)
          pub_q.publish_confirm "m1"
          pub_q.publish_confirm "m2"
          ch.flow(true)
          pub_q.publish_confirm "m3"

          msg = receive_within(msgs, 150.milliseconds)
          if msg.nil?
            fail "Expected message within 150ms after flow(true) and publish " \
                 "(deliver_loop_running=#{sc.@deliver_loop_running.get(:acquire)}, " \
                 "waiting_for_messages=#{sc.waiting_for_messages?}, " \
                 "cursor_offset=#{sc.cursor.offset}, last_offset=#{stream.last_offset})"
          end
          msg.ack
        end
      end
    end
  end

  it "wakes a caught-up stream consumer after flow(false), publishes past prefetch, flow(true), and another publish" do
    with_amqp_server do |s|
      queue_name = "bug01-caught-up-#{Random::Secure.hex(6)}"
      with_channel(s) do |ch|
        with_channel(s) do |pub_ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: stream_args)
          pub_q = pub_ch.queue(queue_name, args: stream_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(8)

          q.subscribe(no_ack: false) do |msg|
            msgs.send msg
          end

          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          sc = wait_for { stream.consumers.first?.as?(LavinMQ::AMQP::StreamConsumer) }

          pub_q.publish_confirm "warmup"
          warmup = receive_within(msgs, 150.milliseconds) || fail("Expected warmup message within 150ms")
          warmup.ack

          wait_for { sc.unacked == 0 && sc.cursor.caught_up? && !sc.@new_message_available.value }

          ch.flow(false)
          pub_q.publish_confirm "m1"
          pub_q.publish_confirm "m2"
          ch.flow(true)
          pub_q.publish_confirm "m3"

          msg = receive_within(msgs, 150.milliseconds)
          if msg.nil?
            fail "Expected message within 150ms after flow(true) and publish " \
                 "(deliver_loop_running=#{sc.@deliver_loop_running.get(:acquire)}, " \
                 "waiting_for_messages=#{sc.waiting_for_messages?}, " \
                 "new_message_available=#{sc.@new_message_available.value}, " \
                 "cursor_offset=#{sc.cursor.offset}, last_offset=#{stream.last_offset})"
          end
          msg.ack
        end
      end
    end
  end
end
