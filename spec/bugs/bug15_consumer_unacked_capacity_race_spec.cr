require "../spec_helper"

module LavinMQ
  module AMQP
    private class Bug15NoopChannel < Channel
      protected def next_delivery_tag(queue : Queue, sp, no_ack, consumer) : UInt64
        1_u64
      end

      def deliver(frame, msg, redelivered = false, flush = true) : Nil
      end
    end

    describe Consumer do
      # deliver updates @unacked and @has_capacity in two separate steps
      # (consumer.cr:235-236), and ack does the same (consumer.cr:257-258).
      # If ack runs between deliver's increment and its @has_capacity.set(false),
      # deliver overwrites @has_capacity to false while @unacked is 0, permanently
      # stalling wait_for_capacity for that consumer.
      it "does not leave has_capacity false with zero unacked when deliver and ack race" do
        with_amqp_server do |s|
          with_channel(s) do |_ch|
            real_ch = s.connections.first.as(Client).channels.first.as(Channel)
            s.vhosts["/"].declare_queue("bug15-cap-race", durable: false, auto_delete: false)
            queue = s.vhosts["/"].queue("bug15-cap-race").as(Queue)

            ch = Bug15NoopChannel.new(real_ch.client, 99_u16)
            ch.prefetch_count = 1_u16
            frame = Frame::Basic::Consume.new(
              99_u16, 0_u16, queue.name, "bug15", false, false, false, false, AMQ::Protocol::Table.new
            )
            consumer = Consumer.new(ch, queue, frame)
            msg = Message.new("", queue.name, "x")
            sp = SegmentPosition.new(1_u32, 0_u32, 1_u32)

            ctx = Fiber::ExecutionContext::Parallel.new("consumer-cap-race", 4)
            go = Atomic(Int32).new(0)
            done_deliver = Atomic(Int32).new(0)
            done_ack = Atomic(Int32).new(0)
            stop = Atomic(Bool).new(false)
            wg = WaitGroup.new(2)

            ctx.spawn(name: "bug15-deliver") do
              round = 0
              loop do
                while go.get(:acquire) == round
                  break if stop.get(:acquire)
                end
                break if stop.get(:acquire)
                round += 1
                consumer.deliver(msg, sp)
                done_deliver.set(round, :release)
              end
            ensure
              wg.done
            end

            ctx.spawn(name: "bug15-ack") do
              round = 0
              loop do
                while go.get(:acquire) == round
                  break if stop.get(:acquire)
                end
                break if stop.get(:acquire)
                round += 1
                while consumer.unacked == 0
                  break if stop.get(:acquire)
                end
                break if stop.get(:acquire)
                consumer.ack(sp)
                done_ack.set(round, :release)
              end
            ensure
              wg.done
            end

            stalled = false
            max_rounds = 200_000
            deadline = Time.instant + 2.seconds
            begin
              (1..max_rounds).each do |r|
                break if Time.instant >= deadline
                go.set(r, :release)
                while done_deliver.get(:acquire) < r || done_ack.get(:acquire) < r
                end
                if consumer.unacked == 0 && !consumer.has_capacity.value
                  stalled = true
                  break
                end
              end
            ensure
              stop.set(true, :release)
              wg.wait
              consumer.close
            end

            stalled.should be_false
            consumer.has_capacity.value.should be_true
          end
        end
      end
    end
  end
end
