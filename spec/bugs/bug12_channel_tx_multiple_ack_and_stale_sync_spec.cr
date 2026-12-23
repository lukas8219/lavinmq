require "../spec_helper"

private class FencingReplicator < NoOpReplicator
  @fenced = Atomic(Bool).new(false)

  def fence! : Nil
    @fenced.set(true, :release)
  end

  def fenced? : Bool
    @fenced.get(:acquire)
  end
end

describe LavinMQ::AMQP::Channel do
  it "rejects an overlapping single ack after a multiple ack inside a transaction with PRECONDITION_FAILED" do
    with_amqp_server do |s|
      qname = "tx-double-ack-#{Random::Secure.hex(6)}"
      with_channel(s) do |ch|
        q = ch.queue(qname)
        3.times { |i| q.publish "m#{i + 1}" }

        ch.tx_select
        msgs = Array.new(3) { q.get(no_ack: false).should_not be_nil }
        msgs.map(&.delivery_tag).should eq [1_u64, 2_u64, 3_u64]

        # Tag 2 with multiple: true covers tags 1 and 2; acking tag 1 again must
        # fail with PRECONDITION_FAILED (406), not crash tx_commit with
        # INTERNAL_ERROR (541) "BUG: Delivery tag not found".
        ch.basic_ack(msgs[1].delivery_tag, multiple: true)
        ch.basic_ack(msgs[0].delivery_tag, multiple: false)

        expect_raises(AMQP::Client::Channel::ClosedException, /406 - PRECONDITION_FAILED/) do
          ch.tx_commit
        end
      end
    end
  end

  it "does not mutate queues when tx_commit fails with StaleLeadership during sync" do
    replicator = FencingReplicator.new
    with_amqp_server(replicator: replicator) do |s|
      ack_qname = "tx-stale-ack-#{Random::Secure.hex(6)}"
      pub_qname = "tx-stale-pub-#{Random::Secure.hex(6)}"
      with_channel(s) do |ch|
        ack_q = ch.queue(ack_qname)
        pub_q = ch.queue(pub_qname)
        ack_q.publish "m1"

        ch.tx_select
        msg = ack_q.get(no_ack: false).should_not be_nil
        msg.ack
        pub_q.publish "m2"

        replicator.fence!
        expect_raises(AMQP::Client::Connection::ClosedException, /320/) do
          ch.tx_commit
        end
      end

      should_eventually(eq(0)) { s.vhosts["/"].connections_size }
      ack_sq = s.vhosts["/"].queue(ack_qname)
      pub_sq = s.vhosts["/"].queue(pub_qname)
      # Neither the pending publish nor the pending ack should have been applied.
      pub_sq.message_count.should eq 0
      ack_sq.message_count.should eq 1
    end
  end
end
