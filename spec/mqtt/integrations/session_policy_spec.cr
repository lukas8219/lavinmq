require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "MQTT::Session policies" do
    it "enforces a max-length policy by dropping the oldest messages" do
      with_server do |server|
        vhost = server.vhosts["/"]
        session = persistent_session(server, "t")

        defs = {"max-length" => JSON::Any.new(3_i64)} of String => JSON::Any
        vhost.add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        vhost.apply_policies
        session.details_tuple[:effective_policy_arguments].should contain("max-length")

        publish_messages(server, "t", 10)
        session.message_count.should eq 3
      end
    end

    it "drops existing messages when a max-length policy is applied" do
      with_server do |server|
        vhost = server.vhosts["/"]
        session = persistent_session(server, "t")

        # Fill the session before any policy exists.
        publish_messages(server, "t", 5)
        session.message_count.should eq 5

        # Applying the policy must trim the backlog down to the limit.
        defs = {"max-length" => JSON::Any.new(2_i64)} of String => JSON::Any
        vhost.add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        vhost.apply_policies
        session.message_count.should eq 2
      end
    end

    it "enforces a max-length-bytes policy by capping the stored bytes" do
      with_server do |server|
        vhost = server.vhosts["/"]
        session = persistent_session(server, "t")

        # Measure the stored size of a single (fixed-payload) message.
        publish_messages(server, "t", 1)
        session.message_count.should eq 1
        per_msg_bytes = session.details_tuple[:ready_bytes]

        # Allow at most two messages worth of bytes.
        limit = (per_msg_bytes * 2).to_i64
        defs = {"max-length-bytes" => JSON::Any.new(limit)} of String => JSON::Any
        vhost.add_policy("mlb", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        vhost.apply_policies
        session.details_tuple[:effective_policy_arguments].should contain("max-length-bytes")

        publish_messages(server, "t", 5)
        session.message_count.should eq 2
        session.details_tuple[:ready_bytes].should eq limit
      end
    end

    it "applies the most restrictive of a policy and operator policy" do
      with_server do |server|
        vhost = server.vhosts["/"]
        session = persistent_session(server, "t")

        vhost.add_policy("ml", "^mqtt\\.", "queues",
          {"max-length" => JSON::Any.new(2_i64)} of String => JSON::Any, 10_i8, apply: false)
        vhost.apply_policies
        publish_messages(server, "t", 5)
        session.message_count.should eq 2

        # A stricter operator policy wins over the normal policy.
        vhost.add_operator_policy("mlop", "^mqtt\\.", "queues",
          {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any, 10_i8, apply: false)
        vhost.apply_policies
        session.message_count.should eq 1

        # Removing the operator policy restores the normal policy's limit.
        vhost.delete_operator_policy("mlop")
        vhost.apply_policies
        publish_messages(server, "t", 5)
        session.message_count.should eq 2
      end
    end

    # Regression: deleting (or loosening) a policy must lift the limit it set.
    # Session#clear_policy_arguments used to be a no-op, so policy-derived limits
    # were never reset and stayed in effect after the policy was gone.
    it "removes the max-length limit when the policy is deleted" do
      with_server do |server|
        vhost = server.vhosts["/"]
        session = persistent_session(server, "t")

        # Apply max-length=1 and confirm it limits the session.
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        vhost.add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        vhost.apply_policies
        session.policy.try(&.name).should eq "ml"
        session.details_tuple[:effective_policy_arguments].should contain("max-length")

        publish_messages(server, "t", 3)
        session.message_count.should eq 1

        # Delete the policy: the limit must be cleared.
        vhost.delete_policy("ml")
        vhost.apply_policies
        session.policy.should be_nil
        session.details_tuple[:effective_policy_arguments].should be_empty

        # The one retained message stays; new publishes are no longer capped.
        publish_messages(server, "t", 3)
        session.message_count.should eq 4
      end
    end

    it "handles concurrent policy updates, publishes, and session close safely" do
      with_server do |server|
        session = persistent_session(server, "t")
        defs1 = {"max-length" => JSON::Any.new(2_i64)} of String => JSON::Any
        defs2 = {"max-length" => JSON::Any.new(5_i64), "max-length-bytes" => JSON::Any.new(100_000_i64)} of String => JSON::Any
        policy1 = LavinMQ::Policy.new("ml", "/", Regex.new("^mqtt\\."), LavinMQ::Policy::Target::Queues, defs1, 10_i8)
        policy2 = LavinMQ::Policy.new("ml", "/", Regex.new("^mqtt\\."), LavinMQ::Policy::Target::Queues, defs2, 10_i8)
        done = Channel(Nil).new(3)

        spawn do
          100.times do |i|
            session.apply_policy(i.even? ? policy1 : policy2, nil)
          end
        ensure
          done.send(nil)
        end

        spawn do
          100.times do
            props = LavinMQ::AMQP::Properties.new(delivery_mode: 1u8)
            msg = LavinMQ::Message.new(RoughTime.unix_ms, LavinMQ::MQTT::EXCHANGE, "t", props, 4u64, IO::Memory.new("data"))
            session.publish(msg)
          end
        ensure
          done.send(nil)
        end

        spawn do
          100.times do
            ctx = session.@permission_context.get(:acquire)
            ctx.client_id.should eq "client_id"
          end
        ensure
          done.send(nil)
        end

        3.times { done.receive }
        session.close.should be_true
        # Calling after_policy_applied after close must not touch a closed store.
        session.after_policy_applied
      end
    end

    it "publishes limits atomically via immutable Limits snapshots" do
      with_server do |server|
        session = persistent_session(server, "t")
        session.@limits.get(:acquire).should be(LavinMQ::MQTT::Session::NO_LIMITS)

        defs1 = {"max-length" => JSON::Any.new(2_i64)} of String => JSON::Any
        policy1 = LavinMQ::Policy.new("ml", "/", Regex.new("^mqtt\\."), LavinMQ::Policy::Target::Queues, defs1, 10_i8)
        session.apply_policy(policy1, nil)
        first = session.@limits.get(:acquire)
        first.max_length.should eq 2_i64
        first.max_length_bytes.should be_nil

        defs2 = {"max-length" => JSON::Any.new(5_i64), "max-length-bytes" => JSON::Any.new(4096_i64)} of String => JSON::Any
        policy2 = LavinMQ::Policy.new("ml", "/", Regex.new("^mqtt\\."), LavinMQ::Policy::Target::Queues, defs2, 10_i8)
        session.apply_policy(policy2, nil)
        second = session.@limits.get(:acquire)
        second.should_not be(first)
        second.max_length.should eq 5_i64
        second.max_length_bytes.should eq 4096_i64
        # Previous snapshot remains unchanged for any concurrent reader.
        first.max_length.should eq 2_i64
        first.max_length_bytes.should be_nil

        session.clear_policy
        session.@limits.get(:acquire).should be(LavinMQ::MQTT::Session::NO_LIMITS)
      end
    end
  end

  # Create a persistent (clean_session: false) session subscribed to `topic` at
  # QoS 1, then disconnect so published messages queue in the store instead of
  # being delivered. Returns the session once its client is gone, so the deliver
  # loop can't drain the store from under the assertions.
  def self.persistent_session(server, topic)
    with_client_io(server) do |io|
      connect(io, clean_session: false)
      subscribe(io, topic_filters: mk_topic_filters({topic, 1u8}))
      disconnect(io)
    end
    session = server.vhosts["/"].session("mqtt.client_id")
    wait_for { session.consumer_count.zero? }
    session
  end

  # Publish `count` QoS 1 messages to `topic`; each publish blocks on its PubAck,
  # which the broker sends only after routing the message into the session store.
  def self.publish_messages(server, topic, count)
    with_client_io(server) do |pub_io|
      connect(pub_io, client_id: "publisher", clean_session: true)
      count.times { publish(pub_io, topic: topic, qos: 1u8) }
      disconnect(pub_io)
    end
  end
end
