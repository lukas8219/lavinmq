require "./spec_helper"
require "../src/lavinmq/federation/upstream"
require "../src/lavinmq/federation/upstream_store"

class LavinMQ::Federation::Upstream::ExchangeLink
  def test_update_bound_from?(args : ::AMQP::Client::Arguments?)
    update_bound_from?(args)
  end
end

describe LavinMQ::Federation do
  describe "ExchangeLink" do
    it "does not ack skipped messages in no-ack mode when max-hops is reached" do
      with_amqp_server do |s|
        upstream_vhost = s.vhosts.create("upstream")
        downstream_vhost = s.vhosts.create("downstream")
        upstream = LavinMQ::Federation::Upstream.new(
          downstream_vhost, "noack-max-hops",
          "#{s.amqp_server.url}/upstream", exchange: "up_ex",
          ack_mode: LavinMQ::Federation::AckMode::NoAck, max_hops: 1_i64,
          reconnect_delay: 1.second
        )
        downstream_vhost.upstreams.add(upstream)
        downstream_vhost.declare_exchange("down_ex", "direct", false, false)
        downstream_vhost.declare_queue("down_q", false, false)
        downstream_ex = downstream_vhost.exchange("down_ex")
        downstream_q = downstream_vhost.queue("down_q")
        downstream_ex.bind(downstream_q, "rk")
        upstream_vhost.declare_exchange("up_ex", "direct", false, false)
        upstream_ex = upstream_vhost.exchange("up_ex")

        link = upstream.link(downstream_ex)
        wait_for { link.state.running? }
        upstream_q_name = upstream.upstream_queue_name(downstream_ex)
        wait_for { upstream_ex.bindings_details.any? { |b| b.routing_key == "rk" } }

        # Count channel openings on the upstream broker: a bad basic.ack on a
        # no-ack consumer closes the channel with 406 and forces a reconnect.
        initial_ch_count = upstream_vhost.connections.sum(&.channels.size)

        headers_over_limit = AMQ::Protocol::Table.new({
          "x-received-from" => [AMQ::Protocol::Table.new({"uri" => "amqp://other", "exchange" => "prev"})] of AMQ::Protocol::Field,
        })
        props = AMQP::Client::Properties.new(headers: headers_over_limit)
        AMQP::Client.start("#{s.amqp_server.url}/upstream") do |uconn|
          uch = uconn.channel
          uch.basic_publish("skip-me", "up_ex", "rk", props: props)
          uch.basic_publish("forward-me", "up_ex", "rk")
        end

        # The valid message published immediately after must still arrive on
        # the same channel without a reconnect loop tearing the link down.
        wait_for(5.seconds) { downstream_q.message_count == 1 }

        downstream_q.basic_get(true) do |env|
          String.new(env.message.body).should eq "forward-me"
        end
        link.state.running?.should be_true
        link.error.should be_nil
        upstream_vhost.queue_exists?(upstream_q_name).should be_true
        upstream_vhost.connections.sum(&.channels.size).should eq initial_ch_count
      end
    end

    it "stops forwarding bindings when x-bound-from hops is zero or negative" do
      with_amqp_server do |s|
        upstream_vhost = s.vhosts.create("upstream")
        downstream_vhost = s.vhosts.create("downstream")
        upstream = LavinMQ::Federation::Upstream.new(
          downstream_vhost, "bound-hops",
          "#{s.amqp_server.url}/upstream", exchange: "up_ex", max_hops: 2_i64
        )
        downstream_vhost.declare_exchange("down_ex", "direct", false, false)
        downstream_ex = downstream_vhost.exchange("down_ex")
        link = LavinMQ::Federation::Upstream::ExchangeLink.new(
          upstream, downstream_ex, "fed_q", "up_ex"
        )

        zero_hops_args = AMQP::Client::Arguments.new({
          "x-bound-from" => [
            AMQP::Client::Arguments.new({"vhost" => "a", "exchange" => "ex_a", "hops" => 0_i64}),
          ] of AMQ::Protocol::Field,
        })
        updated, _ = link.test_update_bound_from?(zero_hops_args)
        updated.should be_false

        neg_hops_args = AMQP::Client::Arguments.new({
          "x-bound-from" => [
            AMQP::Client::Arguments.new({"vhost" => "a", "exchange" => "ex_a", "hops" => -3_i64}),
          ] of AMQ::Protocol::Field,
        })
        updated_neg, _ = link.test_update_bound_from?(neg_hops_args)
        updated_neg.should be_false
      ensure
        _ = upstream_vhost
      end
    end
  end

  describe "QueueLink" do
    it "does not reject messages in no-ack mode when downstream has no consumers" do
      with_amqp_server do |s|
        upstream_vhost = s.vhosts.create("upstream")
        downstream_vhost = s.vhosts.create("downstream")
        upstream_vhost.declare_queue("q", false, false)
        downstream_vhost.declare_queue("q", false, false, AMQ::Protocol::Table.new({
          "x-max-length-bytes" => 1_i64,
          "x-overflow"         => "reject-publish",
        }))
        upstream_q = upstream_vhost.queue("q")
        downstream_q = downstream_vhost.queue("q")

        upstream = LavinMQ::Federation::Upstream.new(
          downstream_vhost, "qlink-noack",
          "#{s.amqp_server.url}/upstream", queue: "q",
          ack_mode: LavinMQ::Federation::AckMode::NoAck,
          reconnect_delay: 1.second
        )
        downstream_vhost.upstreams.add(upstream)
        link = upstream.link(downstream_q)
        wait_for { link.state.running? }

        AMQP::Client.start("#{s.amqp_server.url}/downstream") do |dconn|
          dch = dconn.channel
          dch.queue("q", passive: true).subscribe(no_ack: true) { }
          wait_for { upstream_q.consumer_count == 1 }
          AMQP::Client.start("#{s.amqp_server.url}/upstream") do |uconn|
            uconn.channel.basic_publish("too-large-payload", "", "q")
          end
          # Wait until QueueLink unsubscribes on refusal (meaning the reject branch ran)
          wait_for(5.seconds) { upstream_q.consumer_count == 0 }
          sleep 100.milliseconds
        end

        # Without the no-ack guard, QueueLink sends basic.reject on an auto-acked
        # delivery tag, triggering AMQP 406 and setting link.error / tearing down.
        link.error.should be_nil
      end
    end
  end

  describe "Upstream" do
    it "uses configured consumer-tag and falls back to default when nil or empty" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        u_default = LavinMQ::Federation::Upstream.new(vhost, "my-up", "amqp://localhost")
        u_default.consumer_tag.should eq "federation-link-my-up"

        u_empty = LavinMQ::Federation::Upstream.new(vhost, "my-up", "amqp://localhost", consumer_tag: "")
        u_empty.consumer_tag.should eq "federation-link-my-up"

        u_custom = LavinMQ::Federation::Upstream.new(vhost, "my-up", "amqp://localhost", consumer_tag: "custom-tag")
        u_custom.consumer_tag.should eq "custom-tag"

        store = vhost.upstreams
        created = store.create_upstream("param-up", JSON.parse(%({"uri": "amqp://localhost", "consumer-tag": "from-param"})))
        created.consumer_tag.should eq "from-param"

        created_empty = store.create_upstream("empty-up", JSON.parse(%({"uri": "amqp://localhost", "consumer-tag": ""})))
        created_empty.consumer_tag.should eq "federation-link-empty-up"
      end
    end

    it "handles concurrent link, unlink, links, and store operations across 4 OS threads" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        store = vhost.upstreams
        exchanges = Array.new(8) do |i|
          vhost.declare_exchange("fed_mt_ex_#{i}", "direct", false, false)
          vhost.exchange("fed_mt_ex_#{i}")
        end
        queues = Array.new(8) do |i|
          vhost.declare_queue("fed_mt_q_#{i}", false, false)
          vhost.queue("fed_mt_q_#{i}")
        end

        closed_port = unused_port
        uri = "amqp://127.0.0.1:#{closed_port}/"
        store.create_upstream("mt_up_0", JSON.parse(%({"uri": "#{uri}", "reconnect-delay": 60})))
        store.create_upstream_set("mt_set_0", JSON.parse(%([{"upstream": "mt_up_0", "prefetch-count": 50}])))

        done = Channel(Nil).new
        workers = 6
        iterations = 150

        # Worker 1 & 2: create/replace/delete upstreams and sets
        2.times do |w|
          spawn do
            iterations.times do |i|
              name = "mt_up_#{(i + w) % 4}"
              if i % 3 == 0
                store.create_upstream(name, JSON.parse(%({"uri": "#{uri}", "reconnect-delay": 60})))
              elsif i % 3 == 1
                u = LavinMQ::Federation::Upstream.new(vhost, name, uri, reconnect_delay: 60.seconds)
                store.add(u)
              else
                store.delete_upstream(name)
              end
              if i % 4 == 0
                store.create_upstream_set("mt_set_0", JSON.parse(%([{"upstream": "#{name}", "prefetch-count": #{10 + i % 100}}])))
              end
              Fiber.yield
            end
          ensure
            done.send nil
          end
        end

        # Worker 3: HTTP-style iteration via each & links + get_set?
        spawn do
          iterations.times do
            store.each do |u|
              u.links.size
            end
            store.get_set?("all").try &.each(&.links.size)
            store.get_set?("mt_set_0").try &.each(&.name)
            Fiber.yield
          end
        ensure
          done.send nil
        end

        # Worker 4: AMQP-style bind/unbind notifications
        spawn do
          binding_key = LavinMQ::AMQP::BindingKey.new("rk", nil)
          binding = LavinMQ::AMQP::BindingDetails.new(exchanges[0].name, vhost.name, binding_key, queues[0])
          iterations.times do |i|
            ex = exchanges[i % exchanges.size]
            store.exchange_bound(ex, binding)
            store.exchange_unbound(ex, binding)
            Fiber.yield
          end
        ensure
          done.send nil
        end

        # Worker 5 & 6: reconcile/link/unlink/stop_link
        2.times do |w|
          spawn do
            iterations.times do |i|
              idx = (i + w) % exchanges.size
              if i.even?
                store.reconcile_link(exchanges[idx], "mt_up_#{idx % 4}", nil)
                store.reconcile_link(queues[idx], nil, "mt_set_0")
              else
                store.stop_link(exchanges[idx])
                store.stop_link(queues[idx])
              end
              Fiber.yield
            end
          ensure
            done.send nil
          end
        end

        workers.times { done.receive }
        store.stop_all(2.seconds)
      end
    end
  end
end
