require "../spec_helper"

describe LavinMQ::AMQP::ConsistentHashExchange do
  it "retains all ring points of a remaining higher-weight binding when a lower-weight binding is unbound" do
    suffix = Random::Secure.hex(6)
    x_name = "chash-#{suffix}"
    q_name = "q1-#{suffix}"

    with_amqp_server do |s|
      with_channel(s) do |ch|
        x_args = AMQP::Client::Arguments.new({"x-algorithm" => "ring"})
        x = ch.exchange(x_name, "x-consistent-hash", args: x_args)
        q = ch.queue(q_name)

        q.bind(x.name, "3")
        q.bind(x.name, "5")

        exchange = s.vhosts["/"].exchange(x_name).as(LavinMQ::AMQP::ConsistentHashExchange)
        hasher = exchange.@hasher.as(RingConsistentHasher(LavinMQ::AMQP::Destination))

        exchange.binding_count.should eq 2
        hasher.@ring.size.should eq 5

        q.unbind(x.name, "3")

        # The "5" binding is still active, so all 5 virtual nodes ("#{q_name}.0".."#{q_name}.4")
        # must remain on the ring. On unpatched main, unbinding "3" calls remove(q_name, 3),
        # deleting virtual nodes 0, 1, and 2 and leaving only 2 points on the ring.
        exchange.binding_count.should eq 1
        hasher.@ring.size.should eq 5
        5.times do |i|
          hasher.@ring.has_key?(Digest::CRC32.checksum("#{q_name}.#{i}")).should be_true
        end
      end
    end
  end
end
