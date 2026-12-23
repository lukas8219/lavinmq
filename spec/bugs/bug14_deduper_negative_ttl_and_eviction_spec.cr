require "../spec_helper"
require "../../src/lavinmq/deduplication"

describe LavinMQ::Deduplication do
  it "does not raise OverflowError when x-cache-ttl header is negative" do
    cache = LavinMQ::Deduplication::MemoryCache(AMQ::Protocol::Field).new(4_u32)
    deduper = LavinMQ::Deduplication::Deduper.new(cache)
    headers = AMQ::Protocol::Table.new({
      "x-deduplication-header" => "k1",
      "x-cache-ttl"            => -1_i32,
    })
    props = LavinMQ::AMQP::Properties.new(headers: headers)
    msg = LavinMQ::Message.new("ex", "rk", "body", props)

    deduper.add(msg)
  end

  it "does not evict an existing entry when re-inserting a key already in a full MemoryCache" do
    cache = LavinMQ::Deduplication::MemoryCache(String).new(2_u32)
    cache.insert("a")
    cache.insert("b")
    cache.insert("b")

    cache.contains?("a").should be_true
  end
end
