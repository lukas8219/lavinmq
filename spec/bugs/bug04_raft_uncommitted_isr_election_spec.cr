require "../spec_helper"
require "../../src/lavinmq/clustering/raft/core"

private alias Raft = LavinMQ::Clustering::Raft

private class UncommittedIsrCluster
  ELECTION  = 100.milliseconds
  HEARTBEAT = 20.milliseconds

  getter now : Time::Instant = Time.instant
  getter cores = Hash(Int32, Raft::Core).new
  getter dropped = Set(Int32).new
  @inflight = Deque(Tuple(Int32, Raft::Message)).new

  def initialize(ids : Range(Int32, Int32), initial_isr : Set(Int32), seed = 1)
    addresses = ids.to_h { |id| {id, "n#{id}"} }
    membership = Raft::Membership.new(ids.to_set, addresses)
    ids.each do |id|
      snapshot = Raft::Snapshot.new(1_i64, 0_i64, initial_isr, membership)
      state = Raft::HardState.new(0_i64, nil, snapshot, [] of Raft::Entry, id)
      @cores[id] = Raft::Core.new(id, "n#{id}", "tcp://n#{id}:5679",
        ELECTION, HEARTBEAT, @now, state, Random.new(seed + id - 1))
    end
    ids.each do |id|
      ids.each do |other|
        next if id == other
        @cores[id].connected(other, "n#{other}", @now)
      end
    end
  end

  def [](id : Int32) : Raft::Core
    @cores[id]
  end

  def collect_outboxes
    @cores.each_value do |c|
      next if @dropped.includes?(c.id)
      c.persisted if c.dirty?
      c.take_outbox.each { |m| @inflight << m }
    end
  end

  def clear_inflight
    @inflight.clear
  end

  def pump(only_to : Set(Int32)? = nil)
    loop do
      collect_outboxes
      break if @inflight.empty?
      while item = @inflight.shift?
        to, msg = item
        next if @dropped.includes?(to) || @dropped.includes?(msg.from)
        next if only_to && !only_to.includes?(to)
        @cores[to]?.try &.step(msg, @now)
      end
    end
  end

  def tick_only(id : Int32, span : Time::Span)
    @now += span
    @cores[id].tick(@now)
    pump
  end

  def advance(span : Time::Span, step = 5.milliseconds)
    (span / step).to_i.times do
      @now += step
      @cores.each_value { |c| c.tick(@now) unless @dropped.includes?(c.id) }
      pump
    end
  end
end

describe Raft::Core, "uncommitted ISR election" do
  it "does not elect a node that is only in an uncommitted ISR entry" do
    sim = UncommittedIsrCluster.new(1..5, initial_isr: Set{1, 2})

    # Node 1 legitimately wins term 1 from committed ISR {1, 2} and commits its no-op.
    sim.tick_only(1, UncommittedIsrCluster::ELECTION * 2)
    node1 = sim[1]
    node3 = sim[3]
    node4 = sim[4]
    node5 = sim[5]

    node1.role.leader?.should be_true
    node1.term.should eq 1
    node1.serving_leader?.should be_true
    (1..5).each { |id| sim[id].committed_isr.should eq Set{1, 2} }

    # Leader 1 proposes ISR {1, 3}, but AppendEntries is delivered ONLY to Node 3.
    index = node1.propose(Set{1, 3}, sim.now).should_not be_nil
    sim.pump(only_to: Set{1, 3})
    sim.clear_inflight

    # Entry 3 is uncommitted everywhere; committed_isr remains {1, 2} on all voters.
    node1.commit_index.should be < index
    (1..5).each { |id| sim[id].committed_isr.should eq Set{1, 2} }
    node3.latest_isr.should eq Set{1, 3}
    node4.latest_isr.should eq Set{1, 2}
    node5.latest_isr.should eq Set{1, 2}
    node3.last_index.should be > node4.last_index
    node3.last_index.should be > node5.last_index

    # Partition {1, 2} and advance past Node 3's election timeout delivering only among {3, 4, 5}.
    sim.dropped << 1 << 2
    deadline = sim.now + UncommittedIsrCluster::ELECTION * 3
    while sim.now < deadline && !node3.role.leader?
      sim.advance(5.milliseconds)
    end

    # Node 3 is NOT in committed_isr {1, 2} and must never win election via
    # uncommitted latest_isr + log_ahead? vouching from {4, 5}.
    node3.role.leader?.should be_false
  end
end
