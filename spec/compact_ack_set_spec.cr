require "./spec_helper"

describe LavinMQ::CompactAckSet do
  it "coalesces FIFO contiguous ranges in O(1) to a single interval" do
    set = LavinMQ::CompactAckSet.new
    set.add(4_u32, 104_u32).should be_true
    set.add(104_u32, 204_u32).should be_true
    set.add(204_u32, 304_u32).should be_true

    set.intervals.size.should eq 1
    set.intervals[0].should eq LavinMQ::AckInterval.new(4_u32, 304_u32, 3_u32)
    set.total_count.should eq 3_u32
    set.total_bytes.should eq 300_u32
    set.includes?(4_u32).should be_true
    set.includes?(104_u32).should be_true
    set.includes?(304_u32).should be_false
  end

  it "inserts out-of-order holes, performs 3-way merges, and ignores idempotent replays" do
    set = LavinMQ::CompactAckSet.new
    set.add(4_u32, 54_u32).should be_true
    set.add(154_u32, 204_u32).should be_true
    set.add(104_u32, 154_u32).should be_true # merges with right -> [104, 204)
    set.intervals.size.should eq 2
    set.intervals[0].should eq LavinMQ::AckInterval.new(4_u32, 54_u32, 1_u32)
    set.intervals[1].should eq LavinMQ::AckInterval.new(104_u32, 204_u32, 2_u32)

    # 3-way bridge [54, 104) merges both sides into [4, 204)
    set.add(54_u32, 104_u32).should be_true
    set.intervals.size.should eq 1
    set.intervals[0].should eq LavinMQ::AckInterval.new(4_u32, 204_u32, 4_u32)
    set.total_count.should eq 4_u32
    set.total_bytes.should eq 200_u32

    # Idempotent duplicate replay must return false and not alter counts
    set.add(54_u32, 104_u32).should be_false
    set.add(4_u32, 54_u32).should be_false
    set.total_count.should eq 4_u32
    set.total_bytes.should eq 200_u32
  end

  it "prunes intervals past data_end including boundary clipping via apply_prune" do
    set = LavinMQ::CompactAckSet.new
    set.add(4_u32, 104_u32, 2_u32)
    set.add(200_u32, 400_u32, 4_u32)
    set.apply_prune(250_u32, 200_u32, 250_u32, 1_u32)
    set.intervals.should eq [
      LavinMQ::AckInterval.new(4_u32, 104_u32, 2_u32),
      LavinMQ::AckInterval.new(200_u32, 250_u32, 1_u32),
    ]
    set.total_count.should eq 3_u32
    set.total_bytes.should eq 150_u32
  end
end
