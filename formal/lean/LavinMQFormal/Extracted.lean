import CrystalPrelude

open CrystalVerifier

namespace LavinMQFormal.Extracted

inductive LavinMQ_MQTT_OutboundPacketIds_State where
  | AwaitingPubAck
  | AwaitingPubRec
  | PendingDelete
  | AwaitingPubComp
  | ResendQos1
  | ResendQos2
  | UnknownPubRec
  deriving DecidableEq, Repr

def LavinMQ_MQTT_OutboundPacketIds_State_awaiting_pub_ack? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .AwaitingPubAck => true
  | _ => false

def LavinMQ_MQTT_OutboundPacketIds_State_awaiting_pub_rec? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .AwaitingPubRec => true
  | _ => false

def LavinMQ_MQTT_OutboundPacketIds_State_pending_delete? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .PendingDelete => true
  | _ => false

def LavinMQ_MQTT_OutboundPacketIds_State_awaiting_pub_comp? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .AwaitingPubComp => true
  | _ => false

def LavinMQ_MQTT_OutboundPacketIds_State_resend_qos1? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .ResendQos1 => true
  | _ => false

def LavinMQ_MQTT_OutboundPacketIds_State_resend_qos2? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .ResendQos2 => true
  | _ => false

def LavinMQ_MQTT_OutboundPacketIds_State_unknown_pub_rec? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  match self with
  | .UnknownPubRec => true
  | _ => false

structure LavinMQ_SegmentPosition where
  bytesize : BitVec 32
  delay : BitVec 32
  has_dlx : Bool
  position : BitVec 32
  priority : BitVec 8
  segment : BitVec 32
  deriving DecidableEq, Repr

def LavinMQ_MQTT_OutboundPacketIds_State_in_window? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  ((((LavinMQ_MQTT_OutboundPacketIds_State_awaiting_pub_ack? self) || (LavinMQ_MQTT_OutboundPacketIds_State_awaiting_pub_rec? self)) || (LavinMQ_MQTT_OutboundPacketIds_State_pending_delete? self)) || (LavinMQ_MQTT_OutboundPacketIds_State_awaiting_pub_comp? self))

def LavinMQ_MQTT_OutboundPacketIds_State_resend? (self : LavinMQ_MQTT_OutboundPacketIds_State) : Bool :=
  ((LavinMQ_MQTT_OutboundPacketIds_State_resend_qos1? self) || (LavinMQ_MQTT_OutboundPacketIds_State_resend_qos2? self))

def LavinMQ_SegmentPosition_bytesize (self : LavinMQ_SegmentPosition) : BitVec 32 :=
  (self.bytesize)

def LavinMQ_SegmentPosition_delay (self : LavinMQ_SegmentPosition) : BitVec 32 :=
  (self.delay)

def LavinMQ_SegmentPosition_has_dlx? (self : LavinMQ_SegmentPosition) : Bool :=
  (self.has_dlx)

def LavinMQ_SegmentPosition_position (self : LavinMQ_SegmentPosition) : BitVec 32 :=
  (self.position)

def LavinMQ_SegmentPosition_priority (self : LavinMQ_SegmentPosition) : BitVec 8 :=
  (self.priority)

def LavinMQ_SegmentPosition_segment (self : LavinMQ_SegmentPosition) : BitVec 32 :=
  (self.segment)

def LavinMQ_SegmentPosition_cmp (self : LavinMQ_SegmentPosition) (other : LavinMQ_SegmentPosition) : Int :=
  let r := (CrystalVerifier.rawSpaceshipInt (Int.ofNat (self.segment).toNat) (Int.ofNat (other.segment).toNat))
  if (r == 0) then
    (CrystalVerifier.rawSpaceshipInt (Int.ofNat (self.position).toNat) (Int.ofNat (other.position).toNat))
  else
    r

-- skipped LavinMQ::MQTT::OutboundPacketIds::State#awaiting_pub_ack?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#awaiting_pub_comp?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#awaiting_pub_rec?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#pending_delete?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#resend_qos1?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#resend_qos2?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#unknown_pub_rec?: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State#value: unsupported expr kind 'unsupported'
-- skipped LavinMQ::MQTT::OutboundPacketIds::State.new: unsupported expr kind 'unsupported'
-- skipped LavinMQ::SegmentPosition#==: unsupported expr kind 'unsupported'
-- skipped LavinMQ::SegmentPosition#hash: unsupported parameter type Unknown (param hasher)
-- skipped LavinMQ::SegmentPosition#initialize: constructor initialize is skipped
-- skipped LavinMQ::SegmentPosition#to_s: unsupported parameter type IO (param io)
-- skipped LavinMQ::SegmentPosition.allocate: unsupported expr kind 'unsupported'
-- skipped LavinMQ::SegmentPosition.make: unsupported parameter type Unknown (param msg)
-- skipped LavinMQ::SegmentPosition.new: calls skipped function LavinMQ::SegmentPosition.allocate

end LavinMQFormal.Extracted
