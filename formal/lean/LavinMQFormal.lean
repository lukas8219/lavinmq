import CrystalPrelude
import CrystalStd
import CrystalCSL
import CrystalStorage
import LavinMQFormal.Extracted

/-!
# LavinMQ Domain Proofs

Standalone Lean 4 proof workspace consuming `CrystalVerifier` as an external
Lake dependency (`subDir = "lean"`). Demonstrates how any Crystal repository
can keep domain-specific invariants under `formal/lean/` while reusing the
shared prelude, stdlib, concurrency (CSL), and crash-consistency libraries.
-/

namespace LavinMQFormal

open CrystalVerifier
open CrystalCSL
open CrystalStorage

/-- Overflow-safe Raft `next_index` computation: clamping `matchIdx` against
    `lastLogIdx` (strictly below `Int64::MAX`) guarantees `clamped + 1` succeeds
    without raising `OverflowError`. -/
def safeRaftNextIndex (matchIdx lastLogIdx : BitVec 64) : Except CrystalExn (BitVec 64) :=
  let clamped := if matchIdx.toInt > lastLogIdx.toInt then lastLogIdx else matchIdx
  addSignedChecked clamped 1

theorem safeRaftNextIndex_no_overflow
    (matchIdx lastLogIdx : BitVec 64)
    (hLast : lastLogIdx.toInt < signedMax 64) :
    ∃ r : BitVec 64, safeRaftNextIndex matchIdx lastLogIdx = .ok r ∧ r.toInt ≤ signedMax 64 := by
  have toInt_ofInt_eq : ∀ x : Int, signedMin 64 ≤ x → x ≤ signedMax 64 →
      (BitVec.ofInt 64 x).toInt = x := by
    intro x hlo hhi
    simp only [signedMin, signedMax] at hlo hhi
    rw [BitVec.toInt_ofInt]
    unfold Int.bmod
    have hmod : x % (2 ^ 64 : Nat) =
        if 0 ≤ x then x else x + (2 ^ 64 : Nat) := by
      split
      · exact Int.emod_eq_of_lt (by assumption) (by omega)
      · have h1 : x % (2 ^ 64 : Nat) = (x + (2 ^ 64 : Nat)) % (2 ^ 64 : Nat) := by
          simp [Int.add_emod]
        rw [h1]
        exact Int.emod_eq_of_lt (by omega) (by omega)
    rw [hmod]
    split <;> (dsimp only; split <;> omega)
  have toInt_ge_min : ∀ v : BitVec 64, signedMin 64 ≤ v.toInt := by
    intro v
    have hlt := v.isLt
    unfold BitVec.toInt signedMin
    split <;> omega
  unfold safeRaftNextIndex addSignedChecked checkedSigned
  by_cases hgt : matchIdx.toInt > lastLogIdx.toInt
  · simp only [hgt, ↓reduceIte]
    have hge : signedMin 64 ≤ lastLogIdx.toInt := toInt_ge_min lastLogIdx
    have hnot_lt : ¬ (lastLogIdx.toInt + 1 < signedMin 64) := by omega
    have hnot_gt : ¬ (lastLogIdx.toInt + 1 > signedMax 64) := by omega
    simp only [hnot_lt, hnot_gt, Bool.false_or, Bool.false_eq_true, ↓reduceIte]
    refine ⟨BitVec.ofInt 64 (lastLogIdx.toInt + 1), rfl, ?_⟩
    rw [toInt_ofInt_eq (lastLogIdx.toInt + 1) (by omega) (by omega)]
    omega
  · simp only [hgt, ↓reduceIte]
    have hge : signedMin 64 ≤ matchIdx.toInt := toInt_ge_min matchIdx
    have hnot_lt : ¬ (matchIdx.toInt + 1 < signedMin 64) := by omega
    have hnot_gt : ¬ (matchIdx.toInt + 1 > signedMax 64) := by omega
    simp only [hnot_lt, hnot_gt, Bool.false_or, Bool.false_eq_true, ↓reduceIte]
    refine ⟨BitVec.ofInt 64 (matchIdx.toInt + 1), rfl, ?_⟩
    rw [toInt_ofInt_eq (matchIdx.toInt + 1) (by omega) (by omega)]
    omega

theorem safeRaftNextIndex_no_overflow_nonvacuous :
    ∃ (_matchIdx lastLogIdx : BitVec 64), lastLogIdx.toInt < signedMax 64 := by
  refine ⟨BitVec.ofInt 64 100, BitVec.ofInt 64 50, ?_⟩
  decide

/-- LavinMQ consumer prefetch invariant reused directly from `CrystalCSL`:
    the packed single-CAS state machine preserves `hasCapacity = true ↔ unacked < prefetchCount`
    and rules out permanent consumer stalls. -/
theorem lavinmq_consumer_prefetch_never_stalls
    (prefetch : Nat) (s : PackedPrefetchState)
    (hReach : Reachable (fixedPrefetchSM prefetch) s) :
    (s.hasCapacity = true ↔ s.unacked < s.prefetchCount) ∧
    ¬ (s.hasCapacity = false ∧ s.unacked < s.prefetchCount) :=
  ⟨fixed_prefetch_preserves_inv prefetch s hReach,
   fixed_prefetch_no_stall prefetch s hReach⟩

theorem lavinmq_consumer_prefetch_never_stalls_nonvacuous :
    ∃ (prefetch : Nat) (s : PackedPrefetchState),
      Reachable (fixedPrefetchSM prefetch) s :=
  fixed_prefetch_preserves_inv_nonvacuous

/-- LavinMQ append-log recovery idempotence reused directly from `CrystalStorage`. -/
theorem lavinmq_storage_recovery_idempotent (d : DiskState) :
    recover (recover d) = recover d :=
  recover_idempotent d

/-- LavinMQ framed append-log crash durability: any partial unsynced tail written
    after committed entries is discarded cleanly on recovery. -/
theorem lavinmq_storage_drops_partial_tail
    (entries : List (List UInt8)) (next : List UInt8) (k : Nat)
    (hEntries : AllValidEntries entries)
    (hNext : ValidEntry next)
    (hk : k < (encodeFrame next).length) :
    let partialTail := (encodeFrame next).take k
    recoverBytes (encodeLog entries ++ partialTail) = encodeLog entries :=
  (partial_unsynced_tail_discarded_cleanly entries next k hEntries hNext hk).2

theorem lavinmq_storage_drops_partial_tail_nonvacuous :
    ∃ (entries : List (List UInt8)) (next : List UInt8) (k : Nat),
      AllValidEntries entries ∧ ValidEntry next ∧ k < (encodeFrame next).length :=
  partial_unsynced_tail_discarded_cleanly_nonvacuous

/-! ## P5b: Theorems over Auto-Emitted Pure Crystal Functions (`LavinMQFormal.Extracted`) -/

open LavinMQFormal.Extracted in
theorem segmentPosition_cmp_refl (a : LavinMQ_SegmentPosition) :
    LavinMQ_SegmentPosition_cmp a a = 0 := by
  simp [LavinMQ_SegmentPosition_cmp, CrystalVerifier.rawSpaceshipInt]

open LavinMQFormal.Extracted in
theorem segmentPosition_cmp_antisym (a b : LavinMQ_SegmentPosition) :
    LavinMQ_SegmentPosition_cmp a b = -(LavinMQ_SegmentPosition_cmp b a) := by
  simp only [LavinMQ_SegmentPosition_cmp, CrystalVerifier.rawSpaceshipInt, Int.ofNat_eq_coe,
    Int.ofNat_lt, gt_iff_lt, beq_iff_eq]
  split <;> split <;> simp_all <;> split <;> split <;> omega

open LavinMQFormal.Extracted in
theorem segmentPosition_cmp_ignores_priority
    (a b : LavinMQ_SegmentPosition) (p1 p2 : BitVec 8) :
    LavinMQ_SegmentPosition_cmp { a with priority := p1 } { b with priority := p2 } =
      LavinMQ_SegmentPosition_cmp a b := by
  rfl

open LavinMQFormal.Extracted in
theorem outboundPacketState_in_window_disjoint_resend
    (s : LavinMQ_MQTT_OutboundPacketIds_State) :
    ¬ (LavinMQ_MQTT_OutboundPacketIds_State_in_window? s = true ∧
       LavinMQ_MQTT_OutboundPacketIds_State_resend? s = true) := by
  cases s <;> decide

end LavinMQFormal
