# Formal Verification Setup for LavinMQ

This branch demonstrates how to plumb [`crystal-verifier`](https://github.com/lukas8219/crystal-verifier) (pinned at `663a69be6a31775b24f0c5f4db7035d2c6cc8042`) into a real Crystal repository without modifying any file under `src/` or `spec/`, and without paid CI.

## Layout

- `formal/verifier.toml` — repository-specific manifest:
  - `shared_roots`: `LavinMQ::Server`, `LavinMQ::VHost`, `LavinMQ::DefinitionsStore`, `LavinMQ::MQTT::Broker`
    (Using fully qualified roots avoids false positives on unrelated `*::Server` classes such as `HTTP::Server`, reducing initial baseline findings from 279 to 264.)
  - `[guarded_by]`: lock annotations for shared mutable fields across `Queue`, `Channel`, `Consumer`, `Client`, and `VHost`.
  - `[invariants]`: consumer prefetch and channel unacked invariants.
  - `[slices]`: scoped proof slices tracked by `drift.lock`:
    - `m1_core` (`RingConsistentHasher`, `LavinMQ::MQTT::PacketIdLog`, `LavinMQ::AMQP::TopicExchange`, `LavinMQ::AMQP::TopicBindingKey`)
    - `prefetch` (`LavinMQ::AMQP::Consumer`, `LavinMQ::AMQP::Channel`)
    - `pure_models` (`LavinMQ::SegmentPosition`, `LavinMQ::MQTT::OutboundPacketIds::State`)
    - `raft` (`LavinMQ::Clustering::Raft*`)
    - `storage` (`LavinMQ::MessageStore`, `MFile`, `LavinMQ::Clustering::Replication::Follower`)
- `formal/mt_baseline.json` — line-number-resilient multiset baseline ratchet (214 entries across 493 types and 5,319 functions after P6 callee-locked yield propagation, Atomic COW snapshot immutability, and loop-return CFG).
- `formal/drift.lock` — SHA-256 AST drift hashes per verified slice (computed in a single closed-world semantic pass).
- `formal/lean/` — standalone Lean 4 project (`LavinMQFormal`) requiring `CrystalVerifier` via `subDir = "lean"`:
  - `LavinMQFormal/Extracted.lean` — auto-emitted from Crystal source via `crystal-verifier emit-lean --slice pure_models` (zero manual edits)
  - `safeRaftNextIndex_no_overflow` (+ `_nonvacuous`)
  - `lavinmq_consumer_prefetch_never_stalls` (+ `_nonvacuous`, reusing `CrystalCSL`)
  - `lavinmq_storage_recovery_idempotent` (reusing `CrystalStorage`)
  - `lavinmq_storage_drops_partial_tail` (+ `_nonvacuous`, reusing `CrystalStorage`)
  - `segmentPosition_cmp_refl`, `segmentPosition_cmp_antisym`, `segmentPosition_cmp_ignores_priority` (over auto-emitted `LavinMQ_SegmentPosition_cmp`)
  - `outboundPacketState_in_window_disjoint_resend` (over auto-emitted `LavinMQ_MQTT_OutboundPacketIds_State_in_window?` / `resend?`)
- `formal/verify.sh` — local verification entry point (runs fast sweep ratchet + drift lock check; rebuilds and audits `formal/lean/` only on drift exit code `2` or `--force-lean`).

## Local Setup

Install the optional `pre-push` hook so checks run locally with zero CI cost:

```bash
ln -sf ../../formal/verify.sh .git/hooks/pre-push
```

Override binary paths if needed:

```bash
export CRYSTAL_VERIFIER=/path/to/crystal-verifier/bin/crystal-verifier
export AUDIT_AXIOMS_SCRIPT=/path/to/crystal-verifier/scripts/audit_axioms.sh
```

## Day-to-Day Commands

```bash
# Fast path (sweep ratchet + slice drift check; skips Lean when clean)
./formal/verify.sh

# Limit ratchet failures to files touched vs main
./formal/verify.sh --git-diff main

# Force full Lean build + lean4checker + axiom whitelist + non-vacuity audit
./formal/verify.sh --force-lean

# Re-baseline after resolving findings (or intentionally accepting changes)
crystal-verifier sweep -m formal/verifier.toml --update-baseline \
  --crystal-path "lib:$(crystal env CRYSTAL_PATH)"

# Update slice drift hashes after updating and auditing proofs
crystal-verifier drift -m formal/verifier.toml --update \
  --crystal-path "lib:$(crystal env CRYSTAL_PATH)"

# Regenerate Lean 4 definitions directly from pure Crystal source
crystal-verifier emit-lean -m formal/verifier.toml --slice pure_models \
  --namespace LavinMQFormal.Extracted \
  --crystal-path "lib:$(crystal env CRYSTAL_PATH)" \
  -o formal/lean/LavinMQFormal/Extracted.lean
```

## Recorded Outputs (against `main` @ `22e14a3b`)

### `./formal/verify.sh` (fast path)

```text
[verify] Running static sweep ratchet ...
Baseline ratchet PASS: 0 new findings (unchanged=264, resolved=0, filtered=0)
Swept 493 types, 5319 functions -> 264 diagnostics {"MT002_COLLECTION_RACE" => 157, "MT001_MULTIWORD_TEARING" => 69, "MT007_UNGUARDED_FIELD_ACCESS" => 38}
[verify] Checking verified-slice drift lock ...
Drift check PASS: 4 slice(s) clean ["m1_core", "prefetch", "raft", "storage"]
[verify] Drift lock clean; skipping Lean rebuild (use --force-lean to override).
```

### `./formal/verify.sh --force-lean` (full path)

```text
[verify] Running static sweep ratchet ...
Baseline ratchet PASS: 0 new findings (unchanged=264, resolved=0, filtered=0)
Swept 493 types, 5319 functions -> 264 diagnostics {"MT002_COLLECTION_RACE" => 157, "MT001_MULTIWORD_TEARING" => 69, "MT007_UNGUARDED_FIELD_ACCESS" => 38}
[verify] Checking verified-slice drift lock ...
Drift check PASS: 4 slice(s) clean ["m1_core", "prefetch", "raft", "storage"]
[verify] --force-lean set; rebuilding and auditing formal/lean ...
Build completed successfully.
[audit] Building Lean workspace in /home/antigravity/lukas8219/lavinmq/formal/lean ...
Build completed successfully.
[audit] Running syntactic TCB / forbidden-construct scan ...
[audit] Running lean4checker --fresh over built modules ...
[audit] Checking #print axioms whitelist {propext, Quot.sound, Classical.choice} ...
[audit] Checking Non-Vacuity Witnesses (*_nonvacuous) for conditional theorems ...
[audit] PASS: lean4checker --fresh, strict axiom whitelist, AST scan, and non-vacuity witnesses all succeeded (1 module(s)).
```

### Slice Drift Lock Summary (`formal/drift.lock`)

| Slice | Hash Prefix | Types | Functions |
| --- | --- | ---: | ---: |
| `m1_core` | `d6c60319511d` | 11 | 73 |
| `prefetch` | `e4b4537ffb77` | 9 | 172 |
| `pure_models` | `4ab8d71410a1` | 2 | 25 |
| `raft` | `1f86bcc7cdf6` | 43 | 535 |
| `storage` | `830721875ce4` | 13 | 203 |

## Precision Evolution

| Step | `crystal-verifier` | Total | `MT000` | `MT001` | `MT002` | `MT006` | `MT007` | `MT008` | Delta vs Previous |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| P0 (baseline) | `29c1bef` | 264 | 0 | 69 | 157 | 0 | 38 | — | — |
| P1 (`ImmutabilityAnalyzer`) | `2ede32e` | 225 | 0 | 34 | 153 | 0 | 38 | — | -39 (-35 `MT001`, -4 `MT002`, 0 `MT007`) |
| P2 (`LockPropagation`) | `0fb16d5` | 219 | 0 | 33 | 151 | 0 | 35 | — | -6 (-1 `MT001`, -2 `MT002`, -3 `MT007`) |
| P3 (`ConfinementAnalyzer`) | `104c33b` | 203 | 0 | 33 | 135 | 0 | 35 | 0 | -16 (0 `MT001`, -16 `MT002`, 0 `MT007`, 0 `MT008`) |
| P4 (`MhpAnalyzer`) | `22df362` | 200 | 0 | 30 | 135 | 0 | 35 | 0 | -3 (-3 `MT001`, 0 `MT002`, 0 `MT007`, 0 `MT008`) |
| P5a (General Block Lowering) | `b784394` | 291 | 9 | 32 | 187 | 1 | 62 | 0 | +91 (+9 `MT000`, +2 `MT001`, +52 `MT002`, +1 `MT006`, +27 `MT007`, 0 `MT008`) |
| P5b (`emit-lean` Pure Emission) | `2e9a0e7` | 291 | 9 | 32 | 187 | 1 | 62 | 0 | 0 (2 auto-emitted types, 9 funcs, 4 new Lean theorems, 5/5 drift slices) |
| Manifest fix (`@unack_lock`) | `2e9a0e7` | 283 | 9 | 32 | 187 | 1 | 54 | 0 | -8 (-8 `MT007` on `Channel#@unacked`) |
| P6 (Yield Locks, Atomic COW, Loop-Return CFG) | `663a69b` | 214 | 2 | 22 | 156 | 1 | 33 | 0 | -69 (-7 `MT000`, -10 `MT001`, -31 `MT002`, -21 `MT007`) |

**Cumulative P0 -> P4 (prior incomplete lowering):** `264 -> 200` (**-64 findings, -24.2%**).
**Cumulative P0 -> P5b + `@unack_lock` fix:** `264 -> 283` (**+19 findings**; previously hidden block/rescue/expression-position code now audited accurately, with the `@unacked_lock` typo fixed).
**Cumulative P0 -> P6:** `264 -> 214` (**-50 findings, -18.9%**; **-69 findings / -24.4% vs P5b+fix** despite full block/rescue/expression-position lowering).

### P1: Write-Once-in-Initialize & Read-Only-After-Init (`2ede32e`)

- **35 `MT001_MULTIWORD_TEARING` eliminated** (69 -> 34): fields on initialized types never written outside `initialize`, including `LavinMQ::Config` timeouts/URLs/buffer sizes, `LavinMQ::ConnectionInfo` addresses, `LavinMQ::Envelope`/`BytesMessage` fields, `LavinMQ::IPMatcher` masks/networks, `LavinMQ::Shovel::Runner` delays, `LavinMQ::UnackedMessage#@delivered_at`, `LavinMQ::MQTT::Client`/`Session` fields, and `@log` fields across brokers/clients/queues/stores.
- **4 `MT002_COLLECTION_RACE` eliminated** (157 -> 153): `LavinMQ::MQTT::PacketIdLog#@publish_sent` (`each`, `size`) and `@awaiting_pubrel` (`each`, `size`). *(Resolved in P5a: `PacketIdLog` mutations inside `append(...) { ... }` blocks are now lowered into CIR and surfaced in P5a.)*
- **0 `MT007_UNGUARDED_FIELD_ACCESS` changed** (38 -> 38).
- **0 new findings introduced** (39 removed, 0 added).

### P2: Interprocedural Caller Lock-Set Propagation (`0fb16d5`)

- **1 `MT001_MULTIWORD_TEARING` eliminated** (34 -> 33): `LavinMQ::MQTT::Session#@last_get_time`.
- **2 `MT002_COLLECTION_RACE` eliminated** (153 -> 151): `LavinMQ::DefinitionsStore#@queues` (`Hash#[]=`) and `@sessions` (`Hash#[]=`).
- **3 `MT007_UNGUARDED_FIELD_ACCESS` eliminated** (38 -> 35): private queue helpers called exclusively under `@msg_store_lock` — `LavinMQ::AMQP::Queue#drop_redelivered` (`queue.cr:1260`) and `LavinMQ::AMQP::Queue#reject_on_overflow?` (`queue.cr:1181`, `queue.cr:1188`).
- **Diagnostic refinement**: `LavinMQ::AMQP::Channel#has_capacity?` (`channel.cr:927`) updated from `(held: none)` to `(held: @unack_lock)`, exposing a manifest mismatch against `formal/verifier.toml`'s `@unacked_lock` (confirmed: `src/lavinmq/amqp/channel.cr:76` declares `@unack_lock = Mutex.new(:checked)`; kept unchanged here for apples-to-apples P-level deltas).
- **0 genuinely new findings** (6 net removed; 35 `MT007` remain in methods without a single dominating caller lock).

### P3: `[confined]` Boundary Enforcement & `-Dverify_confinement` Overlay (`104c33b`)

- Added `[confined]` policies in `formal/verifier.toml` for:
  - `LavinMQ::MQTT::OutboundPacketIds` (`caller:LavinMQ::MQTT::Session`)
  - `LavinMQ::AMQP::Argument::DeadLettering::Tasks` (`caller:LavinMQ::AMQP::Queue`, `enqueue`, `dequeue?`, `empty?`)
- **16 `MT002_COLLECTION_RACE` eliminated** (151 -> 135): 14 on `LavinMQ::MQTT::OutboundPacketIds` (`@entries`, `@resend`) and 2 on `LavinMQ::AMQP::Argument::DeadLettering::Tasks` (`@pending_tasks`).
- **0 `MT008_CONFINEMENT_BREACH`** across all 493 types and 5,319 functions.
- **0 new findings introduced** (16 removed, 0 added).
- Generated `formal/confinement_overlay.cr` (self-contained, zero-dep, compiles away unless `-Dverify_confinement` is set):

```bash
# Regenerate overlay after manifest updates
crystal-verifier gen-confinement-overlay -m formal/verifier.toml \
  -o formal/confinement_overlay.cr \
  --crystal-path "lib:$(crystal env CRYSTAL_PATH)"

# Smoke-test under -Dverify_confinement (9 examples, 0 failures)
CRYSTAL_PATH="lib:$(crystal env CRYSTAL_PATH)" crystal eval -Dverify_confinement \
  'require "./spec/mqtt/outbound_packet_ids_spec"; require "./formal/confinement_overlay"; LavinMQ::MQTT::OutboundPacketIds.new.assert_confined!("smoke")'
```

### P4: Per-Spawn MHP & Allocation-Site Escape Analysis (`22df362`)

- Added `spawn { ... }` and `loop { ... }` block lowering in `CirDumper`, allocation-site local escape analysis, and per-`spawn` MHP analysis (`MhpAnalyzer`) pinned in `formal/lean/lakefile.toml` at `22df36247ff44f7d9c4bc0b3f2bd71c1076992c6`.
- **3 `MT001_MULTIWORD_TEARING` eliminated** (33 -> 30):
  - `LavinMQ::MQTT::PacketIdLog#@compacted_at` (`Time::Instant?`, only accessed inside `compact` under `@lock.synchronize` or `initialize`).
  - `LavinMQ::Server#@stats_rates_collection_duration_seconds` (`Time::Span`) and `LavinMQ::Server#@stats_system_collection_duration_seconds` (`Time::Span`). *(Resolved in P5a: writes inside `Time.measure do ... end` in `src/lavinmq/server.cr:223-228` are now lowered into CIR and surfaced in P5a.)*
- **0 `MT002_COLLECTION_RACE`, `MT007_UNGUARDED_FIELD_ACCESS`, or `MT008_CONFINEMENT_BREACH` added** (3 removed, 0 added).
- **4/4 drift slices unchanged** (`m1_core`, `prefetch`, `raft`, `storage`), and `./formal/verify.sh --force-lean` passes end-to-end (`lake build` + `lean4checker --fresh` + axiom whitelist + non-vacuity checks).

### P5a: General Block, Control-Flow & Expression Lowering (`b784394`)

- Upgraded `CirDumper` (`crystal-verifier` @ `b7843940e8a1b21113c3238817daf40be2252c4a`) to lower arbitrary call blocks (`inlined_block`), expression-position `synchronize`/`spawn`/`loop`, `unless`, `case`, `multi_assign`, `rescue`/`else` (`try_ensure.else_body`), boolean ops (`&&`, `||`, `!`), `Nop`, and `Crystal::Expressions`, with analyzer recursion updates across `ImmutabilityAnalyzer`, `MhpAnalyzer`, `MonitorAnalyzer`, `LockPropagation`, `MtAuditor`, `EscapeAnalyzer`, and `LockGraph` (108/108 specs passing).
- **Soundness fixes included**: multi-yielding `inlined_block` calls treated as `in_loop: true` in `MhpAnalyzer` (only `synchronize`/`spawn` single-shot); `escape_ivar_if_ref` recurses into expression-position `"if"`/`"block"` and checked downcast wrappers; `MonitorAnalyzer#walk_sync_exit_paths` walks `try_ensure.else_body` and emits its `TryEnsureUnwind` VC.
- **P4 -> P5a sweep delta: `200 -> 291` (+91 surfaced, 0 removed)** — closing the prior blind spots:
  - **`MT000_CHANNEL_ALIAS_AFTER_SEND` (+9, 0 -> 9)**: `src/lavinmq/client_listeners.cr:222` (`client`, `l` captured in `spawn` inside blocks) and `src/lavinmq/clustering/etcd_runner.cr:53` (`service`).
  - **`MT001_MULTIWORD_TEARING` (+2, 30 -> 32)**: `LavinMQ::Server#@stats_rates_collection_duration_seconds` and `LavinMQ::Server#@stats_system_collection_duration_seconds` (now visible inside `Time.measure { ... }`).
  - **`MT002_COLLECTION_RACE` (+52, 135 -> 187)**: includes `LavinMQ::MQTT::PacketIdLog` (+10: `@publish_sent` `[]=`, `delete`, `each`, `size`; `@awaiting_pubrel` `delete`, `each`, `size`, now visible inside `append(...) { ... }`), `definitions_store.cr` (+9), `upstream_store.cr` (+7), `queue.cr` (+4), `upstream.cr` (+4), `vhost_store.cr` (+4), `user_store.cr` (+3), `server.cr` (+3 on `@disk_free_log`, `@disk_total_log`, `@rss_log`), `sni_config.cr` (+3), `mqtt/session.cr` (+2), `amqp/client.cr` (+1), `auth/user.cr` (+1), `mqtt/permission_service.cr` (+1).
  - **`MT006_LOCK_ORDER_CYCLE` (+1, 0 -> 1)**: newly uncovered AB-BA cycle in `LavinMQ::MQTT::Session` at `src/lavinmq/mqtt/session.cr:396:9` (`@client_lock -> @msg_store_lock -> @client_lock`).
  - **`MT007_UNGUARDED_FIELD_ACCESS` (+27, 35 -> 62)**: newly visible accesses in `LavinMQ::AMQP::Channel#@unacked` (+18, still matching manifest's `@unacked_lock` vs `@unack_lock`), `LavinMQ::AMQP::Consumer#@unacked` (+2), and `LavinMQ::AMQP::Queue#@msg_store` (+7).
  - **`MT008_CONFINEMENT_BREACH` (0 -> 0)**.
- **4/4 drift slices unchanged** (`m1_core`, `prefetch`, `raft`, `storage`), and `./formal/verify.sh` passes cleanly.

### P5b: Auto-Emitted Pure Crystal Functions in Lean 4 (`2e9a0e7`)

- Added `PureFunctionEmitter`, `LeanEmitter.emit_pure_module`, and CLI command `crystal-verifier emit-lean` (`crystal-verifier` @ `2e9a0e705746ccab042207a866837fd37fdf2ab3`, pinned in `formal/lean/lakefile.toml`).
- Fixed real-world Crystal extraction gaps surfaced on LavinMQ: `CirDumper` extracts `Crystal::EnumType` member names into `CIR::TypeDef#variants` and falls back to `"Unknown"` (instead of spurious `"Nil"`) when unspecialized `Def` AST nodes omit return types; `PureFunctionEmitter` strips leading `::` on type names, infers Lean return types for `"Unknown"` pure methods, emits `true` for `nil.nil?`, and emits `()` for non-`Option` `lit_nil` (coercing `()`/`none` -> `none` for `Option`).
- Added slice `pure_models = ["LavinMQ::SegmentPosition", "LavinMQ::MQTT::OutboundPacketIds::State"]` to `formal/verifier.toml` and updated `formal/drift.lock` (5 slices clean: `m1_core`, `prefetch`, `pure_models`, `raft`, `storage`; hashes updated where `EnumType` variants and honest `Unknown` return types are now hashed).
- Generated `formal/lean/LavinMQFormal/Extracted.lean` directly from LavinMQ's Crystal source with **zero manual edits** (2 types, 9 functions, 0 skipped types, 16 skipped non-pure/unsupported functions, `drift=4ab8d71410a1`):
  - `LavinMQ_MQTT_OutboundPacketIds_State` (all 7 variants + 7 predicates), `in_window?`, `resend?`
  - `LavinMQ_SegmentPosition` (all 6 fields), `bytesize`, `delay`, `has_dlx?`, `position`, `priority`, `segment`, `LavinMQ_SegmentPosition_cmp` (`rawSpaceshipInt` on `segment` then `position`)
- Proved 4 unconditional theorems in `formal/lean/LavinMQFormal.lean` directly over `LavinMQFormal.Extracted`:
  - `segmentPosition_cmp_refl`
  - `segmentPosition_cmp_antisym`
  - `segmentPosition_cmp_ignores_priority`
  - `outboundPacketState_in_window_disjoint_resend`
- `./formal/verify.sh --force-lean` PASS: baseline ratchet clean (`unchanged=291, resolved=0, filtered=0`), 5/5 drift slices clean, `lake build` PASS, `audit_axioms.sh` PASS across 2 module(s) (`LavinMQFormal`, `LavinMQFormal.Extracted`) with `lean4checker --fresh`, strict `{propext, Quot.sound, Classical.choice}`, AST scan, and non-vacuity witnesses.

### Manifest Fix: `Channel#@unacked` Lock Name (`@unack_lock`)

- Fixed `formal/verifier.toml` line 11 from `@unacked_lock` to `@unack_lock` (matching `src/lavinmq/amqp/channel.cr:76`).
- **Sweep delta: `291 -> 283` (`MT007_UNGUARDED_FIELD_ACCESS`: `62 -> 54`, -8).**
- Breakdown of the **19** remaining `Channel#@unacked` `MT007` hits:
  - **17 callee-locked `yield` wrapper FPs** inside `notify_has_capacity { ... }` (`channel.cr:932-942`, which holds `@unack_lock.synchronize` around `yield`): `delete_unacked` (4), `delete_multiple_unacked` (5), `restore_unacked` (3), `basic_recover` (2), `process_tx_acks` (3).
  - **2 real unguarded reads**: `Channel#unacked` getter and `Channel#next_delivery_tag` (`channel.cr:901`, reading `@unacked.size` right after `@unack_lock.synchronize` exits on line 898).
- `./formal/verify.sh` PASS: baseline ratchet clean (`unchanged=283, resolved=0, filtered=0`), 5/5 drift slices clean (`m1_core`, `prefetch`, `pure_models`, `raft`, `storage`).

### P6: Callee-Locked `yield` Propagation, `Atomic(T)` COW Snapshots & Loop-Return CFG (`663a69b`)

- Pinned `formal/lean/lakefile.toml` to [`crystal-verifier`](https://github.com/lukas8219/crystal-verifier) @ `663a69be6a31775b24f0c5f4db7035d2c6cc8042` (`lake update CrystalVerifier`).
- **Sweep delta: `283 -> 214` (-69 findings, -24.4%; 0 added):**
  - **`MT000_CHANNEL_ALIAS_AFTER_SEND` (-7, 9 -> 2):** eliminated all 7 findings in `src/lavinmq/client_listeners.cr` (3 `client`, 4 `l` captured in `spawn` inside a returning branch). Only 2 remain in `src/lavinmq/clustering/etcd_runner.cr`.
  - **`MT001_MULTIWORD_TEARING` (-10, 32 -> 22):** promoted all 10 `LavinMQ::AMQP::Queue::Settings` fields (`@consumer_timeout`, `@delayed_retry_max`, `@delayed_retry_min`, `@delayed_retry_multiplier`, `@delivery_limit`, `@expires`, `@max_age`, `@max_length`, `@max_length_bytes`, `@message_ttl`) via sound `Atomic(T)` copy-on-write snapshot immutability.
  - **`MT002_COLLECTION_RACE` (-31, 187 -> 156):** eliminated inside callee-locked `yield` blocks across `src/lavinmq/federation/upstream_store.cr` (-13), `src/lavinmq/definitions_store.cr` (-11), `src/lavinmq/amqp/queue/queue.cr` (-4), and `src/lavinmq/mqtt/packet_id_log.cr` (-3).
  - **`MT007_UNGUARDED_FIELD_ACCESS` (-21, 54 -> 33):** eliminated all 17 `LavinMQ::AMQP::Channel#@unacked` callee-locked `yield` FPs (`basic_recover`, `delete_multiple_unacked`, `delete_unacked`, `process_tx_acks`, `restore_unacked` under `notify_has_capacity`) and 4 `LavinMQ::AMQP::Queue#@msg_store` hits in `purge` under `shift_with_lease?(@msg_store_lock)`.
  - **`MT006_LOCK_ORDER_CYCLE` (1 -> 1)**, **`MT008_CONFINEMENT_BREACH` (0 -> 0)**.
- `./formal/verify.sh --force-lean` PASS: baseline ratchet clean (`unchanged=214, resolved=0, filtered=0`), 5/5 drift slices clean (`m1_core`, `prefetch`, `pure_models`, `raft`, `storage`), `lake build` PASS, `audit_axioms.sh` PASS across 2 module(s) (`LavinMQFormal`, `LavinMQFormal.Extracted`).
