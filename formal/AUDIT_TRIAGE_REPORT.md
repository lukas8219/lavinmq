# LavinMQ Core Submodules Audit, Triage, and Fix Report

- **Branch:** `audit-triage-fixes` (branched from `formal-verification-setup` @ `96bc3e6`; `main` @ `22e14a3` and `formal-verification-setup` @ `96bc3e6` untouched)
- **Toolchain:** Crystal `1.22.3`, `crystal-verifier` (`formal/verifier.toml`), Lean 4 (`formal/lean/`)
- **Scope:** All 12 core submodules (`amqp`, `auth`, `client`, `clustering`, `config`, `core-stores`, `etcd`, `federation`, `http`, `message_store`, `mqtt`, `shovel`)
- **MT Baseline Ratchet:** **`214` → `57`** (`-157`, `-73.4%`; **0** real MT regressions; **57/57** remaining entries verified false positives)

---

## 1. Master Bug Table (Grouped by Submodule, Sorted P0 → P4)

### `amqp`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| #4 | `amqp` | P1 | ST | Issue #4 | `src/lavinmq/amqp/argument/dead_lettering.cr:242` | Fixed + spec (failed pre-fix) | No | `xd["count"]` raised `KeyError` (541); replaced with `xd["count"]?.as?(Int) \|\| 0`. |
| #5 | `amqp` | P1 | ST | Issue #5 | `src/lavinmq/amqp/argument/dead_lettering.cr:242-248` | Fixed + spec (failed pre-fix) | No | `count + 1` raised `OverflowError` (541); widened to `Int64`, negative resets to `1_i64`, saturated at `Int64::MAX`. |
| #6 | `amqp` | P1 | ST | Issue #6 | `src/lavinmq/amqp/argument/dead_lettering.cr:96-100` | Fixed + spec (failed pre-fix) | No | `cycle?` missed mixed automatic reasons (`maxlen` + `expired`); matches `queue == qname && entry_reason.is_a?(String)` after `entry_reason == "rejected"` guard (preserves missing-`reason` spec `queue_dead_lettering_spec.cr:777`). |
| #7 | `amqp` | P1 | ST | Issue #7 | `src/lavinmq/deduplication.cr:26-32` | Fixed + spec (failed pre-fix) | No | `MemoryCache#insert` raised `IndexError` on `@size == 0`; added `return if @size == 0` and `!@store.has_key?(key)` eviction guard. |
| #8 | `amqp` | P1 | ST | Issue #8 | `src/lavinmq/amqp/exchange/exchange.cr:411` | Fixed + spec (failed pre-fix) | No | `x_deaths.try(&.first)` raised `EmptyError` (541); changed to `.first?`. |
| AMQP-MT-01 | `amqp` | P1 | MT | baseline (`MT002` ×13) | `src/lavinmq/amqp/client.cr:33-500,677,738` | Fixed + MT spec | No (mutex) | Leaf `@channels_lock` guards all `@channels` accesses; snapshot before yield/close; atomic check+insert in `open_channel` (`event_tick`/`send` outside lock). |
| AMQP-MT-02 | `amqp` | P1 | MT | baseline (`MT001` ×1) | `src/lavinmq/amqp/client.cr:39-50,270,279` | Fixed + spec (`spec/connection_spec.cr:315-339` updated in Wave 2) | No (atomic) | 16-byte `@last_sent_frame` replaced with lock-free `Atomic(Int64)` ms offset `@last_sent_frame_ms` from immutable `@last_sent_frame_origin`. |
| AMQP-MT-03 | `amqp` | P1 | MT | baseline (`MT007` ×1) + audit | `src/lavinmq/amqp/channel.cr:99-115,878,902-949`, `src/lavinmq/amqp/queue/queue.cr:1485` | Fixed + spec | No (mutex) | `next_delivery_tag` moved `@basic_get_unacked_count` + `has_capacity` check inside `@unack_lock` (`Int64` math); added `has_capacity_unlocked?`, `unacked_size`, `unacked_snapshot`; reset `@basic_get_unacked_count` in `close`. |
| AMQP-MT-04 | `amqp` | P1 | MT | baseline (`MT007` ×13) | `src/lavinmq/amqp/consumer.cr:21-275` | Fixed + MT spec | No (mutex) | Leaf `@capacity_lock` guards `@unacked`, `@prefetch_count`, and `@has_capacity`; `accepts?` checks `@channel.unacked_size` outside lock; `deliver_loop`/`wait_for_queue_ready` use lock-free `@queue.empty.value`. |
| AMQP-MT-05 | `amqp` | P1 | MT | baseline (`MT007` ×5) | `src/lavinmq/amqp/queue/queue.cr:472-485,856,1656,1694`, `src/lavinmq/amqp/stream/stream_message_store.cr:300,305,400` | Fixed (refined in Wave 2) | No (mutex/atomic) | `@msg_store_lock` on `empty?` and `should_start_expire_fiber?`; `add_consumer`/`rm_consumer` use lock-free `@empty.value` (avoids deadlocking callers holding `@msg_store_lock` during `subscribe`) with `StreamMessageStore#push`/`drop_segments_while` maintaining `@empty`; `message_count` kept lock-free (4-byte aligned `UInt32` read) to avoid stalling metrics and deadlocking `PolicyChurnQueue`. |
| AMQP-ST-01 | `amqp` | P2 | ST | audit | `src/lavinmq/amqp/consumer.cr:74-86` | Fixed + spec (failed pre-fix) | No | `prefetch_count=(0_u16)` set `@has_capacity` to `false`; `has_capacity_locked?` now treats `0` as unlimited. |
| AMQP-ST-02 | `amqp` | P2 | ST | audit | `src/lavinmq/amqp/consumer.cr:254-261` | Fixed + spec (failed pre-fix) | No | `deliver` leaked `@unacked` on `UnrecordedError` for non-recover deliveries; now calls `release_unacked unless @no_ack`. |
| AMQP-ST-03 | `amqp` | P2 | ST | audit | `src/lavinmq/amqp/queue/queue.cr:707-715`, `src/lavinmq/amqp/exchange/exchange.cr:116-124` | Fixed + spec (failed pre-fix) | No | Out-of-range `x-cache-size`/`x-cache-ttl` raised `OverflowError` (541); converted to `PreconditionFailed` (406). |
| AMQP-D1 | `amqp` | P3 | ST | audit (`#2` ref) | `src/lavinmq/deduplication.cr:69`, `stream_offset.cr:81`, `exchange.cr:382` | Deferred | No | Negative msg `x-cache-ttl` (`#2` `bug14`); `UInt64 > Int64::MAX` in `StreamOffset.from_int`; `find_cc_queues` `BCC` pass under `CC`. |

### `auth`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| CA-ST-01 | `auth` | P1 | ST | audit (memory safety) | `src/lavinmq/auth/password.cr:23` | Fixed + spec | No | `BcryptPassword#verify(Bytes)` read 1 byte past non-NUL-terminated slices (`to_slice(bytesize + 1)`); now copies into zero-terminated `Bytes.new(bytesize + 1)` when `< 72`. |
| CA-MT-01 | `auth` | P1 | MT | baseline (`MT002` ×20) | `src/lavinmq/auth/user_store.cr` | Fixed + spec | No (mutex) | Added `@users_lock` (disjoint from `@save_lock`); snapshots before yield in `each`/`each_value`/`default_user`; atomic `create` (hashes outside lock); single-lookup `add_permission`/`rm_permission`. |
| CA-MT-02 | `auth` | P1 | MT | baseline (`MT002` ×2) + audit | `src/lavinmq/auth/user.cr` | Fixed + spec | No (mutex) | Added `@permissions_lock` + `@password_lock` (16B `Password?` union) and `find_permission`/`set_permission`/`delete_permission`/`clear_permissions`; `update_password` verifies outside lock. |
| CA-MT-03 | `auth` | P1 | MT | baseline (`MT002` ×3, empty-file) | `src/lavinmq/auth/permission_cache.cr`, `src/lavinmq/auth/base_user.cr` | Fixed + spec | No (mutex) | Added `@lock` + `sync_revision`/`store_if_revision`; `BaseUser#can_write?` computes outside cache lock. |
| CA-MT-10 | `auth` | P1 | MT | audit | `src/lavinmq/auth/jwt/token_verifier.cr` | Fixed + spec | No (mutex) | Converted `State` struct to class and guarded `@state` + `@disabled` with `@state_lock` (cleanup/IO outside lock). |
| CA-ST-02 | `auth` | P2 | ST | audit | `src/lavinmq/auth/password.cr:23` | Fixed + spec | No | `BcryptPassword#verify(Bytes)` raised `Crypto::Bcrypt::Error` on valid 72-byte passwords and >72-byte inputs; passes 72-byte slice directly and returns `false` for `> 72`. |
| CA-ST-03 | `auth` | P2 | ST | audit | `src/lavinmq/auth/jwt/token_verifier.cr` | Fixed + spec | No | Added `unix_time` helper rescuing `OverflowError \| ArgumentError` → `JWT::DecodeError`. |
| CA-MT-11 | `auth` | P2 | MT | audit | `src/lavinmq/auth/oauth_user.cr` | Fixed | No (mutex) | Guarded `@tags`, `@permissions`, and 16B `@expires_at` with `@lock` across reads and atomic `refresh`. |
| CA-MT-12 | `auth` | P2 | MT | audit | `src/lavinmq/auth/jwt/public_keys.cr` | Fixed | No (mutex) | Guarded `empty?` and `expires_at` with `@mutex`. |
| CA-MT-13 | `auth` | P2 | MT | audit | `src/lavinmq/auth/jwt/jwks_fetcher.cr` | Fixed + spec | No (mutex) | Guarded `@oidc_config` (struct) with `@oidc_config_lock`. |
| CA-ST-04 | `auth` | P3 | ST | audit | `src/lavinmq/auth/jwt/jwks_fetcher.cr` | Fixed + spec | No | Used `to_i?.try(&.seconds) \|\| @default_cache_ttl` on `Cache-Control: max-age=...`. |
| CA-D1 | `auth` | P3 | ST | audit | `src/lavinmq/auth/jwt/token_claim.cr:136` | Deferred | No | Invalid percent-encoding raises `URI::Error` (caught by `OAuthAuthenticator`). |
| CA-D2 | `auth` | P4 | MT | audit | `src/lavinmq/auth/user.cr:12` | Left unchurned | No | Kept `User#permissions` getter for unowned `http/controller/*` and `definitions.cr` callers. |

### `client`

No bugs or baseline MT findings under `src/lavinmq/client/**` (audited cleanly alongside `mqtt`).

### `clustering`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| #10 | `clustering` | P1 | ST | Issue #10 | `src/lavinmq/clustering/raft/core.cr:605-626` | Fixed + spec (failed pre-fix) | Yes (`safeRaftNextIndex_no_overflow`) | Unclamped `match_index` committed uncommitted entries (and cleared `@departing`) when `> last_index` and overflowed at `Int64::MAX`; ignores invalid success `match_index`, clamps failure hint to `0..last_index`, saturates `+ 1`. |
| #11 | `clustering` | P1 | ST | Issue #11 | `src/lavinmq/clustering/raft/core.cr:303-309` | Fixed + spec (failed pre-fix) | Covered by Raft spec | `Core#propose` accepted empty/non-member/learner-only ISRs, permanently disabling elections; returns `nil` when filtered `isr` is empty or has no voters (when `@voters` non-empty). |
| #12 | `clustering` | P1 | ST | Issue #12 | `src/lavinmq/clustering/raft/core.cr:556-565` | Fixed + spec (failed pre-fix) | Covered by Raft spec | `Core#handle_catch_up` called `become_follower` before voter & sticky-leader checks; moved checks first and guarded `snapshot.index < 0` / overflow. |
| #15 | `clustering` | P1 | ST | Issue #15 | `src/lavinmq/clustering/replication/checksums.cr:50-72` | Fixed + spec (failed pre-fix) | Yes (`lavinmq_storage_recovery_idempotent`) | `Checksums#restore` crashed broker startup with `ArgumentError` on non-hex `checksums.sha1`; uses `each_line` + `byte_slice`, requires `size >= 0`, rescues `ArgumentError` per line. |
| CS1 | `clustering` | P2 | MT | audit | `src/lavinmq/clustering/replication/client.cr:110,621,631,765` | Fixed + MT spec | No (mutex) | `@created_dirs : Set(String)` raced between `follow_loop` and `send_ack_loop`; added `@created_dirs_lock` (snapshot & clear before `@acks.send`). |
| CS2 | `clustering` | P2 | MT | audit | `src/lavinmq/clustering/replication/client.cr:74-82,537,930-945` | Fixed + MT spec | No (mutex/atomic) | `Client#close` closed `@files` before `@follower_done`; `stream_changes` replaced `@acks`/spawned ack loop unlocked; non-atomic `@socket`/`@streamed_bytes`. Guarded `@acks` swap/spawn/close with `@close_lock`, waited for `@follower_done` before closing `@files`, used `Atomic` for `@socket` and `@streamed_bytes`. |
| CS6 | `clustering` | P3 | ST | audit | `src/lavinmq/clustering/replication/follower.cr:305-311` | Fixed + spec | No | `send_requested_files` divided by `total_time_taken` without `> 0` / `UInt64::MAX` guards; guarded. |
| CS7 | `clustering` | P3 | ST | audit | `src/lavinmq/clustering/raft/core.cr:498` | Fixed + spec | No | `handle_vote_response` accepted higher-term `VoteResponse` from non-voters; added `return unless @voters.includes?(msg.from)`. |
| CS9 | `clustering` | P4 | ST | audit | `src/lavinmq/clustering/raft/storage.cr:59` | Unchurned | No | `Client#append` `len == Int64::MIN` and `Core#handle_append_entries` `prev_index + entries.size` near `Int64::MAX`. |

### `config`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| C1 | `config` | P2 | ST | audit | `src/lavinmq/config.cr:165` | Fixed + spec (failed pre-fix) | No | `@clustering_heartbeat_interval * 2` overflowed `Int32` instead of raising `Config::Error`; widened to `.to_i64 * 2`. |
| D2 | `config` | P3 | ST | audit | `src/lavinmq/config.cr:96,299,502,581,669` | Deferred | No | Scheme case/host check on `https`; `parse_env`/`parse_cli` `ArgumentError`; `tcp_keepalive = 0:0:0`; unlocked field-by-field `Config#apply`. |

### `core-stores`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| CA-MT-04 | `core-stores` | P1 | MT | baseline (`MT002` ×28) | `src/lavinmq/definitions_store.cr` | Fixed + spec | No (mutex) | Added leaf `@collections_lock` strictly inner to `@definitions_lock` (publish-path `exchange?` never blocks on `fsync`/`wait_for_followers`); snapshots before yielding/iterating. |
| CA-MT-05 | `core-stores` | P1 | MT | baseline (`MT002` ×14) | `src/lavinmq/vhost_store.cr` | Fixed + spec | No (mutex) | Added `@vhosts_lock` (disjoint from `@save_lock`; snapshots before yield/`stop_links`/`close`/`to_json`) + `@create_lock` (`save!` outside `@create_lock`). |
| CA-MT-06 | `core-stores` | P1 | MT | baseline (`MT002` ×4) | `src/lavinmq/direct_reply_consumer_store.cr` | Fixed + spec | No (mutex) | Added leaf `@lock` guarding `[]?`, `[]=`, `delete`, `has_key?`. |
| CA-MT-07 | `core-stores` | P1 | MT | baseline (`MT002` ×8) | `src/lavinmq/sni_config.cr` | Fixed + spec | No (mutex) | Added leaf `@lock` on `SNIManager` guarding `add_host` (logs outside lock), `get_host`, `get_exact_host`, `empty?`. |
| CA-MT-08 | `core-stores` | P1 | MT | baseline (`MT001` ×4, `MT002` ×9) | `src/lavinmq/server.cr` | Fixed + spec | No (mutex) | Added leaf `@stats_lock` guarding all 7 `*_log` `Deque`s (getters return `.dup`), `@gc_stats` (96B), and all 3 `Time::Span` (16B) durations (includes 2 empty-file `MT001` entries). |
| CA-MT-09 | `core-stores` | P1 | MT | baseline (`MT001` ×2, empty-file) + ST | `src/lavinmq/vhost.cr` | Fixed + spec | No (mutex) | Added `@limits_lock` for 16B `max_connections`/`max_queues` and `@limits_save_lock` + `FileSystem.replace` for atomic `limits.json` writes. |

### `etcd`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| CS8 | `etcd` | P3 | ST | audit | `src/lavinmq/clustering/etcd_coordinator.cr:66` | Fixed (trivial) | No | `parse_isr` raised `ArgumentError` on empty element; added `unless id.empty?`. |
| CS9-etcd | `etcd` | P4 | ST | audit | `src/lavinmq/clustering/etcd_runner.cr:256` | Unchurned | No | `rand(Int32::MAX)` yielding `0` (probability `1 / 2^31`). |

### `federation`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| FED-MT-01 | `federation` | P1 | MT | baseline (`MT002` ×16) | `src/lavinmq/federation/upstream.cr:8-179` | Fixed + MT spec | No (mutex) | `@links_lock` guards `@ex_links` (9) & `@q_links` (7); reset in `clear_links` for `dup` copies; never held across `run`/`stop`/`delete`/`bound`/`unbound`; `close`/`delete` reuse `take_links`. |
| FED-MT-02 | `federation` | P1 | MT | baseline (`MT002` ×8) | `src/lavinmq/federation/upstream_store.cr:40-303` | Fixed + MT spec | No (mutex) | `@change_lock` protects `each` (snapshot before yield), `add` (close old outside lock), `exchange_bound`/`exchange_unbound` (`snapshot_linked_upstreams`, zero-alloc when empty), and `get_set?` (returns `.values`/`.dup`; internal `get_set_locked?`). Lock DAG `@change_lock -> @links_lock -> @state_lock`. |
| FED-ST-01 | `federation` | P1 | ST | audit | `src/lavinmq/federation/link.cr:351,359,361,542` | Fixed + spec (failed pre-fix) | No | Guarded `msg.ack` (`ExchangeLink` max-hops skip) and `msg.reject(requeue: true)` (`QueueLink` refusal/full branches) with `unless @upstream.ack_mode.no_ack?` (eliminated AMQP 406 channel crash loop). |
| FED-ST-02 | `federation` | P2 | ST | audit | `src/lavinmq/federation/link.cr:578` | Fixed + spec (failed pre-fix) | No | `ExchangeLink#update_bound_from?` changed `hops == 0` → `hops <= 0` to stop infinite forwarding on `hops: 0` predecessor / negative `max_hops`. |
| FED-MT-03 | `federation` | P2 | MT | audit | `src/lavinmq/federation/link.cr:56-92,204-220` | Fixed + MT spec | No (mutex) | Guarded `@run_loop_done` init, `@upstream_connection` assign/clear, and `stop` transition+conn snapshot under leaf `@state_lock` (`conn.close` & `notify_state_changed` outside lock). |
| FED-ST-03 | `federation` | P3 | ST | audit | `src/lavinmq/federation/upstream.cr:23`, `src/lavinmq/federation/upstream_store.cr:60` | Fixed + spec (failed pre-fix) | No | Honored `consumer_tag.presence \|\| "federation-link-#{@name}"` instead of ignoring the parameter. |
| FED-D1 | `federation` | P3 | ST | audit | `src/lavinmq/federation/upstream_store.cr:53,225` | Deferred | No | Negative `reconnect-delay` validation left for follow-up. |

### `http`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| H1 | `http` | P1 | ST | audit (RBAC) | `src/lavinmq/http/controller/connections.cr:61` | Fixed + spec (failed pre-fix) | No | `DELETE /api/connections/username/:username` missing `can_access_connection?`/admin/monitoring check (RBAC bypass). |
| H2 | `http` | P1 | ST | audit (RBAC) | `src/lavinmq/http/controller/channels.cr:38` | Fixed + spec (failed pre-fix) | No | `PUT /api/channels/:name` missing `can_access_connection?` check (RBAC bypass). |
| H3 | `http` | P1 | ST | audit (RBAC) | `src/lavinmq/http/controller/consumers.cr:30` | Fixed + spec (failed pre-fix) | No | `DELETE /api/consumers/:vhost/:conn/:ch/:tag` missing `can_access_connection?` check (RBAC bypass). |
| H4 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/static.cr:105` | Fixed + spec (failed pre-fix) | No | Non-release/non-baked `serve` path traversal / symlink / `\0`; fixed with `expand_path` + `realpath` + `\0` guard. |
| H5 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/queues.cr:195,204,268` | Fixed + specs | No | `/get` unbounded `Array.new(get_count)` OOM DoS; negative `count`/`truncate` validation on `/get` and `/stream`. |
| H6 | `http` | P2 | ST | audit | `src/lavinmq/http/controller.cr:38,146` | Fixed + specs (failed pre-fix) | No | `page_size <= 0` div-by-zero (500), `page <= 0` returned page 1, `Int32::MAX` page overflow; fixed with `> 0` and `Int64` math. |
| H7 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/prometheus.cr:92,293` | Fixed + specs (failed pre-fix) | No | Unescaped `\`, `"`, `\n` in label values (injection) and unvalidated `prefix` chars; fixed with zero-alloc byte scan + prefix regex. |
| H8 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/parameters.cr:176,227` | Fixed + specs (failed pre-fix) | No | Policy/operator-policy `priority` overflowed `Int8`/`Int32` (500); fixed with `policy_priority` via `as_i64?`, `-128..127`. |
| H9 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/definitions.cr:24,28,57` | Fixed + specs (failed pre-fix) | No | Missing `Content-Type` (`KeyError` 500) and malformed multipart (`FormData::Error` 500); fixed with `headers[]?` + rescue `FormData::Error` → 400. |
| H10 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/exchanges.cr:130,143` | Fixed + specs (failed pre-fix) | No | Publish: invalid base64 (500), non-object `properties`, `expiration > Int32::MAX` (500); fixed with `as_h?`, `as_i64?`/`to_i64?`, rescue `Base64::Error` → 400. |
| H11 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/consumers.cr:29` | Fixed + spec (failed pre-fix) | No | Channel ID `to_i` → `to_u16` raised `OverflowError` (500) for `-1`/`65536`; fixed with `to_u16?` → 400. |
| H15 | `http` | P2 | ST | audit | `src/lavinmq/http/controller/vhost-limits.cr:27` | Fixed + spec (failed pre-fix) | No | `value > Int32::MAX` raised `OverflowError` (500); fixed with `as_i64?` + `Int32::MIN..Int32::MAX` (`-1` still clears limit). |
| H12 | `http` | P3 | ST | audit | `src/lavinmq/http/controller/logs.cr:13,18` | Fixed | No | `Last-Event-Id.to_i64` post-upgrade error; `add_channel` leak before `upgrade`; fixed with `to_i64?` and moved inside `upgrade`. |
| H13 | `http` | P3 | ST | audit | `src/lavinmq/http/controller/channels.cr:41` | Fixed + spec | No | `prefetch` `as_i?` overflowed `Int32` (500); fixed with `as_i64?`. |
| H14 | `http` | P3 | ST | audit | `src/lavinmq/http/controller/permissions.cr:58` | Fixed | No | Redundant `@server.users[u.name]` lookup (`KeyError` race on delete); fixed with `u.permissions[vhost.name]?`. |
| C2 | `http` | P3 | ST | audit | `src/lavinmq/http/control_socket.cr:146` | Reverted in Wave 2 | No | `URI.decode` broke `control_socket_spec.cr:211` because `lavinmqctl/cli.cr:772` sends `URI.encode_www_form(member)`; restored `URI.decode_www_form(member)`. |
| C3 | `http` | P3 | ST | audit | `src/lavinmq/http/controller.cr:173` | Fixed | No | `redirect_back` indexed `headers["Referer"]` without `?`; fixed with `headers["Referer"]? \|\| "/"`. |
| E1 | `http` | P3 | ST | audit | `src/lavinmq/http/handler/error_handler.cr:14` | Fixed | No | Mutating status/body after `wrote_headers?`; added `return if context.response.wrote_headers?`. |
| D0 | `http` | P3 | ST | audit review | `src/lavinmq/http/controller/parameters.cr:214` | Fixed | No | Missing `vhost` arg to `refuse_unless_policymaker` (consistent with lines 190 & 207). |
| D1 | `http` | P3 | ST | audit | `src/lavinmq/http/controller/oauth.cr:39,131` | Deferred | No | `starts_with?("/api/")` vs router leading slash stripping; negative `expires_in`. |
| D3 | `http` | P3 | ST | audit | `src/lavinmq/http/controller/definitions.cr:35` | Deferred | No | Unchecked `Referer` in `redirect_back` (avoid breaking same-origin absolute Referers behind proxy). |
| D4 | `http` | P4 | ST | audit | `src/lavinmq/http/controller/bindings.cr:179`, `users.cr:123` | Unchurned | No | Error message wording ("queue" vs "exchange"); dead `params["vhost"]?` branch. |

### `message_store`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| #14 | `message_store` | P0 | ST | Issue #14 | `src/lavinmq/message_store.cr:748-762` | Fixed + spec (failed pre-fix) | Yes (`LavinMQFormal.lean`) | Duplicate acks caused `delete_unused_segments` to unlink live segments (data loss) and `read_metadata_file` to double-decrement counts; added `sort!` + `uniq!` in `load_acks_from_disk` and `rewrite_ack_file` when duplicates exist and `@durable`. |
| #13 | `message_store` | P2 | ST | Issue #13 | `src/lavinmq/mfile.cr:214-228` | Fixed + spec (failed pre-fix) | No | `MFile#truncate_mapping(0)` truncated file then crashed in `mremap` (`EINVAL`), leaving inconsistent mapping; negative capacity passed to `LibC.truncate`. Rejects `< 0` before disk truncate; for `0`, rejects if leased, truncates, unmaps via `close_mapping(truncate_to_size: false)`, zeros `@capacity/@size/@pos`. |
| CS3 | `message_store` | P2 | ST | audit | `src/lavinmq/mfile.cr:316-450` | Fixed + spec (failed pre-fix) | No | `MFile#read`/`read_at`/`write_at`/`to_slice`/`erase`/`resize` lacked negative/overflow/past-EOF bounds checks; added register-only bounds guards. |
| CS4 | `message_store` | P2 | ST | audit | `src/lavinmq/message_store.cr:742-748` | Fixed + spec (failed pre-fix) | Yes (`lavinmq_storage_drops_partial_tail`) | `load_acks_from_disk` left trailing partial ack bytes (1–3 B), misaligning later appends; truncates `file.size % sizeof(UInt32)` remainder. |
| CS5 | `message_store` | P3 | ST | audit | `src/lavinmq/message_store.cr:716-717` | Fixed + spec | No | `load_acks_from_disk` lacked `f.size == 15` / `to_u32?` check (crashed on `acks.invalid`); checks both and skips. |

### `mqtt`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| #9 | `mqtt` | P2 | ST | Issue #9 | `src/lavinmq/mqtt/subscription_tree.cr:71,104` | Fixed + spec (failed pre-fix) | No | Added `!filter.next?` check in `subscribe`/`unsubscribe` so non-terminal `'#'` filters (`a/#/extra`, `#/a`, `a/#/`) cannot overwrite or delete terminal `'#'` entries (`a/#`, `#`); cleared empty `@leaf_filter`/`@wildcard_rest_filter`/`@plus` and used `\|\|=` on filter strings. |
| MQ-MT-01 | `mqtt` | P2 | MT | baseline (`MT001` ×2) + audit | `src/lavinmq/mqtt/session.cr:43-55,746-759,969-1006` | Fixed + spec | No (immutable atomic box) | Replaced 16-byte `@max_length`/`@max_length_bytes` with immutable `Limits` class (`NO_LIMITS`) in `Atomic(Limits)`, staged under `PolicyTarget#@policy_lock` in `@pending_max_length`/`@pending_max_length_bytes`, published in `commit_policy_arguments`. In `drop_overflow`, moved `closed?`, `@msg_store`, and `failed?` checks inside `@msg_store_lock` (prevents use-after-close on closed mmap store). |
| MQ-MT-02 | `mqtt` | P2 | MT | baseline (`MT001` ×1) | `src/lavinmq/mqtt/permission_service.cr:33`, `src/lavinmq/mqtt/session.cr:69,128,144,439,460,536` | Fixed + spec | No (immutable atomic ref) | Converted 16-byte `PermissionService::Context` `record` to immutable `class` stored in `Atomic(PermissionService::Context)` (`:acquire`/`:release`; `compare_and_set` in `load_from_disk`; single snapshot in `publish`). |
| MQ-MT-03 | `mqtt` | P3 | MT | audit | `src/lavinmq/mqtt/session.cr:150-160` | Fixed | No (mutex) | Wrapped `load_state` body in reentrant `@msg_store_lock` to prevent racing with `pending_receipts?` after `Sessions#register` exposes the session. |
| MQ-ST-01 | `mqtt` | P3 | ST | audit | `src/lavinmq/mqtt/packet_id_log.cr:228-231` | Fixed + spec | No | Closed/niled `@mfile` (`truncate_to_size: false`) on error in `PacketIdLog#load` so failed `PacketIdLog.new` doesn't leak fd/mmap. |
| MQ-SHARD-01 | `mqtt` | P3 | ST | audit | `lib/mqtt-protocol/.../packets/{publish,subscribe,unsubscribe}.cr` | Deferred (external shard) | No | `UInt32` subtraction can raise `OverflowError` instead of `Error::PacketDecode` on truncated malformed wire packets; caught by `Client#read_loop`. |

### `shovel`

| ID | Submodule | Severity (P0–P4) | Mode (ST / MT) | Source | File:Line | Status | Formal Proof? | Repro & Fix Summary |
|----|-----------|------------------|----------------|--------|-----------|--------|---------------|---------------------|
| SHV-MT-01 | `shovel` | P1 | MT | baseline (`MT002` ×9) | `src/lavinmq/shovel/store.cr:15-167` | Fixed + MT spec | No (mutex) | Leaf `@lock` guards `@shovels` (9); `each_value` snapshots before yield; `create`/`delete` terminate/spawn/delete outside `@lock`. |
| SHV-ST-01 | `shovel` | P1 | ST | audit (RBAC) | `src/lavinmq/shovel/store.cr:117` | Fixed + spec | No | `vhost_from_uri` now URL-decodes matching `amqp-client.cr:59` (`URI.decode_www_form(uri.path[1..-1])`), preventing wrong-vhost permission checks on `%2F`/`%73` URIs. |
| SHV-ST-02 | `shovel` | P2 | ST | audit | `src/lavinmq/shovel/amqp_source.cr:46,216,243-248` | Fixed + spec | No | Added `@effective_prefetch` so queue-length mode no longer permanently shrinks `@prefetch` across reconnects. |
| SHV-D1 | `shovel` | P3 | MT/ST | audit | `src/lavinmq/shovel/{amqp_source,runner,http_destination}.cr` | Deferred | No | `schedule_drain_check` RPC under `@settle`; tight `abort_if_unusable` vs `pause` race; CRLF header `ArgumentError` poison pill. |

---

## 2. False-Positive Audit Summary (`formal/mt_baseline.json` — 57 / 57 Remaining Entries)

All **57** remaining entries in `formal/mt_baseline.json` (down from **214**) were individually inspected and confirmed as false positives:

### `amqp` (15 entries: 1 `MT001`, 14 `MT007`)
- **`MT001_MULTIWORD_TEARING` (1):** `src/lavinmq/amqp/client.cr` `LavinMQ::AMQP::Client#@last_recv_frame : Time::Instant` — confined strictly to the single `read_loop` fiber.
- **`MT007_UNGUARDED_FIELD_ACCESS` (14):**
  - `LavinMQ::AMQP::Client#@socket` (4: `close:628`, `close_socket:611`, `read_loop:162`, `socket_reads:260`) — immutable after `initialize`; `shutdown_read_write` intentionally runs outside `@write_lock`.
  - `LavinMQ::AMQP::Queue#@msg_store` (7: `restore_state:384`, `message_count:853`, `pause_on_store_error:907`, `publish_internal:1144`, `drop_overflow:1223`, `get:1435`, `purge:1746`) — 5 call atomic `MessageStore#failed?`, `get:1435` is callee-locked via `shift_with_lease?(@msg_store_lock)`, and `message_count:853` reads the single 4-byte aligned `UInt32` `MessageStore#size` (taking `@msg_store_lock` stalls stats/metrics and deadlocks `PolicyChurnQueue`).
  - `LavinMQ::AMQP::Consumer#@has_capacity` (1: `wait_for_capacity:235`) — immutable `BoolChannel` reference initialized once; `wait_for_capacity` must not hold `@capacity_lock` while blocking on `.when_true.receive`.
  - Empty-file getter macros (2): `LavinMQ::AMQP::Channel#unacked` (`@unacked` getter; callers use `unacked_size`/`unacked_snapshot` or hold `@unack_lock`) and `LavinMQ::AMQP::Consumer#has_capacity` (immutable `BoolChannel` getter).

### `auth` (1 entry: 1 `MT002`)
- **`MT002_COLLECTION_RACE` (1):** `src/lavinmq/auth/user.cr` `LavinMQ::Auth::User#@permissions` `Hash#[]=` — `set_permission` (line 133) holds `@permissions_lock`, and `parse_permissions` (line 178) runs strictly inside `User#initialize` before publication.

### `clustering` (2 entries: 2 `MT000`)
- **`MT000_CHANNEL_ALIAS_AFTER_SEND` (2):** `src/lavinmq/clustering/etcd_runner.cr:53:5` (`service : BrokerService` captured in `"Follower monitor"` spawn) — `BrokerService#@lock` and `ClientListeners#@lock` synchronize all methods called by `EtcdRunner`; `@follow_lock` additionally serializes `hold`/`forward`; no AB-BA cycle.

### `core-stores` (8 entries: 8 `MT001`)
- **`MT001_MULTIWORD_TEARING` (8):**
  - `LavinMQ::SNIHost#@amqp_tls_context`, `#@http_tls_context`, `#@mqtt_tls_context` (3, empty-file) — `sizeof(OpenSSL::SSL::Context::Server | Nil) == 8` (nilable external shard ref pointer ABI).
  - `LavinMQ::SNIHost#@amqp_tls_verify_peer`, `#@http_tls_verify_peer`, `#@mqtt_tls_verify_peer` (3, empty-file) — `sizeof(Bool | Nil) == 16`, written only during single-threaded config parsing before `build_tls_contexts`.
  - `LavinMQ::Server#@gc_stats` (1, `src/lavinmq/server.cr`) — guarded by `@stats_lock` (write at line 242, read at line 355).
  - `LavinMQ::VHost#@log` (1, `src/lavinmq/vhost.cr`) — `sizeof(LavinMQ::Logger) == 16`, assigned once in `VHost#initialize` and never mutated.

### `federation` (6 entries: 4 `MT001`, 2 `MT002`)
- **`MT001_MULTIWORD_TEARING` (4):**
  - `src/lavinmq/federation/link.cr` `ExchangeLink#@consumer_ex : (AMQP::Client::Exchange | Nil)` (1) — 8-byte nilable ref pointer ABI on external shard class.
  - `src/lavinmq/federation/upstream.cr` `Upstream#@expires`, `#@msg_ttl`, `#@reconnect_delay` (3) — written only in `initialize` and on freshly `dup`'d copies inside `do_create_upstream_set` before publication under `@change_lock`.
- **`MT002_COLLECTION_RACE` (2):** `src/lavinmq/federation/upstream_store.cr` `UpstreamStore#@upstream_sets` (`Hash#[]?`) and `@upstreams` (`Hash#values`) — accessed inside private callee-locked helper `get_set_locked?` (caller holds `@change_lock`).

### `mqtt` (25 entries: 2 `MT001`, 21 `MT002`, 1 `MT006`, 1 `MT007`)
- **`MT001_MULTIWORD_TEARING` (2):** `src/lavinmq/mqtt/session.cr:54-55` `Session#@pending_max_length` and `#@pending_max_length_bytes` — staging fields strictly guarded by `PolicyTarget#@policy_lock` (`src/lavinmq/policy.cr:29-61`); readers only access the immutable `Limits` box via `Atomic(Limits)#get(:acquire)`.
- **`MT002_COLLECTION_RACE` (21):**
  - `src/lavinmq/mqtt/packet_id_log.cr` `PacketIdLog#@publish_sent` (4) & `@awaiting_pubrel` (3) — mutators & `compact` hold `PacketIdLog#@lock`; `load`/`scan` runs in `initialize`; getters only called in `Session#load_state` (locked by `@msg_store_lock`) and ST specs.
  - `src/lavinmq/mqtt/permission_service.cr` `PermissionService#@groups` (7) — copy-on-write immutable `Hash`; only `load!` mutates in place; all runtime mutators `dup`, save, and swap under `@save_lock`.
  - `src/lavinmq/mqtt/publish_context.cr` `PublishContext#@outcomes` (1) — strictly fiber-confined per `MQTT::Client` (`read_loop`, incl. `publish_will` rescue).
  - `src/lavinmq/mqtt/session.cr` `Session#@subscriptions` (6) — all accesses guarded by cross-object `@vhost.@definitions.@definitions_lock`.
- **`MT006_LOCK_ORDER_CYCLE` (1):** `src/lavinmq/mqtt/session.cr:410:9` — `attach` takes `@client_lock -> @msg_store_lock` and releases `@msg_store_lock` before `queue_ack`/`persist_username`; nothing under `@msg_store_lock` acquires `@client_lock` or calls `client=`/`detach`.
- **`MT007_UNGUARDED_FIELD_ACCESS` (1):** Empty-file macro getter `LavinMQ::MQTT::Client#socket` (immutable socket ref).

### Submodules with 0 Remaining Entries
`client` (0), `config` (0), `etcd` (0), `http` (0), `message_store` (0), `shovel` (0).

---

## 3. Ratchet Delta & Verification Results

### Baseline Ratchet Delta (`formal/mt_baseline.json`)

| Rule | Before (`96bc3e6`) | After (`audit-triage-fixes`) | Delta |
|------|-------------------|------------------------------|-------|
| `MT000_CHANNEL_ALIAS_AFTER_SEND` | 2 | 2 | 0 |
| `MT001_MULTIWORD_TEARING` | 22 | 15 | -7 |
| `MT002_COLLECTION_RACE` | 156 | 24 | -132 |
| `MT003`–`MT005`, `MT008` | 0 | 0 | 0 |
| `MT006_LOCK_ORDER_CYCLE` | 1 | 1 | 0 |
| `MT007_UNGUARDED_FIELD_ACCESS` | 33 | 15 | -18 |
| **Total** | **214** | **57** | **-157 (-73.4%)** |

*(Initial sweep before `--update-baseline` reported `resolved=171, unchanged=43, new=13`; all 13 newly matched entries were verified false positives: 10 line-number shifts of previously audited FPs in `amqp/client.cr`, `amqp/queue/queue.cr`, and `mqtt/session.cr`; 2 `@policy_lock`-guarded staging fields `@pending_max_length`/`@pending_max_length_bytes` in `mqtt/session.cr:54-55`; and 1 immutable `BoolChannel` reference `@has_capacity` in `amqp/consumer.cr:235`. After reverting `Queue#message_count` locking in Wave 2 to fix the `PolicyChurnQueue` deadlock, `Queue#message_count:853` returned to the baseline as a verified 4-byte aligned `UInt32` FP, bringing the final count to `57`.)*

### Wave 2 Integration Fixes
1. Replaced `Fiber::ExecutionContext::Parallel.new` with `spawn` on the default multi-threaded scheduler in `spec/federation_spec.cr` and `spec/shovel_spec.cr` to eliminate OS thread leaks in Crystal `1.22.3` (`spec/federation_spec.cr`: 5 examples, 0 failures; `spec/shovel_spec.cr:2775`: 1 example, 0 failures under `CRYSTAL_WORKERS=4`).
2. Updated `spec/connection_spec.cr:315-339` to read `client.@last_sent_frame_ms.get(:acquire)` and `client.@last_sent_frame_origin` after `AMQP::Client#@last_sent_frame` was replaced with an atomic offset (`AMQP-MT-02`).
3. Updated `spec/channel_spec.cr:216` from `AMQP::Client.start(port: amqp_port(s)) do |conn|` to `conn = AMQP::Client.new(port: amqp_port(s)).connect` (+ `ensure conn.close`) to avoid a Crystal `1.22.3` `AMQP::Client::Connection+ <- AMQP::Client::Connection` downcast ICE when compiled alongside `AMQP::Client::UnsafeConnection` in `spec/connection_spec.cr`.
4. Updated `StreamMessageStore#push` (`stream_message_store.cr:300,305`) and `drop_segments_while` (`stream_message_store.cr:400`) to maintain `@empty`, keeping `Queue#add_consumer` (`queue.cr:1656`) and `Queue#rm_consumer` (`queue.cr:1694`) lock-free (`@empty.value`). Resolves all 56 `Stream` consumer hang failures without deadlocking `spec/consumer_spec.cr:322` (which holds `@msg_store_lock` across `subscribe`).
5. Reverted `src/lavinmq/http/control_socket.cr:146` from `URI.decode` back to `URI.decode_www_form`, matching `src/lavinmqctl/cli.cr:772` (`URI.encode_www_form(member)`) and fixing `spec/control_socket_spec.cr:211`.
6. Restored `Queue#message_count` (`queue.cr:853`) to non-blocking `@msg_store.size.to_u32` (4-byte aligned `UInt32`), resolving the `spec/queue_policy_churn_spec.cr:163` deadlock and preventing stats/metrics stalls during `@msg_store_lock` critical sections.

### `./formal/verify.sh --force-lean` (Exit 0)
- `Baseline ratchet PASS: 0 new findings (unchanged=57, resolved=0, filtered=0)`
- `Swept 494 types, 5343 functions -> 57 diagnostics`
- `Drift check PASS: 5 slice(s) clean ["m1_core", "prefetch", "pure_models", "raft", "storage"]`
  - `pure_models`: unchanged (`4ab8d71410a1`, 2 types, 25 funcs)
  - `m1_core`: `02a1263fe4c0` (11 types, 73 funcs) — error-path cleanup in `PacketIdLog#load`; no Lean model change needed
  - `prefetch`: `d9375875dbc2` (9 types, 177 funcs) — `@capacity_lock` tightens atomicity matching `lavinmq_consumer_prefetch_never_stalls`
  - `raft`: `b12991ceb773` (43 types, 535 funcs) — clamping/saturation matches `safeRaftNextIndex_no_overflow`
  - `storage`: `51c04d375b26` (13 types, 203 funcs) — partial-tail truncation & ack dedup align with `lavinmq_storage_recovery_idempotent` and `lavinmq_storage_drops_partial_tail`
- `lake build`: Build completed successfully.
- `audit_axioms.sh`: PASS (`lean4checker --fresh`, axiom whitelist `{propext, Quot.sound, Classical.choice}`, syntactic TCB scan, and `*_nonvacuous` witnesses all succeeded across 2 module(s)).

### Full Test Suite (`make test LIBGC=`)
- **PASS (Exit 0, seed `2945`, 3:03 minutes):**
  - `[0] 920 examples, 0 failures, 0 errors, 2 pending`
  - `[1] 920 examples, 0 failures, 0 errors, 4 pending`
  - `[2] 920 examples, 0 failures, 0 errors, 6 pending`
  - `[3] 919 examples, 0 failures, 0 errors, 4 pending`
  - **Total: `3679 examples, 0 failures, 0 errors, 16 pending`**
