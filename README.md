# br-service-engine

> [!IMPORTANT]
> **This repository is maintained for BotResources and its authorized clients.**
> It is published under Apache-2.0 and made available read-only for visibility and
> reuse. The Apache-2.0 license governs your rights to use, modify, and fork the code;
> the rest of this notice describes our operational stance, not a legal
> restriction.
>
> **We do not accept external pull requests, issues, or support requests.**
> Issues and Discussions are disabled. PRs from accounts that are not on the
> internal contributor allowlist will be closed without review. Forks are
> permitted by Apache-2.0 and we do not (and cannot) prevent them; we simply do not
> monitor, support, or accept contributions from forks outside the BR
> commercial relationship.
>
> - Clients with a commercial relationship: contact your BR account manager.
> - Security reports: see [SECURITY.md](SECURITY.md) (private email channel).
> - This is not a community-supported project. No support is provided through
>   GitHub.

The reactive personalized delivery and process skeleton a service built on it
runs on — sessions, cohorts, impacts, projection, diff, multi-pod fan-out,
streaming sources, boot, relays, cron, and mirror supervision. Two crates share
one workspace version: the `service-engine` library a service builds on, and
`conformance-service-engine`, its black-box conformance battery run against real
PostgreSQL and NATS JetStream. Not published on crates.io and shipped as no
image and no CLI: the git tag is the release (`v0.4.1` and earlier, `br-service-engine/v{version}` after).

## Install

A service depends on the `service-engine` library only. `conformance-service-engine`
is not a kit to import: it is this repository's own executable spec and lives here.

```toml
[dependencies]
service-engine = { git = "https://github.com/BotResources/br-service-engine", package = "service-engine", tag = "br-service-engine/v0.6.0", version = "0.6.0" }
```

The `version` beside the `tag` is required: a tag-only git dependency carries a
`*` version requirement, which `cargo-deny`'s `wildcards = "deny"` rejects. The
engine has its own version line and depends on `br-rust-common` alone; each
engine release pins one exact `br-rust-common` tag per crate it uses
(`{crate}/v{version}`) up from 0.4.2, one workspace tag `v1.3.0` before.

| Engine version | Per-crate tags |
|---|---|
| 0.6.0 | `br-core-auth/v0.1.0`, `br-core-integration/v0.1.0`, `br-core-kernel/v0.1.0`, `br-core-scope/v0.1.0`, `br-scope-declaration-contract/v0.1.0`, `br-util-axum-readiness/v0.1.0`, `br-util-observability/v0.1.0`, `br-util-postgres/v0.1.1` |
| 0.5.1 | `br-core-auth/v0.1.0`, `br-core-integration/v0.1.0`, `br-core-kernel/v0.1.0`, `br-core-scope/v0.1.0`, `br-scope-declaration-contract/v0.1.0`, `br-util-axum-readiness/v0.1.0`, `br-util-observability/v0.1.0`, `br-util-postgres/v0.1.1` |
| 0.5.0 | `br-core-auth/v0.1.0`, `br-core-integration/v0.1.0`, `br-core-kernel/v0.1.0`, `br-core-scope/v0.1.0`, `br-scope-declaration-contract/v0.1.0`, `br-util-axum-readiness/v0.1.0`, `br-util-observability/v0.1.0`, `br-util-postgres/v0.1.1` |
| 0.4.2 | `br-core-auth/v0.1.0`, `br-core-integration/v0.1.0`, `br-core-kernel/v0.1.0`, `br-core-scope/v0.1.0`, `br-scope-declaration-contract/v0.1.0`, `br-util-axum-readiness/v0.1.0`, `br-util-observability/v0.1.0`, `br-util-postgres/v0.1.1` |

The engine API names types of these crates (`Passport`, `Actor`, `EventCoords`, `CommandCoords`, `Readiness`), so a service moves its pins together: in one change it re-pins every `br-rust-common` crate it names to the tags of this table and writes the engine pin as `br-service-engine/v{version}` (`br-service-engine/v0.6.0` for this release). A service left on `v1.3.0` or `v1.4.0` gets two copies of each type and stops compiling.

| Engine version | `br-rust-common` |
|---|---|
| 0.4.1 | `v1.3.0` |
| 0.4.0 | `v1.3.0` |
| 0.3.4 | `v1.3.0` |
| 0.3.3 | `v1.3.0` |
| 0.3.2 | `v1.3.0` |
| 0.3.1 | `v1.3.0` |
| 0.3.0 | `v1.3.0` |
| 0.2.0 | `v1.3.0` |
| 0.1.0 | `v1.3.0` |

## Module map

The engine is one crate laid out one module per capability. The multi-pod
delivery core (`transport`, `render`, `session`, `cohort`, `population`,
`accumulator`, `housekeeping`, `relays`, `mirror`, `principal`, `projector`) and
every author-facing surface in the table below are implemented and
battery-backed.

| Module | Responsibility |
|---|---|
| `engine` | `Engine::boot` and the `register_*` / `contribute_scopes` / `declare_scopes` / `register_principal_fact` / `erase` surface; `engine::boot` also holds the boot kit (`run_service` / `BootPlan`) — the one call from a service `main` that dispatches on argv over three entry points: `migrate` (owner role, from `DATABASE_URL_OWNER` only, applies the engine, library and service migration sets in that order, waits for the app role, grants it every schema), `serve` (app role, refuses an unmigrated store and names the pending set, derives `message_retention` from the bound streams, installs logging + `/livez` + `/metrics` + `/sdl`, handles `SIGTERM` and `SIGINT` as a graceful shutdown (the path of `Engine::shutdown_handle`; a signal that arrives while it is still booting exits `Ok` before it serves), and serves), and `schema` (prints the SDL, touches no infra). A service reads no engine env by hand: `EngineConfig::from_env()` reads the ops contract in one place |
| `nats` | Engine-owned NATS: stream/bucket bind, KV read/write/watch, outbox publish |
| `inbound` | Inbound NATS loop: durable consumer, poison/dead-letter, `Disposition` |
| `pipeline` | Direct write pipeline; `Mutation` / `Reaction` / `Bulk` contexts; `OneShot` |
| `persistence` | `Persistence` trait + `Aggregate` (`Clone`); CRUD, soft-EDA and full-EDA behind one trait; a **required** non-locking `read_many` (one batched read per call — `WHERE id = ANY($1)` for a row store; there is no per-key default, so a store must write `read_many` to compile, and its contract is set-based: one statement per call, never one per key — the compiler checks that it exists, not how many statements it issues) with `load` on the blanket `PersistenceExt` as the one-key `read_many` (not overridable, so the mutation path, render and the gated reads read a row one way), `save`/`create`, a `lock` the write pipeline calls before `load` (default no-op; the reference stores implement it as `Self::row_lock(conn, table, key)`, the defaulted `SELECT … FOR UPDATE` helper (which locks the row by its `id` column), as an optimisation — the engine already takes a per-key transaction advisory lock in the pipeline's `cx.load` / `cx.load_many` (`Ops`), never in `PersistenceExt::load`, so a lock-less store still serialises its writers while a direct `Store::load` call serialises nothing), and a `delete` the pipeline calls from `cx.delete` (default refuses with `EngineError::DeleteUnsupported`, so a store that never deletes writes nothing); log-style events reach `save` via `Aggregate::pending_events` |
| `error` | `EngineError`, flat for the faults a service meets (`Config`, `Db`, `Service`, `Encode`, `Decode`, `Blob`, …), with capability groups carried as variants: `AccumulatorError` (chunks and seals, `EngineError::Accumulator`) and `CompositionError` (graphql schema composition and root prefix, `EngineError::Composition`); `AttachError`, `TransportError` / `RelayError`, `DecodeError` / `CronError`; `describe`, the one renderer of an error and its `source()` chain, each cause written once |
| `full_eda` | the full-EDA kit: `EventSourced` (a slice's aggregate declares `NOUN`, `EVENT_VERSION`, a `SNAPSHOT_EVERY` cadence, `to_snapshot`/`from_snapshot`, `genesis`, `apply`, `check_hydrated`, `upcast`) and `FullEda<T>` — a `Persistence` implementation over the engine's own generic `event_log` + `event_snapshot` tables (keyed by noun). Generic append with seq arithmetic and per-key uniqueness, replay from the snapshot with the hydration barrier, a configurable snapshot cadence (not on every save), the upcasting hook, and `full_eda::erase` (rewrite a person's events in place, then re-snapshot from a genesis replay of the rewritten log in the same transaction). `full_eda::keys::<T, _>(cx)` lists a noun's keys for a window `populate`, at most the populate's ceiling (`cx.limit_all()`). A slice sets `type Store = FullEda<Self>` and writes no persistence SQL |
| `gate`, `visibility` | `Gate`/`Reason` (a reason code is `SCREAMING_SNAKE_CASE` matching `^[A-Z][A-Z0-9_]+$`, validated in `Reason::new` — a mistyped literal is a compile error — and `Reason::parse` for a code decoded from the wire), `Affordances`, the `gated!` macro and `check_gates_match_affordances` (affordance == mutation check, one function); `Visibility` cohorts/memberships deriving the `visible` filter from one declaration (the trait has no in-memory window builder: a window is read through the store's `CohortIndex`), with `check_window_matches_visibility` holding a window to that filter in a test; the derived window shape (`LIVE`/`DEPS`), the `CohortIndex` read seam (`keys_in_cohorts(conn, cohorts, ceiling)`, which binds `ceiling.limit()` as its `LIMIT`) plus `view::cohort_window`/`windowed`, and `Unrestricted<_, _, Why>` carrying an `open_access!` `AccessReason` |
| `accumulator` | Accumulated lane (lane A): `register_accumulator`, the `STREAMING_{service}` stream bound at boot, one ephemeral consumer per pod folding `(key, seq, chunk)` frames into Postgres, `Ops::seal*` and the seal marker |
| `presence` | Presence lane: `EPHEMERAL_*` bucket, `register_presence`, `cx.present` |
| `offer` | `Offer` trait (`VERSION`), `register_offer`, `register_offer_trigger::<O, T>` (a `T: OfferTrigger<O>` in the offer's own slice re-publishes the offer when it changes; its `row_key()` names the offer row's store key and its `key_from()` the offer's KvKey), leader-drained dirty keys, versioned watermark, boot + periodic reconcile, `OfferManifest` published at reconcile |
| `mirror` | `register_mirror` over the direct KV watch into `known_*`: multi-offer `keyed_by` join, `Project::project(cx, keys)` called once per lead transaction with every key the transaction touches (one live change's keys, or every key of a rescan), `Projection::replace_rows` (full-row set diff inside a declared `RowScope` — `RowScope::any_of(column, keys)` for a batch, `RowScope::by(col(..))`, `.and(col(..))` for more columns, or the written-out `RowScope::whole_table()`: stages exactly the rows inserted, changed on any column, or deleted, returns `Written::{Changed, Unchanged}`, and costs one upsert per ~30,000 bound values plus one delete per call, whatever the number of keys) as the one row write, `Projection::conn` plus `impact_*` for hand SQL, `KnownRow::PRINCIPAL` (the uuid key column whose principal's facts a staged row also refreshes), `require_key`, offer-manifest and per-value `wire_version` verdicts (dead-lettered, readiness-neutral), leader-gated projection, per-bucket stream identity + boundary watermark, watch-from-boundary, periodic reconcile |
| `blobs` | Object-storage references, `register_blobs`, presigned URLs, reaper |
| `scopes` | scopes assembled from the slices' `contribute_scopes` (`declare_contributed_scopes`); the `declare_scopes` handshake gates readiness |
| `erase` | `Erasable` and `engine.erase(person)` (person-erasure only) |
| `dyn_compat` | Type-erasure wrappers behind the registries (`ErasedProjector`/`ErasedAccumulator` and their adapters) |
| `view` | ergonomic projector surface: a `Projector` declares `type Noun`/`type Store`, a typed `Query`, `type Visibility`, `async fn populate(cx, q)` and `project(row, principal)`; the engine loads the noun's rows through `Persistence::read_many`, applies the projector's `visible` gate (defaulting to the `Visibility` declaration) before projecting so a row that leaves the principal's cohorts becomes a `Remove`, and `ViewProjector` owns `Facts`, the `LoadScope` match and derives `name`/`nouns`; a view that joins a mirror declares `fn inverse(foreign) -> Inverse` (`Keys`/`Query`/`Lookup`/`None`, default `None`). The low-level `projector::Projector` is the join escape hatch |
| `page` | the window arguments of a paged view: `WindowSize` (a GraphQL `Int` argument refused below 1 with `WINDOW_SIZE_INVALID`, and refused on decode; built in Rust with `WindowSize::new(u32) -> Result<_, WindowSizeOutOfRange>`, which refuses 0 and anything above `WindowSize::MAX`, `i32::MAX`, the largest GraphQL `Int`) and `Page<K>` (`before` cursor + size, carried in a view's `Query`; `population(keys)` for the shape: an open head without a cursor, a fixed ordered page behind one), and `KeyCeiling`, the most keys a `populate` needs to read (`window_capacity + 1` at attach, at a one-shot window fetch and at a raw one-key `fetch`, `KeyCeiling::NONE` for a repopulation after attach); a view binds `cx.limit(&page)` from `view::Populate` as its `LIMIT`: the page size under that ceiling, and a populate with no page binds `cx.limit_all()`, the ceiling itself |
| `session` | `attach` of an `AttachRequest` (the principal and its `WindowSpec`s; `WindowSpec::view::<V>(&query, rls)` encodes a view's typed arguments): one session per subscription, its `SessionId` minted by the engine, its window what `populate` returns for the arguments, refused with `AttachError::WindowTooLarge` above `window_capacity` and never ended for its size after; the `SessionStream` delivers `Reset` / `Upsert` / `Remove` on a contiguous revision, and dropping it releases the session at the next pass |
| `readiness` | `Readiness`/`ReadinessHandle` and the `/readyz` route, re-exported from `br-util-axum-readiness` (the engine holds no copy); the shared crate's `readiness: UP` / `readiness: DOWN` tracing wording is the one the black-box battery greps |
| `db` | `connect_pool` + `validate_database_tls`: the engine's pooled Postgres connect, thin calls to `br-util-postgres`, secure-by-default (remote hosts need TLS; `TRUSTED_NETWORK_HOSTS` is the per-host opt-out) |
| `graphql` | async-graphql kit; `compose_service!` (one line per slice generates the merged roots + `register`, with a mandatory `prefix = <snake_ident>;` and a `slice … from <lib>::<macro>` arm that embeds a library slice at the host's prefix and principal), `RootPrefix` (validate + `owns`, declared once and gated at `assemble`/`verify`, boot errors `CompositionError::{RootPrefixInvalid, RootPrefixUndeclared, RootPrefixRedeclared, RootFieldOutsidePrefix}`), the generic `gated! { generics [P: …] ; … }` and `subscription_union! { generics [P: …] ; … }` arms so a library writes its gate and delta union once over the principal, `pastey` re-exported for library slices, `app` answering `POST /graphql` as JSON or — on `Accept: text/event-stream`, the gateway's subscription leg — as a graphql-sse stream bounded like a `/graphql/ws` session, `run_with` boot, the edge (`/livez` + `/metrics` + `/sdl` and the HTTP metrics layer beside `app`) mounted by `serve` (`with_edge_observability` is crate-private), typed `Query` context (`fetch_view::<View>(key)`, one row read through `load_visible` and projected, never the view's population; `fetch_view_window` over a typed `Query`, a window above `window_capacity` refused with `WINDOW_TOO_LARGE` as at attach; the raw projector's `fetch` / `fetch_json` decide membership from the projector's default window, read under the same admission ceiling and refused with `WINDOW_TOO_LARGE` above `window_capacity`, so a large collection is read by key through a view; `load_visible::<View>(key)`, one aggregate behind its view's `Visibility` and RLS regime; `behind::<View>(&key).read(|parent, conn| …)`, hand SQL that runs only behind a parent the principal can see, in the parent's snapshot (the one type argument is the view; the closure's types are inferred); `read_under_rls(|conn| …)`, hand SQL in a `REPEATABLE READ READ ONLY` transaction under the principal's RLS context; `GraphqlState` exposes no pool, so a resolver reads through these or a view), per-projector typed subscription union, `SliceFragment::derive` reading each capability's root fields and owned object types from its `#[Object]` impls, the composed schema parsed and gated against the fragments at boot (unclaimed root field or object type fails loud) — the subscription delta-envelope object types are derived from any union that also lists `LanesPaused`/`LanesResumed` and exempted from the gate, so two subscription slices share one delta union with no synthetic slice; async-graphql's `custom-error-conversion` on, so `?` converts an engine refusal (`Reason`, `MutationError`, `AttachError`, `WindowSizeOutOfRange`) to its coded error, and `?` on any other error type does not compile — except a bare `String` or `&'static str`, which async-graphql still converts to an error with no code, so a refusal the engine has no type for goes through `coded_error` and a fault through `or_internal`; `OrInternal::or_internal(context)` for a fault (`INTERNAL`, cause logged); `coded_error`/`forbidden` for a refusal the engine has no type for; each slice's SDL fragment is emitted as a committed `schema.graphql` |

No `register_*` method or engine gesture returns `EngineError::NotYet`; every
author-facing surface is implemented.
`register_reaction` records a reaction and
derives its inbound subscription, and the engine-owned inbound loop (durable
consumer, ack-after-durable, `Disposition` routing, poison budget with the
`service_engine.dead_letter` table and its retry/discard gestures, the
per-(producer, reaction, key) sequence guard beside the idempotency claim) runs
over it. Each inbound consumer and the lane-A ingress task run under a
supervisor: a consumer that ends, errors or panics is restarted with bounded
backoff (one log per step, never a hot spin), and past a consecutive-failure
threshold the supervisor lowers readiness with
`REASON_INBOUND_STOPPED` so a dead consumer never leaves the pod deaf while it
reports ready; on shutdown a consumer naks its pulled-but-unprocessed frames so
they redeliver to a live pod. A handler that panics is caught at dispatch, rolled
back and dead-lettered as a terminal frame, so one panicking reaction never
becomes an invisible poison that redelivers every `ack_wait` with readiness UP.
This catch relies on the default `panic = "unwind"`: a build that sets
`panic = "abort"` turns a handler panic into a process abort, so the pod exits
and is rescheduled rather than dead-lettering the one frame — keep the unwinding
profile for a service that wants a single panicking frame parked instead of a
pod restart.
`cx.principal` returns a typed `PrincipalUnresolved` (terminal) rather than
panicking when a message carries no resolvable sender; `cx.try_principal`
returns `None` for the same case, for a reaction that does not need a sender. The
frontier itself refuses a frame with no `br-core-integration` envelope at
`Incoming::identify` (terminal — one dead-letter row and a `Term`), so a reaction
never runs on a frame that carries no sender at all. The `service_engine.dead_letter`
table is the one table for every source of work: inbound reactions, scheduled
messages, cron ticks, a persistently stuck mirror, an outbox row that keeps
failing to publish against a reachable broker, and a render frame that hit a
stored document a projector could not render all record there
(`DeadLetterSource::{Reaction, Scheduled, Cron, Mirror, Outbox, Render}`), each staging an
ops-view impact and incrementing `service_engine_dead_letters_total` by source. A
frame is terminated only once its dead-letter row is durably written: if that
write fails (Postgres unreachable) the frame is nak'ed, not terminated, and the
broker redelivers it until the table can record it, so an accepted message is
never lost to a transient store outage.
`register_mutation` and `register_bulk`: a GraphQL mutation and a
NATS command run **one** direct write pipeline — load, gate (the affordance
function in deny mode), domain command, `save` through the `Persistence` trait,
stage impacts (`cx.impact_caused` / `cx.impact_at` / `cx.impact_all`), stage
outbox rows (`cx.emit` / `cx.command`), commit, respond — under `lock_timeout`
below the consumer's `ack_wait` (a lock timeout is retryable, `nak`). The NATS
command entry adds two rows to that same effect transaction that the GraphQL
entry has no message for: the idempotency claim on the message id and the
per-(producer, reaction, key) sequence guard, so a redelivered command is a
no-op and a reordered one is dropped; a GraphQL mutation carries neither a
message id nor a producer sequence and runs the pipeline once per call by
construction. `ack_wait` and `max_ack_pending` are fields on
`EngineConfig` (defaults 30 s and 256) that build the inbound consumer, and boot
validation refuses a `lock_timeout` that is not strictly below `ack_wait`, so a
pipeline transaction can never still hold its row lock when the consumer
redelivers the frame. The synchronous channel answers `{ success }`, a typed
`MutationError` carrying the gate's `Reason` code, or a typed `OneShot` secret
(which never enters a view, impact, offer or event). `cx.schedule_at` stages a
scheduled reaction the beat fires on the database clock; a scheduled row carries
a per-row `attempts` count and is published isolated from the rest of its batch —
one row claimed per transaction, published through the same ack-timeout seam as
the outbox — so one message that cannot publish against a reachable broker is
dead-lettered past its delivery budget rather than blocking every message behind
it at every beat, and the next due row still fires. A publish failure observed
while the broker is unreachable — or an `Unanswered` publish against a connected
broker whose JetStream cannot answer — costs the row no attempt (the beat skips
`fire_due` while `Nats::reachable()` is false, the same broker-state gate the
outbox relay reads), so a scheduled row waits out an outage or an
unavailable-JetStream window without spending its budget and fires on return. A cron tick that fails is dead-lettered once per slot (it is never
re-run, the slot is already claimed and completed), and a mirror stuck past its
restart threshold records too — all into the one dead-letter table with an
ops-view impact. The engine starts the inbound loop at boot, after
the scope handshake, so a booted engine with registered reactions consumes with
no test-support seam.
All three persistence styles fill the same `Persistence` trait behind the
one-arg `cx.save` / `cx.create`, so one mutation handler runs unchanged over
CRUD, soft EDA (the state row plus an appended fact per change) and full EDA (an
event log whose synchronous projection is a snapshot row, and that snapshot row
is the locked state row). The command's events reach `save` through the default
`Aggregate::pending_events` (`&[]` for CRUD), never through the pipeline. A style
writes the state row (or the events and snapshot) in the one transaction the
pipeline opened and never opens its own, so a foreign-key, unique or
check-constraint failure rolls the state and its events back together. Those
domain constraints live on a CRUD or soft-EDA slice's own state table; the
full-EDA kit's generic `event_snapshot` (jsonb, keyed by noun) carries only the
structural `(noun, key)` primary key and the log the `(noun, key, seq)` one, so a
full-EDA slice enforces uniqueness and integrity in the aggregate's write-time
gate and its hydration barrier, not in a declared FK/unique/check on the state.
Both
reads are non-locking — `read_many` is a plain batched read and `load` derives
from it — so the render side takes no row lock, whatever the author writes. The write
pipeline serialises concurrent commands on one key itself: before `load` it takes
a transaction advisory lock keyed on the aggregate's store type and its
JSON-encoded key — `pg_advisory_xact_lock` over an FNV-1a hash of
`(store type, key)` with a domain tag and a byte separator between the parts, so
two keys or two store types never collide onto one lock — held until the
pipeline transaction commits or rolls back. So concurrent commands on one
aggregate serialize in **every** style even when the store's `Persistence::lock`
is the default no-op. A store that also wants the row itself locked implements
`lock`, in the common case as `Self::row_lock(conn, table, key)` — the defaulted
`SELECT … FOR UPDATE` helper the engine ships, which matches the row on its `id`
column — which pins the row image on top of the advisory lock. That is the one lock domain: every write to an aggregate's rows
goes through the pipeline's `load`/`save`/`delete`, so a raw `SELECT … FOR UPDATE`
or `DELETE` issued outside that path locks rows the pipeline does not know about
and bypasses every policy — a CAS column is a symptom of a second domain, not a
remedy. The advisory lock, like `lock`, runs inside the pipeline transaction under
`lock_timeout`, so a contended write that waits past the timeout is retryable, not
stuck; a render frame never waits on it. `read_many` is required and
has no per-key default, so the read of N keys costs one statement per call (two
for `FullEda<T>`), never one per key: a CRUD or soft-EDA store reads its table
with `WHERE id = ANY($1)`, and `FullEda<T>` reads every requested snapshot with
one statement and every event logged past those snapshots with a second one —
skipped when no requested key has a snapshot, so the key-reuse check before a
create costs one statement — then replays each key forward. The compiler checks
that `read_many` exists, not that it is set-based: a `read_many` that loops one
query per key still compiles, and one statement per call is the store's contract.
The read is the only batched part of `load_many`: it still takes its locks first,
per key and in key order — one transaction advisory lock per key, plus one
`Store::lock` statement per key for a store that implements `lock` — and a render
frame takes none. `load` is not a `Persistence` method: it is
`PersistenceExt::load`, implemented once for every store as the one-key case of
`read_many`, so a store cannot override it and reads a row one way on the
mutation path, on the render path and behind `Query::load_visible` /
`Query::behind`. Bring `PersistenceExt` into scope (it is re-exported at the crate
root) to call `Store::load` directly.

`cx.load_many::<A>(&keys)` loads several aggregates of one noun in the one
pipeline transaction, each locked for the transaction, so a handler can judge
their invariants and commit their writes together with no partial visibility and
**without a global advisory lock of its own**. The keys are deduplicated and then
locked in ascending order of their encoded bytes before any row is read; because
every transaction that touches an overlapping set takes the shared locks in that
one order, two concurrent multi-aggregate writes cannot deadlock. That ascending
`(store type, encoded key)` order is the engine's global aggregate-lock
discipline: to hold aggregates of *different* nouns in one transaction, call
`load`/`load_many` in that same order. Absent keys are omitted from the result,
as for a batched read.

After every `save`/`create`, inside the transaction and before the commit, the
engine runs the **post-save policy** registered for that aggregate, if any
(`register_post_save_policy::<A>`). The policy is pure domain logic over a
`Saved<'_, A>` — `next` is the aggregate the pipeline just saved, `prior` is the
stored image the pipeline loaded (`None` on a create), and `events` are its
pending events. It reads the transition (`saved.transitioned(|a| …)` compares a
projection of `prior` and `next`), can stage impacts, commands and
events, or `PostSave::refuse(reason)` the write — a refusal rolls the transaction
back and answers the mutation with that `Reason` code (a refusing reaction is
dead-lettered with it). It cannot save, so it cannot recurse. This is the engine's
answer to cross-slice wiring that a slice was meant to call and never did: a slice
declares its aggregate *subject* to a policy with `require_post_save_policy::<A>`,
and boot fails with `EngineError::UnhonouredSeam` unless some slice registered one
— the same registration gate the schema type check applies, so a missing interlock
is a loud boot error instead of a silent absent call.

A hard delete goes through `cx.delete(&aggregate)`. The engine runs the
aggregate's **post-delete policy** (`register_post_delete_policy::<A>`, declared
with `require_post_delete_policy::<A>`, over the same `Saved` and `PostSave`), then
issues `Persistence::delete(conn, key)`, then stages the aggregate's offer and blob
reconciliation — a refusal or a delete failure rolls the transaction back like a
save. A store's `delete` defaults to refusing with `EngineError::DeleteUnsupported`,
so a store that never deletes writes nothing; a raw `DELETE` outside `cx.delete`
is the second-lock-domain violation above, not an engine path. `cx.create` refuses
an already-held key under the same advisory lock with `EngineError::KeyReused`
(`KEY_REUSED`), so a creator-generated id is used once and the engine never
overwrites through create.

Full EDA does not hand-roll that log. The `full_eda` kit owns it: a slice
declares an `EventSourced` aggregate (its `NOUN`, `EVENT_VERSION`, the
`SNAPSHOT_EVERY` cadence, `to_snapshot`/`from_snapshot`, `genesis`, `apply`,
`check_hydrated`, `upcast`) and sets `type Store = FullEda<Self>`; the kit does
the rest over the engine's generic `event_log` and `event_snapshot` tables
(keyed by noun, shipped in the reserved migration range). `save` appends the
events with per-key seq arithmetic and, when the cadence boundary is crossed,
rewrites the snapshot — not on every save, so the snapshot lags the log by up to
`SNAPSHOT_EVERY` events. `load` reads the snapshot, replays the events above its
version, runs the aggregate's hydration check as the second barrier, and so
returns the same state whether the snapshot is fresh or lagging. The kit owns the
log's two gestures — upcasting an older event version at read time through the
aggregate's `upcast`, and `full_eda::erase`, which rewrites a person's events in
place (through a redactor the slice supplies) and re-snapshots each touched
aggregate by replaying the whole rewritten log from genesis in the same
transaction — not from the lagging snapshot, so a person folded into a snapshot
past a crossed cadence boundary leaves no residue behind — leaving the log
readable. The rebuild uses the aggregate's `genesis` (its create-time identity
with every event-folded field at zero), which is also the replay-from-scratch
seam. On the engine's own authority, an integrity (SQLSTATE class 23) or
data (class 22) violation raised inside a handler's `cx.save` / `cx.create` is
classified terminal whatever the handler's `Disposition` says, so a coarse
`Retry` cannot nak a constraint violation forever; a raw `cx.connection()` write
stays the handler's to classify. The render-side `read_many` and the
write-side `load`/`save` read one committed store — for full EDA both replay the
same snapshot and log — so a `fetch`, a session `Upsert` and a write-side `load`
return the same committed truth.
`register_accumulator::<A>` opens lane A: at boot the engine binds the
gitops-declared `STREAMING_{service}` stream (bind-only, fail-loud — readiness
stays DOWN if it is absent) and refuses to go UP unless `seal_retention` covers
the stream's `max_age`, so a straggler the stream can still redeliver always
meets a seal marker. A producer (typically an out-of-process runner) publishes
`(key, seq, chunk)` frames on `stream.{service}.{key}`; every pod runs its own
ephemeral consumer that folds each frame into the same Postgres-backed
accumulator as `Engine::push_chunk`, so late joiners replay from the store, the
verified `Ops::seal` writes the final record and a seal marker in one
transaction, and a chunk that arrives after the seal is refused on every pod.
The seal marker's high water is the declared `last_seq`, so a chunk that landed
beyond it fails the seal (`AccumulatorError::SealChunkBeyondLastSeq`, carried as
`EngineError::Accumulator`) rather than being dropped
after the producer was told it was durable, and re-sealing a key that already
carries a marker is refused with `AccumulatorError::AlreadySealed` instead of rewriting the sealed
record. A replay that cannot assemble a contiguous prefix up to `last_seq` fails
with `AccumulatorError::SealTruncated`; whether that is transient fold-lag worth retrying or a
permanent loss to report is the reaction's call, informed by `cx.delivered` — the
reference reply slice retries a bounded number of deliveries and then answers the
runner with a `SealFailed` event so it resends the finish, never nak-ing forever
into a silent dead letter (a hash mismatch is answered the same way, so the runner
republishes a corrected finish rather than dead-lettering silently). After the commit the
sealing pod purges the key's NATS subject
synchronously; the beat is the backstop that purges any sealed key still in the
stream if the pod died first. Name the stream with `EngineConfig::with_service`;
a serviceless engine that registers an accumulator fails loud at boot
(`AccumulatorError::AccumulatorWithoutService`) rather than silently folding in process with no
stream to bind. `register_presence` binds the
`EPHEMERAL_{service}` bucket at
boot (bind-only, fail-loud), every pod watches it, and put/expiry reach sessions
as `Upsert`/`Remove` through the same session/render machinery as every other
lane; name the bucket with `EngineConfig::with_service`. With `register_offer`,
a saved or deleted noun that carries an offer stages the offer's dirty key in
the same transaction as the write (`service_engine.offer_dirty`; `cx.delete`
stages the same key so a deleted row retracts), the pod that holds the offer's
single leader lease — one fixed-slot row it renews at each drain, taken over by
another pod only once it expires — drains those keys right after the render pass
that follows the commit, as the outbox is drained, and again on every beat (the
catch-up for a key staged with no impact, a failed write or a lost signal),
claiming them skip-locked,
reading each key's current bucket revision, then resolving the row image in a
short fenced transaction — the revision is observed before the image, so a write
landing between the two bumps the revision and loses the compare-and-set rather
than regressing the bucket — then putting or retracting the published value on the
`PUBLISHED_LANGUAGE` bucket outside any transaction (a `create` for an absent key
or a compare-and-set on that observed revision, a failed set left dirty for the
next drain), and finally raising the per-key watermark and deleting the marker in
a small fenced transaction that asserts the lease — so a concurrent write to an offered noun never waits on the
drain and a leader frozen past its lease fails its writes rather than regressing
the bucket. A `register_offer_trigger::<O, T>` stages the same dirty key from a
*second* aggregate `T` in the offer's slice, so the offer re-publishes when a fact
it derives from changes and not only when its own row does; `T` names the offer
row through `row_key()` (a typed offer-row store key the drain loads) and the
offer's KvKey through `key_from()`, so the trigger must live in the offer's own
slice. It reconciles the
bucket against the store on its first drain after boot and then every
`EngineConfig::with_offer_reconcile` period (re-putting stale keys, retracting
orphans), so a stable leader that never restarts still repairs out-of-band
drift and an emptied or rebuilt bucket is repopulated from the store. The
reconcile cadence is held in the leader's **process memory**, not the store, so a
leader restart or a failover re-runs the reconcile on the new leader's first
drain and then resets its own timer; reconcile is an idempotent repair, not a
scheduled commitment, so an extra reconcile after a takeover is harmless. The
version
lives in the offer's key for a breaking change (register a
second `Offer`). `register_mirror` projects one or more consumed KV offers into
`known_*` through the direct lane, joined by a `keyed_by` function. The engine
calls `Project::project(cx, keys)` once per lead transaction with every key that
transaction touches: the keys `keyed_by` yields for one live change, or every key
of a full rescan (boot, the periodic reconcile, a leader takeover). A projection
therefore receives a batch and writes each table once for the whole batch, so a
rescan of any number of keys costs the same statements as a rescan of one. A consumed
value is a typed `Consumed`, never raw JSON: a mirror that consumes
`serde_json::Value` is refused at registration (`EngineError::RawJsonConsumption`)
unless it sets `Consumed::RAW_JSON_ESCAPE_HATCH`, so the join always reads typed
rows (a typed value may still hold a `serde_json::Value` field). A `known_*` row
is written declaratively — implement `KnownRow` (`TABLE`, `NAMESPACE`,
`KEY` — the key column names, which a write whose `key()` names other columns is
refused against — and the value columns) and the engine generates the SQL behind
`Projection::replace_rows`, the one row write of the kit, which writes a set and
never one row per key. A write the kit cannot express runs through
`Projection::conn` with bound parameters, set-based over the batch, and stages its
own impacts with `impact_foreign` / `impact_resource` / `impact`. A known row's
impact key is always its key columns rendered and joined by `/`. `KnownRow::PRINCIPAL` is required: `None`, or
`Some(PrincipalColumn { column, deps })` when a principal fact loader reads the
table — `column` names a uuid KEY column (anything else is refused,
`EngineError::Config`) — and then every row the kit stages also stages
`PrincipalFactsChanged { principal, deps }` for the principal in that column, so a
change to one membership refreshes that member's facts and no other principal's.
`replace_rows(scope, rows)` replaces the set of rows whose `scope`
columns match — `RowScope::any_of("project_id", keys)` for the batch's keys (one
`= ANY($1)` over a typed array: uuid, text, integer or boolean values of one
type; an empty list matches no row and costs no statement), equalities,
`RowScope::by(col("project_id", id))` with `.and(col(..))` for each further
column — or the whole table, which is written out as `RowScope::whole_table()`;
no `RowScope` widens to the whole table by mistake. The replace is one multi-row upsert per
~30,000 bound values that writes a row only when
a value column differs (`IS DISTINCT FROM`, so every value column needs an
equality operator: a document column is `jsonb`, never `json`, and `xml` or
`point` columns cannot be value columns; a `json` column fails every write with
`operator does not exist: json = json`), then one delete of the scoped rows
the call did not name (a `NOT EXISTS` anti-join against the named keys, never a
per-row rescan of them, so a whole-table replace of 100k rows stays in the
second range), each returning the keys it touched — so it stages exactly
the rows inserted, changed on any column, or deleted, and nothing for an
unchanged set. It refuses (`EngineError::Config`) a row outside the scope, a null
scope column, an `any_of` over mixed or non-key values, two rows with one key and different values (keys compare by typed
column values, never by the `/`-joined impact key, so `("a/b", "c")` and
`("a", "b/c")` are two rows; an exact duplicate is written once), rows that name different value columns, and a key column that is
not a uuid, text, integer or boolean (the impact key of a deleted row is the
column's SQL text, which equals its rendering only for these). A producer that extends a shared type is consumed with
`Extended<Core, Ext>`: the project names its own extension as the second type
parameter and an unknown extension is denied at deserialization, never mirrored
as opaque JSON. A mirror joins one or more offers, and the producer's wire
version is checked two ways. An **engine producer** publishes an
`OfferManifest { prefix, version }` under `manifest_key(prefix)` (a sibling key,
outside the data prefix, `Offer::VERSION`) at every reconcile; the consumer reads
it at scan against `Consumed::manifest()` (`ConsumedManifest::accepts`,
`ManifestMismatch`) and, on a mismatch, dead-letters the whole prefix once
(`DeadLetterSource::Mirror`, keyed `(mirror, prefix)`) and leaves that prefix's
shadow empty; an absent manifest is the pre-0.3 producer case and is applied
silently. Because `manifest_key(prefix)` is a sibling outside the watched data
prefix, no watch event ever carries it, so the manifest verdict is re-evaluated
only at scan — boot and every periodic reconcile — and a producer version bump is
caught within one reconcile deadline, not instantly. For a **non-engine
producer** that carries a per-value version field,
the consumer declares `Consumed::wire_version(&value)`; the engine compares it to
`Consumed::VERSION` at scan and at watch and dead-letters a single mismatched
value (keyed `(mirror, key)`), leaving its shadow row absent while the rest of
the prefix projects. Neither verdict ever touches readiness — content is never a
readiness input.

What `Consumed::PREFIX` names follows the published language's key grammar,
where `/` and `.` both separate segments, and it takes one of two forms. A string
ending in a separator (`catalog/items/`, `catalog.item.`) is a **prefix**: the
mirror reads every key that starts with it, and its manifest key is the prefix
with the trailing separator replaced by `_manifest` (`catalog/items_manifest`,
`catalog.item_manifest`) — a sibling of the data, never under it, so a manifest
is never read as data and no data key is ever taken for a manifest. Any other
string is **one exact key** (`catalog.settings`, `catalog/_meta`), matched by
equality: a key beneath it (`catalog.settings.extra`) or sharing its characters
(`catalog.settingsx`) is not read. An engine offer always publishes a family
under a prefix, so a single key has no manifest and is judged against none;
a single key from a non-engine producer is versioned through `wire_version`.
Registration (`Mirror::validate`) refuses, as `EngineError::Config` naming the
mirror and the string, every form that is ambiguous or malformed: a string
ending in `_` or `-` (a prefix cut mid-segment, which would otherwise read as a
key nobody publishes), a single key ending in `_manifest` (it would read an
offer manifest as data), a leading separator or two separators in a row (an
empty segment), and a character outside `[A-Za-z0-9_./-]`. An offer takes the
same prefix forms — `/` or `.`, never a single key — and an engine refuses two
offers whose prefixes share one manifest key (`x/` and `x.`); across services
the manifest names its prefix, so such a collision reads as an offer mismatch
and dead-letters rather than passing silently. `Mirror::require_key::<C>(key)`
names one key under `C::PREFIX` (or `C::PREFIX` itself, for a single-key
consumption) as **configuration**: the mirror is not ready (`REASON_REQUIRED_KEYS`, `/readyz`
naming the key) until that key is present in the shadow, but nothing is
dead-lettered and no restart budget burns; the mirror stays converged and keeps
projecting. The projection is leader-gated: only the pod holding the mirror lease projects,
standby pods keep their shadows current and take over on lease loss. The mirror
persists a per-bucket watermark — the consumed stream's creation identity and
the last sequence `S` its read reached, committed with the projections in one
transaction — so a standby reports converged only once its shadows are loaded
**and** the leader has committed the boundary the standby's own boot read
captured, and the watch resumes at `S + 1` (not from now), so a put or retract
that lands between the read and the watch is not lost. A boundary of zero has no
history to resume from, so the watch it opens is future-only: the engine re-reads
the bucket's metadata **after** that subscription exists and reconciles if the
bucket gained a sequence, which is what closes the window on the boot where every
consumer's bucket is still empty. A watch that ends under the mirror is named in
the log and reopens all of them, rather than leaving one bucket unwatched until
the next scan. A periodic reconcile on
`EngineConfig::with_mirror_reconcile` repairs drift and reopens the watches from
the boundary it just read.

**Converged means bound, fully read once, and watched from the revision that read
reached — nothing about content.** A consumed prefix that reads empty is a
converged prefix with nothing in it: `known_*` follows the source and is
projected to empty, at boot or during a run, exactly as it follows any other
value. Empty is the normal state of every producer's first deploy, and a
producer in trouble is already visible on its own readiness, so the consumer
never judges the producer's content, never validates the producer's bucket
configuration, and never adds a second 503 to the producer's. Only a read that
fails or does not complete projects nothing: shadows, `known_*` and the
watermark keep their last converged state until the next successful read. A
bucket whose identity changed, or whose sequence is below the held watermark, is
the first-adoption case — a full read, a reconcile, then the new identity and
boundary are adopted — never a readiness failure and never an operator SQL. A
standby reads the leader's watermark the same way: an identity it never read is a
wait and then an adoption, never an error the supervisor would count as a restart,
and a row written before the identity column is read by its sequence alone, so a
rolling upgrade is never stalled behind a leader that can no longer write one.
Reconciling the persisted projection keys against the snapshot (`reconcile_keys`)
is the one behaviour of every scan; on a watch event the engine keys the change
against the shadows on both sides of it, so a retract whose projection key lived
only in the retracted payload still reaches `known_*`.

Scopes are assembled from the slices: each
slice contributes its keys with `engine.contribute_scopes(&[..])`, and
`declare_contributed_scopes` unions them into one `ScopeManifest` and runs
the boot scope-declaration handshake that gates readiness until Identity confirms
(`declare_scopes` remains for a service that assembles the manifest itself).
A bare key declares the key itself as its label and description i18n keys and
`platform_only = false`. A service that declares translated labels or a
platform-only scope contributes full specs instead —
`engine.contribute_scope_defs(&[ScopeDef::new(key, label_key, description_key)])`,
with `.platform_only()` on a `ScopeDef` the platform alone may hold — and names its
own i18n keys with `engine.describe_scope_service(label_key, description_key)`
(absent, both are the service key). `ScopeManifest::of_defs` and
`with_service_labels` are the same for `declare_scopes`. One key contributed twice
with two different specs is refused at boot (`ScopeError::ConflictingScope`).
`register_blobs` records a `BlobPolicy` per blob kind and, at
boot, binds the service's S3-compatible object-storage bucket (bind-only,
fail-loud, never created — configured with `EngineConfig::with_blob_storage`). A
kind whose `BlobPolicy::orphan_after` is shorter than the store's
`BlobConfig::upload_ttl` is refused at bind (`EngineError::BlobOrphanWindowTooShort`,
readiness `blobs.policy`): a shorter orphan window would let the reaper delete an
incomplete pending row while its presigned POST is still valid, so a late upload
would orphan an object no sweep ever sees — set `orphan_after >= upload_ttl`.
`cx.blob::<Kind>(name, content_type)` stages a blob **reference row**
(`service_engine.blob`: reference, object key, kind, content type, file name,
owner, size and state) inside the pipeline transaction, so it commits with the
referencing aggregate and a rollback leaves no row; it returns a typed
`UploadUrl` — an S3 SigV4 **presigned POST** carrying a policy whose
`content-length-range` is `[0, max_bytes]`, so an object over the cap is refused
by object storage at upload and can never land, and whose `Content-Type`
condition pins the reference row's recorded content type, so the object cannot be
uploaded under a different type than the row claims. `cx.blob_verified::<Kind>(name,
content_type, UploadExpectation { size, sha256 })` (and `blob_owned_verified`)
stages a **verified** upload: the POST policy then pins the exact byte count
(`content-length-range [size, size]`) and the SHA-256 checksum
(`x-amz-checksum-sha256`), so object storage refuses any body that is not those
exact bytes and only the intended object can land; `expect.size > max_bytes` is
refused at stage (`EngineError::BlobOverPolicy`) before any presign. A POST is one
part (≤ 5 GB, and in practice the request cap of the edge in front of the store,
100 MB behind Cloudflare). A larger verified file goes **in parts**:
`cx.blob_parts::<Kind>(name, content_type, UploadExpectation { size, sha256 },
part_sha256s)` (and `blob_owned_parts`) checks the declared parts against the kind's
`BlobPolicy::part_bytes` (every part but the last is exactly that size; a wrong count
is `EngineError::BlobPartsMismatch`, a size over `max_bytes` is `BlobOverPolicy`),
opens a multipart upload in the store and returns a `BlobParts`: the reference and
one `PartUpload` per part, a presigned `PUT` that signs `content-length` at the
part's size and `x-amz-checksum-sha256` at its SHA-256, so the store refuses a part
of other bytes. The client sets the checksum header (`PartUpload::headers`) and
never completes the upload: the reaper and `cx.promote_blob` list the parts the store
holds and complete it once every part has landed with its size; the reaper then
reads the whole object back, outside any transaction, and promotes the row only when
its size and SHA-256 match the expectation (the store keeps only a composite
checksum of a multipart object, so the whole-file digest is computed by that read).
Until that read has matched, the row stays `pending`, `promote_blob` answers
`NotLanded` and `head` answers `None`, so nothing reports it verified; a mismatch
fails the row and deletes the object, and so does a completion the store refuses
(`completion_refused:<code>`); after `orphan_after` the reaper aborts an upload that
never completed. A fault on one row in parts is counted in `ReaperRound.failures` and
the sweep goes on. `BlobPolicy::new(max_bytes, orphan_after)` takes the
default part size, 16 MiB (`DEFAULT_PART_BYTES`), which fits under that edge cap;
`with_part_bytes` sets another between 5 MiB and 5 GiB, and `register_blobs`
refuses a part size that would need more than 10 000 parts for `max_bytes`. The
upload is opened before the mutation commits: a mutation that then rolls back leaves
an empty upload no row names, which MinIO's stale-upload expiry frees (24 h by
default; AWS S3 needs an `AbortIncompleteMultipartUpload` lifecycle rule). The
store client gives up on connecting after 10 s and on a call that receives nothing
for 60 s. `BlobConfig` may carry a
`public_endpoint`: the upload POST URL and the download presign are then signed
for that browser-facing host (SigV4 signs `Host`), while the engine's own bucket
HEAD/DELETE stay on the internal in-cluster host. For an **unverified** kind the
presigned POST stays valid for its whole `upload_ttl` even after the reaper
promotes the row, so the object can be **replaced after approval** — a plain
property of an S3 presigned POST, undefended in 0.3.0. For anything
approval-sensitive use a **verified** expectation (the checksum is pinned in the
presign, so no replacement can match) or keep `upload_ttl` short; the verified
path is immune, and nothing here claims an unverified object is immutable. A download `DownloadUrl` — an
S3 SigV4 presigned GET, short-lived, carrying `response-content-disposition` (the
stored file name, `inline` or `attachment` per the requested `Disposition`) and
`response-content-type` (the recorded content type) so the object is served under
its real name and type — is minted only through the gated
`Query::download::<View>(key, reference, disposition)` gesture, never from a bare
reference: a
reference travels in a view by design, so a bare-reference presign would make it a
permanent bearer capability that outlives the row and the viewer. `download`
loads the referencing aggregate through `Query::load_visible::<View>` — the
view's `Visibility` gate, under RLS when the view declares `RLS` — and presigns
only when the principal can see that row **and** the row still lists the
reference in `Aggregate::blob_refs`; a non-viewer, an absent key, or a reference
the named aggregate no longer holds all resolve to `None`. The gate is the
row's visibility, not membership of the view's default window, so a row the
principal sees on any page of a paged view downloads. A resolver therefore mints a download through `Query::download` and never
through a raw presign; the reference reply slice's `exampleReplyDownload(replyId,
reference, disposition)` field is the reference resolver, its `disposition`
argument defaulting to `ATTACHMENT`. That slice's `exampleAttachReply` takes an
optional `expected: UploadExpectationInput { size, sha256Hex }` to stage a
verified upload, and registers a post-upload policy on its `reply_attachment`
kind that impacts the reply view with cause `AttachmentUploaded`. The bytes flow
client-to-storage directly, so `size` is unknown at commit and is recorded from
the object's head when the reaper first sees the upload has completed (promoting
the row to `uploaded` and recording `size`, `etag` and `sha256`), independent of
the orphan window. `engine.blob_reader().head(reference)` reads a live storage
HEAD on demand: `BlobHead` takes `state` and `expected` from the row but `size`,
`etag` and `sha256` **always** from storage, so a mutation running in the pending
window (before the reaper sweeps) sees the storage checksum immediately, with
`state: Pending` and `verified() == Some(true)`. `head` answers `None` when there
is no object to read — not landed yet, or deleted with a `failed` row — and
`engine.blob_reader().state(reference)` reads the row's state alone, so a caller
can tell an upload still to come from one the engine failed. A reference whose object has not
landed yet (`pending`) resolves to **no** download URL; a `failed` row (a verified
upload whose landed object did not match, or one a post-upload policy refused)
resolves to none either. A `pending` row whose object **has** landed is
downloadable **only** when its kind has no post-upload policy **and** the row
carries no upload expectation; a verified row, or a policy-bearing kind, resolves
to **no** download until the reaper has verified the checksum and run the policy
(i.e. until the row is `uploaded`), so a client never gets a URL to bytes the
engine has not yet judged. `UploadUrl`
carries the POST endpoint and its signed form fields (no raw URL string) and
`DownloadUrl` is not `Serialize`, so — like `OneShot` — neither can enter a view,
an impact, an offer, an outbox row or a chunk; only the opaque reference travels.
The beat runs a reaper under a single `reaper:blob` **leader slot** (the cron
idiom — `claim_current_slot` on a pooled connection, `complete_slot` after — so
exactly one pod sweeps per interval; there is no advisory lock, the slot row claim
is the whole guard). Per pending row it runs the storage HEAD **outside** any
transaction, verifies size and checksum against the row's expectation, then
promotes the row in one short `state='pending'`-guarded transaction that also runs
the kind's **post-upload policy** (`register_post_upload_policy::<Kind>` /
`require_post_upload_policy`) — the policy finds its referencing key on the
promotion connection and impacts its own view; its `emit`/`command` go out as the
service actor (correlation = the blob row id). The policy returns `Result<(),
PostUpload>`: a `Refused` (`ps.refuse(reason).into()`) is terminal — it fails the
row (`policy:<code>`) and deletes the object — while a `Fault(EngineError)` (any
infra read propagated with `?`, or a panic) rolls the promotion back, leaves the
row `pending`, counts it in `ReaperRound.failures` (logged with the blob id) and
retries it on the next sweep. There is no attempt budget in 0.3.0: a persistent
fault retries every sweep rather than resolving to `failed`. The promotion
connection carries no
principal and no RLS context, so a policy reading a row over an RLS-scoped table
must query it unscoped. A mutation need not wait for the sweep:
`cx.promote_blob(reference)` promotes a pending reference at once and answers a
`BlobPromotion` — `Promoted`, `AlreadyUploaded` (the reaper or an earlier mutation
got there first), `NotLanded` (no object yet, or a reference staged by this same
mutation), or `Failed { reason }`. It reads the storage HEAD before it takes the
row lock and applies the reaper's rule; the `state='pending'`-guarded promotion
and the post-upload policy run in a savepoint of the mutation's transaction, so the
policy's writes, impacts and outbox rows commit with the mutation. The policy runs
as under the reaper: `PostSave` exposes no principal, its `emit`/`command` go out
as the service actor (correlation = the blob row id, no causation), and the engine
applies no RLS context to a mutation transaction (an `RlsApplier` only runs on the
read paths), so the policy sees none. A handler that sets session variables by hand
on `cx.connection()` must promote before it does; a role the handler switched to is refused
with an error before a policy runs. A size or checksum mismatch or a policy refusal fails the row
(`failed_reason` as under the reaper) and the mutation still commits; the object is
deleted after the commit, best effort (the reaper deletes it with the failed row
otherwise). A policy fault or panic rolls the savepoint back, leaves the row
`pending`, and fails the mutation (`INTERNAL`) even when the handler swallows the
error. The promotion holds once: the row lock makes the reaper skip a row a
mutation promoted, and a mutation that meets a row the reaper is promoting waits
for it and answers `AlreadyUploaded`. An unknown reference, a reference of a kind
this service did not register, or an `orphaned` one is an error. The reaper still deletes an **incomplete
upload** (a `pending` row past `orphan_after` whose object never landed) and an
**unreferenced** or **failed** blob (past `orphan_after`; the object is deleted
first — an idempotent DELETE — then the row, so a crash between the two leaves a
row the next sweep finishes and nothing leaks, though the two steps are not one
transaction); it does not police size, because the POST policy already did, at
upload. Orphan detection happens at
the **aggregate boundary**: `Aggregate::blob_refs` exposes a row's live
references (default empty), and the pipeline diffs them between `load` and `save`
— a dropped or repointed reference, and a `cx.delete`'d aggregate, release the
old blob in the **same transaction** as the write, with no slice-table scanning
and no reference counting. `cx.release_blob(ref)` stays as an explicit escape
hatch. Because release is driven entirely by the `load`/`save` diff, a reference
a slice drops with **raw SQL** — bypassing `cx.delete`, a `load`+`save`, or
`cx.release_blob` — is never observed by the pipeline, so its object is **never
reaped**; a slice that writes its own SQL against a blob-referencing table owns
releasing the blob. A reference is held by **exactly one** aggregate: the
`load`/`save` diff releases it the moment its holder stops listing it, so pointing
two aggregates at one reference is unsupported — the first holder to drop it
orphans the object out from under the second. A blob shared between two nouns is
modelled as two references (two uploads), never one reference held twice. `cx.blob::<Kind>(name, content_type)` records no owner, so its row is
**not** reached by `purge_person_blobs`; a personal file that must be erasable
with its owner MUST be attached with `cx.blob_owned::<Kind>(name, content_type,
person)`. `Engine::purge_person_blobs` is the erase hook `Engine::erase` calls to drop a
person's blobs from storage and the reference table. Presigning uses the sans-IO
`rusty-s3` crate for the GET, an in-engine SigV4 POST-policy signer (`hmac` +
`sha2` + `base64`) for the upload, and `reqwest` (rustls) as the thin HTTP client
for the engine's own bucket HEAD/DELETE — no cloud SDK.

The `graphql` module is the async-graphql surface kit. A service lists its
slices once with the `compose_service!` macro, which generates the merged `QueryRoot`/`MutationRoot`/
`SubscriptionRoot` and the `register` function; it composes those roots into one
schema with `engine_schema`, mounts it with `app` (`POST
/graphql` — JSON, or a graphql-sse event stream when `Accept` names
`text/event-stream`, the gateway's subscription leg —, the GraphQL-over-WebSocket
subscription on `GET /graphql/ws`, and `/readyz`; see *Subscription transports*),
and runs both the engine loop and that HTTP server with one call:
`Engine::run_with(app)` (or `run_with_listener(listener, app)` when the caller
pre-binds), which shuts both down gracefully on the engine's shutdown signal.
`serve` and `Engine::run` stay for callers that drive the two lifecycles
themselves. `Engine::graphql_state` wires the executor, the render runtime and
the pool into the schema. Mutation resolvers run on `Engine::mutation_executor`
(`execute` / `ack` and their bulk forms), answering `{ success }` or a typed
error carrying the gate's `Reason` code, and returning a `OneShot`'s inner value
only in the mutation response. Query resolvers take a typed `Query` context and
never a raw pool. A keyed view is read with `fetch_view::<View>(key)`, one row
through `load_visible` projected by the view (never the view's population), and
a list with `fetch_view_window::<View>(&query)`, a window above `window_capacity`
refused with `WINDOW_TOO_LARGE`; a raw projector is read with
`fetch::<Projector>(key)` / `fetch_window::<Projector>(params)` (and their
`_json` forms), which decide membership from a window read under the same
ceiling. One aggregate is read with `load_visible::<View>(key)`, hand SQL over a
visible parent's children with `behind::<View>(&key).read(..)`, and any other
hand SQL with `read_under_rls(..)`. Each typed fetch returns the view's own type
(its `Affordances` included), not opaque JSON. The subscription is one typed
union member per projector: the `subscription_union!` macro takes a service's
`Projector => View` mapping once and emits the `Reset`/`Upsert`/`Remove`
payloads over a typed view union (so a client subscribing to one projector's
field receives only that member's deltas) with the contiguous revision and the
causing event. Each capability builds a
`SliceFragment` with `SliceFragment::derive::<Query, Mutation, Subscription>(slice)`
— its root fields and owned object types are read from the capability's own
`#[Object]`/`#[SimpleObject]` impls through async-graphql's type registry, never
restated in a hand-maintained table — and registers it with
`Engine::register_schema_slice`. A slice may register **several** capability
fragments over one aggregate (a capability file per fragment, all naming the
same aggregate); capabilities of one aggregate legitimately share its owned
types, while two *different* aggregates claiming one type name is a collision.
The engine assembles the registered fragments at the start of `run` (so through
`run_with` too) and fails boot loud with `CompositionError::DuplicateSchemaMember` (carried as
`EngineError::Composition`),
naming both aggregates, if two claim the same root field or object type — the pod
never serves an ambiguous schema. The gate does not trust the fragments blindly:
when the service feeds the composed schema's SDL with
`Engine::set_schema_sdl(schema.sdl())` before `run`, the engine parses that SDL
with the real GraphQL parser (so a block-string description that wraps onto a
field-shaped line is never mistaken for a phantom root field) and fails boot with
`CompositionError::UndeclaredSchemaMember` for a root field, or
`CompositionError::UndeclaredSchemaType` for an object type, that the schema exposes
but no fragment claims — the seam of a capability merged into the composed roots
yet never registered. The engine's own injected object types (the mutation ack,
the lane payloads) are themselves derived from the engine's wrapper types and
allowed unclaimed. A second exempt set is read from the type system too: the
object members of any union that also lists `LanesPaused` and `LanesResumed` —
the reactive delta envelope the `subscription_union!` macro always emits
(`Reset`/`Upsert`/`Remove` payloads) — are derived from that union and both
excluded from a fragment's owned types and allowed unclaimed by the gate, so two
subscription slices sharing one delta union compose with no hand-written slice
claiming the envelope. The completeness gate is then exactly "every object type
that is neither engine-injected nor a reactive delta envelope is owned by a
fragment". The axum layer resolves the principal from the
trusted `X-Passport` header (`PassportPrincipal`) before the executor runs — the
kit does authZ only, never authN. On `POST /graphql` it does so from the headers
alone, **before it reads a byte of the request body**: a request whose passport is
absent, does not decode or is rejected is answered `401` with the body untouched,
whatever its content type, so an unauthenticated client can make the pod neither
buffer nor write anything. The `/graphql/ws` upgrade is refused the same way. The
`401` body is a GraphQL error envelope (`Content-Type: application/json`) with the
message `unauthorized` and `extensions.code` `UNAUTHENTICATED`, for all three
causes, on JSON, multipart and event-stream requests and on the upgrade. The
cause (`the X-Passport header is absent`, `… is malformed: …`, `the passport is
rejected: …`) goes to the `debug` log only and never reaches the client. Principal
facts the pod cannot load are answered `500` `INTERNAL` (below), also before the
body is read.

The principal contract. `PassportPrincipal::from_passport(passport) ->
Result<Self, PrincipalRejected>` is pure and synchronous: it gets no pool and
returns no future, so it decides from the passport alone, and its
`PrincipalRejected` is the one `401` a principal can cause. Every database fact
the principal carries is read by a loader registered with
`register_principal_fact`; the engine runs the loaders after `from_passport` on
every `POST /graphql` and every `/graphql/ws` upgrade, and again at each principal
refresh. A loader that fails — a database fault, a missing grant, any error — is
an infrastructure fault: the request or the upgrade is answered `500` with the
`INTERNAL` error body and no detail, the whole chain is logged at `error`, and a
rejected passport still gets its exact `401` meanwhile (`s243`). At a refresh, the
same failure ends the principal's sessions fail-closed, and a session still
connecting then refuses its attach with `AttachError::PrincipalRefreshFailed`,
answered `INTERNAL`; only a `PrincipalResolver` answering `None` refuses it with
`PrincipalRevoked`, answered `UNAUTHENTICATED` (`s258`). A loader has no rejecting
outcome: a denial read from local data is authorization (`FORBIDDEN`, or an
affordance `reasonCode`), never a `401`, because authentication belongs to the
gateway.

On `/graphql/ws` the upgrade principal is kept only to be resolved again:
`engine_schema` registers an extension (`graphql/fresh.rs`) that, for every
operation on the socket — an attach, a query, a mutation, a gated read — resolves
the principal again through the registered `PrincipalResolver`, reloads its
facts, and hands that principal to the resolvers. The upgrade-time principal is
not reachable from a socket resolver. A principal that resolves to nothing is
refused `UNAUTHENTICATED` at that operation; a resolver fault, a fact-loader fault
or a missing `PrincipalResolver` is answered `INTERNAL`; the socket stays open in
all three cases. A query or a mutation on the socket therefore needs a registered
`PrincipalResolver`, and a schema not built with `engine_schema` serves no
principal on the socket at all (it fails closed). The refresh runs once per
operation, before any resolver takes a pooled connection. `POST /graphql` is
unchanged: its principal is resolved once, from the request headers.

| Thing | Why it is the way it is |
|---|---|
| no pool in `from_passport` | the refresh re-resolves through `PrincipalResolver` and reloads the facts but never calls `from_passport`, so a read there went stale on a live session; and a fault there could only surface as a `401` |
| facts only through loaders | one path, read per request and at every refresh, whose fault is always the coded `500` |

Multipart requests. `POST /graphql` accepts the GraphQL multipart request
(`operations`, then `map`, then the file parts `map` names) from an authenticated
client only, and reads it under `EngineConfig::max_body_bytes` (below) and
`EngineConfig::multipart` (`MultipartConfig`, validated at boot):

| Bound | Default | Refusal |
|---|---|---|
| `EngineConfig::max_body_bytes` — the whole body; a declared `Content-Length` above it is refused before the body is read, a chunked body is cut when it crosses it | 16 MiB | `413` `MULTIPART_TOO_LARGE` |
| `max_file_bytes` — any single part: a file, `operations`, `map`. Unset, it follows a lower `max_body_bytes` down, so lowering the body bound alone is enough; set, it must not exceed `max_body_bytes` (refused at boot) | 8 MiB, or `max_body_bytes` when that is lower | `413` `MULTIPART_FILE_TOO_LARGE` |
| `max_files` — the uploads `map` binds (every path counts, so one file bound to two variables counts twice); judged on `map`, before any file part is spooled — and `map` itself may weigh at most 1 KiB per allowed upload plus 1 KiB, so a padded `map` is refused before it is parsed | 4 | `413` `MULTIPART_TOO_MANY_FILES` |

A body that breaks the spec's order, carries a part `map` does not name, or misses
one it names is `400` `MULTIPART_MALFORMED`, refused before anything of that part
is spooled. A schema that declares no `Upload` scalar accepts no file at all — its
effective `max_files` is `0` — so a multipart request to it carries `operations`
and an empty `map` only and nothing is ever spooled. A schema that declares
`Upload` spools each file part to an anonymous temporary file (no name, freed when
the request ends) in `MultipartConfig::spool_dir`, or in `std::env::temp_dir()`
(`$TMPDIR`, else `/tmp`) when unset; a spool it cannot write is `500`
`MULTIPART_SPOOL_UNAVAILABLE` (the path and the OS error go to the log, never to
the client). Each refusal is a GraphQL-shaped body, `errors[0].extensions.code`
carrying the code (`graphql::MULTIPART_*_CODE`). Whether a schema declares `Upload`
is read once from its SDL (`scalar Upload`), so a field, argument or enum value of
that name does not count. Every other body is streamed to the function
async-graphql-axum's extractor calls, so it is parsed exactly as before (an
unparseable content type is refused before the body is read).

Every authenticated body. Two bounds hold for every content type, JSON included:

| Bound | Default | Refusal |
|---|---|---|
| `EngineConfig::max_body_bytes` (`with_max_body_bytes`, `config::DEFAULT_MAX_BODY_BYTES`) — the whole body, JSON as well as multipart; a declared `Content-Length` above it is refused before the body is read, a chunked body is cut on the chunk that crosses it. No environment variable feeds it | 16 MiB | `413` `BODY_TOO_LARGE` (`MULTIPART_TOO_LARGE` for a multipart body) |
| `EngineConfig::body_read_timeout` (`with_body_read_timeout`) — from the passport resolving to the last byte of the body; past it the read is abandoned and what was received (buffered bytes, spooled files) is dropped | 30 s | `408` `BODY_READ_TIMEOUT` |

Both refusals are GraphQL-shaped like the multipart ones (`graphql::BODY_TOO_LARGE_CODE`,
`graphql::BODY_READ_TIMEOUT_CODE`). The bounds are per request: how many uploads
may spool at once is not bounded yet. No engine service declares `Upload` today;
the first one that does adds a concurrent-upload limit (a spool semaphore) sized
with its `emptyDir`.

Refusals on the wire. A refusal is a coded GraphQL error, never a transport
error, and a resolver writes it with a bare `?`. The engine turns on
async-graphql's `custom-error-conversion`, so `?` into `async_graphql::Error`
converts only an error that says what the client gets:

| `?` on | The client gets |
|---|---|
| `gate::Reason` (what `Gate::require` returns) | its code, with the code as message |
| `MutationError` (what `MutationExecutor::run` / `run_bulk` return) | a refusal: its reason's code, message `mutation refused: <detail>`; a failure: `INTERNAL`, its cause logged when the failure was built |
| `AttachError` (what `Engine::attach` returns) | `WindowTooLarge`: `WINDOW_TOO_LARGE`; `PrincipalRevoked`: `UNAUTHENTICATED`; any other: `INTERNAL`, cause logged |
| `WindowSizeOutOfRange` (what `WindowSize::new` returns) | `WINDOW_SIZE_INVALID` |
| any other error (`EngineError`, `sqlx::Error`, `serde_json::Error`, `std::io::Error`, …) | does not compile |

The rule for a resolver: `?` a refusal, name a fault. A fault goes through
`OrInternal::or_internal(context)` (`use service_engine::OrInternal`), which logs
the context and the whole cause chain and answers `INTERNAL`. A refusal the
engine has no type for is `graphql::coded_error(code, message)`, or
`graphql::forbidden()` for the `FORBIDDEN` case; a service whose own refusal type
recurs writes one `impl From<ItsRefusal> for async_graphql::Error` over
`coded_error` (async-graphql's blanket `From<T: Display>` conflicted with it
before). All of these are re-exported at `service_engine::` and carry the code
in the `code` extension the frontend reads. The switch holds for the whole
build: the engine's own conversions conflict with that blanket conversion, so
the engine does not compile without the feature, and Cargo's feature
unification turns it on for every crate of the build that uses async-graphql.
On a query the client sees HTTP `200` with `errors[].extensions.code` and a
null datum; on a subscription open
the client sees a `next` payload carrying that same error then `complete`, never
a transport-level `error` frame — on the WebSocket the framing is async-graphql's
own, on the event stream the engine frames it the same way.

Failures on the wire. Every failure the engine answers carries a code too. What
the client cannot fix — a database or NATS fault, a transaction that would not
begin or commit, an engine wiring fault, a handler error whose
`MutationFault::reason()` is `None` — reaches it as `INTERNAL`
(`graphql::INTERNAL_CODE`) with the fixed message `internal error`
(`graphql::INTERNAL_MESSAGE`) and no detail; the engine logs the cause at
`error` with its whole `source()` chain where it converts the error. A handler
fault is in that chain by construction: `MutationFault` requires
`std::error::Error`, and the engine logs the fault with `error::describe`. The
few failures a client can act on keep a specific code: attaching a window, or
fetching one once (`fetch_window`, `fetch_window_json`, `fetch_view_window`),
whose population exceeds `window_capacity` is `WINDOW_TOO_LARGE`
(`graphql::WINDOW_TOO_LARGE_CODE`; the message names the capacity, never the
projector nor the population size, which may count rows the caller cannot see),
a `WindowSize` argument below 1 is `WINDOW_SIZE_INVALID`
(`WINDOW_SIZE_INVALID_CODE`, answered before the resolver runs), attaching for a
principal that no longer exists is `UNAUTHENTICATED`; a principal refresh that
faults while the attach connects is `INTERNAL`. One failure the client cannot
fix keeps a code too: a raw one-key `Query::fetch` / `fetch_json` whose
projector's default window exceeds `window_capacity` is `WINDOW_TOO_LARGE`,
with a message that says the service must read the key by its row; the engine
logs it at `warn` (see the capacity section). When the principal's facts cannot
be loaded the request is answered `500` with the same `INTERNAL` error body, not
`401`. A
refusal that carries a reason is unchanged: its code and its `mutation refused:`
message. `OrInternal::or_internal(context)` on a `Result`, or
`graphql::internal_error(context, &cause)` on an error, gives a service's own
resolver the same shape; the codes, the message, the trait and the helpers are
re-exported at `service_engine::` like `coded_error`.

Errors as text. `error::describe(&error)` renders an error and its whole
`source()` chain, outermost first, joined by `: `. It is the engine's one
renderer: every engine log site uses it, and so does every failure text the
engine keeps (dispatch and dead-letter reasons, render faults, relay, cron and
mirror health, NATS, object-storage and published-language details). A service's
own faults reach it by construction: `MutationFault` and `ReactionError` both
require `std::error::Error`, a mutation fault without a reason is logged as
`describe(&fault)`, and a reaction fault's dispatch and dead-letter reason is
`describe(&fault)`. So a fault keeps the error it wraps as its `source()`
(`#[from]` or `#[source]` with thiserror) and writes only its own context in
`Display`; it never pre-renders its cause into a `String`. `MutationError`, what
`MutationExecutor::run` / `run_bulk` return, follows the same rule and has two
states and no public field. A failure without a reason
(`MutationError::internal`) writes only `mutation failed` and keeps its internal
text (`describe(&fault)` for a handler fault) as its `source()` only:
`describe(&error)` renders `mutation failed: <chain>` for a log, no accessor
hands that text out, and a resolver that forwards the error with `?` into
`async_graphql::Error` answers `INTERNAL` and nothing more. So the cause is
never lost, `MutationError::internal(detail)` logs the detail at `error` when it
builds the failure; the engine's own failures are logged once where they occur,
so every failure is in the log exactly once, and a service does not log before
it builds one. A refusal
(`MutationError::refused(reason, detail)`) writes
`mutation refused (<CODE>): <detail>`, its detail being the fault's own
`Display`; `reason()`, `code()` and `refusal_detail()` answer `Some` for a
refusal only, and `refusal_detail()` is the only detail a client reads. `?`
forwards a refusal with its code (see *Refusals on the wire*); `execute` / `ack`
do the same for a registered mutation. `gate::Reason` is an
error too (its `Display` is its code), so a mutation that can only refuse
declares `type Error = Reason`. A service that logs an engine error, or keeps
one as text, calls the same function. A
segment is written once: it is skipped when its parent's text equals it or ends
with `: ` followed by it. So sqlx's `error returned from database: <text>`,
whose `source()` is the database error `<text>` again, renders the database
text once, and so do an async-nats `kind: source` error and a wrapper that
repeats its source verbatim. The match is at a segment boundary only: a parent
`cannot open config` over a cause `config` keeps both. A skipped segment is
still the parent of its own cause, which is kept when distinct.

`register_erasable` and `Engine::erase` / `Engine::eraser` are the person-erasure surface. A
slice that holds personal data implements `Erasable::erase(cx, person)`, using
the `Erase` context — the same `Ops` the write pipeline gives a handler — to
delete or anonymize its rows (CRUD deletes, soft EDA also scrubs the person's
value out of the appended fact log, full EDA rewrites the person's events in
place and re-snapshots), stage a Remove impact per touched key
(`cx.impact`/`cx.impact_caused`) and dirty the offers of the rows it erases so
the leader retracts them (`cx.delete` dirties the offer for a deleted row;
`cx.dirty_offer` covers a row anonymised outside the aggregate API). It returns an `Erased` manifest
naming what to purge after the commit: accumulated-lane stream keys
(`purge_stream`), presence keys (`purge_presence`) and un-owned blob references
the person's rows released (`purge_blob`). `engine.erase(person)` runs **every**
registered slice's `erase` in **one** direct-lane transaction. That transaction
sets a transaction-local `app.erasing = 'on'` (through `set_config`, alongside
the write path's `lock_timeout`), so a service that gates its tables with a
strict, deny-when-unset RLS policy erases under the low-privilege app role
(which boot forbids `bypassrls`) by whitelisting that setting —
`current_setting('app.erasing', true) = 'on'` — in the policy; a fail-open
policy simply ignores it. The transaction records the durable erasure fact in
`service_engine.person_erasure`, persists the manifest's stream, presence and
blob keys onto that row, and — on the first erasure only — stages the
`PersonErased` integration event (`integration.evt.{service}.person.erased.v1`)
through the outbox in that same transaction; a failing slice rolls the whole
gesture back. After the commit it purges the manifest's streams (writing/keeping
the stream's `accumulator_seal` marker unpurged and deleting only the Postgres
chunks, so the erased key stays sealed, no straggler re-opens it, and the beat's
seal-purge drops the key's NATS subject), presence keys and
released blobs, and `purge_person`'s owned blobs, then marks the row purged.
That post-commit purge is **durable**: if the pod dies between commit and purge
the row is left unpurged and the **beat drains it** — the same complete-or-drain
path over the persisted manifest — so the purge always finishes. It is
idempotent: because each slice's `erase` is data-driven, a second call finds
nothing, the erasure fact conflicts (no second `PersonErased`), and the outcome
is the same. Other services react to `PersonErased` by erasing their own rows;
`known_*` mirrors and shadows are left untouched and follow the producer's offer
retract, which the slice triggers by dirtying the offers of the rows it erases
(`cx.dirty_offer`) so the leader retracts them after the pass that follows the
commit, or within a beat at the latest, ahead of the
periodic offer reconcile.
Because it is a runtime gesture, `Engine::run` consumes the engine — capture
`engine.eraser()` before `run` to erase while the pod is serving, exactly as
`mutation_executor` and `blob_reader` are captured.

A projector is written as a `view::Projector` (re-exported as `service_engine::Projector`) — it
names its `type Noun` and `type Store`, a typed `Query`, its `type Visibility`, and
writes only a native `async fn populate(cx, q)` over a `Populate` context and
`project(row, principal) -> Result<Out, EngineError>`. `project` is fallible: a
stored row it cannot render (a nested blob that will not deserialize) returns
`Err`, and the engine dead-letters that poison with the projector as source at
**every render entry point** — a normal pass, the attach snapshot and a repair
re-snapshot all record the poison the moment `project` fails, deduped on
projector plus key — and repairs, then ends, the faulted sessions rather than
panicking the pod.
No hand-written future plumbing and no render load SQL live in the view: the engine
loads the noun's rows through the store's `Persistence::read_many` and owns the
`Facts` type, the `LoadScope::{Bulk, PerPrincipal}` match and the derived
`name`/`nouns`/`inverse`; the opaque `WindowParams` never reaches the author, who
works in the typed `Query` through `register_view`, `Query::fetch_view` /
`fetch_view_window`, `WindowSpec::view` and `Bulk::impact_all_view`. `ViewProjector`
is a zero-sized adapter, so a query resolver constructs no per-call state. The
low-level `projector::Projector` stays as the escape hatch for a projector that
joins nouns. `type Visibility` is the third enforcement point of one declaration:
the same cohort rule that `populate` reads through `view::cohort_window` (the
store's `CohortIndex`) is applied by the engine before it projects (the `visible`
method defaults to it), so a row that leaves the principal's cohorts is delivered
as a `Remove` and one that enters as an `Upsert`. When a principal's own facts
change (a membership granted or revoked, staged with
`Ops::impact_principal_facts(principal, deps)`), the engine re-resolves the
principal and repopulates its `Population::Keys` windows and open heads always,
and its live (`Population::Query`) windows whose `Interest` meets `deps`: a
`Visibility` whose `memberships` read a principal fact names that fact's bit in
`Visibility::DEPS`, so both directions reach a live session then and there.

The **window shape is derived from the declaration**, not hand-picked per
`populate`: `Visibility::LIVE` (the read-side default) makes a cohort view a
live surface, so `view::windowed` and `view::cohort_window` return a
`Population::Query` carrying an `Interest` on the view's noun and
`Visibility::DEPS` — a newly created in-cohort row then reaches an open session
(a `Keys`/`Fixed` window would never deliver it, since a fresh key is not yet a
member) and a membership change repopulates the window. `LIVE = false` is the
explicit override for a closed `Keys` snapshot; returning a `Population` from
`populate` directly bypasses inference. A cohort view reads **only the caller's
rows** through the store's `CohortIndex` seam
(`keys_in_cohorts(conn, &memberships, ceiling)`) — one indexed query on the
cohort columns, never a table scan filtered in memory, and bounded: it binds
`ceiling.limit()` as its `LIMIT`, so a whole-collection cohort attach reads at
most `window_capacity + 1` keys before it is refused (a debug build panics when
a store returns more keys than the ceiling). A cohort is a `(dimension,
value)` the service names — `Cohort::uuid("manager", id)`, `Cohort::flag("public",
true)`, `Cohort::text`, `Cohort::int`; the engine hashes it to a `CohortKey` for
routing, and the store never stores the hash. `keys_in_cohorts` binds against the
**natural columns** that hold each row's dimension values: `Cohort::uuids(cohorts,
"manager")`, `Cohort::texts`, and `Cohort::holds(dimension, bool)` extract them so
a store's binding is three lines (`WHERE manager_id = ANY($1) OR $2`). A shadow
`bytea` column is a defect, not a technique; a cohort that would need a per-row
lookup to decide membership is not a cohort.

A projector that filters through Postgres RLS instead of cohorts, or one that is
open to every viewer, declares `type Visibility = Unrestricted<Row, Principal,
Why>` — where `Why` is an `AccessReason` marker (declare it with the
`open_access!` macro) stating why no cohort gate applies. The reason is surfaced
through `Visibility::OPEN_ACCESS_REASON` and **refused non-empty at
registration** (`EngineError::EmptyAccessReason`) — the guard sits in
`register_projector`, the sink every path funnels through (via the
`projector::Projector::open_access_reason` method that `ViewProjector`
overrides), so a hand-built `ViewProjector` handed to `register_projector`
directly is checked exactly like a view registered through `register_view`. So
opting out of the cohort gate is a deliberate, reviewable statement rather than
a silent default. Whether a projector renders under RLS is the **projector's** declaration,
not the call's: `view::Projector` carries `const RLS` (the raw
`projector::Projector` overrides `renders_under_rls`), and the engine reads it on
every path — the snapshot, the render pass, the repair and `Query::fetch*`. So a
fetch and a subscription of the same key by the same principal engage the same
regime and return the same view; there is no per-call switch that could make the
two disagree. A `WindowSpec` is still passed an `rls` flag, but it is a caller
assertion checked against the projector at attach: a flag that contradicts the
declaration is refused with `AttachError::RlsRegimeMismatch`, and an RLS
projector attached with no `RlsApplier` registered is refused with
`AttachError::MissingRlsApplier`.

**Cohorts, per-registration reset threshold and emission on the view surface.**
`view::Projector` carries the three hooks the render pass needs, so "one load per
frame whatever the number of viewers" is reachable without dropping to the raw
`projector::Projector`. `fn cohort(principal) -> CohortKey` (default
`CohortKey::principal(id)`) groups the sessions a frame loads together: sessions
that share a cohort key load the noun's dirty keys once and each is personalised
from that one load; in debug builds the render pass recomputes the cohort key of
every session it grouped and asserts it equals the one the session was grouped
under, so a `cohort()` that is not a pure function of the principal — which would
land a session in more than one cohort and split or merge groups wrongly — panics
in test rather than shipping. The contract a coarser `cohort()` carries is that
its key **fingerprints every fact that `visible` and `project` read off the
principal**: two principals sharing a cohort key are rendered from one load and
must be indistinguishable to both hooks, or the shared render would deliver one
member's view to another. The default per-principal cohort discharges this
trivially; any coarser key is a deliberate assertion that the grouped facts are
the only principal-derived inputs the projector reads. That a shared cohort
renders one view for all its
members is not asserted by re-projection (that would double the very load and
projection the cohort exists to save, and the black-box `s164` proves it directly
by comparing the delivered views); it is guaranteed by the `Visibility`
declaration being total and injective (the collision-free `CohortKey` invariant
below). `const RESET_THRESHOLD: Option<usize>`
overrides the global `reset_threshold` for one projector (a churn beyond it on a
repopulate sends a fresh `Reset` instead of a delta stream); `None` keeps the
global default. `fn emission(&Impact) -> Emission` lets a projector ask for
`PerImpact` delivery (one delta per causing impact, carrying its `cause`) or the
default `Coalesced`; a `PerImpact` projector never faults on a **causeless**
impact (a principal-facts change, a foreign change, a scheduled impact) — those
fold coalesced, because only an impact that carries a cause can be delivered per
impact. A `Coalesced` delta also carries a `cause`: the fold keeps the cause of
the **last** impact it folds (the one latest in the frame that carries one),
so a coalesced view attributes its delta to the most recent causing fact —
causeless impacts in the fold contribute none, and a fold with no cause at all
carries `None`. A `Cause` that does not fit one 8000-byte notification fails the **write**
transaction fail-closed (`TransportError`): the write is refused rather than the
cause silently dropped, so a service that attaches a large payload as a cause
learns at the mutation, not by a viewer missing it — keep a cause to a small fact
and carry bulk in the view.

**Paging is subscription arguments.** The window a session renders is exactly
what the projector's `populate` returns for the subscription's arguments. A paged
view takes its bound as arguments of its delta subscription — `size` and, for a
page behind the head, a `before` cursor, beside any filter — and carries them in
its typed `Query` as a `Page<K>` (`WindowSpec::view::<V>(&query, rls)` encodes
them). The engine gives the two pieces as primitives. `WindowSize` is the size
argument: the client sees a plain `Int` (`Int!` when required), a value below 1
is refused before the resolver runs with `WINDOW_SIZE_INVALID`
(`service_engine::WINDOW_SIZE_INVALID_CODE`), and a stored window argument
cannot carry one either, because `WindowSize` refuses it on decode, so a zero or
negative bound never reaches the database as a `LIMIT`. Declaring a `WindowSize`
argument leaves every other `Int` argument of the schema as it was. This shape is
the contract: the size is a plain GraphQL `Int` (no custom scalar reaches the
SDL), the window arguments travel in the view's typed `Query` (a `Page<K>` there,
never state the engine keeps between subscriptions), and a size below 1 is
`WINDOW_SIZE_INVALID`.
`Page<K>` (`Page::head(size)`, `Page::before(cursor, size)`, `Page::new`) is
what `populate` reads: its SQL binds `page.cursor()` and `cx.limit(&page)`
(`… AND ($2::uuid IS NULL OR id < $2) ORDER BY id DESC LIMIT $3`) — the page
has no limit of its own, so the only `LIMIT` at hand is the bounded one — and it
returns `page.population(keys)`, which picks the shape so the author never does:
a page with no cursor is an open head (`Population::Ordered { open_head: true }`
— a new row enters it and the oldest leaves), a page behind a cursor is fixed
(`open_head: false` — its rows change in place and a newer row never enters). In
a debug build `page.population` panics when it receives more keys than the page
size, so a `populate` that forgot to bind the limit fails in test rather than
shipping. The client never names a session:
the engine mints every `SessionId` at attach, and no root field takes one. To
change its window the client ends the subscription and starts a new one with new
variables — a **new session**, opened by a `Reset` at revision 1 that carries the
whole new window, so the client keeps its list on screen until that `Reset`
lands, treats the variable change like a reopened stream for the revision check,
and never refetches. A write committed while the client switches is in the new
`Reset`, which reads committed state. The old session is dropped with its stream
at the next render pass or `gc`; the stream exists from the first moment of an
attach, so an attach the client abandons mid-snapshot is dropped the same way,
and a burst of window changes leaves one session. Nothing ties a window to a pod: any
replica serves any subscription and any window change, with no session affinity
and no cross-pod relay. Two patterns: **grow by re-subscribing** (a larger
`size`; each change re-renders the whole window, so scrolling back through `n`
pages costs O(n²) renders) and **one subscription per page** (`before` + `size`,
one stream per page shown), the one to prefer for long histories. The reference
`card` slice takes both arguments, `exampleCardDeltas(boardId, size, before)`:
`size` is required, so its live list is always bounded, and the newest page is
an open head while a page behind a cursor holds its rows.

After attach the window follows the shape of its population, whatever its
arguments: a `Population::Keys` window is fixed — a row outside it enters only
when a principal-facts refresh or a projector-wide impact (`cx.impact_all_view`)
re-runs `populate`; a `Population::Ordered { open_head: true }` window repopulates on
every change of its noun, so a new row enters a sized head and the oldest leaves
it; a `Population::Query` window grows by discovery — a changed row that matches
its predicate joins it.

**`window_capacity` bounds a window at attach, never after.** An attach whose
population holds more than `window_capacity` keys (default 10,000,
`EngineConfig::with_window_capacity`, no env var) is refused before anything is
rendered, with `AttachError::WindowTooLarge` answered as `WINDOW_TOO_LARGE`, and
leaves no session behind; the client narrows the window with its arguments. An
attach of several windows populates and admits every window before it renders
any, so a refusal of its last window costs no load and no projection of the
others. A query resolver's one-shot `fetch_window` / `fetch_window_json` (and
`fetch_view_window`, built on it) is judged the same way: it populates under the
attach ceiling, and a window above `window_capacity` is refused with
`WINDOW_TOO_LARGE` before any row is loaded or rendered. The read behind a
refusal is bounded for a view that binds the attach bound as its `LIMIT`: at
attach `cx.limit(&page)` is the page size clamped to `window_capacity + 1`, the
one key past the capacity that proves the refusal, so
a `size: 2147483647` reads at most `window_capacity + 1` keys before it is
refused, and the refusal's `keys_read` reports that count, never the size of
the collection. A populate with no page (a whole-collection read, a filter
without a `size`) binds `cx.limit_all()`:
`window_capacity + 1` at attach and at a one-shot fetch, no limit on a
repopulation after attach, so a client retrying a refused attach in a loop never
reads the whole collection. A raw one-key `Query::fetch` / `fetch_json` decides
membership from the default window read under the same ceiling and is refused
above `window_capacity` (a truncated window cannot decide membership). Its
client has no window argument to narrow, so its `WINDOW_TOO_LARGE` message
names the capacity and says that the service must read the key by its row, and
the engine logs one `warn` per such refusal naming the projector, the keys read
and the capacity: the fix is the service's, reading the key through
`fetch_view`, which reads one row and never populates. The engine's own
population sources take the same bound: `view::cohort_window` passes it to
`CohortIndex::keys_in_cohorts`, and `full_eda::keys` reads at most
`cx.limit_all()` keys. A populate that binds neither reads its whole population
before it is refused. A raw `projector::Projector` receives the same bound as
`populate`'s `KeyCeiling` argument. A repopulation after attach runs under
`KeyCeiling::NONE` and binds the page size as asked, so the ceiling never trims
a live window. Every refusal is counted as
`service_engine_windows_over_capacity_total{projector, outcome="refused"}`. A
window refusal (an attach or a one-shot window fetch) is not logged: its client
can fix it with the window's arguments, and a client that retries in a loop
would flood the log. A raw one-key refusal is logged, as above, because only
the service can fix it. A live window is never ended for its size: one that
grows past the capacity after its attach (an open head with no size, a query window
discovering rows, a window that a principal-facts refresh or a projector-wide
impact repopulates) stays open on its contiguous revision, and the engine logs
one `warn` naming the session, the projector, the size and the capacity when it
crosses the bound, and counts `outcome="kept"`. Ending it instead would make the
view flap under a high write rate — end, re-subscribe, a large `Reset`, grow,
end again — and the sessions that meet the bound are few viewers of a busy view,
so per-session memory is not the limit. A whole-collection view (`type Query =
()`) is therefore bounded by `window_capacity` at attach: once its collection
outgrows the capacity every new attach is refused. A `kept` count comes only
from a window that grows after attach; a `Population::Keys` whole-collection
window grows only when it is repopulated, so for such a view the first signal
can be `refused`. No shipped alert watches the counter: a client that asks for
a `size` above the capacity counts `refused` while the service is sound, so an
alert on it would page on a client's request. Read it on a dashboard: `refused`
on a view that takes no `size` is a whole collection outgrowing the bound (give
the view a `size` or a narrower filter argument, or raise the capacity), and
each `kept` also has its `warn` line.

The accumulated lane gained `Ops::seal_partial` and `Ops::seal_current`
so a service can cancel work in flight: a direct-lane
cancel decision (with the cancel gate as its affordance, a presence signal the
producer watches and a scheduled deadline), a reaction that seals the producer's
verified partial as cancelled, and a deadline reaction that seals whatever the
stream holds when the producer never answers, treating an already-sealed key as
a lost race (no-op) rather than rewriting the sealed record.

**The frontier contract.** Everything the engine puts on the integration bus —
`cx.emit` / `cx.command`, the scheduled reaction messages, the outbox relay
publish, the dead-letter republish, and the scope-declaration handshake — travels
inside the `br-core-integration` envelope (`IntegrationEvent<T>` /
`IntegrationCommand<T>`: `event_id`/`command_id`, a `{aggregate}.{fact|verb}`
type, the coordinate version, `occurred_at`, and `EventMetadata { actor,
correlation_id, causation_id }`). The actor is the acting principal for a mutation
and the engine's own service identity for a reaction, cron or erasure; the
correlation and causation ids are propagated from the inbound message that caused
the effect (its envelope id is the causation). The inbound loop decodes the
envelope, dedups on its id (the `Br-Message-Id`/envelope id, so a foreign
producer's non-uuid `Nats-Msg-Id` no longer dead-letters), hands the reaction the
inner payload, exposes the metadata on `Reaction` (`cx.metadata`, `cx.actor`), and
resolves the sender's identity into the service's `Principal` through a registered
resolver (`Engine::register_reaction_principal`) so a reaction can gate on who sent
the command — the example's `create_card` reads it with `cx.try_principal()` and
refuses a command whose actor is not a service. `cx.principal()` is the checked
accessor: it returns a typed `PrincipalUnresolved` (terminal disposition) rather
than panicking when no sender principal is resolved. An `OutboundEvent`/`OutboundCommand`
**declares** its producer sequence by overriding `sequence()` — the default is
`None`, and the convention when it is declared is `(producer = service,
seq_key = aggregate key, seq = aggregate version)`. Its `event_id`/`command_id`
identifies exactly one fact or command instance: the same fact re-emitted MUST
carry the same id, because the receiver dedups on it. A declared sequence with no
configured service is refused with a configuration error at emit and recorded as
a terminal violation, so the frame is dead-lettered rather than silently dropped
or redelivered forever; the engine renders a declared sequence
as the three `Br-Producer` / `Br-Seq-Key` /
`Br-Seq` headers and persists it on the outbox row, so engine→engine traffic is
ordered and the per-`(producer, reaction, seq_key)` sequence guard on the receiver
drops a stale message as an acked no-op — a view never walks backwards. The guard
is scoped per reaction, so two reactions consuming different facts of one producer
under one key keep independent watermarks and never drop each other's messages.
The integration outbox is an engine-owned table (`service_engine.integration_outbox`,
in the engine schema like every `service_engine.*` table); a migrating pod adopts any
legacy `public.integration_outbox` rows once (`adopt_legacy_outbox`, an idempotent
post-migration step, not a migration — the fresh-database order would otherwise leave
an orphan) and drops the legacy table.
The hosted outbox relay drains a backlog within one beat (its batch cap equals its
drain bound, so
a full batch signals the beat to come back), and a periodic hygiene pass
(`EngineConfig::with_message_retention`, swept on `HostedOutboxRelay::with_sweep_every`)
deletes rows that reached `PUBLISHED` or a terminal `FAILED` (whose audit copy
already lives in the dead-letter table) and sweeps `message_claim` rows older than
the retention. Because an inbound durable replays from the start of its stream,
the engine refuses at boot a `message_retention` below the `max_age` of any
integration stream a reaction binds (an unlimited `max_age` is refused too), so a
claim is never swept while its message can still be redelivered and re-run; the
sweep itself is best-effort and never lowers readiness. A committed outbox row is
never lost to a broker outage: while `Nats::reachable()` is false the relay skips
its publish pass entirely, so the rows wait (the degrade table's "outbox rows …
wait") and the single beat keeps ticking — heartbeat, cron, scheduled boundaries
and the readiness refresh run every beat and the `nats_grace` probe alone takes
the pod DOWN, never a beat frozen on a full outbox. A publish is bounded by
`PUBLISH_ACK_TIMEOUT` so a send to a just-died broker cannot hang the beat. A
transient failure never counts an attempt while the broker is unreachable — nor
while a connected broker's JetStream cannot answer (a timeout, a broken pipe or
the engine's own ack-timeout, classified `Unanswered`), which the relay halts on
exactly like an outage — so an outage or an unavailable-JetStream window of any
length is retried rather than exhausting a budget; only a genuine broker rejection
(a size or limit refusal, a wrong sequence) is bounded, and at the bound it is
dead-lettered (`DeadLetterSource::Outbox`, with an ops-view impact) in the same
transaction that marks it `FAILED`, never abandoned silently.
`service_engine_outbox_pending` and `service_engine_outbox_oldest_age_seconds`
export the backlog depth and the age of its oldest waiting row. To recover a `KvDrainRelay`'s published-language
bucket that an operator truncated and rebuilt, call `reset_watermarks` and have
the relay's source re-stage its set, so the version guard does not refuse the
unchanged keys the rebuilt bucket lost.

Every command gets exactly one confirmation, and a duplicate re-emits it. The
confirmation a reaction emits is stored on its idempotency claim in the same
transaction as the effect; a command that arrives with an already-claimed id
re-emits that stored confirmation through the outbox (the aggregate does nothing,
the engine replays), so a producer that lost its confirmation past the broker's
duplicate window is answered again without re-running the effect. A command that
reuses an *aggregate* id under a fresh message id is not a claim duplicate — it
reaches the reaction, which decides: the example's `create_card` finds the card
already exists and re-emits `CardReady` rather than colliding on the unique
constraint and dead-lettering a legitimate replay.

A service depends on `br-rust-common` for frontier types (the Passport, the
integration envelope and coordinates, the scope declaration and its handshake, the
shared value types) and for the boot-time primitives it does not re-invent: the
engine exposes `connect_pool` / `validate_database_tls` (the secure-by-default
Postgres connect) as thin calls to `br-util-postgres`, and re-exports `Readiness` / `ReadinessHandle` / `readiness_route`
from `br-util-axum-readiness` rather than carrying a copy, and `serve` reads the
migration ledger through `br-util-postgres`.

## Writing a service

The example **is** the documentation. `crates/example-service` is a complete,
bootable reference service built only on this crate's public authoring surface —
no `test-support`, no `pub(crate)` reach-around. A handful of 0.3 authoring
gestures the example does not yet exercise — a hard `cx.delete` guarded by
`register_post_delete_policy`, an `OfferTrigger`, `Mirror::require_key`, an
`Inverse::Lookup` join, a `coded_error`/`forbidden` refusal, a mirror keyed by a
sum type, and a mirror join over a cascading foreign key — are demonstrated in the
conformance sample (`crates/conformance-service-engine/src/sample/`, e.g.
`pipeline.rs`, `widget_tag.rs`, `linked.rs`, `mirror/`, `declarative.rs`,
`staffing.rs`, `graphql/forbidden.rs`); copy those for
those idioms until the reference service grows them. Read the example as the
how-to: a thin
`kernel/` (the principal and its generic fact bag, the error base — and no scope
registry, since scopes belong to the slices), one folder per slice under `slices/`
(each owning its aggregate, store, view, handlers, offer/mirror and its GraphQL
capability fragments + its committed `schema.graphql`; a slice over one aggregate
may split its surface into several capability files — the example `card` slice
splits into `graphql/item.rs` and `graphql/board.rs`, each a fragment), a
`slices/mod.rs` that lists the
slices once through the `compose_service!` macro, a `register.rs` and a
`graphql.rs` that are slice-agnostic, and a `src/bin/service.rs` whose `main`
builds `EngineConfig::from_env()?` (adding only its own `with_service` /
`with_blob_storage` on top) and hands it, the composed roots, the service migrator
and `register::all` to the engine boot kit `run_service(BootPlan { .. })` — the one
call that dispatches on argv: `migrate` runs the owner→migrate→grant sequence under
`DATABASE_URL_OWNER`, `serve` refuses an unmigrated store by name then installs JSON
logging + `/livez` + `/metrics` + `/sdl` and serves under `DATABASE_URL`, and
`schema` prints the SDL. `main` reads no engine env var by hand and holds no infra
wiring of its own; it is the reference for how a service boots.

A service that embeds a library crate declares its migrations through
`BootPlan.libraries: Vec<LibraryMigrations>` (`vec![]` when it embeds none). Each
`LibraryMigrations` names the library, the Postgres **schema** it owns, a reserved
version **band** (`RangeInclusive<i64>`, disjoint from the engine's reserved range
and from every other library's), and its `sqlx::migrate!` set. `migrate` applies the
sets in a fixed order — engine, then each library in `Vec` order, then the service —
so a library table exists before a service migration references it; a cross-schema
foreign key from a service table into a library schema is expected and works, since
every service owns its whole database. `migrate` then grants the app role each schema
(engine, every library, public). All sets share the one `_sqlx_migrations` ledger and
run with `ignore_missing`, so sqlx applies any set's unapplied versions regardless of
the highest version already applied: a 0.2 adopter that later adopts a library at a
low band gets those versions applied below `max(applied)` on the next `migrate`, with
nothing to renumber. `libraries::validate` refuses — before any SQL — a schema that
shadows `public` or `service_engine`, a duplicate library, an overlapping band, a
library migration outside its band, or a service migration inside a reserved band;
`serve` re-runs the same validation and refuses a store where any declared set is
still pending, naming the pending library. A library owns **exactly one** schema:
`migrate` snapshots the store's relations around each library's set and fails with
`EngineError::LibraryMigrationEscapedSchema` (naming the library and the object) if
that set created any relation outside its declared schema — a library may not reach
into `public` or another library's schema.
A released engine migration is immutable: sqlx stores the SHA-384 of every applied
file and fails `migrate` with `VersionMismatch` when the embedded file differs. The
engine keeps one exception table, `EDITED_AFTER_RELEASE` (`schema/released.rs`):
the checksum of every released version of an engine migration that was later
edited. Before the engine set runs, under the migrator's own advisory lock and in
one transaction, `migrate` rewrites a stored checksum that appears there to the
current one and logs the version with the old and new checksums at `info`; any
other difference still fails as `VersionMismatch`. Only the engine's own versions
listed there are read or written, so the library and service rows on the shared
ledger are never touched. The one entry today is `9113000023`, whose header comment
v0.3.0 removed after v0.2.0 had applied it. CI
(`.github/scripts/check-released-migrations.sh`) exports every release tag's engine
migrations and fails when a released file is gone or differs from HEAD without its
released checksum registered.
`compose_service!` takes each slice's module, cargo feature and root objects on
**one line** and generates, for the whole set, the `pub mod` declarations, the
`QueryRoot`/`MutationRoot`/`SubscriptionRoot` merged objects and the `register`
function — so `register.rs` calls the generated `slices::register(engine)` and
`graphql.rs` mounts the generated roots, and neither is touched when a slice
comes or goes. Removing a slice deletes its folder and its one line in the
`compose_service!` block; adding one is the reverse. `cargo fmt` does not expand
macros, so it never reaches a module the macro declares: a service's CI runs
`rustfmt --edition 2024 --check src/slices/*/mod.rs` beside `cargo fmt --check`
(the engine's CI does this for `example-service`).

`compose_service!` takes a **mandatory** `prefix = <snake_ident>;` after
`principal` (a block without it does not compile), and every root field the
service exposes must be `<prefix><UpperName>`: name each resolver method
`<prefix>_<name>` (so `example_board` serves `exampleBoard`), never a bare
`<prefix>` — a root method named exactly the prefix is refused. The engine
validates the ident, derives the lowerCamel prefix once, declares it before any
slice registers, and refuses at boot (`CompositionError::RootPrefixInvalid` /
`RootPrefixUndeclared` / `RootFieldOutsidePrefix`, the pod never serves) any
service that leaves a root field outside its prefix. A service that hand-registers
`SliceFragment`s without `compose_service!` calls
`engine.declare_root_prefix(RootPrefix::from_snake("…")?)` itself before `run`.
The prefix is the only defense against two services claiming one root: the gateway
composer merges a duplicate plain-SDL root field silently and routes it to one
graph rather than refusing it (recorded by the plan's composition probe), so the
engine refuses the collision at its own boot instead of leaving it to compose
away. A library packaged as a slice contributes its roots through the
`slice <name> ["feat"] from <lib>::<macro> { … }` arm — the library macro is
invoked at the host's prefix and principal, writes its aggregate gate once with
the generic `gated! { generics [P: …] ; … }` arm and its delta union once with the
generic `subscription_union! { generics [P: …] ; … }` arm, and reaches `pastey`
through `::service_engine::pastey` without its own dependency. This holds even for a slice
that contributes scopes or a principal fact: the slice declares its scope key and
registers its principal-fact loader from its **own** `register`
(`engine.contribute_scopes(&[..])`, `engine.register_principal_fact(..)`), and the
engine assembles the `ScopeManifest` and fills the principal's facts from the
registered slices — so `board` (which owns `BOARD_ARCHIVE` and the
`BoardMemberships` fact) and `card` (which owns `CARD_ADVANCE`) carry no line in
the kernel, and the kernel names no slice. (Each slice is also a cargo feature —
default = all — which is the mechanism the `removability` CI job uses to compile a
slice out.) The `removability` CI job proves every configuration compiles — the
kernel with every slice removed, then each slice removed in turn. `crates/example-contract` holds what crosses the service
frontier (published types + integration coordinates), and `crates/example-twin`
is the separate producer/runner that closes a real cross-service cycle over NATS —
building the `br-core-integration` envelope exactly as a fabric producer would and
decoding the engine's emitted event back through it, which is what makes the cycle
interop and not just engine↔engine — so the reference service itself never holds a
NATS client. The slices between
them exercise all three lanes, all three persistence styles, offers, mirrors,
presence, blobs, cron, scheduled reactions, bulk writes, `declare_scopes`,
erasure and the full GraphQL surface. `tests/e2e.rs` (split into
`tests/scenarios/`, driven by `tests/harness/`) proves them against real
PostgreSQL, NATS and MinIO over the four observation channels: the mutation
`{ success }`/typed-error ack, the query with its affordances, the KV offers and
integration events, and the `Reset`/`Upsert`/`Remove` subscription deltas driven
over a real `graphql-transport-ws` WebSocket with their typed cause.

### Library slices

`crates/example-lib-roster` is the worked library slice: the roster read-slice
packaged as a standalone crate and embedded by `example-service`, proving the
whole library path — root fields prefixed by the host, value types unchanged,
migrations chained, grants and cross-schema access. The library exports one
`#[macro_export] macro_rules! roster_slice` with the arm
`(prefix = $prefix:ident ; principal = $p:ty)`; `example-service` embeds it with
`slice roster ["roster"] from example_lib_roster::roster_slice { query =
roster::RosterQuery, subscription = roster::RosterSubscription }` and the
`roster = ["dep:example-lib-roster"]` feature. Invoked at the host's prefix and
principal, the macro emits the root objects, their root methods
(`<prefix>_person` → `examplePerson`, `<prefix>_roster_deltas` →
`exampleRosterDeltas`) and the slice's `register`, reaching `pastey` through
`::service_engine::pastey` without its own dependency. The view
`RosterUsers<P>` (a `view::Projector` over `RosterStore`, the read of
`roster.known_persons`, declared `Unrestricted` with the `RosterIsOpen` reason)
is generic over a `RosterPrincipal` bound the host implements in one line
(`impl RosterPrincipal for AppPrincipal {}`). `<prefix>_person` reads its one row
through `fetch_view`, so a roster of any size answers it; `RosterStore` refuses
`save` and `create`, because the host's directory mirror is the table's only
writer. The delta union is
declared **once**, outside the callback macro, with the generic
`subscription_union! { generics [P: RosterPrincipal] ; … }` arm, so the callback's
subscription resolver only calls `RosterDelta::from_delta::<P>(&delta)`.

The library declares its store through `example_lib_roster::migrations() ->
LibraryMigrations` (schema `roster`, band `9_120_000_001..=9_120_999_999`), which
the host passes in `BootPlan.libraries`; its first migration creates the schema
and the `roster.known_persons` table (`ALTER TABLE IF EXISTS public.known_persons
SET SCHEMA roster` for a store migrated under the old numbering, `CREATE TABLE IF
NOT EXISTS` otherwise), and `migrate` grants the app role the `roster` schema. The
split is a seam: the library owns the read-slice (table, projector, GraphQL,
migrations), and the host wires the **directory mirror** that feeds
`roster.known_persons` and implements `RosterPrincipal`, because which producer
and contract feed the roster is project-specific. Value types stay plain library
types and keep their name in every embed (`RosterView`, `RosterDelta`): the gateway
composer merges identical library types across two subgraphs with no federation
directive, so only root fields are prefixed and there is no type-name prefixing.
The cost of that merge is that two embeds of one library drift silently when
additive and loudly when a field type changes, so a project pins one library
version across all its services and rolls them together.

## Conformance battery

The battery needs real infra: a PostgreSQL admin URL in `E2E_PG_ADMIN_URL`
(fallback `DATABASE_URL`), `nats-server` on `PATH` (it spawns its own broker
per test), and — for the blob scenarios — `minio` on `PATH` (it spawns its own
S3-compatible server per test).

It runs in **two modes**, and every scenario keeps the same assertions in
whichever mode it lives:

- **In-crate mode** (`sNNN_*.rs`) drives the real `service-engine` engine —
  its render pass, inbound loop, write pipeline, impact bus, relays and beat —
  through an in-crate `sample` service, in process. This mode keeps the scenarios
  whose property is **not** observable from outside a running binary because they
  need the `test-support` seam: a **clock the test drives** (the scheduled-impact
  boundary, cron slots, session max-age), **fault injection** (poison and parking
  through a `StubDispatch`, an integrity violation forced terminal, a panicking
  mirror, a lock-timeout, a NATS grace window, a listener/transport reconnect, a
  notify-queue limit, the pooler probe, per-pod lag), and **direct bus/transport
  assertions** (an impact staged atomically with a dead-letter row). These stay
  in-crate on purpose; a black-box binary exposes none of them.

- **Black-box mode** (`bbXX_*.rs`) spawns the real **`example-service` binary**
  — built from the public authoring surface, no `test-support`, no seam — and the
  **`example-twin` binary** for the cross-service cycle, and drives them over
  their public channels only: GraphQL over HTTP and a real `graphql-transport-ws`
  WebSocket, NATS subjects and streams, the published-language KV, Postgres
  state, and `/readyz`. It proves what the slices rely on end to end: the binary
  reaches readiness after declaring its scopes and a second pod shares the store
  (`bb01`); the mutation gate refuses exactly what the affordance forbids
  (`bb02`); a subscriber gets a `Reset` then an `Upsert` with a contiguous
  revision, and a reconnect gets a fresh `Reset` rendered from committed state
  (`bb03`); the twin binary drives a full command→commit→event cycle back over
  NATS (`bb04`); and a streamed reply is sealed against its hash in the running
  binary — the reply-finished command over NATS makes the binary's reaction
  replay the chunks, verify the hash, commit the record and deliver it, read back
  over GraphQL (`bb05`); and the `graphql-transport-ws` socket is closed by the
  binary at `session_max_age` measured from the handshake, so a client that holds
  it open must reconnect with a fresh passport (`bb06`); the gateway's subscription
  transport — `POST /graphql` with `Accept: text/event-stream`, graphql-sse — carries
  the same `Reset` then `Upsert` on a contiguous revision (read with the battery's own
  event-stream reader), refuses a
  passport that is absent, undecodable or not a passport with the very `401` a JSON
  request gets, before a byte of the body is read, and completes the stream at
  `session_max_age` then ends it, a new request attaching afresh (`bb16`); and `main`'s one call to
  the boot kit runs `migrate` then `serve`, installs logging, and answers the
  `/livez` + `/metrics` + `/sdl` + `schema` surface (`bb07`); `serve` refuses an
  unmigrated store by name (`bb12`), `migrate` waits for the app role before it
  grants it (`bb13`), and `migrate` refuses an owner role that is neither a
  superuser nor `BYPASSRLS`, exiting non-zero before the first migration (`bb15`);
  the migration chain upgrades a store the v0.2.0 engine set migrated, whose
  `9113000023` checksum v0.3.0 changed, and still refuses an unknown checksum
  (`s241`, in-crate, against the real v0.2.0 files).
  A **multi-pod set**
  boots two instances of the binary against one Postgres and one NATS and proves the
  fleet behaviour §F called untested: a mutation committed on pod A produces the
  delta on a session attached to pod B (`bb08`), a client mid-session survives its
  pod being rolled and reconnects to another for a fresh `Reset` from committed state
  (`bb09`), an outbox row staged on one pod is published exactly once though both pods
  run the relay (`bb10`), and the mirror leader projects while a standby converges to
  readiness from the KV bucket and then takes over the expired lease to project a
  change published after the leader died (`bb11`, which shortens the lease and beat
  through the reference binary's `ENGINE_LEASE_MS` / `ENGINE_BEAT_MS` env), and a
  client that changes its window by re-subscribing with new arguments lands on
  either pod with a `Reset` at revision 1 while a write committed through the other
  pod reaches it, the next page behind a `before` cursor is its own subscription,
  a `size` below 1 is refused with `WINDOW_SIZE_INVALID` before any session
  exists, and no root field of the reference service or the battery's sample lets
  a client name a session (`bb17`). The binaries are taken from `EXAMPLE_SERVICE_BIN` /
  `EXAMPLE_TWIN_BIN` when set (the CI black-box job sets them after building),
  and built on demand otherwise, so the mode is self-sufficient locally. `bb05`
  drives the real lane-A ingress: the `example-twin` binary streams the reply's
  chunks over NATS on `stream.example.{reply_id}`, the running binary's ephemeral
  consumer folds them into `service_engine.accumulator_chunk`, and the
  reply-finished command then replays the chunks, verifies the hash, commits the
  record and delivers it — read back over GraphQL — with nothing seeded through
  Postgres. The accumulator's own internals stay proven in-crate (`s035`, `s036`,
  `s066`, `s146`, `s150`) and by the reference service's reply e2e.

```bash
# both modes (in-crate sNNN + black-box bbNN), one crate
E2E_PG_ADMIN_URL=postgresql://postgres:postgres@localhost:5432/postgres \
  cargo test -p conformance-service-engine --all-targets

# only the black-box mode, against a prebuilt binary
cargo build -p example-service --bin example-service -p example-twin --bin example-twin
EXAMPLE_SERVICE_BIN=target/debug/example-service \
EXAMPLE_TWIN_BIN=target/debug/example-twin \
E2E_PG_ADMIN_URL=postgresql://postgres:postgres@localhost:5432/postgres \
  cargo test -p conformance-service-engine \
    --test bb01_readiness_and_two_pods \
    --test bb02_mutation_gate_and_affordance \
    --test bb03_subscription_reset_and_reconnect \
    --test bb04_cross_service_cycle_twin_binary \
    --test bb05_seal_streamed_reply \
    --test bb06_session_max_age_closes_the_socket \
    --test bb07_boot_kit \
    --test bb08_reconcile_relay_cross_pod \
    --test bb09_rolling_roll_reconnect \
    --test bb10_outbox_published_once_across_pods \
    --test bb11_mirror_leader_standby_failover \
    --test bb12_serve_refuses_an_unmigrated_store \
    --test bb13_migrate_waits_for_the_app_role \
    --test bb14_migrate_needs_only_the_owner_env \
    --test bb15_migrate_refuses_an_owner_subject_to_rls \
    --test bb16_gateway_sse_subscription \
    --test bb17_paging_by_arguments_across_replicas \
    --test bb18_migrate_refuses_an_owner_dsn_the_tls_rule_rejects

# the reference service's own functional spec (same infra, plus MinIO for blobs)
E2E_PG_ADMIN_URL=postgresql://postgres:postgres@localhost:5432/postgres \
  cargo test -p example-service --all-targets -- --test-threads=3
```

CI runs both: the `conformance-service-engine (real infra)` job runs the whole
crate (both modes) on real PostgreSQL, a spawned NATS and MinIO (the in-crate
blob scenarios need it), and a dedicated `conformance-service-engine black-box
(real binary)` job builds the two example binaries and runs only the black-box
scenarios against them on real PostgreSQL and a spawned NATS — no MinIO, since
the example binary boots without S3 (blobs are registered only when configured)
and no black-box scenario exercises a blob.

## Adopter SQL and reads

The engine is not an ORM. A service writes its own SQL — a store's
`read_many`/`save`, a `populate`, a `keys_in_cohorts`, a journal page — and that
is the normal case. The rule for that SQL is bound parameters only: a value from
a request, a principal or a consumed offer is always `.bind(…)`, never formatted
into the statement; the only formatted parts are identifiers the service holds as
`&'static str` constants. Around that SQL the engine asks seven things, and gives a
primitive that makes each one the easy path:

| Requirement | Primitive |
|---|---|
| A read over many keys is one statement, never one per key | `Persistence::read_many` is required and has no per-key default, so a store must write it; its contract is one statement per call (two for `FullEda<T>`), never one per key — the compiler checks that it exists, not that it is set-based; `load` is its one-key case on `PersistenceExt` and cannot be overridden |
| A resolver reads only through a gate | `GraphqlState` exposes no pool: a resolver reads through a view, `load_visible`, `behind(..).read(..)` or `read_under_rls`, never through a raw connection that would skip both enforcement layers |
| A read is bounded by what it answers | A cohort view populates through `view::cohort_window`, so its read is the store's `CohortIndex::keys_in_cohorts(conn, cohorts, ceiling)`, one indexed query on the cohort columns with `ceiling.limit()` as its `LIMIT`; `Visibility` has no in-memory window builder, so the engine gives no primitive that loads a table to filter it. A populate that has no cohort index binds `cx.limit_all()` (or `cx.limit(&page)`) as its `LIMIT`. An attach or a one-shot window fetch asks for `window_capacity + 1` keys at most. `Query::fetch_view::<View>(key)` reads the one row through `load_visible`, never the population; the raw projector's `Query::fetch` / `fetch_json` decide membership from the default window read under the same ceiling and refuse with `WINDOW_TOO_LARGE` above `window_capacity`, so a large collection is fetched by key through a view. A `populate` that ignores its ceiling still reads its whole population before the refusal: the bound holds only for a read that binds it |
| A read of one aggregate for a principal honours the view's declaration | `Query::load_visible::<View>(key)`: the row is loaded under RLS when the view declares `RLS`, then kept only if the view's `visible` (its `Visibility` by default) admits it; a hidden row and an absent key both answer `None`, so a caller cannot probe which keys exist. `Query::download` is built on it. A list is a view (`fetch_view_window`, a subscription) |
| Hand SQL over a parent's children honours the parent's declaration | `Query::behind::<View>(&key).read(\|parent, conn\| Box::pin(async move { … }))`: one `REPEATABLE READ READ ONLY` transaction (under RLS when the view declares `RLS`) loads the parent, and the closure runs with the parent and the connection only when the view's `visible` admits the parent; the gate and every statement of the closure read one snapshot, so a child committed after the gate is not read behind it. A hidden parent and an absent key both answer `None` and the closure never runs. A write inside it fails, and the transaction is rolled back at the end |
| Hand SQL outside a view runs under the second enforcement layer | `Query::read_under_rls(\|conn\| Box::pin(async move { … }))`: a `REPEATABLE READ READ ONLY` transaction with the principal's RLS context applied through the registered `RlsApplier`, rolled back at the end; every statement of the closure reads one snapshot. A write inside it fails; a fault answers `INTERNAL` with the cause in the log, never the database text; with no `RlsApplier` registered the read is refused (`INTERNAL`), never run without the context |
| A mirror stages only what changed, in statements that do not grow with its keys | `Project::project(cx, keys)` receives every key its transaction touches at once, and `Projection::replace_rows(RowScope::any_of(column, keys), rows)` over `KnownRow` rows writes the batch in one upsert and one delete per table, with full-row change detection inside the declared scope (the whole table only as the written-out `RowScope::whole_table()`); the kit has no single-row write, so a statement per key can only be a loop the service writes itself; a row whose table a principal fact loader reads declares `KnownRow::PRINCIPAL`, and the kit refreshes the facts of exactly the principals whose rows changed (see the mirror kit) |

A keyset page over an append-only journal (`seq > $2 ORDER BY seq LIMIT $3`) or a
context read is the case `read_under_rls` exists for: the SQL filters by the
journal's own key, and the RLS policy filters by the principal, by construction.
A service whose second layer is cohorts rather than RLS (no `RlsApplier`) reads a
parent's children with `behind::<View>(&key).read(..)`: the parent's `Visibility` is the gate, and
the children's SQL filters by the parent's key, which the closure receives with
the parent. Or it declares the journal as a view: cohort columns on the fact row
and a `before`-cursor window on the delta subscription.

Mirror tables follow three rules:

- **One mirror owns a table set.** A table that two projections write, or that
  one projection reads to route impacts, belongs to one mirror. When the table
  set has several sources (users, projects, orgs), the mirror consumes them all
  and its key is a sum type — `enum RosterKey { User(Uuid), Project(Uuid),
  Org(Uuid) }` — so every write to the set runs in that mirror's one lead
  transaction, and no hand-written `pg_advisory_xact_lock` serializes two mirrors.
- **Key a multi-source join per row, and write the batch at once.** `keyed_by`
  yields the natural scope of the rows a change touches (the project whose members
  changed); `project` receives every touched key in one call and writes each table
  once, with `replace_rows(RowScope::any_of("project_id", keys), rows)`. A live
  change writes only the scopes of its keys. A full rescan (boot, the periodic
  reconcile, a leader takeover) hands every key to that one call, so it costs one
  upsert (per ~30,000 bound values) and one delete per table, whatever the number
  of keys — what a `()` key over `RowScope::whole_table()` costs, without
  re-sending every row on every live change. A `()` key is therefore for a true
  singleton only. A sum-type key splits the batch by variant and writes each
  table once. Two tables linked by a cascading foreign key take three calls:
  upsert the parents of the present keys, replace the children over every key,
  then retire the parents of the absent keys (`staffing.rs` in the conformance
  sample), so a retired parent's children are deleted, and impacted, by the kit
  rather than silently by the cascade.
- **No clock reads in a projection.** A projection (and a principal fact loader)
  is a function of the consumed facts, never of the time it runs. A cohort is a
  written fact: "active" is `end_date IS NULL`, never `end_date > now()`. A
  transition driven by time is a write — `cx.schedule_at` or a cron — that records
  the fact, and the projection reads it.

## Authoring caveats

- A slice's `Visibility` declaration must be **total and injective**: `cohorts`
  and `memberships` return the same cohorts for the same input on every call, and
  two cohorts the projector means to keep distinct must serialise to distinct
  bytes. The engine keys an RLS render group on the exact `PrincipalId` and a
  declared cohort on the exact bytes of its dimension and value, never a 64-bit hash, so it is
  the totality and injectivity of the declaration — not a hash width — that keeps
  two principals, or two distinct cohorts, from ever sharing one render.
- `Persistence::read_many` (and so `PersistenceExt::load`) must stay non-locking; the engine serialises
  concurrent commands on one key with a per-key transaction advisory lock it takes
  in the pipeline's `cx.load` / `cx.load_many` (`Ops`), never in
  `PersistenceExt::load`, so a slice that writes through the pipeline needs no
  `Persistence::lock` to be correct, and a direct `Store::load` call locks nothing. `lock` is an
  optional optimisation — a `SELECT … FOR UPDATE` on the row (or snapshot) key that
  also pins the row image — and its default is a no-op; a slice may implement it to
  avoid a re-read under contention, never to obtain serialisation the engine
  already guarantees.

## Deployment constraint

No transaction-mode pooler in front of an engine service: the realtime
transport holds a session-level `LISTEN`, which such a pooler drops silently —
the engine proves the path with a boot probe and holds readiness DOWN when it
fails, so a mispooled service never becomes ready.

Recreate, never a rolling deploy: two versions must never share the store, since
the engine schema and the service migrations move with the version. Boot enforces
this after the posture check — it claims a single-row `service_engine.schema_version`
(engine version, service version, pod, heartbeat) under a per-service advisory
lock, so booting pods claim one at a time. The claim writes the heartbeat and
every beat refreshes it; a row is live while its heartbeat is younger than
`schema_version_liveness` (default 30 s). The write and the age both use the
database's `now()`, so no pod clock enters the comparison. A pod of the **same**
version (engine and service) claims at once, and a stale row (its heartbeat older
than `schema_version_liveness`) never blocks. The service version comes from
`EngineConfig::with_service_version`; the engine version is the engine crate's own
version.

**Schema-version handover.** Nothing clears a heartbeat when a pod stops, so right
after a `Recreate` rollout stops the old pod, its heartbeat is still fresh. A pod
that finds a **different** version whose row is still live therefore waits instead
of exiting: it re-checks once per `beat` and claims as soon as that heartbeat is
older than `schema_version_liveness`. The wait ends at a deadline — the time of the
first conflict + `schema_version_liveness` + one `beat`. The extra beat covers an
old pod that wrote one last heartbeat just after the first check: that heartbeat
still ages out before the deadline, so one observed heartbeat change never ends the
wait early. Only when the other heartbeat is still fresh at the deadline — the
other version kept beating, as in a rolling deploy configured by mistake — does
`Engine::boot` return `EngineError::SchemaVersionConflict`, with readiness DOWN and
both versions named in the reason: a loud failure instead of two versions sharing
one store. At each re-check the pod logs a `warn` that names both versions and the
time left, and sets that reason on readiness; `serve` binds its listener last, so
during boot the log is the operator's view (`/readyz` does not answer yet). A claim
after a wait logs at `info`. The wait lasts at most `schema_version_liveness` + one
`beat` (31 s with the defaults), inside the chart's 150 s startup budget (see
*startupProbe*), so a `Recreate` rollout that changes the engine or service version
starts the new pod once, without a restart. `EngineConfig::validate` refuses a
`beat` that is not below `schema_version_liveness` (`ENGINE_BEAT_MS` comes from the
environment): a live pod's heartbeat must never lapse between two of its own beats.

A stopping pod does not expire its own heartbeat. Between such an expiry and a
same-version sibling's next beat, another version could claim the row; the
displaced sibling then stops at its next heartbeat, so two versions write one store only until that heartbeat and the drain of the frames in flight end.

If the beat's heartbeat later updates **no** row — another version claimed the
singleton while this pod ran, because its beat stalled past that version's
`schema_version_liveness` — the pod has been displaced. It runs the graceful
shutdown path (the same one `Engine::shutdown_handle` starts): it lowers readiness
to DOWN with the reason `REASON_SCHEMA_VERSION_DISPLACED` and stops every worker
(render, beat, flush, mirrors, presence, scheduled messages, inbound loop,
ingress and purge), so its relays, cron and mirrors write nothing more, and
`Engine::run` returns `EngineError::SchemaClaimLost` naming both versions instead
of `Ok`. The pod does not recover in place and does not take the claim back by
itself: a pod that is started again claims the row at boot, through the handover
above.

## Ops contract v1 — chart `br-service-engine-chart` 2.x

The engine publishes the shared deployment topology as a Helm **library** chart,
`br-service-engine-chart` (`charts/br-service-engine-chart/`) — a library chart
is named `<library>-chart` — on its own version line that moves freely,
independent of the crate version, which appears nowhere in the chart. A
per-service **thin** chart depends on the library and supplies only values — no
hand-written topology; the fixture `charts/br-service-engine-chart/ci/thin-example/`
pins that shape. The named templates (`br-service-engine-chart.deployment`,
`.service`, `.serviceaccount`, `.pdb`, `.networkpolicy`) render the topology from
those values, and a thin chart invokes them from one include-only template.
Which chart versions serve which engine versions is a compatibility matrix the
deploying platform keeps outside this repository: an image is paired only with
a chart version the matrix declares compatible with the engine compiled into
it. A change to the chart's rendering of a row below is a new chart version and
a new matrix entry; a row whose text changes with the engine's behaviour alone
(the 0.4 `Roll` and `Replicas` rows) changes no chart. `check-chart-version.sh`
refuses a `charts/**` change without a `Chart.yaml` `version` bump that moves
the version line forward.

> **`br-engine-service` is deprecated.** Up to 1.1.1 the chart was published as
> `oci://ghcr.io/botresources/charts/br-engine-service` (tags
> `chart/br-engine-service/v*`). Those versions stay published and untouched,
> but no new version ships under that name: `br-service-engine-chart` 2.0.0
> continues the same version line. A thin chart migrates by renaming its
> dependency (`name: br-service-engine-chart`, `version: 2.0.0`, same OCI
> repository) and its includes from `br-engine-service.*` to
> `br-service-engine-chart.*`; each environment's values then set `port`
> (*The port*, below).

**Compatibility.** The pairs this repository released together. The matrix of
record is the deploying platform's; chart 1.0.0 and 1.1.0 were released without
an explicit pair, so their row names the engine releases they shipped beside.

| Chart | Engine | Note |
|---|---|---|
| `br-service-engine-chart` **2.0.0** | **0.6.0** | a minor of the engine (blobs uploaded in parts); the chart is unchanged |
| `br-service-engine-chart` 2.0.0 | 0.5.1 | a patch of the engine (offers drained after the pass); the chart is unchanged |
| `br-service-engine-chart` 2.0.0 | 0.5.0 | a minor of the engine (`promote_blob`); the chart is unchanged |
| `br-service-engine-chart` 2.0.0 | 0.4.2 | a patch of the engine; the chart is unchanged |
| `br-service-engine-chart` 2.0.0 | 0.4.1 | a patch of the engine; the chart is unchanged |
| `br-service-engine-chart` 2.0.0 | 0.4.0 | the rename and the required `port`; renders what 1.1.1 renders once `port` is set and the thin chart uses the new names |
| `br-engine-service` 1.1.1 (deprecated) | 0.4.0 | the pair recorded with engine 0.4.0; renders what 1.1.0 renders |
| `br-engine-service` 1.1.0 (deprecated) | shipped beside 0.3.1 – 0.3.4 | hardened pod, `startupProbe`, neutral fields |
| `br-engine-service` 1.0.0 (deprecated) | shipped with 0.3.0 | ops contract v1 introduced |

Only names the engine reads belong in the contract: `EngineConfig::from_env`
reads the app group in one place, `migrate` reads the owner group, and the rest
of what a pod needs (role and database provisioning, secret material) stays in
GitOps and the NATS fabric.

| Surface | Contract |
|---|---|
| Entry points | `<binary> migrate` (owner role; exits 0 when the engine, library and service sets are current), `<binary> serve` (app role; the default with no argv), `<binary> schema` (prints SDL, reads no env, touches no infra) |
| Owner env — `migrate` only | `DATABASE_URL_OWNER` **strict**: no fallback to `DATABASE_URL`; `APP_ROLE` (the grant target — `migrate` waits until the role exists before granting app access); `TRUSTED_NETWORK_HOSTS` (the owner connect follows the same secure-by-default TLS rule, `br-util-postgres`'s, as `serve`) |
| App env — `serve`, all read by `EngineConfig::from_env` | required: `DATABASE_URL`, `APP_ROLE` (read into the config but only `migrate` acts on it — the grant target; `serve` performs no check against it), `NATS_URL`, `ENGINE_CHANNEL`, `HOSTNAME` (pod identity, from `metadata.name`); with engine defaults: `PORT` (the binary falls back to `8080` when it is unset; the chart always sets it, from the required `port` value) and `HOST` (default `0.0.0.0`) — **not `HTTP_ADDR`**; `RUST_LOG`, `SESSION_TTL_MS`, `SESSION_MAX_AGE_MS`, `ENGINE_LEASE_MS`, `ENGINE_BEAT_MS`, `TRUSTED_NETWORK_HOSTS` |
| Optional S3 group | `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_REGION`, and optional `S3_PUBLIC_ENDPOINT` — the engine reads none of these; the service `main` reads the group and passes it to `with_blob_storage` (the reference `example-service` requires the first four, defaults `S3_REGION`, and maps `S3_PUBLIC_ENDPOINT` through `with_public_endpoint` when set, else falls through to no blob storage); the library chart emits the five core vars under `objectStore.enabled`, plus `S3_PUBLIC_ENDPOINT` from `objectStore.publicEndpoint` when set (chart 1.1) |
| Derived, never env | `message_retention`: `serve` derives it from the bound streams' `max_age`. No `MESSAGE_RETENTION_*` variable exists |
| Not in the contract | `ENVIRONMENT`: read by nothing in the engine nor in `br-rust-common`; the library chart does not set it; a service that reads it for its own code passes it through `env: []`. `HTTP_ADDR` and `POD_ID` are gone |
| HTTP | one port, wired by the library and numbered by each environment's values (*The port*): `/graphql` (`POST`; JSON, or a graphql-sse stream on `Accept: text/event-stream` — see *Subscription transports*), `/graphql/ws` (`GET`, `graphql-transport-ws`), `/readyz` (200 / 503 + reason), `/livez` (200), `/metrics`, `/sdl` |
| Roll | `Recreate`; the `service_engine.schema_version` singleton waits out a stopped version's heartbeat (at most `schema_version_liveness` + one beat, see *Schema-version handover*) and refuses a version that keeps beating |
| Replicas | any count (`replicaCount`): a subscription over either transport (`/graphql/ws`, or `POST /graphql` as graphql-sse) attaches on the pod that serves it, and paging is subscription arguments, so there is no session affinity and no cross-pod relay; an attach whose window exceeds `window_capacity` is refused with `WINDOW_TOO_LARGE`, and a live window is never ended for its size |
| Postgres | session mode (LISTEN probe — no transaction pooler); one owner role (`BYPASSRLS` or superuser, `migrate` only — `migrate` asserts it before the first migration and exits non-zero with `EngineError::OwnerSubjectToRls` otherwise) and one app role (runtime, named by `APP_ROLE`); one database per service; `service_engine.*` engine-owned, `integration_outbox` included; one shared `_sqlx_migrations` ledger, every migrator (engine, libraries, service) runs with `ignore_missing`; a library owns its own schema in the service database |
| NATS | `PUBLISHED_LANGUAGE` KV, `STREAMING_{service}` stream, `EPHEMERAL_*` presence buckets; the manifest key per engine offer is `{prefix}_manifest` with the prefix's trailing separator stripped (`typed/v1/` → `typed/v1_manifest`, `typed.v1.` → `typed.v1_manifest`), a sibling outside the data prefix; a single consumed key has no manifest |
| Readiness reasons | a `REASON_*` constant of `boot` (the boot sequence, with `POOLER_REASON` when the listener never hears its own probe), `engine/boot` (`REASON_MIGRATIONS_PENDING`), `housekeeping/ready/verdict.rs` (the run-time verdicts; `REASON_MIRRORS` and `REASON_REQUIRED_KEYS` append the lagging mirrors and the absent keys), `inbound` (`REASON_MESSAGE_RETENTION`), `nats` (`REASON_NO_STREAM`), `blobs` (`REASON_BLOB_*`), `presence` (`presence.bucket`) or `scopes` (`REASON_SCOPES_*`); or a reason built at run time: `scope declaration rejected: ` + Identity's reason, and the two schema-version reasons, which name both versions — the handover wait (with the time left) and the refusal (see *Schema-version handover*) |
| Metrics | `service_engine_*` (`metrics::ALL`) + `service_engine_leader{kind,name}`; common labels `service`, `pod`, `component` |

Filesystem: `migrate` and `serve` write no file, with one opt-in exception — a
service whose schema declares the `Upload` scalar spools the file parts of an
**authenticated** multipart request to `std::env::temp_dir()` (`$TMPDIR`, else
`/tmp`, or `MultipartConfig::spool_dir` when the service sets it). Under a
read-only root filesystem such a service mounts a writable `emptyDir` there, with
a `sizeLimit` sized for its concurrent uploads (each request spools at most
`max_body_bytes`); without it an upload is refused with
`MULTIPART_SPOOL_UNAVAILABLE` and nothing else changes. A service whose schema
declares no `Upload` needs no writable path. `TMPDIR` is read by the standard
library, not by `EngineConfig::from_env`, and is not an ops-contract variable.

Postgres connection strings are read as full DSNs from a Secret
(`DATABASE_URL`, `DATABASE_URL_OWNER`) — the chart never interpolates a password
into a URL, so a role password carrying a URL-reserved character cannot corrupt
the connection string; a role password with a URL-reserved character must never
be interpolated into a DSN. The in-namespace Postgres host is opted out of
`br-util-postgres`'s remote-TLS requirement through
`TRUSTED_NETWORK_HOSTS` (`postgres.trustedNetworkHosts`), a deliberate per-host
plaintext declaration behind the default-deny NetworkPolicy.

Values a thin chart supplies: `image.{repository,tag}`, `port` (required, no
default — *The port*), `serviceKey`,
`postgres.{appRole,appSecret,ownerSecret,trustedNetworkHosts}`, `nats.url`,
`engine.channel`, `objectStore.enabled` (+ the S3 config and secret ref),
`env: []`, `resources`, `replicaCount`, `topologySpreadEnabled`,
`networkPolicy.{enabled,ingress}`, and from chart 1.1 the neutral fields below.
The library names no namespace; ingress selectors are values. A library
chart's own `values.yaml` lands under `.Values.br-service-engine-chart` of the
thin chart, never at the top level the named templates read, so the library's
`values.yaml` documents the interface and every default is coded in the
templates: a thin chart leaves a key out to get the default.

### The port

The port **number** is the service's; the library carries only the port
**wiring**. Each environment's values set `port`: one value the library renders
into the three places that must agree: the named container port `http` of
`serve` (`containerPort`), the `PORT` env var the engine binds, and the Service
port (`targetPort: http`); the probes and the Service target the port by its
name, never by number. The library gives `port` **no default** — not in its
`values.yaml`, not in its templates (chart 2.0; `br-engine-service` 1.x
defaulted it to `8080`). A render without `port` fails with
`port is required: …`, and a render with anything but an integer from 1 to
65535 fails with `port must be an integer from 1 to 65535, …`: `0`, `65536`,
`8080.5`, a string (`"http"`, and `"8080"` too) are refused. Which number a
service listens on is deployment configuration, set by each environment's
values in the deploying GitOps repository — never in the service chart's own
values, never assumed by the library. The engine binary still falls back to
`8080` when `PORT` is unset, which never happens under the chart.

### Subscription transports

A subscription reaches a pod over one of two transports, both served by `app` on
the one port, both authenticated and bounded the same way:

| Transport | Who uses it | Wire |
|---|---|---|
| `POST /graphql` with `Accept: text/event-stream` | the gateway: its only subscription transport to a subgraph (client ↔ gateway is a WebSocket; gateway ↔ subgraph is HTTP POST + SSE) | graphql-sse, distinct connections: `Content-Type: text/event-stream`, `Cache-Control: no-cache`, one `event: next` per GraphQL response (`data:` the response JSON on one line), one `event: complete` (`data:` empty) at the end, a `:` comment after 15 s without a frame |
| `GET /graphql/ws` | a client that reaches the pod directly (tests, tools) | `graphql-transport-ws` |

The event stream answers the same request as JSON would: the passport is resolved
from the headers first (`401` with the body never read, exactly as for JSON), then
the body is read within its bounds; only the answer differs. Any operation may be
sent this way — a query or a mutation answers one `next`, then `complete`. A
subscription opened on either transport attaches the same engine session, so the
`Reset`/`Upsert`/`Remove` wire, its revision, cohorts and the principal-facts
refresh are identical. Each is bounded by `session_max_age` (from the handshake /
the request) and by the engine's shutdown: the WebSocket is closed `1001`, the
event stream sends `complete` and ends, and the client — the gateway, on the SSE
leg — re-subscribes with a fresh `X-Passport`. A client that goes away releases
the session with its connection. A window is a subscription's arguments (see
*Paging is subscription arguments*): changing it is a new subscription, which the
gateway may open on any replica, so an engine service runs at any replica count
with no session affinity.

### Hardened pod and neutral fields (chart 1.1)

One rule sorts every field: **what the engine binary defines** belongs to the
library, with a default; **what the platform or the cluster defines** does not —
at most a neutral field whose value the service chart sets. The library gives
no label, annotation or secret name a platform meaning.

| Field | Default | Why it is here |
|---|---|---|
| `podSecurityContext` | `runAsNonRoot: true`, `runAsUser`/`runAsGroup`/`fsGroup: 65532`, `seccompProfile: RuntimeDefault` | engine-defined: the binary runs as any non-root UID, and the engine image sets no `USER`, so the UID is explicit |
| `containerSecurityContext` (`migrate` and `serve`) | `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]` | engine-defined: `migrate` and `serve` write no file (below) |
| `automountServiceAccountToken` | `false` | engine-defined: the engine never calls the Kubernetes API |
| `probes.{startup,readiness,liveness}` | startup `periodSeconds: 5`, `failureThreshold: 30`; readiness and liveness: kubelet defaults | engine-defined: the boot sequence (below); timing keys only |
| `objectStore.publicEndpoint` | none | ops contract v1: the optional `S3_PUBLIC_ENDPOINT`, emitted when set |
| `migrate.resources` | none | neutral: the init container's own requests/limits (`resources` stays `serve`'s) |
| `deploymentAnnotations`, `podAnnotations`, `podLabels` | none | neutral: a rollout trigger, a scrape hint, a team label are the platform's |
| `service.{labels,annotations}` | none | neutral: a discovery label is the platform's |
| `imagePullSecrets` | none | neutral: registry credentials are the cluster's |
| `nodeSelector`, `tolerations`, `affinity` | none | neutral: scheduling is the cluster's |
| `extraVolumes`, `extraVolumeMounts` (`serve`) | none | neutral: a path the *service's own code* writes, kept writable without turning the read-only root off |

A key set in `podSecurityContext` or `containerSecurityContext` overrides the
default key of the same name, a key set to `null` is removed, and every other
default stays: an image that must run as UID 1000 sets `runAsUser: 1000` and
keeps the rest of the hardening. `podLabels` and `service.labels` add labels
but never replace one of the four library labels (the selector and the chart
identity): trying fails the render. `probes.*` accept only the timing keys
(`initialDelaySeconds`, `periodSeconds`, `timeoutSeconds`, `successThreshold`,
`failureThreshold`); the paths and the port wiring (the named port `http`) are
ops contract v1, and any other key fails the render.

**Read-only root filesystem — verified.** `example-service migrate` and
`example-service serve` were run against a real Postgres and NATS under a
sandbox that refuses every file write outside `/dev`: `migrate` exits 0,
`serve` boots and answers `/livez`, `/readyz`, `/sdl` and `/metrics`. The
engine opens no file for writing; sqlx migrations are embedded at compile time,
logs go to stdout. The one write path is the engine's own multipart spool, and
only for a schema that declares the `Upload` scalar: it spools the file parts of
an authenticated request, after the passport resolves (*Multipart requests*). A
schema without `Upload` (the reference service's: blobs go straight to the
object store through presigned URLs) accepts no file: a `map` that binds one is
refused with `413` `MULTIPART_TOO_MANY_FILES` and nothing is written. A schema with
`Upload` under a read-only root refuses an upload with `500`
`MULTIPART_SPOOL_UNAVAILABLE` unless the service mounts an `emptyDir` for its
spool (*Filesystem*). The library chart therefore mounts no `emptyDir` by
default.

**startupProbe.** `serve` binds its listener last — after the app pool, the
migration check, the NATS connect, `Engine::boot` (with its schema-version
handover wait, at most 31 s by default), registration and the retention
derivation — so `GET /livez` answering is the end of boot. The probe suspends
liveness until then: 5 s × 30 = a 150 s boot budget (`migrate` runs in
the init container, outside it). `/readyz` never gates startup: a healthy pod
can hold it DOWN for long (the Identity scope handshake, a mirror converging),
and a failed startupProbe restarts the container.

**Extension point.** A service chart owns everything that is not the engine's:
it ships its own templates beside the one include-only template, and reuses the
library helpers (`br-service-engine-chart.fullname`, `.labels`, `.selectorLabels`,
`.port`) so its resources select the same pods. A second, labelled Service for
a discovery mechanism is such a template, in the service chart, never in the
library:

```yaml
# service chart: templates/discovery-service.yaml
apiVersion: v1
kind: Service
metadata:
  name: {{ include "br-service-engine-chart.fullname" . }}-discovery
  labels:
    {{- include "br-service-engine-chart.labels" . | nindent 4 }}
    {{ .Values.discoveryLabel.key }}: {{ .Values.discoveryLabel.value | quote }}
spec:
  selector:
    {{- include "br-service-engine-chart.selectorLabels" . | nindent 4 }}
  ports:
    - name: http
      port: {{ include "br-service-engine-chart.port" . }}
      targetPort: http
```

### Release

The chart itself is published to
`oci://ghcr.io/botresources/charts/br-service-engine-chart` by `chart-release.yml`
on the first `main` push that changes `Chart.yaml` `version`, tagged
`chart/br-service-engine-chart/v<version>`, independent of the library's release tag.
A version already published is never pushed again. The deprecated
`oci://ghcr.io/botresources/charts/br-engine-service` (1.0.0 – 1.1.1) and its
`chart/br-engine-service/v*` tags stay as they are; nothing in this repository
publishes that name any more.

Each downstream thin chart ships from its service's own repository, published
to GHCR as an OCI chart, and bumps its dependency on this library there. The
deploying GitOps repository holds, per service, only a wrapper `Chart.yaml`
that depends on that OCI chart, plus each environment's values (the port, the
gateway URL, secret references, replicas, resources) — no template, and no
value the binary defines. Its Warehouse subscribes to the thin chart beside the
service's image, never to this library's chart, and the `helm-update-chart`
promotion step writes the promoted chart version into the wrapper.

## Configuration, degradation and observability

`EngineConfig` carries one clock and a handful of bounds, every one validated
at `Engine::boot`: every duration is at least `config::MIN_DURATION` (one
microsecond), capacities are non-zero, a blob `download_ttl` lies between 1 second
and 7 days and a blob `upload_ttl` between 1 millisecond and 7 days (the bounds
S3 presigning accepts), `listener_queue_threshold` lies in `(0.0, 1.0]`, the `lease` and
`schema_version_liveness` outlast the `beat`, `session_max_age` outlasts the
idle `session_ttl`, `max_body_bytes` is non-zero, a multipart `max_file_bytes`
the service sets is non-zero and within `max_body_bytes` (unset, it follows a
lower `max_body_bytes` down). A session
lives at most `session_max_age`; when it does
the engine ends it with the same stream-closing signal as a shutdown, so the
client reconnects with a fresh passport — distinct from `session_ttl`, which
reaps an attach still not live after it (a dropped stream is reaped at the next
pass). The bound is on the connection, not
only the session: the passport of a WebSocket is read once at the handshake and
serves every operation on that socket — subscriptions and mutations alike —
while the principal built from it is resolved again, and its facts reloaded, at
each operation. So the kit closes the `graphql-transport-ws` connection itself at
`session_max_age` measured from the handshake, with a `1001` going-away close frame
the client recognises as a reconnect. A revoked scope therefore cannot keep an
affordance allowed by keeping the socket open and re-subscribing, and a mutation
over the socket runs under a passport no older than the bound. The client opens a new
upgrade on which the gateway re-injects the resolved `X-Passport`, so the fresh
socket carries the current passport. An event stream on `POST /graphql` — the
gateway's subscription leg — is bounded the same way: its principal is resolved
once for the request, and at `session_max_age` measured from the request (or when
the engine shuts down) it sends `complete` and ends, so the gateway re-subscribes
and re-injects a fresh `X-Passport`.

The listening connection is drained by a task that does nothing else: it
forwards notifications into a bounded in-process channel (`listener_channel_capacity`)
that the render loop consumes, so a slow render pass never stops the drain and
never lets the cluster's notification queue back up behind this pod. When the
render loop cannot keep up and the channel overflows, the drained impacts are
dropped and one `Reconnected` is signalled, which re-snapshots every session on
the pod — a detectable loss, never a silent gap. Under a **sustained** overflow
each overflowing tick re-snapshots, so the pod pays a reset storm: it is bounded
(one `Reconnected` per overflow, coalesced) and visible as
`service_engine_resets_total` climbing — the `ServiceEngineResetsSustained` alert
names it, and the fix is to raise `listener_channel_capacity` or shed render load,
not to touch the drain. The beat samples
`pg_notification_queue_usage()` each tick; past `listener_queue_threshold` it
closes the listener, which takes the pod DOWN, then reconnects and resets its
sessions — losing impacts is repairable, failing every notifying commit on the
cluster is not.

Degradation follows the dependency: Postgres down means nothing serves; a lost
listener holds the pod DOWN until it reconnects and then resets every session;
a NATS blink shorter than `nats_grace` keeps the pod UP, an outage past it
takes the pod DOWN with the reason in the readiness payload and back UP on
reconnect; a consumed bucket missing at boot never comes UP and during a run
takes the pod DOWN at the reconcile deadline.

From the first beat that observes NATS unreachable the accumulated (lane A) and
presence (lane B) lanes pause, and every session that watches a paused lane is
told so on its subscription: the engine emits a `LanesPaused { lanes }` notice —
not past `nats_grace`, which governs readiness alone, but as soon as the outage
is seen, so a presence viewer never mistakes a stalled lane for "nobody is
typing". On return the engine emits a `LanesResumed { lanes }` notice followed by
a `Reset` of the session from the store and the bucket, but only if a pause was
signalled (a sub-beat blink is never observed, so it raises no notice). The notice is out-of-band — the
subscription union exposes `LanesPaused` / `LanesResumed` as members alongside
`Reset` / `Upsert` / `Remove`, but a notice carries **no revision**: it does not
participate in the contiguous per-session revision, so a client that drops it
loses nothing and the `Reset` that follows on return continues the revision
sequence unbroken. A direct-lane subscription is unaffected — mutations still
commit under an outage, so its views keep flowing. `Engine::lane_notices()`
exposes the raw signal to a service or a test; `graphql::lane_notice_stream` and
the union's generated `subscribe(deltas, notices)` merge it into a subscription
(the reference `exampleReplyDeltas` / `exampleTypingDeltas` do this).

The `serve` entry point installs the observability every engine service shares, so
a service `main` never re-adds it by hand (`with_edge_observability` is crate-private
— `serve` is the one door). It reuses the `br-rust-common` crates the engine pins
(`br-util-observability`, `br-util-postgres`): `init_logging` for a structured JSON
tracing subscriber (level from `RUST_LOG`), `init_metrics` for the process-global
Prometheus recorder, and `br-util-postgres` for the app pool and the migration
ledger read. Beside `/readyz` (re-exported from `br-util-axum-readiness`), the kit
mounts `/livez` (always 200, never gated on a dependency), `/metrics` (Prometheus
text — every engine metric already emits against the global recorder, so it is
exported here without extra wiring), and `/sdl` (the composed schema as
`text/plain`); the whole router carries the HTTP metrics layer. The `schema` argv
subcommand prints that same SDL and exits without touching Postgres or NATS, so a
build step can extract the schema from the binary alone. The database follows the
engine's posture rule (the runtime role must not own its schema), and the two
entry points split along it: `migrate` runs the engine, library and service migration
sets on one shared ledger, waits for the app role to exist, and grants it every schema,
all under the **owner** role named by `DATABASE_URL_OWNER` (strict — no fallback to `DATABASE_URL`).
Before its first migration, `migrate` asserts the owner posture
(`engine::boot::assert_owner_posture`): the owner must be a superuser or carry
`BYPASSRLS`, because a data migration run by a role subject to row-level security
touches no row of a `FORCE ROW LEVEL SECURITY` table and still reports success.
An owner without it is refused with `EngineError::OwnerSubjectToRls` naming the
role, logged, and `migrate` exits non-zero with nothing applied;
`serve` connects only the RLS-subject **app** pool named by `DATABASE_URL`, refuses
to run — it logs `REASON_MIGRATIONS_PENDING` and exits non-zero before it binds any
port — while either set is unapplied, and derives `message_retention`
from the bound streams' `max_age`. Role and database provisioning stay in GitOps. Every engine metric is exported labelled
by `service` and `pod` (with the boot kit's `component` global label); each
dependency of the degrade table is a `service_engine_dependency_up` gauge, so a
not-UP state is visible before readiness moves. Every leased loop reports whether
this pod holds its lease through one `service_engine_leader{kind,name}` gauge —
`kind` is `relay`, `cron`, `offer` or `mirror`, `name` the slot — set to `1` on
the holder and `0` on a standby, so `sum by (kind, name)` is `1` where a loop is
led and a failover shows as the gauge moving from the old pod to the new one.
`service_engine_impacts_committed_total` is the notify-budget
counter watched at the Postgres-cluster level; it counts impacts of committed
transactions only, recorded after the commit, never a rolled-back mutation.
`service_engine_windows_over_capacity_total{projector, outcome}`
(`metrics::WINDOWS_OVER_CAPACITY_TOTAL`, labels `metrics::LABEL_PROJECTOR` and
`LABEL_OUTCOME`) counts the windows that met `window_capacity`: `refused` for
an attach, a one-shot window fetch or a raw one-key fetch above the capacity,
`kept` for a live window that grew past it; no shipped alert watches it (see the capacity section). The
five shipped alerts are in
[`observability/service-engine-alerts.yaml`](observability/service-engine-alerts.yaml):
a filling notification queue, the per-cluster notify budget nearing its ceiling,
a sustained reset rate, an aging outbox backlog, and dead-lettered work waiting
on a human.

## AI disclosure

The code and the documentation of this repository were generated by an AI
system (Anthropic Claude) under the direction and review of BotResources.
BotResources takes full responsibility for them. This disclosure is made in
line with the transparency obligations of the EU Artificial Intelligence Act
(Regulation (EU) 2024/1689).

License: Apache-2.0.
