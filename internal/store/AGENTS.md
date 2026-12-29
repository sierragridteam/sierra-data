# Grid event store (PostgreSQL persistence)

The system of record for the grid service: hazard **events** with full revision
history, the **place** directory, and the **source** registry. Backs the
`/api/v1` API (`internal/gridapi`, gRPC-Gateway) and the hazard event layers
(`internal/hazards`). Design: `docs/design/v2-api-spec.md` §4 +
`docs/design/v2-implementation-plan.md` §2.2. Driver: pgx v5 (pure Go), so
the `CGO_ENABLED=0` cross-compile keeps working — do **not** add a cgo driver.
Until 2026-11-11 this was SQLite on EFS; that store is frozen on the
`legacy/efs-sqlite` branch (tag `legacy-efs-final`), and the migration plan is
the workspace note `notes/2026-11-11-rds-postgres-migration-plan.md`.

## Schema philosophy — the proto blob is canonical

Every row stores the full `grid.v1` proto as a `bytea`; the scalar columns
(`layer`, `severity`, `status`, `source_id`, `effective`, `expires`,
`observed_at`, …) exist **only as query indexes** and are always re-derivable from
the blob. Every read path (`GetEvent`, `QueryEvents`, `EventHistory`, place/source
reads) rehydrates from the blob, never from the columns — so a column and the blob
can never drift into two answers. (The deliberate exceptions are the ETag
validators: `EventVersion` — `SELECT revision, refreshes` — and the `versions`
counters (`DataVersion`, `RefreshVersion`, …): they read a column *on purpose*,
never rehydrating, because they must be cheap and they only ever feed an opaque
change-detection tag, never a response body. The `revision` column is written
atomically with the blob, so it can't drift from it.) When you add a filterable field, add a column
**and** keep writing it from the blob at upsert; never let a column become the only
home of a value. The geometry bbox is four plain columns on `events`
(`min_lat`…`max_lng`, NULL without geometry; no reader yet — the SQLite R*Tree
they replace was never read in production); `event_places` is the precomputed
event→place join so the hot read path never touches geometry.

## Content-hash gating — what's zeroed and why

`ContentHash(ev)` is the SHA-256 of a deterministic proto marshal of a **clone
with volatile fields zeroed**. `UpsertEvent` writes a new revision only when the
hash differs from the stored one. Zeroed fields and the reason each is excluded:

- `revision`, `readings`, `ingested_at`, `observed_at`, `provenance.fetched_at` — bookkeeping
  timestamps/counters. Upstream re-stamping a record it didn't actually change
  must not mint a revision.
- `place_ids` — derived at ingest (geometry match ∪ caller preset), not upstream
  content. A place seeded *after* the event first arrived must be able to attach
  without faking a content change (see the hash-equal path below).
- `enhancement` + `summary` — AI output. Excluded for **two** reasons: (1) so
  generating an enhancement never causes hash churn / a spurious revision, and (2)
  so the scheduler can call `NeedsUpdate` (a pure hash compare) to decide whether
  to spend AI-enhancement budget **before** enhancing. If enhancement were hashed,
  an enhanced event would differ from the next raw poll and loop forever, and the
  spec §6 "enhancement regenerated per poll" bug would come back.
- `subhead` — derived text beside the headline (2026-11-18): for an NWS alert,
  the enhancer's `distinction` or the alert's own zone names, and only while
  another alert of the same product is in the poll. Excluded for the summary's
  two reasons and a third: it depends on which OTHER alerts are listed, so a
  sibling arriving or leaving would otherwise mint a revision on an alert whose
  own content did not move.
- `mesh.telemetry` (MESH events only) — the MeshCore per-advert signal state
  (SNR/RSSI/hop count/path/gateways/last-advert time). A mesh node re-adverts
  constantly and every packet carries fresh signal metrics; hashing them would mint
  a revision per packet and blow up `event_revisions`. Grouping them into one
  telemetry sub-message means one field to zero. What still mints a revision is a
  node's **stable identity** (pubkey, role, name), its **location** (geometry is
  hashed — movement is meaningful), or a **status** flip. The volatile metrics ride
  forward untouched across polls, exactly like `summary`/`enhancement`.
- `burn_status` per-line `observation` + `calfire_observed_at` (BURN_STATUS
  only) — the burn line's message names the date, so it changes daily while the
  ANSWER does not; hashed, it would mint a revision a day. The lines' `burn_day`
  and the facets stay hashed: a changed answer IS the transition.

**Every hash-excluded field is either a reading, with its history in
`event_revisions`, or is listed here with the reason its history is not
kept**, and either way it needs a way back into the blob, or it freezes at
whatever was current the last time something hashed changed. The hash-equal
path (`refreshEventPlaces`) persists, without a revision: place_ids (derived),
a fresh enhancement/summary/subhead (derived text; without a fresh enhancement
the incoming subhead replaces the stored one only when
`stored.enhancement.fields` does not list `subhead`, so a model's line is never
overwritten by a poll's zone names), mesh telemetry (`mesh_telemetry`
is its archive), CAL FIRE's `calfire_observed_at` (a stamp with no content;
an outage shows as source health) and `fetched_at`. A burn line's observation
is a reading: see "Revision kinds" below. With readings off
(`grid.readings.enabled: false`) the refresh path also persists the
observations and moves the burn event's `observed_at`, as it did before. The
scheduler skips hash-equal events entirely unless the poller lists them in
`PollResult.ForceWrite`, so a poller with such a field must list them — mesh
does (coalesced), burn does (every event; two an hour), weather alerts do
(only an alert whose stored subhead is not a model's and differs from the
poll's: the tick a sibling arrives or leaves). Burn status shipped
without this and served its first observation from 2026-10-09 to 10-12 while
daily readings landed; burnday.ersn.net read the frozen call time and told
residents the data was stale. If you exclude a new field from the hash, add it
to that path and to the poller's ForceWrite in the same change.

**That path changes the served body without a revision, so it must move the
validators.** Each rewrite bumps the row's `refreshes` column and, in the same
transaction, the layer's `refresh:<LAYER>` row in `versions`. `EventVersion`
returns `EventStamp{Revision, Refreshes}` for the event-detail ETag, and
`ListEvents` folds `RefreshVersion(layers)` in beside `DataVersion`. Keyed on
revision alone, a conditional GET answered 304 with the old enhancement,
telemetry or burn observation. Per layer so a mesh node's telemetry refresh
leaves a road-incident list's 304 alone; in the writing transaction so a reader
can never pair the new version with the old blob (and every process serving
reads sees the same counter). A hash-equal poll that rewrites nothing moves
neither. History is untouched: a revision snapshot never changes.

`FillEnhancement` (the `enhance-missing` job) is the other in-place write. It adds
AI text to an event that has none, long after it was stored, so it may also set
the hashed fields the model derives for a road incident (headline, severity,
impact), and the stored hash and `severity` column follow. It moves the same
validators, writes no revision, and does nothing if the event has changed or
been enhanced since the caller read it. The revision snapshots keep what was
published at the time, so an incident's history can show the raw headline where
the event shows the written one.

`NeedsUpdate` is the read-only pre-check the scheduler uses for the budget
decision; `UpsertEvent` re-computes the hash itself from the event **as passed**
(before any store-side mutation like geometry backfill) so the stored hash always
equals what the next poll's `ContentHash` yields.

## Revision semantics — transitions are revisions; the all-clear is history

- New event → revision 1. Changed content → `old+1`. Every content write also
  inserts an `event_revisions` snapshot (full blob; bumps the `revisions`
  counter behind `DataVersion`), recomputes `event_places`, writes the bbox
  columns and the lite copy, and stamps `last_seen_at`. `first_ingested_at` is
  written on insert only (`/stats`' "since", `FirstIngested`).
- `TransitionEvents` (lifecycle: → RESOLVED/EXPIRED, and any status change) bumps
  the revision and writes a snapshot too. **The all-clear is part of history**, not
  a delete — an event that leaves its feed becomes a RESOLVED/EXPIRED revision, and
  a later reappearance (status differs) writes another revision. Events already in
  the target status (and unknown ids) are skipped, so sweeps are idempotent.
- `status` **is** hashed content — that's what makes a resolve→reappear cycle
  produce revisions rather than silently no-op.

## Revision kinds: changes and readings

`event_revisions.kind` (migration 0006) is 1 `CHANGE` or 2 `READING`, and
`events.readings` / `Event.readings` count an event's readings. A change is
what a revision has always been. A reading is a hash-equal upsert for which
the event's POLLER says a reading advanced. **The store holds no layer's idea
of a reading**: the poller passes a test (`ReadingAdvanced`, through
`PollResult.Readings` and `UpsertEventReading`), asked only when the hashes
are equal, with the stored event. Today one poller supplies one: burn status
(`burnCallAdvanced`: a line's call is later than the stored call of the same
line). `writeReading` runs only with `WithReadings`
(`grid.readings.enabled`) and a test:

- The stored blob takes the incoming detail (equal hashes: it differs only
  where the hash does not look) and `observed_at`; `revision` and `readings`
  increment; `content_hash` stays; a snapshot row is inserted with
  `kind = 2`; the lite copy is rewritten; the `revisions` version is bumped.
- **`readings` is counted from the column**, never from the stored blob. The
  previous release's writer rebuilds the blob from the poller's event and
  drops the field; counting from the blob after a rollback and roll-forward
  lost every earlier reading (`TestReadingsCountSurvivesAnOlderWriter`).
  Readers that need "are there readings" ask the rows, not the blob's count
  (the timeline does).
- No new search rows: a reading's content is outside the search text.
  `BackfillRevisionSearch` skips kind 2, or its walk would never end. The
  current `event_search` row's `revision` stamp is moved with the event, so
  the term-start walk does not rebuild it. In collapsed history search the
  last matching revision runs on through the readings that follow the last
  matching change (the text is the same at each).
- `event_places` is not touched. The refresh path reconciles places on the
  next hash-equal poll, so a READING snapshot can carry a place set one tick
  old.
- An equal reading is not an advance: the burn poller re-offers the same call
  every hour and that must write nothing.
- A read-modify-write on the stored blob, safe only under the single writer.

Every history read (`EventHistoryPage`, `QueryHistoryPage`) defaults to
changes; the filter is a literal (`kindFilterSQL`) so the default plans do not
depend on a parameter. Revision numbers in a default read therefore skip. A
row written without `kind` (the previous release's writer) is a change by the
column default. `readings` is counted by the store: a poller's event never
carries it, so `UpsertEvent` copies the stored count onto a change.

A reading revision is not a sample table: each is a full snapshot, affordable
only for sparse readings (two burn calls a day). A dense series goes to a
typed table with its subject as an event (`mesh_telemetry`, `road_samples`,
`weather_samples`).

`weather_samples` (migration 0008, `weather.go`) is `road_samples` for a
weather location: primary key `(location_id, at)`, `at` the reading's own
time, inserts that ignore a row already stored, and
`WeatherSampleCoverage` as the samples endpoint's validator. Its values are
what the source reported, unrounded, and **a nullable column is NULL when
the response did not carry the field** (gust, visibility, wind direction,
rain, snow): do not default them to 0, which would read as a dry, calm
measurement.

## Source health as events (`source_health.go`)

With `WithSourceHealth` (`grid.sourceHealth.enabled`) each FEED row of
`sources` has one long-lived event, `source:<id>`, layer `SOURCE_HEALTH`:
permanently ACTIVE, INFO, no geometry, no places. `sources` stays the registry
and the current health; the event is its history.

- **A revision is a change of status that lasted.** The history is debounced
  and the row is not: one failed poll makes the row STALE and the next good
  one OK, and neither is a revision. STALE is recorded once the last success
  is two poll intervals old; UNAVAILABLE at once (`sourceHealthState.recorded`).
  Written as it happened, a feed polled every minute that failed every other
  poll would add more revisions a day than the rest of the store. Nothing in
  the event is hash-excluded, so it never takes the refresh path. The
  snapshot's error is the one from the attempt that changed the status.
- **The history must never cost the health.** `RecordAttempt` always commits
  the row. The event is written in the same transaction under a savepoint
  (`recordSourceHealth`, through `upsertEventTx`: `UpsertEvent`'s body for a
  caller that already holds the write transaction); a failure there is
  logged and rolled back to the savepoint. It compares against the stored
  event, not the row's previous status, so the next attempt puts right
  whatever an earlier one could not write. The first version shared the
  attempt's fate: a broken search index then left `/api/v1/sources` vouching
  for a dead feed, on exactly the attempts where the status changed.
- **Owned by the `grid` source row** (`GridSourceSeed`, kind `INTERNAL`).
  `events.source_id` is a foreign key, and an event owned by the source it
  describes would be swept by that source's own poller.
- **Term start is housekeeping only** (`SeedSourceHealth`): a health event
  whose source is no longer a feed in the registry is RESOLVED, and the
  `grid` row records a success. It writes nothing from the rows, whose
  status may be hours old; each feed's next attempt does. The server logs
  and continues if it fails: history must not be able to stop ingest.
- **Feeds only.** A reporter's health is process memory for the mesh streams,
  so a deploy would write an outage that did not happen. `meshcore` has a
  milder form of the same thing (its brokers reconnect after a deploy); the
  debounce covers a gap shorter than its stale window.
- **What the history cannot say.** While no process is writing, nothing is
  recorded, and the event keeps its last status across the gap.

## Retiring a source (`RetireSource`, migration 0007)

A source row cannot be deleted while events name it, and a row nothing polls
keeps its last status. `sources.retired_at` marks a row the running
configuration no longer uses: `ListSources` leaves it out, and `SeedSources`
clears the mark. `RetireSource` also moves the source's ACTIVE and SCHEDULED
events to EXPIRED. The server calls it at each term start for every
recorded-state layer whose flag is off (`retireDisabledLayers`), which is
what makes those flags an off switch: without it a layer that was turned off
left its events ACTIVE for good, with no poller to end them. A new layer
behind a flag belongs in that list.

## `last_seen_at` vs `observed_at`

Two different questions, do not conflate:

- `observed_at` (blob + index column, caller-owned) — *when the content was
  observed*. Moves only with a revision (a content change, a transition, a
  reading). While readings are off, burn status is the exception: its
  `observed_at` follows each hourly check (see the hash-equal path above).
- `last_seen_at` (column only, `TouchSeen`) — *when a successful poll last
  included this event*, **coalesced**: the scheduler passes a staleness cutoff
  and only rows whose stamp is older than the coalescing window
  (`ingest.touchSeenCoalesce`, 10 min) are rewritten. The stamp may therefore
  lag the true last appearance by up to the window — fine, because it only
  feeds expire graces measured in hours (smallest configured: 2 h). No
  revision, never touches the content hash — liveness is not content.

  **The cutoff is a performance invariant, not a tidy-up.** Unconditional
  stamping rewrote ~400 blob-carrying rows every 60 s mesh tick. On the legacy
  SQLite/EFS store each commit made every reader discard its page cache (the
  measured 1.7-3.5 s spikes on ~7% of requests); on PostgreSQL every UPDATE
  writes a new row version, WAL and later vacuum work. With the cutoff, a tick
  where nothing is stale matches zero rows and writes nothing. Keep the window
  far below the smallest `expireAfter`; the worst case is an event expiring
  earlier by the lag.

The lifecycle expire grace (`ingest.shouldExpire`) is anchored to `last_seen_at`
so a stable long-lived event that drops out of a single poll is not expired
instantly. Rows predating the `last_seen_at` migration (value 0) fall back to
`observed_at`, then `ingested_at`, so the grace still terminates them.

## Resolve (`PlacesContaining`) and towns

`PlacesContaining` (behind `GET /api/v1/places:resolve`) uses the same
polygon/corridor tests as event attachment, plus one rule of its own: a
**TOWN** is seeded as a point (its weather location), which no
point-in-polygon test can match, so a town contains a location within
`townRadius` metres of it (`WithTownRadius`, from
`grid.places.townRadiusMeters`, default `DefaultTownRadiusMeters` 3 km). Towns
within range are returned nearest first. The radius is **resolve only**:
`matchPlaces` does not use it, so events still attach to a town only through
the wildfire proximity rule or a preset `place_ids` (burn status). Putting it
into attachment would change every point event's `place_ids`, and so what
`/events?place=<town>` returns: a separate decision.

## `event_places` recompute — including the hash-equal path

`matchPlaces` computes geometric attachments (point → PIP for polygon places, or within a ~1.5 km buffer of a corridor **LineString** via `geojson.PointNearLine`/`PointInOrNearGeometry`; polygon → bbox-intersect
+ permissive containment; over-attach beats missing a perimeter that straddles a
boundary), then `UpsertEvent` **unions** those with the caller's preset
`place_ids` (e.g. the NWS zone→area mapping) — preset ids are never dropped.

Because `place_ids` is zeroed out of the content hash, **hash-equal does not mean
place-set-equal**. On the hash-equal upsert path, `refreshEventPlaces` still
recomputes the wanted set and, if it differs from the stored rows, updates
`event_places` **and** rewrites the blob's `place_ids` — with no new revision, no
hash change. This is what lets a place polygon seeded after the event first
arrived (boot ordering, a new county polygon, an edited zone→area config) attach
retroactively. Keep `event_places` and the blob's `place_ids` in lockstep — reads
rehydrate from the blob, so a divergence would make place queries and event detail
disagree.

### The one layer with a looser rule: wildfire proximity

On top of the geometry rules, a `WILDFIRE` event also attaches to an **AREA** or
**TOWN** place it comes within `wildfireBuffer` metres of
(`WithWildfireProximity`, from `grid.wildfire.placeBufferMeters`, default 20 km;
`geojson.WithinDistance` is the predicate). Fire is the hazard that *moves toward
you*, so a fire 12 km outside the coverage polygon belongs on that area's map and
summary — waiting for the perimeter to cross the line is waiting too long.

Two boundaries on it, both deliberate:

- **Only AREA and TOWN.** Counties tile the map, so a nearby fire already
  attaches to *some* county exactly and buffering them would smear one fire
  across four (the same over-attach failure the bbox rule caused). Corridors
  already have their own tuned 1.5 km point buffer, and a 20 km fire buffer would
  pin every regional fire to every highway segment.
- **Only WILDFIRE.** Every other layer keeps strict containment/overlap. A quake
  9 km outside an area is not in it.

Downstream consequence to keep in mind: a proximity-attached fire is an ordinary
active event for that place — it counts in the summary's `totalActive`,
`severityCounts` and `mode`. That is intended (a fire 12 km out *should* raise the
mode), but it means a place can report an active fire whose perimeter is outside
its boundary.

## Single-writer discipline

Every write goes through `inTx`, which takes the store mutex — the ingest
scheduler is the **only** writer, serialized — and refuses unless this
process holds a live writer lease (below), so exactly one process writes a
database. A reader store (`OpenReader`) answers every write with
`ErrNotWriter`. Reads go straight to the pool under PostgreSQL MVCC and never
wait on the writer. Write
transactions run at READ COMMITTED; their read-modify-write steps (the upsert's
revision lookup, `TransitionEvents`, `RecordAttempt`, compaction's watermark)
are safe only because of the single writer — say so in a comment if you add
one. Keep write transactions small (one `UpsertEvent` per tx); `matchPlaces`
is cache-backed for the same reason, and that cache (`placesGeo`) is valid only
inside a fenced write of the lease term that built it (`loadPlaceGeoms`
checks `txEpoch`; a reader cannot reach it). Do not add a second writer or a
write that bypasses `inTx`: the epoch fence lives there.

## PostgreSQL

- **Driver and pool.** `Open(url, …)` builds a `pgxpool.Pool`
  (`grid.database.maxConns`/`minConns`, defaults 8/1) and exposes it as
  `*sql.DB` via `stdlib.OpenDBFromPool`, so the store is plain `database/sql`
  with `$n` placeholders. `Pool()` returns the native pool for what
  `database/sql` cannot do (COPY, LISTEN, a dedicated connection). Dynamic
  lists bind one array: `= ANY($n)` with a Go slice. `TestNoQuestionMarkPlaceholders`
  fails on a SQLite `?` left in any SQL literal.
- **Reader and writer (`lease.go`).** `OpenReader` opens the pool, checks
  collation, applies pending migrations (every process migrates at boot; see
  "Migration ladder") and takes no lease. `AcquireLease` makes the store the writer: a session
  `pg_try_advisory_lock` on a connection taken with `Acquire` and then
  `Hijack()`ed out of the pool (never a pooled connection, which would carry
  the session lock into unrelated queries), then an epoch bump in
  `writer_lease` (`SELECT ... FOR UPDATE`, then `UPDATE`, recording holder
  and address), then re-applies migrations (a no-op after the open). A 2 s heartbeat updates `heartbeat_at WHERE
  epoch = mine`; an error or zero rows means the lease is lost (`Lease.Lost`,
  `OnLost`). `ReleaseLease` waits for an in-flight write, clears holder and
  address, unlocks. `Open` is `OpenReader` plus `AcquireLease` (waiting
  `lockTimeout`): the one-process path for tools and tests.
- **Fencing.** `inTx` first runs `SELECT 1 FROM writer_lease WHERE id = 1 AND
  epoch = $mine FOR KEY SHARE` and fails with `ErrFenced` (wrapping
  `ErrNotWriter`) on zero rows, marking the lease lost. The bump's `FOR
  UPDATE` waits for a write already past the check (it commits as the old
  term's last write) and fails every later one; key-share does not block the
  heartbeat's no-key update, so a long write never stalls it. This is what
  an advisory lock alone could not do: stop a writer whose session died while
  its pooled connections still work. `lease_test.go` pins the stale epoch,
  the wait, the terminated backend and the release.
- **Collation.** Keyset cursors (`id > $1`), golden orderings and Go-side
  sorting assume byte order. The database must be created
  `TEMPLATE template0 LC_COLLATE 'C' LC_CTYPE 'C'`; `Open` refuses one that
  does not compare bytewise (`checkCollation`), and
  `TestKeysetPagingFollowsByteOrder` walks ids with `:` and `-`.
- **Validators (`versions.go`).** `DataVersion`, `RefreshVersion`,
  `MeshActivityVersion` and `PlacesVersion` read rows of the `versions` table,
  bumped in the same transaction as the write. They used to be process memory
  (and a `COUNT(*)`), which gives wrong 304s as soon as two processes serve
  reads. Each store caches the table (`versionCache`) and re-reads it after
  its own commits, on `NOTIFY grid_versions` (a statement trigger on
  `versions`, migration 0002; a dedicated `LISTEN` connection) and on a 10 s
  poll (`WithVersionPoll`), so a reader's stale 304 is bounded by the poll
  even with the listener down. A test that writes `versions` with raw SQL
  must account for the cache.
- **Read snapshots.** Reads that span statements (`MeshLinks`,
  `RoadStatusSince`, `Totals`) run in one REPEATABLE READ READ ONLY
  transaction (`readTx`), so a commit landing between them cannot produce an
  answer that never existed.
- **Statistics and plans.** PostgreSQL's autovacuum keeps planner statistics;
  there is no `Analyze` any more. `plans_test.go` records the SQL the hot store
  calls really issue (a `WithQueryTracer` recorder) and EXPLAINs it:
  `TestHotReadsUseTheirIndexes` (every run, sequential scans, bitmap scans and
  sorts disabled, which pins that an index CAN serve each statement) and the
  opt-in `TestHotQueryPlansAtScale` (`GRID_SCALE_DATABASE_URL`, a throwaway
  clone of the imported fixture; planner's own choices; fails on a sequential
  scan of a growing table). A new hot read goes in `hotCalls`. The helpers in
  `plan_test.go` stay for one-off assertions. Recommend
  `random_page_cost = 1.1` in the RDS parameter group (gp3 is not a spinning
  disk): at the default 4 the planner hash-joins a sequential scan of
  `event_lite` for a 201-row page (4.0 ms against 1.8 ms) and the plan tests
  run under 1.1.
- **Batched writes.** A write that loops over rows pays a network round trip
  per statement, which is invisible against a local database and what a
  Fargate-to-RDS position adds (measured: 0.13 ms per statement locally,
  1.2 ms at a simulated 1 ms RTT). Write set-based: `INSERT ... SELECT FROM
  unnest($1::t[], ...) WITH ORDINALITY ... ORDER BY ord` (input order matters
  where identity ids are consumed in order, as the observation compaction
  watermark does), `UPDATE ... FROM unnest`, multi-row `VALUES` for wide
  nullable rows. Rules: one statement may not touch a row twice under `ON
  CONFLICT DO UPDATE`, so fold repeated keys in Go first (mesh activity folds
  to the per-clock MAX, which is what GREATEST row by row produced); chunk by
  size (a perimeter blob is large: `transitionChunk` 100) or by parameter
  count (65,535 per statement: telemetry 30 x 1,000); keep it inside the one
  `inTx` (the epoch fence is the first statement and unchanged). Where the
  per-row loop's later rows saw its earlier rows (telemetry's skip rules), the
  batch must reproduce that in Go, and `TestMeshTelemetryBatchMatchesSequentialReference`
  holds the old loop as a reference. `UpsertEvent` is still one transaction per
  event (measured round trips: 4 when hash-equal and unchanged, 7 for a
  telemetry refresh, 9 for a new revision; the hash-equal lookup carries the
  stored blob and place set, `TestUpsertEventHashEqualStatementCount`); a
  set-based `UpsertEvents` was not built, see the P5 note.
- **Connection budget.** A server process holds `maxConns` pooled connections
  (default 8; `grid.database.maxConns`, `PF__GRID__DATABASE__MAX_CONNS`), plus
  the hijacked writer-lease connection, plus the `LISTEN` connection:
  at most 10 backends, 3 idle (min 1 + 2); measured 10 under 64 concurrent map
  requests. On
  db.t4g.small (2 GiB; RDS default `max_connections` =
  `LEAST(DBInstanceClassMemory/9531392, 5000)`, about 170-180 there, of which
  3 are the superuser reserve and RDS's own agents and Database Insights take a
  few): two task sets of 2 tasks during a blue/green is 4 x 10 = 40, an
  operator's `psql` and migrations 2-3: about 45, a
  third of the limit. Reads are milliseconds; 8 is far more than a 0.5 vCPU task
  can keep busy, so the task's CPU, not the pool, is the limit. Do not raise it
  without recomputing: tasks x (maxConns + 2) + headroom must stay under ~100
  on this instance class. A larger fleet should put RDS Proxy in front rather
  than grow the pool.
- **Indexes nothing reads (contract candidates, not dropped: the schema is
  additive-only while a release may still use them).** `events.min_lat`..
  `max_lng` and no index (written on every event write, read by nothing);
  `event_revisions_id_key` (the identity column's unique index, 672 kB: nothing
  reads `event_revisions.id`); `idx_mesh_obs_pubkey` (34 MB of ~200, read only
  by the boot-time `MeshNodeHeardTimes`, which scans all of Tier 0 anyway: 29 ms
  warm, 282 ms cold on the fixture; it costs 2-3x on a bulk insert). All the
  other indexes are used by a hot statement (`plans_test.go`).
- **Timestamps** stay `bigint` unix seconds; never `timestamptz` for domain
  times (`schema_migrations.applied_at` is bookkeeping, not domain data).
- **Tests.** `internal/storetest.URL(t)` gives each test its own database,
  copied from a migrated `sierra_template_<hash of the migrations>` (so
  worktrees with different migration sets on one Docker server do not drop
  each other's template) and dropped afterwards;
  without `TEST_DATABASE_URL` the test is skipped with a `SKIP:` line.
  `make test` starts the Docker database (`make db-up`) and sets it.

**The store is a system of record, not a rehydrate-able cache.** A clean
restart rehydrates everything. But if the database is *lost*, only the
**current active snapshot** rebuilds — the pollers re-fetch the upstreams'
present state and re-insert those events (as revision 1, freshly ingested).
Everything else is **irreplaceable**, because most sources are active-only and
ephemeral (CAL FIRE `inactive=false`, Cal OES active-zones, CHP/Caltrans current
incidents, NWS active alerts): the full revision history, every
RESOLVED/EXPIRED event, and the true first-seen times / revision counts of even
still-active events cannot be recovered. Backups and point-in-time restore are
part of the deployment, not an afterthought; treat database loss as loss of
history, not a cache miss.

## `QueryEvents` sorts keys, then fetches blobs

`idx_events_active` orders by severity within ONE status, so any status list
(the default `ACTIVE,SCHEDULED` included) sorts. When the sorted `SELECT`
carried `e.proto`, the legacy SQLite store copied the blob of every matching
row into the sorter to keep 201: an all-statuses page took 25-40 s in
production whatever its `page_size`. `eventsPageSQL` sorts
`(id, severity, observed_at)` in a subquery `k` with the LIMIT, and joins back
by primary key for the page's rows alone. `TestQueryEventsSortsKeysNotBlobs`
pins that the key query never carries the blob. Do not add the blob back to
the inner select.

Every page read returns a `Page[T]` with a resume token per row (`After[i]`),
so a caller can serve a prefix (gridapi cuts at a byte budget) and the walk
stays complete. The tokens are the same keyset cursors as before.

## `event_lite` — the list copy without shapes

`event_lite` holds each event's CURRENT blob with `geometry.geojson` (and
`object`) removed; bbox and centroid stay. `QueryEvents` reads it when
`EventQuery.Lite` is set (`/api/v1/events?geometryFormat=NONE`). It exists
because GeoJSON is ~96% of an all-statuses page: on the legacy EFS store page 1
of `place=ebbetts-pass` took 15.6 s cold and 1.7 s warm (2026-11-10), and
in PostgreSQL every shape is still a TOAST fetch and bytes on the wire.

It is derived state, like `event_places`, and the rule is the same: **every
write of `events.proto` writes it in the same transaction** (`putLite`: the
upsert, `TransitionEvents`, the hash-equal refresh). A new write path that
skips it serves a stale list row. A missing row is not an error: the read
`COALESCE`s to `events.proto` and strips its shape in Go (correct, just slow;
the body is the same before and after the backfill, so its ETag is too). The
scheduler's `runLiteBackfill` fills rows for events stored before the
lite copy existed (today only rows imported from the legacy store can lack
one): it walks `events` by id from a cursor (reads outside the writer
lock, never rescanning from the start), inserts 50 missing rows per short
transaction (`DO NOTHING`, so a concurrent upsert's newer copy wins), and skips
a blob that will not unmarshal rather than stopping on it. Revisions are never
lite.

## Search tables: `event_search`, `event_revision_search`

Full-text search (migration 0004, `search.go`, text rules in
`internal/search`). Both tables are derived state like `event_lite`: every row
is rebuilt from a proto blob by `search.Build`, and nothing here is the only
home of a value.

- **Separate tables, not columns on `events`.** `events` is updated
  constantly for reasons that are not text (`last_seen_at`, telemetry
  refreshes, status, `observed_at`). An update that is not heap-only would
  re-insert every word of the event into a GIN index on the same table. Here a
  row is written only when its text can have changed, and the upsert keeps the
  stored vector when the text hash is equal.
- **Write rule.** A new revision (`UpsertEvent`, `TransitionEvents`) writes
  the current row and the revision's snapshot row in one statement
  (`putSearch`). The hash-equal refresh writes the current row only when the
  AI summary changed: telemetry, burn observations and place ids are not in
  the text. A new write path for `events.proto` must call `putSearch` if it can
  change anything `search.Build` reads; `TestSearchRowsFollowEveryWritePath`
  pins both directions (text changes are indexed; a telemetry refresh and
  `TouchSeen` leave the row's `xmin` alone).
- **History is a snapshot.** `event_revision_search` holds each revision's text
  as stored and is never updated by a later refresh, like `event_revisions`.
- **Readiness is explicit, and per writer term.** A text query against an
  index that is not known complete returns `ErrSearchNotReady` (503 at the
  API), never an empty page. The `search_ready:*` rows in `versions` hold the
  writer-lease epoch of the term whose backfill walk last reached the end of
  the table, and the index is ready only while that is the current epoch. So
  every change of writer refuses search until the new writer has walked: about
  a second when the previous writer kept the index, and as long as the
  catch-up takes when it did not (the release before search, after a
  rollback). A flag set once would have answered from an index missing what
  that writer stored. The scheduler runs the walk at the start of every term
  (`runSearchBackfill`): it builds rows that are missing, rows whose
  `revision` or `refreshes` differs from their event's (the second catches an
  AI summary rewritten in place without a revision) and rows built by other
  rules (`doc_version`).
- **Readiness is read in the search's own transaction** (`readyExpr`), never
  through the versions cache. A search already holds a pooled connection; a
  cache refresh takes a second one under the mutex every validator shares, and
  with the pool full of searches that stalled every read
  (`TestSearchNeedsOnlyItsOwnConnection`).
- **Indexing must never cost the event.** `to_tsvector` fails the statement
  when a vector would pass 1 MiB, so `indexedText` cuts each weight
  (`maxIndexA`..`D`) and cleans the category; the event keeps all of its text.
  The live write has no savepoint (it would add two round trips to every
  revision), so anything else that could make `putSearch` fail must be
  prevented the same way, before the statement. The backfill does use
  savepoints: a row that will not index is logged and left out
  (`writeSkippingPoison`), because one failing batch would otherwise restart
  the walk for ever and search would never become ready.
- **A query needs something to find.** English drops "the", so
  `the -flooded` would be NOT flooded and match nearly everything.
  `checkSearchable` requires each alternative's positive terms to leave at
  least one lexeme.
- **Changing the rules.** Bump `search.DocVersion` with any change to
  `search.Build`'s output or to `tsvExpr`. The next writer term rebuilds every
  row. While it runs, results mix old and new rules; they are not refused.
- **Tokenising identifiers.** PostgreSQL reads a hyphen before a digit as a
  minus sign, so `indexText` turns a hyphen next to a digit into a space on
  both the document and the query (`CCU-043`, `West-1w`, `SR-26`).
- **Two orders.** `SearchEvents` is a list: newest first, keyset paged, with
  a total. `SearchTopEvents` is the finder: ranked by `ts_rank_cd` with the
  weights in `rankWeights`, raised for active and recent events, a fixed
  small limit and no paging. Do not page a ranked query; rank is not a stable
  key.
- **Validators.** A backfill changes results without a revision, so it bumps
  the `search` version, which `SearchVersion` folds into the ETag of a request
  with `q` or `counts`.
- **Plans.** `plans_test.go` lists the search statements; GIN can only be read
  through a bitmap scan, so those two calls keep bitmap scans on
  (`keepBitmap`). Measured on a copy of the stored events (12,262, 2026-11-15):
  `event_search` 24 MB with a 7.5 MB index; a search with its count and
  snippets about 20 ms. Each statement is capped at 5 s
  (`searchStatementTimeout`, `ErrSearchTimeout`).

## The mesh tables are measurements, not records

Four tables hang off the mesh subsystem and none of them is proto-blob
canonical, because none of them holds event content:

| table | holds | if lost |
| --- | --- | --- |
| `mesh_observations` | one row per received advert (Tier 0) | re-accumulates from the live MQTT feed |
| `mesh_link_rollup` | per-link-per-day topology (Tier 1) | recompute from Tier 0 |
| `mesh_activity` | per node: last advert received, last relay seen | re-accumulates within minutes for any node that is talking |
| `mesh_telemetry` | one row per monitor read (a report repeating the last read, or re-sending it as new with unchanged uptime and counters, is skipped) | **gone forever** |

That last row is why `mesh_telemetry` gets a generous retention default (a year)
while raw observations get 48 hours. A monitor reports the present and never
replays: anything pruned there is a battery curve nobody can reconstruct, where
a pruned observation costs at most some freshness.

Its columns mirror `grid.v1.MeshAdminTelemetry` field for field **including the
nullable/plain split** — gauges nullable because an unread one is not a zero,
counters plain because they are only written alongside a successful read. The
read path rebuilds the proto message itself (`gridapi.adminReading`), so the
archive and the live event cannot describe one reading two ways.

Two details that look optional and are not:

- **`PRIMARY KEY (pubkey, reported_at)`** — the monitor's clock, not ours. The
  mesh poller ticks every 60s while reports arrive every ~15 minutes, so it
  re-offers the same sample ~15 times; keying on our receive time would store
  fifteen copies of one reading and draw a staircase.
- **`RenameMeshTelemetryPubKey`** — a node known only by a key prefix is filed
  under that prefix until an advert supplies the full key. The promotion retires
  the provisional event, and without the rename the samples are orphaned under a
  key nothing refers to any more: silently, once per node, with no way to notice.

- **Pushed readings are not rows here.** What a node sends its monitor by
  itself (MeshCore 1.19 telemetry push: battery and temperature, no uptime,
  no counters) lives in `mesh_pushed_readings` (migration 0009,
  `mesh_pushed.go`), keyed `(pubkey, at, reporter)` with `at` the monitor's
  receive time. Putting them in this table with a marker column was tried
  and rejected in review: every reader here compares consecutive rows (the
  cached-reading check, reboots, cadence, read-path changes), the previous
  release's readers and writer would have taken a pushed row for a read
  with its counters at zero, and the 20,000-row window limit would have
  been shared. A report whose last success was not a read (`how`) adds no
  row to either table by itself.

- **`via`** (migration 0005) — the gateway node the read was taken through,
  `''` when the monitor states none. It is the only history of a node's read
  path: the event's `telemetry.readVia` is hash-excluded on purpose (a
  failover would mint a revision), so `MeshReadPathChanges` derives the moves
  from consecutive rows per reporter (rows without a gateway are skipped, not
  counted as a move) and the event timeline lists them.

### What gateway radios heard (`mesh_heard*`, migration 0010, `mesh_heard.go`)

Records of the packets the relay's gateway radios received, from the
`mesh.heard` ingest stream. Like `burn_readings`, an HTTP request writes
them (through `inTx`, so the single writer holds), because nothing replays
them: the bridge lets go of a message once the relay has it.

| table | holds | kept |
| --- | --- | --- |
| `mesh_heard` | one row per packet received: hash, route, kind, hops, path, signal | `grid.meshcore.heardRetention` (7 days) |
| `mesh_heard_windows` | one row per stretch a radio listened | the same |
| `mesh_heard_hourly` | per receiver and hour: packets, distinct messages (all, flood, channel text, direct text), seconds listened, lost, the network's distinct flood, channel-text and direct-text messages (the same on every row of the hour), and the comparison: `others_packets`, `shared_packets`, `other_receivers` | for good |

- **No content in these three tables.** No payload, and for a direct
  message no sender or recipient. `receiver` is the radio's public key; no
  gateway name is stored. The two facts that ARE kept of a payload live in
  side tables: see "Messages and advert senders" below.
- **Unknown is not zero.** A receiver has an hourly row when a window of some
  length reaches into the hour, or it has a packet row there. A row with
  zero packets is "listened, heard nothing"; no row is "was not listening".
  A reader must not fill missing hours with zeros.
- **A receiver is compared with the others while it listened.**
  `others_packets` is the distinct flood hashes another receiver heard
  inside this one's listening: its windows joined where they touch, then
  NARROWED by two seconds at each end, so a packet stamped just outside
  listening is never a miss (widening them, the first version, held
  against a radio what arrived after it stopped). `shared_packets` is
  those of them this one has a copy of in the same hour or within 60 s of
  the other's copy, whichever hours the two fall in. `other_receivers` is
  the other receivers that contributed a packet to `others_packets` or
  had a window overlapping this one's in the hour: one set for both
  numbers, so `others_packets > 0` implies `other_receivers > 0` (a radio
  whose packets came in a window of no length has no listening time to
  overlap, and is counted by its packet). The share heard is shared over
  others; the API gives none under 20 others in a bucket, which is unknown
  and not 1. `network_messages` is NOT the denominator: against the
  network's whole hour a radio that listened twenty minutes and missed
  nothing read a third. `compareHeard` reads the floods by `heard_at`
  (`mesh_heard_heard_at`, the range the counts read), six hours at a time,
  and holds them in memory: about one small struct per flood copy.
- **The rollup commits a day of hours at a time** (`heardRollupChunk`). The
  first tick of a term redoes every hour still held raw; at 9 receivers,
  3,000 flood copies an hour each and a week of hours (4.6 M rows, 120
  windows per receiver-hour) that is about 8 s, which one transaction held
  the store's write lock for. Each hour is recomputed whole from the raw
  rows, so the chunks need not be one unit; `rolled_up_through` moves with
  the last one only.
- **`mesh_heard_state.rolled_up_through`** is the start of the hour the last
  rollup ran in, and never moves back (`GREATEST`), whatever the clock
  does. Every hour before it is computed from what had arrived;
  readers leave out the hours from it on, so a rollup that is behind reads
  as hours missing, not as hours in which little was heard.
- **A window is `[from_at, to_at)`.** One that ends on the hour does not
  reach into the next. A bridge ends a stretch on its last packet, so
  `InsertMeshHeard` files a record stamped at (or past) its window's end a
  millisecond before it; otherwise the last packet of a window ending on
  the hour would open an hour with a packet and no listening time. A window
  of no length is not listening time and by itself makes no row; if it
  carries a packet, the packet's hour has a row that counts it, with
  whatever listening time the receiver's other windows give (possibly 0).
  Its `lost` joins a row only if one exists for another reason.
- **Idempotent by key.** `(receiver, boot, seq)` names a bridge's message and
  `idx` a record in it; both inserts are `ON CONFLICT DO NOTHING`, since the
  relay can hand a message over twice. The first copy stands.
- **`heard_at`, `from_at`, `to_at` are unix milliseconds**, the one exception
  to "bigint unix seconds": copies of one packet at two receivers are compared
  at that grain. `received_at` and `hour` are seconds.
- **The rollup recomputes whole hours** (`RollupMeshHeard`): every hour
  touched by a row stored since the watermark (`received_at`), for every
  receiver, because `network_messages` is shared by the hour's rows and
  each receiver's comparison depends on the others'. It is
  idempotent, so the scheduler's watermark lives in memory and the first tick
  of a term redoes every hour still held raw. Listening time is the union of
  the windows clipped to the hour; a window's `lost` goes to the hour it
  starts in. An hourly row in a recomputed hour that nothing accounts for
  any more is deleted (only a forgotten radio's purge leaves one).
- **The rollup never goes below a prune** (`mesh_heard_state.pruned_before`,
  `heardMaintenance` in `internal/ingest/scheduler.go`). The prune deletes
  raw rows of hours before its cutoff's hour and records the cutoff, in one
  transaction, keeping the greatest it was ever given; the rollup skips
  every hour below that. What is guaranteed: an hour the prune has reached
  is never recomputed, so its row keeps the counts it had when last rolled
  up, whatever the retention is later set to and whatever the clock does.
  What is not: an hour is not necessarily complete when it is frozen. A
  record that reaches the Grid after its hour was pruned is stored, never
  counted, and pruned (the ingest refuses a stretch that ENDED more than
  the retention less a day ago, but a long stretch's early hours can be
  past it); and one that arrives between the tick that last rolled its hour
  up and the tick that prunes it is counted only if that tick's rollup
  succeeds. The prune never deletes an hourly row.
- **The hour AT the floor is frozen too, once it has been computed whole**
  (`heardFrozenBelow`). It still has its own raw rows but not its
  neighbour's, and a share counts a receiver's copy of a packet up to 60 s
  into the next or the previous hour: recomputed without the pruned hour's
  last minute, a packet heard at 08:59:55 here and 09:00:10 there turned
  into a miss at 09:00. So the first hour above a prune is left as it was
  last computed while the hour before it was raw (every tick rolls up
  before it prunes). "Whole" means a row written by a rollup that began
  after the hour ended (`updated_at >= hour end`). A prune that ran ahead
  of the rollup (a wrong clock) leaves the floor at the hour in progress,
  whose row, if any, holds only its first minutes: freezing on "has a row"
  kept those partial figures for good. Such an hour goes on being
  recomputed from what is left until a rollup after its end has written
  it, and is frozen from then on; a neighbour's last minute missing is the
  lesser error. A record that arrives for it after that is not counted.
- **The floor cannot run far ahead, and nothing lowers it.** A prune given a
  cutoff past all the data (one tick with the clock weeks ahead) deletes the
  data, which is accepted, but caps the cutoff at an hour past the newest
  raw row (`PruneMeshHeard` returns the cutoff it used; with no raw rows it
  does nothing). Uncapped, the floor went wherever the wrong clock pointed
  and nothing was counted until real time caught up. A floor can still be
  ahead of the clock by up to that hour, or more if rows stamped in the
  future were stored (the ingest allows `to` 5 minutes ahead): while it is,
  `heardMaintenance` logs an ERROR every tick naming the floor
  (`MeshHeardFloor`). Lowering it is a deliberate act, by hand:
  `UPDATE mesh_heard_state SET pruned_before = <unix seconds, an hour's start>`.
  Hours between the new and the old floor are then recomputed from whatever
  raw rows are left, which can shrink an hour that was pruned: that is why
  no code does it.
- **The rollup's floor is the stored one, and the 7-day limit on raw rows
  depends on the rollup.** `heardMaintenance` gives the rollup no floor of
  its own (every hour at or above `pruned_before` still has all its raw
  rows, so recomputing it is always right), which means every row a tick's
  prune deletes was offered to that tick's rollup first, also on a tick
  whose clock is ahead. Still not counted: a row stored between a tick's
  rollup and its prune for an hour that prune reaches, and a row for an
  hour pruned earlier (above). And the prune only runs after a rollup that
  succeeded: **while the rollup fails, nothing is pruned** and the raw rows
  stay past `heardRetention`, growing until it is fixed. That is logged as
  an error every tick ("raw rows are not pruned until it succeeds");
  nothing else bounds it.
- **A retired radio keeps its history.** `grid.meshcore.retired` only stops
  its new records at the ingest, like the rest of a retired node's record.
- **A forgotten radio is purged** (`PurgeMeshHeardReceivers`, each tick, for
  `grid.meshcore.heardForget`: a host asked for their radio's record to be
  removed): its raw and hourly rows are deleted, and the
  hours it had raw rows in that are still above the prune floor are
  recomputed, so the other receivers' `network_messages`, `others_packets`
  and `other_receivers` stop counting it. Hours below the floor keep the
  counts they had: the rows that could say what it contributed are gone. This is
  the only way rows leave `mesh_heard_hourly`. Excluding a gateway on the
  relay does not reach here; see the root AGENTS.md.
- `GET /api/v1/mesh/delivery` (`internal/gridapi/mesh_delivery.go`) reads
  `mesh_heard_hourly` through `MeshHeardHourly` (over its row limit it
  cuts on an hour's edge, never mid-hour), `MeshHeardStream` for how
  current the record is (newest stored stretch, `rolled_up_through`),
  `MeshHeardReceivers` for every receiver's newest hour before the mark (a
  walk of the primary key, one probe per receiver; an hour in progress is
  never named) and `EventsByID` for their mesh
  events in one read. It relies on the rule above: a missing row is
  unknown, so it never fills one in. The raw tables are read by nothing but the rollup.

### Where heard packets came in (`mesh_heard_origin_hourly`, migration 0014, `mesh_heard_origin.go`)

One kept row per hour, network-wide: the hour's distinct flood packets in
four classes (first-hand, via SIERRA, via another known node, unknown) by
three kinds (channel text, flooded direct text, other). It is the
`activity[].origin` of `GET /api/v1/mesh/delivery`.

- **It is where a packet was first repeated or heard, never its sender,
  and it can be wrong either way.** A flood path's first hop is the first
  repeater that forwarded it. Keep that wording in every comment,
  description and tool text; "sent by", "from SIERRA users" and "never
  overstates" are all wrong.
- **A packet is the copies of a hash within 60 s of the first**
  (`heardCopyWindow`, the comparison's rule), whichever hours they fall in.
  Any copy with no hops makes it first-hand; otherwise the EARLIEST copy
  whose first hop can be named decides, unless another nameable copy within
  2 s of it (`heardOriginTolerance`, the receivers' clocks) is of the other
  class: then unknown. A copy that cannot be named never decides.
- **Counted per hour as `network_messages` counts**: `count(DISTINCT
  hash)` puts a packet heard at 12:59:59 and 13:00:00 in both hours, so
  the origin row of each counts it too, with the same class in both when
  they are computed in one pass. A late record for one of the two hours
  alone can leave them differing until the other is recomputed. An hour
  counts a hash once, by the first packet it has of it.
- **Radio checks are in neither** the classes nor `network_messages`,
  `network_channel_messages`, `network_direct_messages`
  (`heardCheckHashes`: the hashes of `mesh_checks` sent around the hours,
  one list for both so they agree). A receiver's own counts and the
  comparison keep them, so a receiver's `flood_messages` can exceed the
  hour's `network_messages`. A check reported after its hour was computed
  stays counted until the hour is next recomputed: a later record for it,
  or the first tick of a writer term, which redoes every raw hour. So the
  published count can drop by an hour's checks after a restart, and never
  once the hour is frozen. A forgotten sender's checks are deleted, so its
  check packets in others' records count as traffic again.
- **A kind whose path is not repeaters is counted and never classed**
  (TRACE: SNR samples). The store asks the namer (`PathIsHops`), which is
  `meshcore.PathIsRelayHops`, `RelayHops`' own test.
- **The store names no hop.** `rollupHeardOrigins` calls the
  `MeshHeardOriginNamer` set with `Store.SetMeshHeardOrigin`; the scheduler
  sets it each maintenance tick from the stored mesh events
  (`internal/ingest/heard_origin.go`). Do not write a resolver here, and
  do not import `internal/clients/meshcore` from the store.
- **No namer, nothing written and nothing removed.** With none set
  `rollupHeardOrigins` returns at once. An hour first counted then has no
  origin row; an hour recounted then (a late record, a purge) keeps the row
  it had, which no longer adds up to its `network_messages`. Both read as
  not classed (`origin: null`, or `notClassed`), never as zeros or
  unknowns. `heardOriginMissing` finds them once a namer is set: flood
  packets counted, raw rows held, and no row or one that does not add up;
  plus an origin row with no hourly row at all (a purge that did not get to
  recompute). It looks from the hour the prune floor stands at, which still
  has its raw rows: above the frozen mark the hour is recomputed whole, at
  the floor only its classes are redone (its counts are frozen). Deleting
  the row with no namer was tried first and lost the floor hour's classes
  for good when a forget purge ran on the first tick of a term
  (`TestMeshHeardOriginPurgeWithoutANamerAtTheFloor`).
- **The purge and the floor hour.** `PurgeMeshHeardReceivers` recomputes
  the hour at the floor inside the delete transaction (a rollup from the
  start would never reach it), the rest a day to a transaction. A failure
  midway leaves later hours stale; the scheduler then starts the rollup
  over, which redoes every hour above the floor and removes orphan origin
  rows.
- **It rides the heard rollup**: `rollupHeardHours` calls it for the same
  runs of hours in the same transaction as `rollupHeardRun`, so it is
  idempotent, takes late records, and is frozen below the prune floor with
  everything else. The prune deletes no origin row.
- **Forgetting a radio does not reach below the floor.**
  `PurgeMeshHeardReceivers` recomputes the hours still raw (the radio's
  copies stop counting, and an hour only it heard loses its origin row).
  An hour already frozen keeps the origin counts the radio contributed to,
  as it keeps `network_messages` on the other receivers' rows: both are
  network-wide, name no radio, and the rows that could say what its part
  was are gone. So an hour only the forgotten radio heard, once frozen,
  has an origin row and no hourly row. Say "everything that names the radio
  is removed", not "everything it contributed to".
- **Classes are as of when the hour was last computed.** While the hour is
  raw they can change: a late record, a node catalogued, monitored or
  listed since (only when the hour is recomputed: new raw rows for it, a
  purge, or a first tick of a writer term, which redoes every raw hour).
  Below the floor they are fixed. Hours computed in one tick use one namer.
- **The reader takes both tables in one snapshot**
  (`MeshHeardHourlyWithOrigins`, a read-only repeatable-read transaction):
  two separate reads could pair one rollup's count with another's classes.
  The API uses an hour's classes only when they add up to its
  `network_messages`, and logs an error when a row exists and does not.
- Cost, measured at 9 receivers x 3,000 flood copies an hour on the local
  Docker PostgreSQL: 14 ms for one hour (27k rows) beside 56 ms for the
  rest of the rollup; 0.33 s for a day's chunk (648k rows) beside 1.0 s.
  Leaving the checks out (about 50 hashes a day) costs nothing measurable.
  It holds every flood copy of the chunk in memory, 16 bytes each: about
  10 MB for a day at that rate.

### Heard from (`mesh_heard_from.go`, no migration)

`MeshHeardFrom` sums, per receiver, the broadcast copies in a window by
the key prefix each last came through ("" for no hops), for
`GET /api/v1/mesh/heard-from`.

- **One statement, nothing held in Go.** The rows never leave the
  database: about 0.1 MB allocated whatever the window. A packet's first
  copy is found without a sort (`min` of "padded time, padded hops, hop"
  per hash, `COLLATE "C"` so no locale reorders a tie); the medians are
  `percentile_cont`.
- **It reads every row of the window**, about 1.2 microseconds a row
  (2026-12-10, 9 receivers at 3,000 copies an hour: 24 h, 583k rows,
  0.8 s; 7 days, 4.08M rows, 5.0 s), and it uses the database's parallel
  workers. Sixteen at once held every pooled connection: ingest fell from
  44k to 40 records a second and a one-row read took 5 s (reproduced in
  review). Three things keep it bounded, and `MeshHeardFrom` is the only
  way to run the aggregate so that none can be skipped:
  - **Slots.** At most `MeshHeardFromSlots` (2) run at once in the
    process; a call that gets none within `MeshHeardFromSlotWait`
    (500 ms) returns `ErrMeshHeardFromBusy` having touched nothing. The
    API answers that 503 with `Retry-After`. Do not turn the refusal
    into a queue: waiters would hold requests open for seconds.
  - **The row budget** (`meshHeardFromWindow`): `from` moves later by
    whole hours until the window holds at most `MeshHeardFromRowBudget`
    rows (1.5M, about 2 s). Hours the rollup has passed
    (`rolled_up_through`) are counted by `mesh_heard_hourly.packets`; the
    stretch after it, normally an hour or two, from the raw index with a
    `LIMIT` at the budget, doubling back from the newest hour (at most
    eight bounded counts). The hourly figures alone were not enough: with
    the rollup behind there were none, and the whole seven days went
    through (5.4 s; `TestMeshHeardFromWindow`, "no hourly row at all").
  - **The cache** is the API's (`heardFromCache`), not here.
- **No index was added, on purpose.** No index makes an aggregate over
  the whole window cheaper, and `mesh_heard` has rows in production,
  where a plain `CREATE INDEX` in the runner's transaction blocks its
  writers. If the route must be cheaper, the way is an hourly rollup
  table filled by the maintenance tick.
- **What is counted**, and how it differs from the packets route (a
  re-sent hash, a capped hash, a check sender's echo), is in
  `meshHeardFromRows`' comment. A row is a prefix, not a node.

### Messages and advert senders (`mesh_heard_messages`, `mesh_heard_adverts`, migration 0016, `mesh_messages.go`)

Two facts a heard record can carry about a payload, one row per packet
HASH (not per copy): the text of a message on a listed public channel
(`channel`, `sender` as typed, `body`, `sent_at` in the sender's clock,
seconds) and the public key an advert announces. Privacy rules are in the
root `AGENTS.md` ("Public channel messages"); **never log `body` or
`sender`**.

- **Side tables, not columns on `mesh_heard`.** A column would repeat a
  64-character key on every copy of an advert (most rows are adverts,
  several copies each), need an index built on a populated table to find
  a node's adverts (a plain `CREATE INDEX` there blocks the ingest), and
  put text in rows the previous release's readers select. Measured
  (2026-12-10, local Docker PostgreSQL, 4.63M heard rows over 7 days, 5%
  of packets messages, the rest adverts of 300 nodes): the two tables
  with their indexes are 6.6 MB (25k messages) and 174 MB (479k adverts)
  beside `mesh_heard`'s 2.3 GB; the column grew the heap by 320 MB (803
  to 1,123 MB) and its index was 83 MB more, built in 3.1 s during which
  the table takes no writes.
- **Cost, same dataset** (time, bytes allocated): messages list 6.4 ms /
  3.5 MB for 100 and 13 ms / 7 MB for 500, one channel the same; a place
  whose radio received none of them walks every message up to the scan
  limit, 0.13 to 0.27 s / 13 to 48 MB (the most one request can do:
  125 ms / 50 MB); a page's facts 0.5 to 1.3 ms. Reach of one node
  7.6 ms (24 h) and 14 ms (7 d); the network list 0.58 s for 24 h and
  1.3 s for 7 d (shortened to the row budget), 0.1 MB. The tick's purge
  2.4 ms with nothing to do. Ingest with a fact on EVERY record: 43k to
  46k records a second against 58k to 60k with none. Forgetting a radio
  (48 h held): 3.6 s against 2.7 s. Pruning a day: 0.37 s.
- **A read by hash must not depend on planner statistics** (`loadPackets`,
  `loadPiece`, `MeshReachOf`). With none (a new or restored table,
  before autoanalyze) the planner ANDed a bitmap of the hash index with
  a receiver or kind time index, reading every record of those radios
  for each hash: 2.7 s a page over 540k rows, the 5 s deadline over
  1.6M. Ordering by `hash, heard_at` did not stop it (an earlier note
  here said it did; the review's plan test showed otherwise). So the
  other tests are written as expressions no index serves
  (`perHashReceivers`: `(receiver || '') = ANY`, and `(kind + 0)`): the
  rows come by the hash index and are filtered. The reviewer's test,
  540k rows, no ANALYZE: a page of 100 in 123 ms (40 ms analysed),
  reach-of 8 ms either way. Write any new per-hash read the same way
  (`TestAnalyzeMeshHeardAndPerHashPlans`).
- **The tick analyses the heard tables when they have no current
  statistics** (`AnalyzeMeshHeard`, from `pg_stat_user_tables`): never
  analysed with 1,000 rows changed, or changed by 100,000 rows and half
  the table since. Autovacuum normally gets there first; the window
  aggregates (heard-from, advert-reach, the rollup) are what need it.
- **Reach-of's `Capped` is worked out from what was scanned**, in a row
  of its own, so an answer with no radios can be capped: more adverts in
  the window than the cap, more adverts than the scan while the oldest
  one looked at was still in the window, or an advert with more records
  than are read of a hash (`TestMeshReachOfSaysWhenItCutShort`).
- **The first fact given for a hash stands, and a different one disputes
  it.** The ingest only hands over facts it verified against the packet
  hash, with a `proof` (SHA-256 of the plaintext or advert payload; the
  content itself is not stored). A hash is 8 bytes, so two contents can
  be made to verify for one (about 2^32 work): a record whose proof
  differs from the stored one, in a later report or the same one, sets
  `disputed`. Nothing clears it, the first content coming again
  included, and **every read has `NOT disputed`** (`MeshPacketFacts`, the
  message stream of `MeshPackets`, `MeshReach`, `MeshReachOf`): keep it
  on any new read. `MeshHeardDisputed` counts them for the tick (two
  partial indexes hold only such rows).
- **`proved_by`** on a message is the receivers whose own record carried
  the stored content (the API's `corroboratedBy` counts the listed ones).
  A radio that recorded the packet without its text is not in it; a
  forgotten radio is taken out (`PurgeMeshHeardReceivers`), which can
  leave a message another radio also heard with nobody proving it.
- **`first_heard_at` is the earliest raw record of the hash by any radio
  still held, whether or not that record carried the fact** (a bridge
  that shares no messages, an older bridge). `insertHeardFacts` keeps it
  so in both orders: a new fact is dated from the rows already there,
  and every later kind-4/5 record moves the date back when it is earlier.
  The message filter of `MeshPackets` relies on it: a message is listed
  once, at the packet whose first copy is at `first_heard_at`.
- **Retention is the raw record's** (`dropHeardOrphans`): the prune
  deletes facts dated before its cutoff whose hash has no raw row left;
  a receiver purge redates facts from the other radios' rows and deletes
  those nobody else heard. Nothing else ages them.
- **`PurgeMeshMessages(keep, hashes, senders)`** deletes messages whose
  channel is not in `keep` (an empty list deletes all), or named by a
  takedown: a hash, or a sender KEY (`sender_key`, written by
  `insertHeardFacts` as `meshheard.SenderKey(sender)`; the config gives
  keys, and a name as typed matches nothing). It checks with one `EXISTS` first and opens no write
  transaction when there is nothing to do: it runs every tick.
- **Readers pass the channels they publish** (`MeshPacketFacts`,
  `MeshPacketQuery.MessageChannels`): a row of a channel taken off the
  list is not read in the minutes before the tick deletes it.
- **Reach** (`MeshReachOf`, `MeshReach`) joins `mesh_heard_adverts` with
  the raw advert rows. **One rule says what counts, for both**: a listed
  radio's raw advert record whose hash has a stored sender, by the
  record's own `heard_at` in `[from, to)`, whenever the advert was first
  heard (`TestMeshReachAndReachOfCountTheSameAdverts` holds each to a
  brute-force count and to the other; `MeshReachOf` once picked adverts
  by `first_heard_at` and lost those first heard before the window).
  `MeshReach` reads every row of the window, so it takes heard-from's
  slot and row budget itself. `MeshReachOf` does NOT: behind those two
  slots it was refused whenever two aggregates ran. It has its own
  (`MeshReachOfSlots`, 4), never shortens the window, looks at the
  node's newest `meshReachScan` (5,000) adverts for one with a record in
  the window, counts the newest `MeshReachAdvertCap` (2,000) of those
  and reads at most `MeshPacketHashCap + 1` copies of each; past a cap
  it says `Capped`. "Hops" is the fewest hops of an
  advert's copies at a radio, over flooded copies only.

### Single packets (`mesh_packets.go`, migration 0015)

`MeshPackets` and `MeshPacketByHash` are the only reads that return raw
`mesh_heard` rows to a public route (`GET /api/v1/mesh/packets`).

- **Broadcast kinds only, in the SQL.** Every read filters on
  `meshBroadcastKinds` (advert 4, channel text 5, channel data 6): an
  allowlist, so a payload type nobody has classed is private. A kind a
  caller passes that is not on it is dropped, not honoured. Do not add a
  read of single raw rows that lacks the filter, and do not widen the list
  without the user: see the privacy note in the root `AGENTS.md`.
- **Only the receivers the caller names**: the API passes the listed
  radios, so a retired or forgotten radio's rows are not read at all.
- **One definition of a packet: `groupPackets`.** The copies of a hash
  from the first to `MeshPacketLate` after it (10 minutes, which IS
  `meshCheckLate`: one constant). Not the 60 s of the hourly figures:
  this answers "did this radio get it", which reach answers with ten
  minutes, and with 60 s a copy at +61 s made a second packet and put the
  late radio in `notHeard` of the first (reproduced in review, as was a
  check listed twice). A radio check is one packet by reach's own bounds
  (2 s before the send to 10 min after), less its sender's records: a
  radio is not a receiver of its own check. The list and the detail both
  load EVERY record of a hash and call this, so they cannot cut a hash
  differently and an `at` from the list always opens.
- **Unless the hash has more than `MeshPacketHashCap` (1,000) records.**
  One hash recorded 300,000 times was reloaded whole by every page and
  by its detail (409 MB, reproduced in review). `loadPackets` reads at
  most the newest 1,001 rows per hash (`mesh_heard_hash_heard_at`, a
  LATERAL per hash); a hash over the cap is not grouped but shown in
  PIECES (`loadPiece`): the ten minutes of the clock a record falls in,
  its first 1,000 records, marked `Capped`. A piece depends on nothing
  but the hash and the time, so it is the same from any page and from
  the detail: that is what keeps paging exact (a cut from "the newest N
  as seen from here" repeated and lost entries). Its checks are not
  matched. Do not load a hash without a row limit.
- **The scan limit never cuts a finished walk.** `ScanLimited` and the
  cursor are only set while a stream is left
  (`TestMeshPacketsScanLimitOnTheLastRead`).
- **Every filter is an index walk; nothing reads a window to pick from
  it.** The first version filtered in Go after reading: a place whose
  listed radio was silent for 7 days read 4.5M rows (4.6 s, 5.2 GB
  allocated), and `kind=RADIO_CHECK` read every channel text (1.5 s,
  1.8 GB). Now a list is a merge of streams, newest first: one per kind
  (`mesh_heard_kind_heard_at`), or with a place one per radio and kind
  (`mesh_heard_receiver_kind_heard_at`), or the checks by send time. Each
  new hash a stream yields is loaded whole by `mesh_heard_hash`. A packet
  is settled once every stream is read past it (`slack`: a check's packet
  starts after its send, so the check stream settles ten minutes behind
  its cursor).
- **Bounded.** A request reads at most `MeshPacketScanLimit` records
  (60,000: rows walked plus the packets' records), checked once the walk
  has passed the first ten minutes so every page moves on; it then returns
  what is settled with `ScanLimited` and a cursor at the walk's position.
  The page cursor is `(first heard ms, hash)`: a tie in the millisecond
  is ordered by hash, and following it gives every packet once
  (`TestMeshPacketsPagingIsLossless`, with chunks, pages and the scan
  limit cut small). The API adds a 5 s deadline.
- Measured, 9 receivers x 3,000 copies an hour, 7 days held (4.5M rows),
  the whole 7 days asked, local Docker PostgreSQL, time and bytes
  allocated per request: no filter 3.6 ms / 1.9 MB for 100 and 13 ms /
  6.9 MB for 500; a place whose one radio is silent 0.6 ms / under
  0.1 MB (24 h and 7 d alike); a place with one active radio 14 ms /
  10 MB; `RADIO_CHECK` with 252 checks none heard 0.6 ms / 0.1 MB;
  channel text 2.4 ms / 1.3 MB; a kind with no rows 0.3 ms. The most one
  request can do is the scan limit: 87 ms / 67 MB allocated in all
  (asked through the store for 100,000 packets; the API's limit is 500).
  Detail by hash 0.5 ms.
- `MeshPacketListening` is the test `ComputeMeshCheckResults` applies
  before it calls a check missed, on the same constant
  (`meshCheckListen`), from the packet's first copy instead of a send
  time: covered whole by joined stretches, none that lost a record
  overlapping. Absent or false is unknown.
- **0015 ships with 0009 to 0014, in one deploy.** Its three indexes are
  plain `CREATE INDEX` in the migration's transaction, which blocks a
  table's writers while it builds. That is acceptable only because the
  tables are empty then: `mesh_heard` (0010) and `mesh_checks` (0011) are
  new, no release has run without 0015, and `heard`/`checks` are off. If
  0010 ever ran alone with `heard` on, build the indexes by hand with
  `CREATE INDEX CONCURRENTLY` first; the file's `IF NOT EXISTS` then
  finds them. The runner applies each file in a transaction, so it cannot
  run CONCURRENTLY itself.

### Radio checks (`mesh_checks`, `mesh_check_results`, migrations 0011 to 0013, `mesh_checks.go`)

A check is a test message a gateway radio sent (the `mesh.check` ingest
stream stages it, like `mesh.heard`): id, sending radio's key, send time
(unix ms, the relay's clock), the packet's hash and the channel's name. The
text is never sent to the Grid. Both tables are kept for good: a few rows a
day per radio.

- **`ComputeMeshCheckResults` writes one result per check and receiver**,
  on the maintenance tick, after the rollup and BEFORE the prune (a failure
  skips the prune, like a failed rollup). Receivers are the radios with a
  stretch of listening still held raw, never the check's sender (a radio
  can hear a repeat of its own packet; that says nothing of a path).
- **Unknown is not missed.** HEARD: the receiver has a `mesh_heard` row
  with the hash from 2 s before the send to 10 minutes after (the first
  copy gives hops, signal and delay). MISSED: no such row, AND its windows,
  joined, cover the send through 60 s after it, AND no window of it
  overlapping that minute reports lost records. Anything else is UNKNOWN:
  not listening, a stretch that ended too soon, an incomplete record, or a
  record that has not arrived. The API never counts unknown as undelivered.
- **An outcome only moves up** (`outcome`: 0 unknown, 1 missed, 2 heard;
  the upsert's `WHERE excluded.outcome > stored`). A stretch or record that
  arrives late raises a result on a later tick; nothing lowers one. That,
  and computing only checks sent at least a minute above the prune floor,
  is why results stay as they were once the raw rows are gone. The cost: a
  result written as MISSED stays MISSED if a later stretch shows the
  receiver lost records then.
- **Idempotent, and a packet is held once**: `InsertMeshChecks` is
  `ON CONFLICT DO NOTHING` over the id AND the unique
  `(sender, hash, sent_at)`, and says what each refused check was
  (`MeshCheckInsert`): the same check again (`Same`), an id already held
  for another sender or hash (`IDConflicts`), or a packet already held
  under another id (`Replays`, a report replayed with new ids). The ingest
  counts only new and same as accepted and warns of the other two. What is
  held is never changed.
- **The compute is a fixed number of statements a tick** and writes only
  results that are new or raised: one read of the unsettled checks, one of
  the windows, one join for every check's copies (`mesh_heard_hash`), one
  of the results held, two batched upserts. It was one query and one upsert
  per check and receiver: 14 s a tick at 30 radios and 24 a day (5,040
  checks), now about 50 ms with nothing new and under a second for the
  first run.
- **`settled`**: a settled check is skipped. That is one sent less than a
  minute above the prune floor (its raw record is no longer whole), or
  more than 24 hours ago (`meshCheckSettleAfter`), settled in the run that
  has just computed it. **Never settle on "every receiver heard it"**: the
  receivers known at one tick are not all of them, and a bridge that hands
  its record over a tick late then never got an outcome. The unsettled
  list is a day of checks (perDay x radios), so the tick stays cheap. A
  record that arrives more than a day late is not counted for the check:
  it still goes into the hourly heard figures (the rollup takes late
  records while the raw rows exist), so the two can differ for that hour.
- **`echoed`: the sender's own radio recorded a repeat of its packet.**
  Never a result and never published as reach (it says nothing of a path),
  but kept: it is evidence that the hash the relay worked out is the hash
  of the packet that went out.
- **`heard_any`** (0013): another radio recorded the check. Set by the
  compute, with `echoed` it is what the evidence query reads, so the API
  does not search the results on every request.
- **A sender nobody has ever heard has no share, from its first check**
  (`MeshCheckSenderEvidence`). The check is looked for by a hash the relay
  computes from what the firmware should build; a firmware that builds the
  packet differently reads as every receiver missing every check, exactly
  like a radio nobody can hear. Evidence is a check of the sender that was
  heard by another radio or echoed, read **as of the asked window's end**,
  not the server's clock (so a window that ended before the sender was
  first recorded stays without a share however it is asked later; left so
  on purpose): NEVER (none ever: no share, the MCP says the
  misses are not evidence), STALE (some, none sent in the 30 days before:
  the share IS given, because a link that worked and stopped is the outage
  case and must read as missed), CURRENT. There is no minimum number of
  checks for NEVER; the 8 of `MeshCheckSenderMinChecks` is only when the
  maintenance tick starts warning (`MeshCheckUnheardSenders`,
  `logUnverifiedCheckSenders`).
- **`mesh_heard (hash)` is indexed in 0010**, with the table, not in 0012:
  0010 to 0013 ship together, and an index built later would block on a
  populated table.
- **A forgotten radio's checks go with its record**
  (`PurgeMeshHeardReceivers`): the checks it sent with every receiver's
  result of them, and its own results as a receiver. A retired radio keeps
  them, and the ingest takes no new check from either.
- `GET /api/v1/mesh/delivery` reads them for `reach`
  (`internal/gridapi/mesh_reach.go`): `MeshChecksBetween` for what each
  sender sent, `MeshCheckResultsBetween` for the outcomes. A check with no
  result row for a receiver counts as unknown there.

No Tier 1 rollup here yet, deliberately: ~864 rows/day for nine nodes is 315k
rows a year. `mesh_link_rollup` exists because the advert firehose is orders of
magnitude larger. Adding one is additive when node count × cadence earns it.

### `mesh_activity` is the one thing the API reads from outside a blob

`telemetry.last_heard_at` and `last_relayed_at` are served on every current
MESH event but never stored in it. They move every few seconds; carrying them
in the blob would rewrite every node's proto on every tick, which is the
write cost `TouchSeen`'s coalescing exists to avoid, and the "every
hash-excluded field needs a way back into the blob" rule above would then mean
a ForceWrite of ~600 events a minute. So the ingest tick upserts one tiny row
per node whose clocks moved (`RecordMeshTick`, in the SAME transaction as the
observation insert: one commit, not two), and `gridapi.overlayMeshActivity`
stamps them on at read time.

Three rules keep that honest:

- **Merge by MAX** (`GREATEST(mesh_activity.col, excluded.col)` — qualify the
  target columns; unqualified they are ambiguous in PostgreSQL). A write never
  moves a clock backwards, so a replay after a restart, or a late drain, is a
  no-op rather than a regression.
- **Validators must see it.** The overlay changes a response body without a
  revision, so `DataVersion` and `EventVersion` cannot. `MeshActivityVersion`
  (the `mesh_activity` row in `versions`, bumped in the writing transaction) is folded into the `ListEvents` tag
  whenever the query can return MESH events, and `GetEvent` folds in the node's
  own row. Leaving it out serves a 304 with a stale "last relayed".
- **History is not overlaid.** A revision is a snapshot of what was stored.

## Migration ladder

The schema is SQL files embedded in `internal/store/migrations`
(`NNNN_slug.sql`, NNNN = schema version; `0001_baseline.sql` is the SQLite v14
schema translated, with the changes listed in its header). The runner applies
each pending version in its own transaction under `pg_advisory_xact_lock`, and
records it in `schema_migrations (source, version, applied_at)`; `source` is
`postgres` for these and `sqlite` for the legacy ladder the importer records.

**Every process migrates at boot**, reader or writer: `OpenReader` runs
`migrations.Apply` before it returns, under the migration advisory lock, not
the writer lease (the lease holder re-runs it on acquiring, a no-op). So a
new release's tasks migrate as they start and turn ready without waiting for
the writer role, while the previous release's readers **and its writer** are
still running against the database. That is only safe because migrations are
always backwards compatible. Rules, binding on every new file:

- **Append-only.** Never edit, rename or delete a shipped file (a deployed
  database has recorded it and will skip it) — add a new one.
- **Additive only.** New tables, columns, indexes, keys. Never rename or drop
  a table, column, index, constraint, trigger or function that a released
  reader or writer uses, and never narrow a type or add a constraint an older
  writer's rows could violate. Removal is a later release, once no running
  build uses the thing (expand/contract).
- **Every new column is nullable or has a DEFAULT.** The old writer does not
  know the column and must still be able to INSERT rows into the new schema.
- A backfill runs its DML in the same file; DDL is transactional, so a
  failed migration leaves nothing behind (and fails that process's boot).
  Keep it cheap: it runs at boot, under the lock, while the old release serves.
- A process accepts a database at a version `>=` its own (`Apply` returns
  the higher version; `migrations.CheckVersion` is the non-migrating check
  for tools), so an older build keeps serving after a newer one migrated.
  `TestReaderMigratesAnOlderSchema` (store) and
  `TestReaderOnlyProcessMigratesAndIsReady` /
  `TestOlderBuildServesANewerSchema` (cmd/server) pin both directions.

### The SQLite import, for the record

The legacy store was loaded into these tables once, on 2026-11-13, by
`gridctl import` (`internal/sqliteimport`, removed afterwards). It left two
traces that stay: `schema_migrations` rows with `source = 'sqlite'` (the
legacy ladder it recorded) beside the `postgres` ones, and the `import_log`
table (migration `0003_import_log.sql`) with its one row. Nothing writes
either again; do not drop them (additive-only schema).

`ErrNotFound` from point lookups (`GetEvent`, `GetPlace`) maps to HTTP 404 at the
API layer — return it, don't invent a sentinel.

## `burn_readings` — the first table an HTTP request writes

Every other table here is written by the ingest scheduler (except the raw
heard-packet tables, which follow the same staging pattern; see "What
gateway radios heard"). `burn_readings`
is written by the `burn.line` stream of the push-ingest endpoint
(`internal/pushingest`), and it is the landing spot for a pushed burn-day
reading. The sibling `mesh.repeater`
stream buffers in memory instead, because it reports every few minutes whereas a
burn line is called once a day and must survive a restart.

It is a staging table on purpose. The push handler validates a reading and lands
a row; it does **not** write events. `BurnStatusNormalizer.Poll` reads the latest
row on the scheduler's tick, so the scheduler remains the single owner of event
writes and the fail-loud lifecycle rules are unchanged. Single-writer discipline
still holds because it was never "one caller" — it is `inTx` taking `mu`, which
`PutBurnReading` goes through like everything else.

Two properties worth keeping:

- **It is keyed by LINE, not by county.** One air-district line routinely speaks
  for several counties; keying by county would store (and dial) the same reading
  once per county. Which counties a line answers for is config
  (`grid.burn.lines[].counties`), not a property of the reading.
- **The row keeps the upstream's own `observed_at`** (when the phone line was
  called), separate from `received_at` (when we accepted the push). The former is
  the freshness signal the ingest gate judges; the latter is diagnostic. Storing
  only a receive time would make every restart-rehydrated reading look current.
- **A write is last-write-wins on `observed_at`, not blind replacement.** The
  `WHERE excluded.observed_at >= burn_readings.observed_at` clause means a retry
  or duplicate delivery can never move a county BACKWARDS to an older reading,
  which would hand the freshness gate a stale stamp and blank a facet that was
  fine. `TestPush_OlderReadingDoesNotOverwriteNewer` pins it.

`line_id` is effectively immutable: it is the row's key, so renaming a line in
config orphans that line's staged reading (and its history under the old id).
