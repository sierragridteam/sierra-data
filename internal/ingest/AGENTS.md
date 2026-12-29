# Ingest (poller scheduler + normalizers)

Normalizes upstream hazard feeds into canonical `grid.v1.Event`s and drives them
into the store with per-source health and lifecycle. One goroutine per poller
(jittered start, panic-recovered, ticks on the poller's interval). Each normalizer
reproduces the **shipped `/api/v1/hazards` envelope semantics** — id namespaces,
headline formats, severity mappings (delegated to `internal/hazards`' exported
helpers) — so the store→GeoJSON projection (`internal/gridapi.ProjectEvents`)
stays byte-compatible with the live builders. Design:
`docs/design/v2-implementation-plan.md` Tier C.

## The Normalizer / Prior / PollResult contract

```go
type Normalizer interface {
    SourceIDs() []string                         // source-registry rows this poller updates (poller ≠ source)
    Poll(ctx, prior Prior) (*PollResult, error)
}
```

- **`SourceIDs`** — the source rows this one poller writes health for. A poller may
  span several (wildfire → `calfire`+`firis`; PG&E → `pge`+`psps`). The reverse
  is forbidden: **a source has exactly one poller.** Two pollers sweeping one
  source against different event sets resolve each other's events every tick.
  That is why road incidents cover `chp`+`caltrans` only while closures still
  come from `lcs2way.kml`, and `chp` alone once CWWP2 owns `caltrans`.
- **`Prior`** — a read-only view of the store's current ACTIVE/SCHEDULED events for
  this poller's sources (`ByID`, `ForSource`), built by the scheduler before each
  tick. Normalizers use it to keep **identity/state stable across ticks** — e.g.
  wildfire keeps a joined fire's id stable while one sibling feed is momentarily
  down. It is never nil when the scheduler calls; the impl is nil-safe for tests.
- **`PollResult{Events, PerSource, SweepSuppress}`**:
  - `Events` — the **full current set** for this poller's scope (that's what the
    disappearance diff is against; a partial set is a lie the sweep will act on).
  - `PerSource` — per-source partial failures: a source that failed while a sibling
    succeeded (its events still returned). Nil/absent = success.
  - `SweepSuppress` — sources that fetched cleanly but whose full current set could
    not be computed this tick (see below).
  - `Superseded` — the **inverse** of `SweepSuppress`: ids the poller *proves* are
    gone because it knows the successor (see below).

## THE fail-loud sweep invariant

> A failed **or incomputable** fetch must NEVER resolve or expire events.

"Missing from the feed" is only meaningful against a *successful, complete* poll of
that source. This is the same life-safety posture as the evacuation layer — an
error must never become an all-clear. Four mechanisms enforce it; keep all four:

1. **Hard `Poll` error** → the scheduler records the failure for every covered
   source and ends the tick. No upserts, no sweep.
2. **`PerSource[src] != nil`** → that source's disappearance sweep is skipped (its
   absence proves nothing while its fetch failed), but the tick still processes the
   sources that succeeded.
3. **`SweepSuppress`** → a source that fetched cleanly yet cannot prove
   disappearance (wildfire can't compute the standalone-perimeter set while the
   sibling CAL FIRE feed is down) is skipped by the sweep, **but `RecordAttempt`
   still records its success** — health and lifecycle are deliberately separate.
4. **`errEmptyScope`** → an empty configured scope (no hazard/incident areas) is a
   **hard Poll error**, never a success-empty `PollResult`. A "successful" empty
   poll would let the sweep RESOLVE every stored active event (a fabricated
   all-clear written into history) and mark the source healthy — all from a config
   regression, with no fetch ever made.

Corollary: `Events` is the whole truth for the scope, or you must fail/suppress.
Never return a partial `Events` as if complete.

### A fifth case: the source that fails by FREEZING (`power`)

Every mechanism above keys off a fetch that *failed*. The PG&E outage feed can
fail without failing: its ETL stalls while the endpoint keeps answering 200 with
the last set, so a restored outage stays listed and a new one never appears.
Nothing in a successful fetch reveals this. (It is not hypothetical — the Cal
OES statewide mirror of this same data was measured 26 h stale while reporting
every row as `Active`.)

PG&E publishes its own ETL stamp, so `PowerNormalizer.freshnessError` compares
it to now and, past `grid.power.outageStaleAfter`, records the `pge` source as
**failing for the tick** — a `PerSource` error, not `SweepSuppress`. That choice
is deliberate and both halves matter: `PerSource` skips the sweep *and* the
`TouchSeen` refresh *and* degrades health, which is right, because unlike the
wildfire case the fetch is not honestly healthy — the data behind it is a day
old and `/api/v1/sources` must say so. The events still upsert: last-known data
is the best available, and `DegradeStoreStatus` serves them as STALE rather than
disowning data the response carries.

Two boundaries to preserve:

- **The gate is outage-only.** The PSPS service's stamp legitimately sits idle
  for weeks between shutoff events (observed a month stale with zero active
  rows), so gating it would permanently flag a healthy source.
- **It fails OPEN when the stamp itself is unreadable.** The gate is an EXTRA
  signal layered on an already-successful fetch; losing it leaves us exactly
  where every other source here already sits (none publish an ETL stamp at all),
  whereas failing the source on a flaky metadata table would flap the layer for
  no gain in truth.

### Corollary: an event id may only be built from IMMUTABLE fields

Under `resolve`, the id IS the lifecycle handle. If a poller derives an id from a
field the upstream mutates, the next poll emits a different id, the old one is
"missing from a successful poll", and the sweep RESOLVES it — a fabricated
all-clear plus a history that restarts from scratch.

`pspsGroupKey` is the worked example. PSPS rows carry `Stage`, which is mutable
*by design* — Watch escalating to Warning is the single most important thing
this feed reports — and `DeEngEnd`, which PG&E revises as a shutoff runs long.
Keying on either meant a shutoff read as CANCELLED at the moment it got more
serious. The key is `EventID:TimePeriod` (PG&E's own stable identifiers), and
where those are missing it deliberately **collapses** rather than reaching for a
mutable field: under-reporting how many windows a shutoff has is recoverable, a
fabricated all-clear is not. `TestPowerPoll_PSPSIDSurvivesStageEscalation` pins
this.

The same rule covers geometry, which is hashed: `combineGeometry` sorts its
members because ArcGIS promises no row ordering, and an order flip would
otherwise mint a revision on an event that never changed.

**A restart is not a change of source.** `meshProvenance` derives the hashed
`attribution` and `source_url` from the brokers in the current snapshot, and
`Registry.Seed` rehydrates everything about a node except its broker set — so
every deploy re-attributed each not-yet-re-heard node to nobody, then back when
it next adverted. Measured across 45 live nodes: 505 attribution flips, 11.2 per
node, 26 inside one minute. `keepPriorAttribution` carries the two naming fields
forward when this tick learned no broker; `fetched_at` stays fresh, because we
did observe the node, we just cannot say through whom.

**GPS noise is not movement.** A mesh node's geometry is hashed (movement is
meaningful), and a node's self-reported fix wanders tens of metres between
adverts while it sits still — so every wobble was a revision, and one stationary
companion reached revision 75 that way. `stablePosition` keeps the STORED
geometry, byte for byte, until an advert lands more than
`meshPositionEpsilonMeters` (150 m) from it.

Quantization was the first attempt and cannot work: the jitter is wider than any
sane grid (245 m across 18 positions on one still node, against an 11 m grid),
and rounding has no hysteresis — a node parked on a cell boundary flips forever
however coarse the cells are. A threshold measured from the last stored position
does have hysteresis, the same shape as the reachability window's: noise changes
nothing, a real move registers once. `quantizeCoord` stays, but as an output
precision convention, not a damping mechanism.

**The event holds the latest reading; the archive holds all of them.** A
monitor's sample rides on the event (hash-excluded, so it mints no revision) AND
is appended to `mesh_telemetry` via `PollResult.MeshTelemetry`, batch-inserted by
the scheduler in the same writer context as `MeshObservations`. The projection
runs over the tick's EVENTS rather than the raw reports, because that is where a
key prefix has already been resolved — filing one node's samples under two keys
is the failure mode, and `PollResult.MeshTelemetryRenames` (paired with
`Superseded`) is what carries the history across a promotion. Only the archive
can be graphed; see `internal/store/AGENTS.md`. Rows are one per READ, not per
report: a monitor that reports more often than it reads (the relay: reads every
30 min, reports every 5) repeats its `last_success_at`, and the insert skips a
row whose `last_success_at` matches that reporter's previous row for the node.

**A missing shape is not a smaller shape.** PG&E's polygon layer periodically
answers with zero rows (200, no error envelope — see `internal/clients/AGENTS.md`),
which left every outage redrawn as its own centre point and redrawn back on the
next poll: 25 revisions on one 7-customer planned outage in an afternoon, none of
them news, each one also flipping its corridor place attachment. `GetOutages`
now reports that as `pge.ErrPolygonLayerBlank` — a PARTIAL failure, so the source
degrades and its sweep is skipped while its events still land — and
`attachOutageGeometry` carries each outage's last-known footprint forward rather
than believing the blank.

This is the **wildfire perimeter rule, second instance** (see the FIRIS section
below): a wholesale-empty response from a feed that should have returned
something is a glitch, and carrying the prior polygon is how we decline to
publish a downgrade we do not believe. A NON-empty response that omits one row is
authoritative in both places — that one genuinely has no shape this poll. If a
third source needs this, it is a pattern and not a coincidence; give it a name
before copying it a third time.

### The other direction: upstream staleness is surfaced, never acted on

The freeze gate above degrades a SOURCE. The evacuation layer has the same
problem one level down — a single ORPHANED ROW, a zone the county lifted that
Cal OES never retracted — and it is handled deliberately differently.

`warnIfOrphaned` logs it and `observed_at` carries the row's true age, but the
event stays **ACTIVE**. Cal OES still lists the zone, and `caloes` is a `resolve`
source: retiring the event would publish an all-clear that no authority issued,
off nothing but our inference about upstream's bookkeeping. That is the fail-loud
invariant read in the direction people forget — it forbids fabricating an
all-clear from OUR failure, and equally from our guess about THEIRS.

The rule of thumb: a freshness signal may degrade a source's health and suppress
a sweep, and it may make an event's age visible. It may not, on its own, end a
life-safety event.

## `Superseded` — the one way to skip the grace, and why it is still fail-loud

`SweepSuppress` says *"I can't prove this is gone."* `Superseded` says the
opposite: *"I can prove it, and here is what replaced it."* Those ids transition
to **RESOLVED immediately**, ignoring the source's disappearance policy.

This does not weaken the invariant above, because the invariant is about
**absence being ambiguous**. The `expire` grace exists for a perimeter whose
upload lagged or an alert that dropped at end-of-product — cases where "missing"
might just mean "not re-listed yet". When the poller can name the successor,
missing is not ambiguous, and holding the old id ACTIVE for the grace just draws
the same hazard twice.

Two rules keep it honest, and both are load-bearing:

- **Positive evidence only.** Populate `Superseded` from something you observed,
  never from "I didn't see it" — that is what the sweep is for. The only producer
  today is wildfire: a perimeter that was standalone (`firis:<name>`) and is now
  **adopted** by a CAL FIRE incident (`calfire:<uuid>`). The perimeter is *still
  in the feed*; we know precisely which event absorbed it
  (`supersededStandalones`).
  NWS alerts replaced by an Update or Cancel are the other producer (see
  "Weather-alert replacement" below).
- **Same guard as the sweep.** The scheduler only supersedes for sources whose
  fetch succeeded and wasn't suppressed, so a failed fetch still transitions
  nothing. And it is deliberately *narrow*: wildfire names only the id this exact
  candidate would have been emitted under (`standaloneContinuityID`). A sibling
  cluster that genuinely dropped out of the feed keeps its grace — absence is
  still ambiguous for that one.

Without this, every standalone→adopted transition (CAL FIRE adding a fire to its
curated list, or a scope change bringing the incident in) shows the fire twice
for the full 24h `firis` grace.

## A tick only writes what changed (`shouldUpsert`)

The tick does **not** call `UpsertEvent` for every polled event. It calls
`NeedsUpdate` (a lock-free, transaction-free `SELECT content_hash`) and skips
events whose content is unchanged.

**Why.** `UpsertEvent` always opens a transaction, even when it writes nothing.
On the mesh poller that meant ~194 transactions every 60s where the great
majority were no-ops — mesh telemetry (SNR/RSSI/hops/path) is zeroed out of the
content hash by design, so a node merely re-advertising is hash-equal. Each
no-op still paid `BEGIN` + 3 `SELECT`s + `COMMIT`, and on EFS every one of those
is a network round trip. Measured in production: the tick's write phase spanned
7-9 seconds, and because a rollback journal has no WAL MVCC, readers blocking on
the writer's EXCLUSIVE commit saw 1.7-3.5s spikes on ~7% of `/api/v1/events`
requests, plus the occasional 503.

**Three cases still take the write path, and all three are load-bearing:**

- **`fullReconcile`** — see below.
- **A carried `Enhancement`.** `enhancement`, `summary` and `subhead` are EXCLUDED from the
  content hash, so the hash-equal upsert (`refreshEventPlaces`' `enhChanged`
  branch) is the ONLY thing that persists them. Road incidents arrive already
  enhanced from the `RoadsService` pipeline and are routinely hash-equal —
  skipping those would silently drop AI text that had just been regenerated.
  (Weather alerts are safe either way: `maybeEnhance` only sets `Enhancement`
  when the content changed.)
- **A failed `NeedsUpdate`.** Fail TOWARD doing the work. A check that errors
  must never silently skip a write; being wrong costs one transaction we would
  have paid anyway.

### `fullReconcile` — why place attachments still work

Place attachments are DERIVED state, recomputed by the hash-equal upsert path.
Skipping that path would mean an event which arrived BEFORE a place was seeded
never attaches to it — vanishing from that place's map and summary permanently,
with nothing in the logs. So `Store.PlacesVersion()` increments whenever the
place set changes (same mutex, same place as the `placesGeoValid` invalidation),
and a tick that sees a new version upserts **every** event once. A poller's first
tick also reconciles, so a restart re-derives attachments.

The scheduler (and every `pollerState`) is built per **writer term**
(`cmd/server/writer.go`): what it remembers is only valid while this process
holds the writer lease, and a new term (after a takeover, or this process
winning the lease back) starts from a full reconcile. A reader never runs a
scheduler; its store refuses every write.

Cross-tick state lives in `pollerState`, created in `run` and never shared, so it
is goroutine-local by construction — **do not hoist it onto `Scheduler`**, which
every poller shares. `TestTickReconcilesWhenPlacesChange` pins this and fails if
the version check is removed.

### `TouchSeen` is coalesced — and the cache-invalidation model behind it

The read-latency work of 2026-08 converged on one mechanism wearing different
costumes: **cold reads over EFS**. Warm SQLite page caches serve a place query
in ~60 ms; any commit makes every other connection discard its cache wholesale,
and the changed pages come back over the network. The per-tick `TouchSeen` —
rewriting `last_seen_at` for the entire polled set, ~400 blob-carrying rows
every 60 s — was the standing invalidator: the first read after each tick paid
1.7-3.5 s (~7% of requests, clustered on the tick cadence). Shortening the tick
16x (the skip gate + batched pre-check) did not move that rate, because
invalidations-per-tick was unchanged — the tell that it was never lock
contention (commits measured 0.3-1.4 s, too short to explain 3 s waits).

So the scheduler passes `TouchSeen` a staleness cutoff (`touchSeenCoalesce`,
10 min): only rows whose stamp is older get rewritten, and a tick where nothing
is stale commits nothing at all. One ~400-row burst per window replaces sixty
per hour. The stamp may lag the last confirmed appearance by up to the window —
bounded, and safe because it feeds graces measured in hours (smallest: 2 h
meshcore; keep the window far below the smallest `expireAfter`). The write-phase
log's `touched` field shows it working: most ticks log `touched=0`.

If per-tick spikes survive this, the remaining every-tick committer is the
mesh-observations insert; the escape hatch is moving `mesh_observations` (pure
derived telemetry) into a separate/ATTACHed database file with its own change
counter, so its writes stop invalidating the events cache.

### The write-phase log line

Every tick logs `Ingest tick: write phase` with `events / upserted / skipped /
fullReconcile / priorMs / pollMs / upsertMs / touchSeenMs / touched /
observationsMs / observations / sweepMs / healthMs / totalMs` — the whole tick,
loadPrior through recordAttempt. (The first version timed only the middle and
reported ~600 ms while the tick owned multi-second windows; measure everything
or the next hypothesis is a guess.) This
exists because the cost was previously observable only from OUTSIDE the process,
as latency on unrelated reads — a slow tick showed up as p99 on `/api/v1/events`
with nothing in the logs connecting the two. `skipped` is the headline: those are
transactions not opened.

## Per-source disappearance policies (prefab.yaml `grid.sources`)

- **`resolve`** — the feed is authoritatively active-only (Cal OES, CAL FIRE, CHP,
  Caltrans). Missing from a good poll ⇒ RESOLVED immediately.
- **`expire`** — the feed going quiet proves nothing (NWS alerts drop at
  end-of-product, FIRIS/CAL FIRE perimeter uploads lag). EXPIRED only once past the event's
  own `expires`, or past the `expireAfter` grace since it was **last seen**;
  otherwise it stays active.

Either way a **failed** poll transitions nothing (mechanisms above). Every
transition is a recorded revision. Grace is anchored to `last_seen_at`
(`shouldExpire`), not `observed_at`.

## Push sources wrapped as pollers (MeshCore)

`network.go` (the `meshcore` source) is a **push** source fitted to this pull
model: a long-lived MQTT subscriber (`internal/clients/meshcore.Registry`)
accumulates node state in memory, and `NetworkNormalizer.Poll` returns a snapshot
of recently-heard, in-region nodes on each tick. This keeps single-writer
discipline, tick-based health, and the disappearance sweep unchanged. Two
mesh-specific rules:

- **No broker delivering ⇒ hard `Poll` error** (when nothing else is live). An
  empty snapshot from *our* outage must never read as "every node left the mesh"
  (fail-loud invariant). A mesh has no goodbye packet, so the source uses
  `disappearance: expire`; genuine silence expires a node, our downtime does
  not. "Delivering" is judged by the registry (`meshcore.Registry.Brokers`): a
  session that is actually OPEN and has carried a message within
  `grid.meshcore.silenceAfter`. See "A deaf broker" below for why both halves.
- **Volatile telemetry stays out of the content hash.** SNR/RSSI/hops/gateways
  ride in `NetworkDetail.telemetry`, which `store.ContentHash` zeroes — so the
  advert firehose refreshes `last_seen_at` without minting a revision. Only a
  node's identity, role, name, location, or status change writes history.

## The mesh poller has TWO inputs, and the rules that keeps honest

Since 2026-09 the same normalizer also merges reports pushed by operator-run
monitors (`internal/pushingest`, `POST /api/v1/ingest/mesh.repeater`) — a
Raspberry Pi that logs into repeaters and reads their admin interface. The two
inputs are not symmetrical and the asymmetry drives every rule below:

| | MQTT adverts | Operator monitor |
|---|---|---|
| Evidence | positive only — silence is ambiguous | positive AND negative ("I tried and failed") |
| Identity | signed, self-declared, with location | a name and a pubkey PREFIX, no coordinates |
| Carries | signal metrics a listener observed | battery/airtime/counters only the node knows |

**One node is one event.** A monitor identifies a node by a prefix of its public
key (8 bytes in practice; our ids are the full 32). `Poll` resolves that prefix
against the catalog of full keys — this tick's adverts, plus the store's existing
mesh events — on a UNIQUE-match rule, the same rule `meshcore.resolvePath` uses
for relay hops. Attaching a repeater's battery reading to the WRONG repeater is
worse than leaving it unattached, so an ambiguous prefix resolves to nothing and
keeps its own `meshcore:<prefix>` id. When an advert later supplies the full key,
`supersededPrefixIDs` retires the prefix event via `Superseded` — positive
evidence naming the successor, the same shape as a standalone fire perimeter
being adopted by a CAL FIRE incident.

**Precedence is by input class, never by recency.** Identity fields are hashed.
A rule like "most recent wins" would let two inputs that disagree about a node's
name flip the winner every tick, minting a revision each time. A signed advert
beats a monitor's reading; among monitors, configured `priority` then reporter id.

**Reachability is the deliberate exception to "telemetry is not hashed."** A
repeater going down IS history — "how often is Lilac Park down?" is a question
the hash-excluded telemetry block can never answer. So `MeshDetail.reachability`
is hashed, and to make that affordable it is derived from the AGE of the
monitor's last success (`grid.ingest.unreachableAfter`, 45m) rather than from the
reporter's own per-poll `online` flag, which flaps on any marginal node. One
missed poll changes nothing; a sustained outage transitions exactly once.

**Everything else a monitor reports is hash-excluded — which means persisting it
needs `PollResult.ForceWrite`.** Counters move on every report, so hashing them
would mint ~288 revisions per node per day. But hash-excluded content is skipped
by `shouldUpsert`, so without an explicit force the sample would only ever be
written on the ticks where something ELSE about the node changed — for a fixed
repeater, never, leaving a battery reading frozen at whatever was current the
last time anyone renamed it. `shouldPersistTelemetry` marks the id, and coalesces
on `grid.ingest.telemetryPersistInterval` (10m) for the same reason `TouchSeen`
coalesces: each forced write is a transaction, and on EFS every commit
invalidates every reader's page cache. The store side is the `telChanged` branch
of `refreshEventPlaces`, which rewrites the blob WITHOUT bumping the revision.

**Pushed nodes are not geofenced.** The fence scopes an anonymous global
broadcast feed; a reporter is an authenticated operator asserting facts about its
own equipment, and the nodes that most need this path — quiet backbone repeaters
— are exactly the ones that advertise no location to test. The cost is that a
node known ONLY from a monitor has no geometry and therefore no geometric place
attachment, until an advert supplies one or the operator configures `placeIds`
on the reporter.

**Enumerated nodes skip the scope tests (2026-11-06).** A reporter with
`enumerates: true` (only the relay) lists repeaters their hosts explicitly
shared, and (since 2026-11-11) the nodes behind paired gateways. A node it lists by FULL key is admitted on its signed advert even with
no location (a "shadow" repeater at a sensitive site: no geometry is ever
invented for it) or a location outside the geofence (an island elsewhere), and
relay credit keeps it present like any in-scope node. The advert is still
required: the relay forwards the one a gateway's node stored, on mesh.packet,
and the Grid verifies its signature. Locationless adverts heard passively are
still dropped, and a monitor still never creates a node.

**A report-only tick keeps the stored position.** A node drops out of the
registry snapshot when its last advert is older than its presence window — for
a once-a-day backbone repeater, 14h (`graceFloor`) of every day — while the
monitor goes on reaching it, so for most of the day the monitor is the only
input. `buildEvent` carries the prior geometry forward on that path, byte for
byte, the same way `stablePosition` carries it across GPS wobble: a report says
nothing about where the node is, and "nothing new" is not "nowhere". Shipped
without this from 2026-09-15 to 2026-10-09: the event was rebuilt with nil
geometry, which detached it from every place (dropping it from every
place-scoped map and summary), minted a revision, and minted another when the
next advert put the position back. Lilac Park reached revision 40 that way,
and the Ebbetts Pass mesh map showed one of nine SIERRA repeaters — the one a
distant gateway had happened to hear in the last 14 hours. The visible
symptom is a node's history alternating geometry/no-geometry with nothing else
changing; `TestPushOnlyTickKeepsStoredPosition` pins the rule on the content
hash, not just the geometry. Recovery after the fix is per node, on its next
advert: a node already stored WITHOUT geometry has nothing to carry until a
bridge hears it again. See `docs/solutions/logic-errors/push-only-mesh-tick-wiped-stored-position.md`.

**A node the monitor has never reached carries NO telemetry block.** Zeroed
counters would assert that it has sent and received nothing. "Never read" and
"read as zero" are different facts.

### The fail-loud rule, generalized

The old rule was "all brokers down ⇒ hard `Poll` error". With two inputs it
splits, and both halves matter:

- **Every input dead** (no broker delivering AND no reporter fresh) ⇒ hard
  error, exactly as before.
- **Some mesh input degraded** ⇒ emit what we have, and keep the sweep off. The
  nodes missing from this snapshot are missing for OUR reason. A degraded
  BROKER does it with `PerSource["meshcore"]` (next section); a STALE packet
  FORWARDER with `SweepSuppress["meshcore"]` (bounded: DEAD at
  `4 × staleAfter` stops suppressing). A monitor is not a mesh input, so it
  never does (below).

### Liveness is read liberally: relays revive EXPIRED nodes (2026-11-03)

Our view of the mesh is a few sensors (brokers, forwarders), and people compare
it with CoreScope. On 2026-11-03 CoreScope showed 839 nodes in our geofence
active within 24h; we agreed on 407, and 221 we had EXPIRED. 204 of those were
relaying, some thousands of packets a day, but advertised only every 3-4 days,
past `graceCeil` (72h). Relay presence (#37) could not reach them: only
registry nodes and ACTIVE events were relay candidates, so once the sweep
expired a node its hops stopped resolving at all.

- **Expired nodes are relay candidates** (`WithCatalog`, the store's EXPIRED
  `meshcore` events, cached 10m). A relay credited within `relayPresence` makes
  the node present again from its stored identity and position (geofence
  still applies), and `noteRelays` keeps the credit across ticks for the whole
  window. A relay still never INTRODUCES a node: an unknown key credits nothing.
- **Direct routes count as liveness** (`FrameHeader.RouteHops`): a direct
  frame's remaining source route was learned from a recent flood and is in use
  now. Credited by prefix only (never a 1-byte hop) and never taught to the
  neighbour graph, since the hops' order relative to the observer is unknown.

After the deploy (23:08, an hour in): agreement 467, EXPIRED-but-active-on-
CoreScope down from 221 to ~210 after a burst of revivals settled, "no activity
on record" down from 69 to 15. What remains is nodes that relay ONLY as 1-byte
hops (Lake Alpine, Hathaway Pines): they resolve through the neighbour graph
(rule 2) or not at all. Resolving them more freely, the way CoreScope does, is
the next lever and trades some misattribution for coverage; decide on a day or
more of data. To measure, diff CoreScope's `/api/nodes?limit=5000` (geofence,
`min(last_heard, last_relayed)` < 24h) against our ACTIVE/EXPIRED mesh events'
`lastHeardAt`/`lastRelayedAt`.

### Retired nodes: the operator's word ends a node (2026-11-20)

`grid.meshcore.retired` lists nodes their operator took out of service, by
full public key. Reading liveness liberally has a cost the sweep cannot pay
back: SIERRA Eagle One was decommissioned, expired on 2026-11-10, and came
back ACTIVE on 2026-11-18 on one relay credit (CoreScope had no record of the
node at all by then). Nothing the mesh sends can say a node is gone for good,
so the list does:

- **No input presents a retired node.** `Poll` drops its advert (the one most
  likely to arrive is an old one a gateway's radio kept and the relay
  forwards), any monitor report for it by full key or by prefix (matched
  BEFORE prefix resolution, or the prefix could resolve to a neighbour and
  hand it the retired node's failed reads), and any relay credit. It is not
  offered to `DrainRelays` as a candidate either: the node is gone, so a hop
  that fits its key is another node's or nobody's.
- **Its event is RESOLVED, not deleted.** `PollResult.Retired` names the ids
  the store still shows ACTIVE or EXPIRED and the scheduler transitions them
  (`retire`), outside the sweep's clean-fetch guard: the list is not read off
  the feed, so a deaf broker changes nothing about it. History, timeline and
  the telemetry archive stay. RESOLVED also takes it out of the expired
  catalog, so it stops being a relay candidate for good.
- **It is reversible.** Remove the entry and the next signed advert presents
  the node again, as an ACTIVE revision of the same event.
- **Deleting the rows instead would not work.** A delete removes the record
  and leaves every way back open: the next forwarded advert mints the node
  again, with no history.

A mesh event RESOLVED is therefore one of two things: a retired node (full
key), or a prefix-keyed event promoted to its full key (`Superseded`). A
malformed key stops the server (`MeshcoreConfig.RetiredKeys`). What the list
does not do: tell a monitor to stop polling the node. alanpi went on trying
Eagle One every half hour; that list is on the operator's Pi.

**A restart must not renew presence** (same incident). `Registry.Seed` backed
a node's advert clock with the store's `last_seen_at` whenever it had no
advert reception on record. For a node present on relay credit alone that
started a `graceFloor` (14h) advert window at every restart, from a stamp that
advances for as long as the node is present, so with deploys less than 14h
apart it never left: Eagle One stayed ACTIVE through eleven deploys, 42 hours
past its one relay. The fallback now applies only to a node with no activity
on record at all (neither clock), which is what keeps the mesh from emptying
at a restart when `mesh_activity` cannot be read
(`TestRegistrySeedDoesNotRenewRelayPresence`).

### A monitor is additional data, never canonical (2026-11-03)

A `mesh.repeater` monitor decorates nodes the MESH establishes (signed adverts,
relay credit, `mesh.packet` forwards). It used to be canonical in four ways,
each of which bit:

- **It created nodes.** A report for any id minted an event, prefix-keyed if
  unresolved. Now a report never creates one. It can hold a node present that no
  advert or relay is presenting this tick only if the node is mesh-established
  (a full key with a stored event) AND either the monitor reached it within
  the unreachable window, or an enumerating reporter (the relay's shared
  repeaters, which a host asked us to watch) lists it by full key
  (`monitorHolds`). Any other unreachable node the mesh no longer shows goes
  to the sweep like any other. A node that relay presence keeps keeps its
  monitors' reports too, so its last readings stay on it: on 2026-11-07
  Mission Outpost's gateway lost power, and 45 minutes later its event went
  blank (no readings) instead of showing UNREACHABLE with them.
- **Its silence froze the whole layer.** A STALE monitor suppressed the sweep
  for every `meshcore` node, so one Pi going quiet stopped ~600 nodes from ever
  expiring. It no longer suppresses anything.
- **Its absence blanked readings.** Reachability is hashed and was computed only
  from current reports, so every restart (reporter UNKNOWN until it next posts)
  and every STALE spell flipped every monitored node to UNSPECIFIED and minted a
  revision, then another when the monitor came back. While the monitor is
  silent (`MeshSnapshot.MonitorSilent`: STALE or UNKNOWN) a node with no report
  now carries its stored reachability and admin block forward. A live monitor
  that stops listing a node, or a DEAD one, clears them.
- **Its label renamed nodes.** With no advert this tick the monitor's name won,
  so a node flipped between "SIERRA Eagle One" and its advert's
  "SIERRA Eagle One 🦅". The stored (advert-set) identity now rides forward and
  a monitor's label only fills a node that has none.

A silent reporter still contributes NOTHING to the snapshot: replaying its last
set would refresh `last_seen_at` and fabricate liveness for nodes nobody has
checked in hours. Carrying its last READINGS is different: they keep their own
timestamps (`admin.reportedAt`) and assert nothing about presence.

### A deaf broker fails the `meshcore` source (2026-10-09)

Any configured broker that is not delivering is a `PerSource["meshcore"]`
error naming the broker and why (`not connected (last message 5h ago)`,
`connected but silent (...)`). That one mechanism does all three jobs: the
sweep and the `TouchSeen` refresh are skipped, and `/api/v1/sources` shows
`meshcore` STALE, then UNAVAILABLE, with the reason in `lastError`. The map
layers keep their features and say STALE (`hazards.DegradeStoreStatus`). The
events a live input still produces (a monitor's reports, a forwarder's
adverts, another broker's nodes) upsert as usual.

Why this is a section and not a footnote: until 2026-10-09 the broker half of
the fail-loud rule could not fire.

- "Connected" was paho's `IsConnected`, which with auto-reconnect on is ALSO
  true while the client is reconnecting. A broker that had dropped us counted
  as connected for as long as it stayed gone. `Brokers` uses
  `IsConnectionOpen`.
- An open session can still carry nothing (a stalled subscription, an ACL
  change, another client taking over the session). The registry recorded a
  message clock and nothing read it. Now every MQTT message of any type stamps
  a per-broker clock, and silence past `silenceAfter` (15m; the global topic
  carries several a second) is a failure. Silence is measured from the last
  message, else from the first dial, **never from the latest reconnect**: a
  session that keeps dropping and coming back with nothing must not look fresh
  each time.
- A live monitor kept the all-inputs-dead hard error from firing, so the poll
  succeeded with only the monitor's nodes, and the sweep expired the rest.

From 2026-10-03 to a restart on 2026-10-09 ~09:00 UTC, the mesh layer logged
14-22 activations a day against 85-198 expirations (it had been ~60-130
activations a day), relay-link discovery ran at 1-5 an hour against ~150 an
hour after the restart, and `/api/v1/sources` said `meshcore OK` throughout.
CoreScope, reading the same gomesh broker, showed the SIERRA repeaters
advertising normally all week. **Root cause (confirmed afterwards from that
process's own log):** an agent's local smoke-test server, started at 2026-10-03
02:40 UTC on a scratch port with mesh enabled, survived its teardown and ran
until 2026-10-09 08:45 UTC. Its log shows the broker dropping its session
146-169 times a day for the whole window, as the session moved back and forth
between it and production. A second leaked smoke-test server repeated it
2026-10-09 08:45-15:30 UTC (51 drops). The mechanism, reproduced the same day,
is below. The client id
was a fixed `data.sierragridteam.org`, committed in `prefab.yaml`, and gomesh
ACCEPTS a connection with no credentials (it just delivers nothing to it). A
local build run with that config was accepted under production's id and then
dropped every 1-2 seconds, as the broker handed the session back and forth
between it and production. The same build with a unique id stayed connected.
So any second process on the committed config (a dev server, an agent sandbox
following the verify skill, an overlapping deploy) knocks production off the
broker for as long as it runs, and production hears only the fragments in
between. That is why the registry now appends a random per-process suffix to
every client id.

The broker failure is deliberately **not bounded** the way a dead reporter is.
A broker that is gone for good is a config fix (remove it), and a source row
that stays red until someone does is the point.

### A second door into the registry: `mesh.packet` (2026-10)

The two inputs above are the MQTT registry and the monitor's REPORTS. There is
now a third way data arrives, but it is not a third input: the `mesh.packet`
push stream forwards raw advert frames a companion radio heard, and the push
handler hands each one to `meshcore.Registry.IngestEnvelope` — the same decode,
signature policy, spam floor and presence update an MQTT reception gets. By the
time `Poll` runs, a forwarded advert is already in the registry's `Snapshot`,
indistinguishable from one a broker delivered except for its provenance: the
reporter occupies a broker's slot (`NodeState.Brokers` and
`Observation.Broker` carry `reporter:<id>`, see `pushingest.PacketSource`),
and `meshProvenance` names the reporter from config the way it names a
broker's operator.

Why it exists: the radios that hear the SIERRA backbone at zero hops are
companions in Arnold and Dorrington, and some of what they hear never reaches
an MQTT observer at all (Doud Hill and Dorrington West appear on
map.meshcore.io, through its uploader bot — a companion-attached script reading
the radio's RX log — and on no broker). The stream accepts exactly what that
bot produces. The trust rule is unchanged: the node signed the advert, the
forwarder is the courier, and `requireValidSignature` still applies.

(The original rationale said the brokers hear the backbone "every few days per
repeater". That was measured during our own subscriber outage — see "A deaf
broker" above. Through a delivering subscription, gomesh carries most SIERRA
repeaters' flood adverts, several of them twice a day, via the two SIERRA
observers that publish to it.)

What it changes in `Poll`:

- **The snapshot is current while EITHER door is open.** `delivering > 0 ||
  snap.PacketLive > 0` is the gate on reading `Snapshot`; with no broker
  delivering and no forwarder live the snapshot is only what was heard before
  we went deaf, and is left out as before.
- **Fail-loud counts three things**: no broker delivering, no monitor live, no
  forwarder live ⇒ hard error. A forwarder being live does not excuse a deaf
  broker: that is still a `PerSource["meshcore"]` failure.
- **A STALE forwarder suppresses the sweep**: the nodes only it heard are about
  to age out of the snapshot for OUR reason. Bounded (DEAD stops suppressing).
  Unlike a monitor, a forwarder is a mesh input, the same as a broker.
- **A forwarder contributes no `Reports`** — its packets are already in the
  registry — so `buildEvent`'s report-side rules (prefix resolution,
  reachability, admin telemetry) never see it.
- **One reporter on both streams is one source row**: `SourceIDs` and
  `reporterHealth` dedupe by id, and `pushingest` rate-limits per stream so a
  forwarder and a monitor on one token do not 429 each other.

The registry is constructed whenever either door is configured
(`cmd/server/main.go`): MQTT enabled with brokers, OR a reporter authorized for
`mesh.packet`. Only the brokers need `Connect`.

Each reporter also gets its own **health-only source row** (`SourceIDs` returns
`meshcore` plus every reporter id), so `/api/v1/sources` answers "is that monitor
still reporting?" the way it answers that for every other feed. No event is ever
stored with a reporter as its source: mesh events stay on `meshcore` whichever
input observed them, because a `source_id` that flipped as inputs came and went
would both mint a revision and confuse the per-source sweep, which diffs
`polled[src]` against `prior.ForSource(src)`. A reporter that has never reported
records an ERROR, not a success — `RecordAttempt(nil)` would paint a monitor that
was never set up as a healthy feed.

### Two activity clocks, and why `observedAt` is not one (2026-11)

Until 2026-11 the `/mesh` roster, the API docs and the MCP tool text all called
a mesh event's `observedAt` "when the Grid last heard it". It is not: it is
hash-zeroed and persists only with a revision, so it moves when a node's
identity, position or reachability changes and at no other time. A repeater
advertising the same thing every day sat at "3 days ago" while it relayed every
minute, and that is what "the mesh data isn't up to date" turned out to be. The
subscriber was fine; relay links for the same nodes were minutes old.

Two clocks replace it, both OUR receive times, both read-time only (the store's
`mesh_activity` table, overlaid by `gridapi`; see `internal/store/AGENTS.md`):

- **`last_heard_at`**: the node's own advert reached us. From
  `NodeState.ReceivedAt`, which is deliberately NOT `LastHeardAt`: `Seed`
  backs `LastHeardAt` with the store's `last_seen_at` when it has no reception
  on record, which is right for presence and wrong as an answer to "when did
  we hear it".
- **`last_relayed_at`**: a packet that named the node as a relay hop reached
  us. Adverts are ~7% of the feed and a backbone repeater adverts every day or
  two, so this is the clock that says a repeater is up now. Measured on a 2-hour
  sample (2026-11-03): flood packets named Camp Connell as a hop 435 times
  against 33 adverts.

`meshActivity` (in `Poll`) emits only the clocks that advanced, only for the
nodes the layer covers (this tick's merged nodes plus the store's live mesh
events), and only on a successful poll; the relay buffer waits otherwise.

Relay attribution has four rules, all of them about not overclaiming:

1. **Flood only** (`FrameHeader.RelayHops`). A flood path is appended by each
   repeater before it retransmits, so every hop has forwarded the packet. A
   DIRECT path is the source route still to travel; each repeater strips itself
   as it forwards. Observed live: one direct request heard as `[2cfe ab07]`,
   then `[ab07]`, then `[]`. A hop in a direct path may never have heard the
   packet, and that is exactly the shape of a monitor repeatedly trying to log
   into a repeater it cannot reach. CoreScope counts direct hops, which is why
   it can show Eagle One relaying while the monitor reports it unreachable.
   TRACE frames are excluded too: their path field is SNR samples.
2. **Unique match, over the widest catalog** (`Registry.DrainRelays`). A hop
   resolves only to the single known key carrying its prefix, over every node
   the registry holds PLUS the store's mesh event keys. The extra keys rescue a
   repeater that adverts less often than the registry retains nodes, and add
   collision evidence. Only relay-capable roles are candidates (companions and
   sensors never forward). **A 1-byte hop never resolves on its prefix**:
   about 45% of flood traffic near SIERRA uses 1-byte hops, each byte is shared
   by ~5 of ~1,000 repeaters, and a byte "unique" among the nodes we know is as
   likely a relayer we have never catalogued. A local replay with a 208-node
   catalog credited BigPrather and Eagle One that way, which no 2-byte path
   named. (Relay LINKS still resolve 1-byte hops by bare uniqueness; a wrong
   edge is a topology smudge, a wrong relay time is a false liveness claim.)
3. **A 1-byte hop resolves against the neighbour graph** (`meshcore/relay.go`,
   rule 2). The observer that reported a packet heard its LAST hop directly,
   and an advert's signed sender transmitted to its FIRST. Starting from those
   anchors, a hop resolves to the ONE known neighbour of the adjacent resolved
   hop that carries its byte, and resolution walks inward until it stalls on
   an ambiguity. Neighbours are learned ONLY from unambiguous (rule 1) paths,
   never from an inference, so an error cannot reinforce itself. At boot the
   graph is rebuilt by replaying the Tier 0 receptions (`observationRetention`,
   48h) through rule 1 (`SeedPaths`), NOT from `mesh_link_rollup`: rollup edges
   written before 2026-11-30 were resolved by the older unique-prefix rule,
   which matched 1-byte hops, and newer ones include rule 2 inferences, which
   must never teach the graph (links unseen
   for 30 days are pruned). The rebuild runs in the background, off the
   path to the listener (it took 14.4s over EFS; node presence is still
   seeded synchronously), so for those seconds a 1-byte hop only the stored graph
   could resolve goes uncredited. Rule 2 credits only a catalogued relay-capable
   node (the graph also holds observers), and a packet with no `origin_id`
   gets no observer anchor rather than the broker URL every radio on that
   broker shares. On a 3,000-packet capture it agreed with CoreScope's
   resolver on 97% of hops both resolved; in every disagreement CoreScope's
   pick had never been seen next to that anchor. It also showed the byte is
   usually someone else's: `3c`, Lake Alpine's, was San Benito Repeater (near
   Hollister) in 1,378 paths and a candidate for Lake Alpine in 25.

   Geography was tried first and rejected. Real links reach 289 km (p95 141
   km), so a radius tight enough to separate candidates excludes true
   relayers, which is worse than ambiguity: the wrong survivor gets credited.
   At 250 km nearly every SIERRA byte has 3-6 twins, and 113 repeaters
   advertise no position at all, so geography cannot rule them out.
4. **Presence, never identity.** See "Relay presence" below.

### Relay presence (2026-11)

A relay counts toward presence. `Registry.presentLocked`: a node is in the
snapshot if its last advert is within its cadence window OR a relay was
attributed to it within `grid.meshcore.relayPresence` (unset = `graceFloor`,
so one relay buys what one advert of unknown cadence does; negative = off).
Retention (`pruneLocked`) counts relays too, or the node's identity would be
pruned from memory `graceCeil` after its last advert while it was still
relaying.

Why: repeaters advert every 12-48h (Eagle One's last advert was 12 days old
on 2026-11-03), so between adverts one fell out of the snapshot and EXPIRED
two hours later while it forwarded traffic all day. In the week to
2026-11-03, 384 repeaters expired, 338 of them came back, and 134 did it two
or more times; SIERRA Pinebrook Rptr, Pinebrook Tree (twice), Dorrington Obs
and Mission Outpost among them. The SIERRA repeaters Alan's monitor reports
never expired: the monitor was the only thing holding them up. That churn is
what "the mesh looks dead" was.

The trust line moved, deliberately, and it is drawn here:

- **A relay can only extend a node the registry already holds**, and the
  registry holds a node only from a signed advert (live, or seeded from the
  store at boot). A hop that resolves only through the store's keys
  (`DrainRelays`' `known`) gets activity, not presence. So a relay cannot
  create a node, and it cannot say where one is or what it is called: every
  hashed field still comes from an advert.
- **It can keep a dead node ACTIVE.** Paths are unsigned and anyone can
  publish to these brokers, so a forged flood packet, or an uncatalogued live
  relayer sharing a node's 2-byte prefix (~1 in 65,536 per unknown node),
  holds a node up for one window per packet. That is the price, accepted
  because mesh presence is ambient INFO (excluded from `mode`, counts and top
  events). **Do not copy relay presence onto a layer that matters for
  safety.**
- **Revival is a revision.** A node EXPIRED in the store but still in the
  registry comes back ACTIVE on a relay, through the ordinary
  status-change path.

Two things had to change with it, both latent bugs that relay presence would
have made constant:

- **`NodeState.HasSignal`.** A seeded node's SNR/RSSI/hops are zero values,
  not a reading, and `meshTelemetry` used to publish them: 0 dB, 0 hops
  ("heard direct"). Worse, the first tick after every restart is a full
  reconcile, and the hash-equal path wrote those zeros over the node's real
  stored reading (Lilac Park's revision 64 carries `snr: 0, rssi: 0,
  hopCount: 0, lastAdvertAt: null`). Now the signal block comes from a live
  advert, or the stored block rides forward. A stored block with no
  `lastAdvertAt` is that bug's signature and is dropped, not carried.
- **Relays drain before the snapshot** in `Poll`, so this tick's relays count
  in this tick's presence. `observedAt` for a node is the later of its advert
  and its last relay.

## Lane closures: one event per window, from CWWP2 (`lane_closure.go`)

With `roads.caltransFeeds.cwwp2.laneClosureDistricts` set, Caltrans closures come
from the CWWP2 portal through `LaneClosureNormalizer` (source `caltrans`, its own
10m poller because the D3 + D10 files are ~5 MB uncompressed). The incidents
pipeline stops reading `lcs2way.kml`, and `RoadIncidentNormalizer` drops
`caltrans` from its `SourceIDs` (see "a source has exactly one poller" above).
Per-road segment status (the roads service) reads the same districts' ACTIVE
windows, so it agrees with these events (`internal/services/AGENTS.md`).
Empty districts fall back to the old KML path for both.

**The unit is the window, because Caltrans has no other one.** A multi-day job is
one row per day, and neither identifier upstream names a job: `C50KB` log 8 is an
alternating closure on US-50 at Sly Park Rd one week and a lane closure at Point
View Dr the next, and `C88EA` issues a new log number every day at the same spot
(logs 4/5, 9/10, 14/15, 19/20). A per-job event's geometry would walk between
windows: the history-walks-30-km bug from `services.incidentID`, again. Only 31
of 203 (closure, log) groups had more than one window anyway, so grouping would
not have saved much.

- **Id**: `caltrans:d{district}-{index}` with the index's colons dropped. The
  index embeds the planned start, so a rescheduled window is a new id upstream
  too. The district is there because the index is only unique per district file.
- **Status** is `PhaseAt(now)`: SCHEDULED until the 10-97 call, then ACTIVE.
  COMPLETED and CANCELLED rows linger in the file but are NOT emitted; their
  absence from a successful poll is what resolves them. The planned end never
  becomes `expires` (the PG&E ETOR rule): crews overrun, and an overrunning
  closure stays ACTIVE until the 10-98 — **bounded** by
  `roads.caltransFeeds.cwwp2.laneClosureOverrunGrace` (default 12h) past the
  planned end. Crews sometimes never radio the pickup and the row lingers for
  days, so past the grace `PhaseAt` presumes it COMPLETED, the window drops
  out of the poll, and the `resolve` sweep writes RESOLVED. That is a clock
  inference, the same kind the no-show case (window over, never set up) has
  always made; it is a resolve, not an EXPIRED, because the source's policy is
  `resolve` and the planned window is the upstream's own statement of when the
  work ends. Indefinite windows are exempt. The bound lives in `PhaseAt`, not
  in the sweep, so the scheduler stays source-agnostic.
- **Text and severity are deterministic** (`hazards.SeverityFromLaneClosure`),
  never AI. ~10x the closure volume would have starved CHP of the incidents
  pipeline's 5-per-refresh budget, and the AI headline was hashed, so every
  re-wording minted a revision. Two KML-era closures reached revisions 40 and 56
  that way. The headline is what and why, the area label is where, and the
  description is the lanes. Times are typed fields and are not repeated in text.
  A work type of "Winter Closure" grades `INFO` whatever it closes (since
  2026-12-18): Caltrans files each pass's winter closure as a full closure
  standing until spring, and at SEVERE the four in scope led every "most
  severe" list all winter. Being ACTIVE, they still show; just not as news,
  and the place summary leaves them out like SCHEDULED roadwork
  (`isRoadCalendar` in `internal/gridapi/summary.go`).
- **Geometry is the begin point**, not a begin→end LineString. A straight chord
  across a winding mountain road attaches to places the road never touches.

**Fail-loud.** Every district down is a hard error. One district down (HTTP, a
frozen file, an EMPTY file; the client refuses all three, see
`internal/clients/AGENTS.md`) is a `PerSource` error: the healthy district's events
land, and nothing is swept. An in-scope row the client marks `Unrecognized` (a
code flag that is not exactly true/false, no start, no end, no position) degrades
the source the same way, and is not emitted, because its phase is unknown. A row
with NO position counts as in scope, because it might be. This follows the
chain-control precedent and is deliberately strict: one bad row holds every
closure's lifecycle until it is fixed, and `/api/v1/sources` names the row.

**The feed switch adopts KML-era ids** (`adoptLegacyClosureIDs`). Without it the
first tick after deploy resolves every closure physically in place (a fabricated
all-clear in ~20 histories) and opens a duplicate for each. A legacy
`caltrans:{closureId}-{log}-{hash}` event is matched to an ACTIVE window with the
same closure id and log number and an endpoint within 250 m, unique in both
directions. On 2026-10-01 all 23 live closures matched exactly one window, at
0 m. The match recurs each tick until the window is picked up, and no new legacy
ids are minted, so the shim retires itself. **Delete it after 2026-11-09**, when
the longest KML-era closure (C26EA, SR-26 at Mokelumne Hill) is planned to end.

**SCHEDULED closures are not counted in the place summary** (`totalActive`, top
events, the roads domain). That carve-out lives in `internal/gridapi/summary.go`
with the other two. CWWP2 publishes a week of windows, 200+ in the incident
box, and planned roadwork is a calendar, not a hazard.

## Chain requirements as events (`chain_control.go`)

With `grid.chainControl.record`, `ChainControlNormalizer` (source
`caltrans-cc`, 5m) stores one event per chain-control stretch, layer
`CHAIN_CONTROL`. The map layer stays a live projection; the events are its
record.

- **One rule, two reads.** The poller calls
  `hazards.Service.ChainRequirements`, which sorts, groups and numbers with
  the code the `chain_control` layer uses, over everything Caltrans reported,
  so one read gives an event the id, headline, severity and signs of the map
  feature for the same stretch (`TestChainRequirements_MatchTheMapLayer`). It
  is its own fetch, not the layer's cached one: the map can lag an event by
  its 5-minute cache. Do not group in the poller.
- **Scope starts an event; only Caltrans ends it.** A stretch is recorded
  from when it has a sign inside a hazard area, and then for as long as
  Caltrans reports it (`held`: the poller holds a stretch whose id it has
  stored and which still shares a sign with what is stored). Without that,
  the last in-area sign clearing while the road beyond stays under the
  requirement was written RESOLVED: Hwy 88 R2 on 2026-11-17, during the
  first live run. The sign test is there because ids are numbered along the
  highway and another stretch can inherit one.
- **A source outage is not a change.** With CWWP2 or cc.kml down the read
  comes from the other, which names signs differently, drops seconds and
  infers every stretch (`ChainRead.SourceDown`). The stored events ride
  forward untouched and no new one is started until both answer; a
  requirement that begins during the outage is recorded when it ends, with
  Caltrans's own start time.
- **Its own source id.** The sweep runs per source and `caltrans` belongs to
  the lane-closure poller ("a source has exactly one poller"). The row is
  seeded only while the flag is on.
- **The id is the lifecycle handle** (`cc:hwy4:r2`): stable while a stretch
  grows, shrinks or a sign flaps, and a level change is a different id by
  design, so one event resolves and another opens. **The id is a slot, not
  an occurrence**: the next R2 on Hwy 4 reuses `cc:hwy4:r2`, as an ACTIVE
  revision of the same event, so its history is every R2 on that highway.
  Known limit: a stretch
  that splits, merges or gains a neighbour before it on the road renumbers
  (`cc:hwy88:r2:2`), which reads the same way. Districts 3 and 9 (cc.kml
  only) infer their stretches and will renumber more; their events carry
  `inferred`.
- **Fail-loud, the lane-closure precedent.** A failed registry read is a
  hard error. A read that cannot vouch for completeness (a district file
  failed, or an in-scope sign is unrecognized or has no position) is a
  `PerSource` error: events land, nothing is swept. No areas is
  `errEmptyScope`. A confirmed-empty read is a success and resolves every
  stretch, which is the end of the storm.
- **Place ids are preset from every sign**: `area:<id>` for each hazard area
  whose bounds contain a sign (what the map layer scopes by), plus the
  store's `PlacesContaining` per sign. The point alone would attach a stretch
  only where its low end is.
- **Stretches only.** Gates and truck or hold levels stay map features.
- **Not counted in the place summary yet** (`countedElsewhere` in
  `internal/gridapi/summary.go`): the roads domain counts the live layer.
- Each sign's `since` is hashed. If a source starts re-stamping it without a
  status change, that is a revision per poll: zero it in the hash then, with
  the usual note in the store guide. Not seen in the 2026-11-13 captures.

## Monitored roads as events (`road_segment.go`)

With `grid.roadSegments.record`, `RoadSegmentNormalizer` (source `roads`, 5m)
stores one long-lived event per `roads.monitoredRoads` entry, layer
`ROAD_SEGMENT`, id `road:<id>`. It is the mesh-node pattern: **the event
holds the state, a table holds the series.** The road sampler
(`runRoadSampling`) still writes `road_samples` every refresh, and
`GET /api/v1/events/{id}/samples` serves them through the event
(`internal/gridapi/event_samples.go`), shaped for a chart:

- **At most `maxPoints` points** (default 500, ceiling 2000). Past that the
  rows are bucketed in Go on a fixed ladder (5m to 1d, then whole days),
  aligned to the epoch. The window is clamped to 400 days (about 38k rows of
  one road), which is why it reads the rows whole; do not lift that clamp
  without moving the aggregation into SQL.
- **A CLOSED sample has no travel time.** Google goes on routing a closed
  segment, so the stored `duration_m` is 27 to 30 minutes on a closed pass.
  The table keeps what the router said; the endpoint leaves closed samples
  out of every figure and answers `null` when nothing counts.
- **`gaps` use the sampler's cadence**, `store.RoadSampleInterval` (the
  constant `cmd/server` wires into `RoadSampling.Interval`), or
  `roads.refreshInterval` if that is ever slower: a sample is stamped with
  its set's refresh time, so one refresh is at most one sample. A gap is
  more than three of those. Change the cadence in that one constant.
- **Its ETag is read from the rows** (`Store.RoadSampleCoverage`: count,
  first, last of the window), not from a `versions` counter: samples are
  written outside the revision path and bump none. A window ending now is
  also keyed by the current sampling interval, because its bounds move with
  the clock.
- `GET /api/v1/roads/{road}/history` reads the same table and is **frozen**:
  every row, unbucketed, closed travel times included, no ETag. It may have
  outside readers (`TestRoadHistoryShapeIsFixed`). Add a layer's series to
  the samples envelope as another list beside `road`, not to that route.
  Weather was the first (`weather`, 2026-11-20): a layer supplies a
  `sampleSeries` (cadence, coverage, rows) in `seriesFor` and the envelope,
  bucket ladder, gaps and validator are shared.

- **Hashed: status, its causes, the seasonal closures past its ends and the
  chain requirements on it.** Travel time,
  delay and congestion level are samples and never on the event. Congestion
  was on it at first; in a week of production samples 11 of Hwy 49's 14
  changes were traffic crossing the clear/light line, burying two closures.
- **Deterministic only.** The roads service's `status_explanation` is
  model-written and reworded between refreshes; on the event it would mint a
  revision each time.
- **Causes are hashed, as a stable set** (`roadCauses`, 2026-11-19).
  `roadSegment.causes` is what set a CLOSED or RESTRICTED status, from the
  roads service's `status_causes`: `{status, source, event_id, text}` and
  nothing else. `event_id` comes from `hazards.RoadCauseEventID`, the one
  rule the map layer's `statusCauses[].eventId` also uses (`chp:{log}` for a
  CHP incident, empty for a lane closure or a condition): do not derive it
  again here. `text` is only Caltrans's condition text (whitespace
  collapsed) for a `road_condition`. An incident's or lane closure's
  `description` on the roads service is the model's `restriction_details`
  (`services.alertCause`), so it never goes on the event; neither do title,
  begin or end (positions are the map layer's). The service promises no
  order and repeats a condition Caltrans publishes twice, so the set is
  de-duplicated and sorted (closures first, then source, event id, text):
  `TestRoadSegmentCauses_OrderAndDuplicatesAreNotAChange`. The event's
  `description` is the `road_condition` texts joined; the headline carries
  no reason. `internal/related/roads.go` links a road and the stored events
  its causes name, both ways (`road-status-cause`).
- **A failed status input is reported, never recorded** (2026-11-19). The
  roads service serves the last good read of a failed CHP or road-conditions
  fetch while it is servable-stale, then fails its refresh and keeps its last
  road set (`services.RoadsService.RoadInputHealth`, "A status input that
  fails" in `internal/services/AGENTS.md`). `Poll` reads that health after
  `ListRoads` and puts each failed input on `PerSource["roads"]`, e.g.
  "road conditions for Hwy 4 unavailable since 17:05Z; last good read used
  (HTTP error 503 ...)". The events are still returned and written, from the
  last good data; only the source is degraded, which also skips the sweep.
  Before this a failed fetch read as "nothing reported": OPEN, and no
  seasonal closure. On 2026-11-18 Hwy 4 Arnold to Bear Valley alternated
  CLOSED and OPEN for five hours (revisions 4 to 9), each OPEN one to four
  refreshes long and missing the Ebbetts Pass closure Caltrans was listing.
- **Chains are beside the status, never in it** (2026-11-19, decided with
  the user: "closed / chains / open" is how the history should read, and a
  fourth status value cannot carry it, because a restricted or closed road
  can be under chains too, the level matters, and every reader that checks
  for `OPEN` would stop calling a chained road open). `roadSegment.chains`
  is `{level, event_id}` per stretch on the road, from
  `hazards.Service.RoadChainsOn`: the function the `road_segment` layer
  writes `road.chains` with, over the same memoized registry read, so the
  event and the feature place a stretch the same way (`UseRoadChains`,
  wired in `cmd/server/writer.go`). The headline says the highest level,
  "Hwy 4 Arnold to Bear Valley: open, chains required (R2)", and the
  category is `chains` while the road is OPEN under one; a restricted or
  closed road keeps its status as the category. **Severity does not move**:
  the stretch is its own rated event, and rating the road too would count
  one requirement twice. Rules:
  - **Only level and stretch id are hashed.** Where a stretch begins and
    ends moves through a storm; that is the stretch's event's history
    (`TestRoadSegmentChains_OpenUnderChains`). A stretch id is a slot per
    route and level, so a renumbered stretch is a revision here with the
    level unchanged (no timeline entry: the timeline follows the highest
    level).
  - **Unknown keeps the last state.** When the read cannot say (a Caltrans
    source down, an unreadable sign on the highway, no route polyline) the
    event carries the chains it has stored, hash-equal, for as long as that
    lasts. Never write "none" for unknown. `roads` is not degraded for it:
    `caltrans-cc` is the source whose read failed, and it says so.
  - **Lifted or lowered waits for a second refresh; started or raised is
    recorded at once** (`eases`, by the highest level). A chain change that
    leaves the highest level alone is recorded at once.
  - **No chains hashes as before** (`TestRoadSegmentChains_NoChainsHashesAsBefore`):
    the deploy minted no revision, and history starts at the deploy. Earlier
    revisions carry no chains whatever the road was under.
  - `internal/related/roads.go` links a road and the stored stretches its
    chains name, both ways (`road-chains`); the timeline has "Chains R2" and
    "Chains lifted" entries (`field: chains`, `internal/gridapi/timeline.go`).
- **Easing waits for a second refresh.** A change that only
  eases (a lower status, a closure gone, a cause gone, a cause that sets
  a lower status than it did, or a lower highest chain level) is recorded when a second refresh
  agrees (`pending`, poller-local); a change that restricts anything (a
  higher status, a closure or a cause added, a cause setting a higher
  status) is recorded at once, whatever else it eases. A cause is the same
  cause while its source, event id and text match, so reworded condition
  text is a cause gone and one added: at once. A cause gone while another
  holds the status is held because it is all one bad read of its feed would
  change on a road also closed for snow. Production samples had a restricted Hwy 49 reading open
  for exactly one refresh on 2026-11-12. This was the only guard against a
  failed fetch and covered one refresh of it; it stays for a read that
  succeeds and is wrong for one refresh, and for `lcs2way.kml`, whose
  failures the service still swallows when CWWP2 closures are off.
- **A stale set is not a reading.** `ListRoads` serves its last set while
  its refresh fails. Older than twice `roads.refreshInterval`, the events
  keep their state and `roads` is a `PerSource` failure. `observed_at` is
  the set's refresh time.
- **No geometry**; places are preset: the road's own corridor, and the
  areas, counties and towns at either end. Never another road's corridor:
  roads meet in towns, and the corridor buffer reaches across.
- **Fail-loud.** The roads service failing is a hard error; a monitored road
  it has no status for is a `PerSource` error and keeps its stored event; no
  monitored roads is `errEmptyScope`.

## Weather locations as events, and their samples (`weather_location.go`)

With `grid.weather.record` (on since 2026-11-21), two things run, and neither
fetches anything: both read `WeatherService.CurrentReadings`, the last
successful read of each location that the periodic refresher already makes
for `/api/v1/conditions`.

- **The sampler** (`Scheduler.runWeatherSampling`, `WeatherSampling` in
  `SchedulerConfig`, wired by `weatherSamplingConfig` in `cmd/server`)
  writes `weather_samples`: one row per location per successful read.
  **A sample's time is its reading's time**, not the tick's, so the sampler
  looks every 5 minutes (`WeatherSampleInterval`) and the store ignores a
  reading it already has. A location whose fetch keeps failing therefore
  leaves a gap, never a repeated value. Values are the unrounded
  `weather.Reading`, with NULL for what the response did not carry; do not
  write the whole numbers of `api.WeatherData` here (see
  `internal/clients/AGENTS.md`). Kept 400 days, pruned daily.
- **`WeatherLocationNormalizer`** (source `openweather`, 5m) stores one
  standing event per `weather.locations` entry, layer `WEATHER`, id
  `weather:<id>`: the mesh-node and road-segment pattern, **the event is the
  subject and a table holds the series**. `GET /api/v1/events/{id}/samples`
  serves the rows in the shared envelope, in the `weather` list
  (`internal/gridapi/weather_samples.go`); gaps use `weather.refreshInterval`
  as the cadence.

**The event has no derived state yet, on purpose** (workspace note
`2026-11-19-weather-states-and-samples.md`, "Decided"): the samples had to
be readable before the state thresholds could be checked against real
readings, and the event is the agreed way in. Everything on it comes from
configuration, so it is written once per location and never revised. When
the states are built (freezing: in at 0 C, out at +2 C; precipitation: ends
after 2 dry hours, a change of type holds 1 hour), they are fields of
`WeatherDetail` and revisions of this event, behind their own flag, and
their hysteresis memory is the stored event plus the last hours of
`weather_samples`, not process memory. **Never put a reading on the event**:
a number here is a revision every 15 minutes per location, which is what the
table is for.

- **Geometry is the location's point; the town place is preset**
  (`town:<id>`: a town is a point place, which no geometry match attaches).
- **Health is the readings' age**, since the poller fetches nothing: a
  `PerSource` error while a configured location has no reading younger than
  1.5 times `weather.refreshInterval` (the `/api/v1/conditions`
  `weatherStatus` rule). A location not read yet is a failure only once the
  normalizer is that old: a new writer's first poll runs before the weather
  cache is warm. The events stand through a failure; no locations is
  `errEmptyScope`; a location removed from configuration is resolved by the
  sweep.
- **Readings live in the writer's process.** `CurrentReadings` is filled by
  the refresh the writer's periodic refresher runs; a reader process has
  none and samples nothing (the scheduler only runs on the writer). A new
  writer has no readings until its own first refresh, which the periodic
  refresher starts as soon as the term begins.
- **Off is a real off switch**: `retireDisabledLayers` expires the events
  and hides the source row; the samples stay in the table until they age
  out.

## Weather-alert headline: deterministic, never AI

`nws.Alert.ShortHeadline` composes `<Event> — <reason>` from the product name
and the reason clause in `parameters.NWSheadline`. CAP's own
`properties.headline` is issuance boilerplate — its every token is already
`category`, `effective`, `expires` and `provenance.sourceName` — so shipping it
verbatim repeated the record back at the reader in four places.

**Do not move this to the enhancer.** `store.ContentHash` zeroes `Enhancement`
and `Summary` but *not* `Headline`, so an AI headline would differ from the
normalizer's on every tick: `NeedsUpdate` would fire forever (288 calls/day/alert
against a `budgetPerTick` of 5) and each wording drift would mint a revision.
Deterministic composition also makes it structurally impossible for a model to
render a Watch as a Warning — the product name is copied from `Event`.

Both consumers use it: the event card (`weather_alert.go`) and the fire-weather
banner (`nws.fireWeatherFromAlert`, which does not go through the store).

## Weather-alert subhead: telling alerts of one product apart (2026-11-18)

NWS issues one product as several alerts, one per group of zones (here, one per
elevation band), and the deterministic headline is the same line on each: on
2026-11-17 two events read "Winter Storm Warning" (CAZ138 and CAZ139).
`Event.subhead` says what is particular to each. It is outside the content hash
like `summary`, and `alert_subhead.go` holds the rules:

- **Siblings** are the other alerts in the same poll with the same NWS event
  name (`alertSiblings`, on `Event.category`). No sibling, no subhead.
- **The normalizer sets the deterministic one on every poll**
  (`zoneNamesSubhead`): the alert's own `areaDesc` entries for the zones in
  `weather.nws.zones`, joined with "; ". areaDesc and `geocode.UGC` are parallel
  lists and nothing else ties a name to a code, so if their lengths differ the
  subhead is empty: an out-of-area zone's name is worse than none.
- **The enhancer may replace it** when it runs anyway (see the budget section):
  it gets the siblings' headline and description and returns a second required
  string, `distinction` (at most 60 characters, from this alert's own text).
  `acceptDistinction` refuses one that is over the cap, multi-line, names the
  product, a zone code or a day-relative word, or carries a number that is not
  in this alert's text (the sibling's amounts); a refusal leaves the zone
  names. Only an accepted one puts `subhead` in `enhancement.fields`.
- **A stored AI subhead is never overwritten by the zone names**: the store
  keeps it on every hash-equal write that carries no fresh enhancement
  (`refreshEventPlaces`), and the normalizer lists an alert in `ForceWrite`
  only when its stored subhead is not a model's and differs from the poll's.
  That is the tick a sibling arrives or leaves; every other tick lists nothing.
  A sibling arriving or leaving is not a content change and never calls the
  model, so an alert enhanced alone keeps zone names when a sibling appears.

## Weather-alert geometry: the zones' own boundaries

An NWS alert names zones, not a shape. `attachArea` asks the weather service
for the combined area of the alert's typed zone refs (`nws.Alert.ZoneRefs`,
from CAP `affectedZones`: `fire/CAZ138` vs `forecast/CAZ138` are different
shapes with the same UGC code), simplified to ~500 m (`services.AlertZoneTolerance`)
and cached per zone for a week. Three rules:

- **All or nothing.** One unreadable zone means no new shape this tick; the
  STORED shape rides forward (geometry is hashed, and a shape that shrank and
  grew with fetch failures would mint revision pairs). An alert first seen
  during an NWS zone outage has no shape until the zones load.
- **No refs, no shape.** Never guess the zone type from the UGC code.
- **Geometry changes place attachment**: the store unions geometric matches
  with the preset area ids, so an alert now also attaches to the counties and
  towns its zones cover. Covers, not touches: zone and county outlines are
  drawn separately and overlap in slivers along shared borders, so an alert
  attaches to a polygon place by overlap only when it is at least 2% of the
  smaller shape (`alertMinOverlap`; STO zones: real overlaps 11-71%, slivers
  into Amador and Mariposa at most 0.4%).

## Weather-alert replacement: an Update or Cancel retires what it replaces (2026-11-11)

NWS re-issues a product as a new alert (new id) with CAP `messageType`
`Update` or `Cancel` and `references` naming the messages it replaces. Until
2026-11-11 we read neither, so the replaced alert sat ACTIVE/SCHEDULED for the
24h `expire` grace beside its replacement: the CAZ139 Winter Storm Watch showed
twice on /live. `WeatherAlertNormalizer.replacedHeld` now puts a held
ACTIVE/SCHEDULED `wx:` event in `Superseded` (RESOLVED this tick) when:

- **an alert in the list references it.** Checked against the store on every
  tick, so an Update stored before the rule existed still retires its
  predecessor. A referenced alert still in the list is not emitted (it would
  flip back to ACTIVE next tick), and a Cancel message is never emitted itself.
- **it has dropped out of the list and api.weather.gov says `replacedBy`**
  (`/alerts/{id}`). The only way to see a Cancel: `/alerts/active` never lists
  Cancel messages. It also retires the middle of a chain whose Update named only
  its immediate predecessor. One lookup per such alert, at most 8 a tick, a
  "not replaced" answer trusted for an hour, none after the alert is retired.

RESOLVED for both: the office said so (EXPIRED is for aging out unannounced). A
Cancel ends the hazard; after an Update the hazard continues on the replacing
alert's own event. Ids are unchanged, unheld references are ignored, and a
stale-served list or failed lookup retires nothing. The retired event has no
pointer to its replacement yet (no existing field; a follow-up for
`ListRelatedEvents` or the detail).

## Enhancement budget + carry-forward

Only the `WEATHER_ALERT` layer is enhanced here (CHP road incidents arrive already
AI-enhanced from the `RoadsService` pipeline — do not re-enhance them; CWWP2 lane
closures are deliberately never enhanced, see above).
`maybeEnhance`:

- No-op when the enhancer is nil (`ai.model` empty / `grid.enhancement.enabled:
  false`) or the per-tick budget is exhausted — enhancement never gates ingest; a
  raw alert is always served.
- **`NeedsUpdate` gates the spend**: unchanged content keeps its stored `summary`
  (a hash-equal no-op upsert) and costs nothing. Because `summary`/`enhancement`
  are excluded from the content hash, they carry forward across polls untouched —
  this is exactly the "no per-poll regeneration" property. The same call returns
  the `distinction` behind `subhead` (section above): one request per content
  change, never a request of its own.
- **Budget counts attempts, not successes** (`*budget--` before the call), so a
  failing enhancer can't loop the API within a tick. Alerts deferred by an
  exhausted budget are picked up on their next content change. A call that times
  out spends the whole tick's budget: an alert waits for its call before it is
  stored, and the others must not each wait out a model that is not answering.
- Enhancement failure is log-and-continue (serve raw); the enhancer may localize
  only against the event's attached place **names** (grounding, not a requirement).
- **The summary is a regional summary, capped at 2 sentences / 320 characters.**
  Policies 4-7 of `NWSSystemPrompt` exist because the unbounded version produced
  865-character summaries whose bulk was a roster of out-of-area forecast zones
  and a restatement of the timestamps the card already shows. It must not repeat
  the headline it sits under, name zone identifiers, or state the office or the
  times — all of those are typed fields on the same record. Prompt policy cannot
  be unit-tested; `TestNWSEnhancerLive` (skipped unless `NWS_ENHANCE_LIVE=1`)
  runs the real prompt against a real product and asserts these.
- **The summary never mentions the instructions and never uses day-relative
  time** (policies 3 and 6, 2026-10-14). The instruction is a structured field
  on `/events` and on the map feature, and a stored summary carries forward for
  the alert's whole life, so "tonight" goes wrong the next morning. When the
  alert's timing is only day-relative, the summary leaves timing out rather than
  computing clock times: that would be the model asserting a fact.
  `TestNWSEnhancerLiveRelativeTiming` runs the Red Flag Warning that prompted it.

## Burn status: ambient state whose VALUE is the revision history

`burn_status.go` is the first layer that is not about a hazard at all. It reports
whether residential burning is currently legal in a county, and it is shaped by
three decisions worth keeping.

**A LINE is the unit, not a county.** `grid.burn.lines` is a list of recorded
phone lines, each naming the counties it speaks for, because the mapping is not
1:1 in EITHER direction: a county can have more than one relevant recording, and
one air-district line routinely covers several counties (listed once, dialed
once, attached to each). Modelling a phone number as a field on a county forces
you to either duplicate a shared line per county — and dial it N times, paying
N calls for one answer — or flatten two real lines into one field.

`mergeBurnDays` collapses a county's lines into `burn_day`, taking the MOST
RESTRICTIVE: any NO wins outright, else any MARGINAL (an elevation-restricted
burn day is a restriction and YES is not), and YES requires that every DIALED
line produced a usable answer. That last clause is the same asymmetry
`derivePermission` applies across facets — a line we expected to read but could
not is a gap, and a gap must never render as a green light. Each line's own
answer stays visible in `burn_lines[]`, so a consumer can show the disagreement
rather than only the merge.

**`enabled` governs what we DIAL, not what we BELIEVE.** A configured line that
is not dialed is still published on the event (with its number, and burn_day
UNKNOWN) so a reader can call it, and it cannot block a YES — we never asked it
anything. But a fresh reading that *does* arrive for it is used: the push
endpoint accepts readings for any configured line, so accepting one and then
silently ignoring it would be the surprising behaviour, and it would make a
manual one-off push useless. Only DIALED lines are expected to report, so only
they degrade the source.

**One of the two facets is PUSHED, not polled — the only one in the service.**
`cmd/burn-line` calls the county line from CI and POSTs the reading to
`POST /api/v1/ingest/burn.line` — the `burn.line` stream on the shared
push-ingest endpoint (`internal/pushingest`) — which lands it in the
`burn_readings` staging table. `Poll` reads the latest row on the tick. The push
handler deliberately does NOT write events: the scheduler stays the single owner
of event writes, and this is the same push-source-wrapped-as-a-poller shape
`network.go` uses for MeshCore. Reading from the STORE rather than an in-memory
buffer is what makes a reading survive a restart — it keeps its own
`observed_at`, so a rehydrated reading is re-judged by the freshness gate rather
than resurrected as current.

**Two authorities, carried separately, never merged.** A legal burn needs BOTH
the county air district's permissive-burn-day call (daily; flips weekly in
winter/spring) and the absence of a CAL FIRE suspension on SRA land (moves about
twice a year). They are separate facets on one event because they fail
independently — the county line can be unreachable while CAL FIRE's page is
fine. `derivePermission` is the only place they combine, and it is deliberately
asymmetric: **PROHIBITED is conclusive from either facet alone, ALLOWED requires
both to be known and permissive.** Someone acts on this holding a match, so an
unreadable authority must never render as a green light.

**The event is ambient and permanently ACTIVE.** One per configured county,
severity INFO, excluded from the summary hazard rollup exactly like mesh-node
presence (`totalActive`, `severityCounts`, `topEvents`, `mode`). Its value is
`/api/v1/events/{id}/history` — "when did it change" is the question the layer
exists to answer. That is also why:

- **The per-reading fields live in `BurnObservation`, which `store.ContentHash`
  zeroes.** The county line's message NAMES THE DATE ("Today, September 10th, is
  not a burn day"), so the text differs every single day even when the answer has
  not. Hashed, it would mint a revision daily and bury the handful of real
  transitions in 365 rows of noise a year. Same mechanism as `MeshTelemetry`.
- **The headline is composed deterministically** (`burnHeadline`). `ContentHash`
  does NOT zero `Headline`, so a generated or reworded one would differ every
  tick and mint a revision each time — the same rule, and the same reason, as the
  NWS alert headline above.
- **Provenance keys off CONFIGURATION, not on whether the fetch succeeded.**
  Provenance is hashed (only `fetched_at` is zeroed), so flipping `source_id`
  when the burn line blips would mint a spurious revision pair on an event that
  never changed. `TestBurnPoll_ProvenanceIsStableAcrossABurnLineOutage` pins it.
- **The id is `burn:<county place slug>`** — nothing but an immutable identifier.
  The id trap above applies with full force here: deriving it from a status field
  would mint a new id on the very transition this layer records, and the sweep
  would RESOLVE the old one.

**One facet carries forward, the other must not.** On a CAL FIRE failure the
stored suspension is carried forward from `Prior`: that page being down is no
evidence the suspension lifted, and it changes twice a year. **Only a failed
fetch carries.** A page that answers with wording `calfireburn.parseStatus`
does not know, or without a tracked county's row, reads UNKNOWN for that
county and degrades `calfire-burn` with the wording in `lastError`
(`calfireUnread`). Until 2026-11-17 that case was carried too, with the source
OK: CAL FIRE's "Burning Allowed" sat unread for ten days behind a stale
"permit required". Carrying a permissive value through a reword is the
dangerous direction. The burn-day facet
is deliberately NOT carried forward — it is a statement about TODAY, and
yesterday's answer is exactly what the freshness gate exists to reject. Carrying
it would reintroduce the freeze through the back door.

### A sixth freeze case (`burnline`) — and why a PUSH source needs one MORE

Every other freeze case is about an upstream that keeps answering 200 with stale
data. A push source has the same problem in a starker form: **there is no fetch
to fail at all.** A pipeline that silently stops looks exactly like one that has
not run yet — the staging row simply sits there. Age is the ONLY signal.

`grid.burn.burnDayStaleAfter` (36h — one missed daily run plus slack) turns an
old `observed_at` into a `PerSource` failure AND blanks the facet to UNKNOWN.
Both halves matter: a stale "no-burn" is merely over-cautious, but a stale "burn
day" tells someone today is fine when the district may since have said
otherwise. A dialed county with NO row at all is the same failure, reported as
"no reading has been pushed". A negative value disables the gate verbatim, the
same explicit-opt-out rule as `grid.power.outageStaleAfter`.

This is also why the burn-day facet is never carried forward from `Prior`:
durability is the staging row's job (which keeps a real timestamp the gate can
judge), never the last published answer's.

**`BurnLine.Dialed()` is what "we expect a reading" means**, and it is
deliberately `enabled && phone != "" && id != ""` rather than just the presence
of a number. Publishing a county's number so readers can call it must not, by
itself, flip that county's source unhealthy for a reading we never ask for.
Tuolumne was the live example until it was enabled on 2026-10-15.

**The reporter's health survives a restart; the push registry's does not by
default.** Reporter health (`/sources` row `burn-line`) is in-memory, which is
fine for a mesh monitor that reports every few minutes but meant every deploy
read the once-a-day burn reporter as "no report received yet" (STALE) for up to
a day. Each staged row records its `reporter_id` (migrationV8), and
`pushingest.Registry.RestoreBurnHealth` restores the last-accepted time from
those rows at startup.

**An accepted push wakes the burn poller.** The push only stages a row; the
event is rebuilt on the poller's tick, which is hourly, so a reading (and a
manual re-run) used to wait up to an hour to show. `pushingest.WithBurnAccepted`
signals `PollerSpec.Wake` (`NewWake`), and the poller runs an extra tick on its
own goroutine — same single writer, same `pollerState`. That tick also refetches
CAL FIRE's Akamai-fronted page, which is acceptable at one or two pushes a day;
the reporter's rate limit bounds anything more.

### Not a map layer, and place attachment without geometry

These events carry **no geometry** — burn status is an administrative fact about
a county, not a footprint — so `burn_status` is absent from `eventLayers` and
there is no `.geojson` for it. Attachment instead presets `ev.PlaceIds` (the
mechanism NWS zone alerts already use; `UpsertEvent` unions preset ids with
geometric matches and never drops the preset ones), resolved through the
`PlaceIndex` interface: the county, its towns, and any AREA overlapping it, so a
query for a town sees its county's status. Writing the county polygon instead
would put 18-32 KB into the event *and every revision of it* to express something
true of the county by definition.

## Wildfire has its own, wider geography

Every other spatial poller (earthquake, evacuation) fetches over `unionBounds`
— the bare union of `hazards.areas[].bounds`. **Wildfire does not.** It uses
`wildfireScope`, that union grown by `grid.wildfire.marginDegrees` (default
0.5° ≈ 55 km), which puts the fire box just outside the CHP/Caltrans incident
box. The reason is asymmetric: every other hazard only matters where it
happens, but a fire *outside* the coverage footprint is a threat *to* it — it
moves, it closes the roads out, and an hour of warning changes what people do.
Scoping fire to the footprint meant a fire on the edge was invisible until it
crossed the line. Don't "simplify" it back onto `unionBounds`.

Two consequences to preserve when touching `wildfire.go`:

- **Geometry is resolved BEFORE the in-scope test**, because `inWildfireScope`
  consults it. CAL FIRE publishes one origin point per incident; a large fire's
  FIRIS perimeter reaches far beyond it, so a point-only test drops precisely
  the fire burning into the region — and drops the acreage/containment/URL that
  only the CAL FIRE row carries.
- **Testing the *published* geometry (not the freshly-adopted perimeter) is what
  keeps scope stable across a FIRIS outage.** On an unusable perimeter set the
  prior polygon is carried forward, which keeps a perimeter-only fire in
  `Events`. If it silently dropped out instead, the disappearance sweep would
  RESOLVE it — a fabricated all-clear, the exact failure the sweep invariant
  above exists to prevent. Scope is part of "the whole truth for the scope".

**A contained fire must not come back as a new one** (`orphanedPerimeters`).
CAL FIRE drops a fire from its active list when it is contained; FIRIS keeps
publishing the perimeter for days. Unadopted, that perimeter used to be minted
as a new `firis:<name>` fire, so Gann, Dove and Ross each had two events. The
poller now asks the store (`UseEndedFires`, lite reads) for `calfire:`
incidents that ended in the last 30 days; a perimeter with the same normalized
name within 10 km is that fire, provided the incident ended at least 90%
contained (one CAL FIRE dropped while burning proves nothing). It is not
emitted, and a standalone already stored for it is `Superseded` (positive
evidence: the named incident). The match is per perimeter, never per name: a
second same-named fire elsewhere stays a live standalone. A failed lookup
changes nothing.

**A standalone perimeter nobody is mapping ages out** (`ageOutStalePerimeters`,
2026-11-11). FIRIS's `displayStatus='Active'` marks a fire's *current*
perimeter, not a burning fire: a WFIGS "Final Fire Perimeter" carries it too, and
rows stay listed for days. So a perimeter-only fire was hash-equal every tick,
`last_seen_at` kept refreshing, and the expire grace never started:
`firis:summit40y` (6 ac, last flight 11-09) and `firis:wallace3` (a 11-05 final
perimeter) sat ACTIVE/SEVERE at revision 1. Now a standalone whose own
`poly_DateCurrent` (carried as `observed_at`) is older than the `firis`
`expireAfter` (24h) is emitted **EXPIRED** with `expires` = currency + grace when
the store holds it ACTIVE, so the content-hash gate admits the transition on the
first tick; one the store does not hold is never minted. EXPIRED, not RESOLVED:
nobody has mapped it for a day, which is not "out", and a new flight brings it
back ACTIVE. This is not the Cal OES orphan case above: no authority lists these
fires (CAL FIRE does not, and the rule runs only when CAL FIRE answered), and
`expire` is this source's own policy, now measured by the perimeter's timestamp
instead of its listing. Adopted perimeters are untouched; CAL FIRE owns those.

The matching store-side rule (a fire attaching to an area/town place it is
merely *near*) lives in `store.matchPlaces` — see `internal/store/AGENTS.md`.

Power is the explicit counter-example: an outage or shutoff outside the
footprint is *not* a threat to it (the grid does not move), so `power.go` uses
the bare `unionBounds`. Don't generalize the wildfire margin to new layers.

## Adding a poller

1. **Proto**: add a `Layer` enum value and a `<Kind>Detail` message to
   `api/grid/v1/grid.proto`; `make proto` (deterministic, committed).
2. **Normalizer**: `internal/ingest/<layer>.go` implementing `Normalizer`. Map to
   the shipped envelope — reuse `internal/hazards` severity/name helpers (or pin
   equivalence with a test), set the id namespace, geometry via
   `GeometryFromGeoJSON`/`GeometryFromPoint`, provenance via `NewProvenance` with
   per-source name/attribution constants that match the shipped `Source` block.
3. **prefab.yaml**: add a `grid.sources.<id>` entry (poll interval + `disappearance`
   policy, optional `expireAfter`).
4. **Seed registry + wiring** (`cmd/server/main.go`): add the source id to
   `gridSourceInfo` (display name + attribution) and add a `PollerSpec` to the
   scheduler's `Pollers` list. The registry constants must match the normalizer's
   provenance so `/api/v1/sources` and event provenance agree.
5. **Projection** (`internal/gridapi/project.go`): add a `case` to `ProjectEvents`
   producing the exact shipped envelope; if it's a map layer, add it to
   `eventLayers` and `layerSourceIDs` in `internal/gridapi/maplayers.go`.
6. **Docs**: the OpenAPI description (`grid.proto` comments and annotations, or `api/grid/v1/openapi.overlay.yaml`, then `make proto`) and a `CHANGELOG.md` entry.

Per the spec, that's the whole surface — a new poller shows up in summary domains,
`/api/v1/events`, and the map namespace automatically; no new endpoints.

### Why burn.line stages in the store when mesh.repeater buffers in memory

Both streams live on the same endpoint and both honour the same invariant — the
scheduler is the only thing that writes EVENTS — but they persist differently,
and the reason is cadence, not taste.

A mesh monitor re-reports every few minutes, so an in-memory buffer losing a
restart costs nothing: the next report refills it. **A burn line is called once a
day.** An in-memory buffer would leave `burn_day` UNKNOWN until the next morning
after any deploy, on the one layer whose entire job is to answer "can I burn
today". So `ingestBurn` writes a staging row (through the same store mutex as
every other writer), the row keeps the reading's own `observed_at`, and the
freshness gate re-judges a rehydrated one rather than resurrecting it as current.

The same cadence drives two more settings worth not "tidying":

- **The reporter batches every line into ONE report.** The endpoint rate-limits
  per reporter against the last ACCEPTED report, so a push per line would 429
  everything after the first.
- **A bad reading in a report is a WARNING, not a rejection.** The next attempt
  is tomorrow, so one malformed line must not discard the ones that were read.

### A third persistence: `mesh.heard` stages rows too (2026-12-10)

`mesh.heard` (what the relay's gateway radios received;
`internal/pushingest/heard.go`) stages in the store like burn.line, for the
same reason in another form: a bridge lets go of a message once the relay
has acknowledged it, so a buffer lost in a restart is lost for good. It
writes no event and has no poller. The mesh maintenance tick
(`heardMaintenance` in `scheduler.go`) folds the raw rows into
`mesh_heard_hourly` and then prunes them, hourly, with one cutoff for both,
after purging the rows of radios in `grid.meshcore.heardForget`
(see "What gateway radios heard" in `internal/store/AGENTS.md`). A radio in
`grid.meshcore.retired` is NOT purged: its new records are dropped at the
ingest and its hourly history stays, as a retired node's history does.
Things that differ from the other streams, on purpose:

- **A report is never refused because of its messages.** A bad message is
  skipped with a warning, and a well-formed report is answered 202 even
  when every message was skipped (`accepted: 0`); the other streams answer
  400 "no usable entries" there. The relay's forwarder depends on it: a 202
  settles every message of the report, and a 400 means the envelope or the
  server, so it keeps the report and never drops a message over one. Do not
  add a per-message reason to refuse a report.
- **A report over a count limit is a 413** (`tooLargeError`: too many
  messages, too many records, too many records in one message), where the
  other streams answer 400. The forwarder halves a report only for a 413,
  and `grid.ingest.maxItems` can be set below the size it builds reports
  to: as a 400 that report would be kept whole and resent for ever.
- A store failure answers **503 with `Retry-After`** (`unavailableError`),
  not 400: it is ours, and says when to come back.
- The stream has **its own health and its own rate limit**. Its attempts,
  errors and acceptances are kept in `Registry.HeardHealth()` and never
  touch the reporter's row on `/sources`: the relay posts here every ten
  seconds, so a success would vouch for a dead telemetry poller and a
  failure would put this stream's error on the poller's row. The limit is
  one report per 5 s (`meshheard.MinInterval`) whatever the reporter's
  `minInterval`, so the relay can send a report, or two, in the 8 s it has
  when it stops (under 30 s it could send none).
- **Its health shows in one place only, for now: the maintenance tick's
  log** (`logHeardStream` in `scheduler.go`, fed by `HeardHealth` through
  `MeshMaintenance.HeardHealth`). Each tick logs what was accepted since the
  last one (reports, messages, records, skipped messages) when anything
  was, and a WARNING while the stream's last attempt failed and nothing has
  been accepted for 15 minutes: the reason, the failures, since when. Two
  more warnings cover what leaves no error: reports arrived since the last
  tick and EVERY message in them was skipped for a fault (the relay is
  answered 202 and sees success; messages from retired or `heardForget`
  radios are counted apart, `NotTaken`, and are not a fault), and the
  stream accepted reports earlier in this writer term and none for an hour
  (a relay that is down or was turned off). That last one is said ONCE,
  when the stream goes quiet, and again only after it has accepted a report
  and gone quiet anew: a relay stopped on purpose stays stopped. No
  route, no `/sources` row and no alarm carries any of it; the delivery API
  will publish it. Until then a relay whose reports are all refused is
  visible only there and in the relay's own log.
  **Not covered, on purpose: a relay answered 401.** A wrong or missing
  token is refused before the request belongs to a reporter, so there is
  no stream health to write it on, and a 401 is deliberately silent. If the
  stream accepted reports earlier in the term, the "none for an hour"
  warning catches it; a relay that has had a wrong token since the writer
  term began shows only in the relay's own log ("the Grid did not take the
  report", status 401) and in the Grid's request log.
- The limits both ends must agree on are in `internal/meshheard`, a leaf
  package the relay's forwarder reads too. Change a limit there, never in
  one end. Rules only the Grid can judge (too old, in the future, a single
  record's fields, a retired or forgotten radio) are not shared: they end
  as a skipped message in a 202. `MaxStretch` is a copy of the relay
  library's unexported cap, kept in step by hand. A record's `at` may fall up to a second outside its stretch (the
  relay's rounding) and is moved to the nearer end. A stretch may be 7 days
  long (the relay's cap) and is refused by when it ENDED, against the raw
  retention less a day.
- Storing is idempotent on `(receiver, boot, seq)` and `idx`, and `accepted`
  counts messages staged or already held, so a retried report reads the same.

### Whose repeater a heard packet came through (`heard_origin.go`, 2026-12-10)

The heard rollup splits flood packets by their first repeater
("Where heard packets came in" in `internal/store/AGENTS.md`). The store
asks this package which paths are hops, which node a first hop is, and
whether it is SIERRA's; `heardMaintenance` builds the answer
(`setHeardOriginNamer`) from the stored `meshcore` events, ACTIVE and
EXPIRED.

- **The tick's order, and what may hold what.** First, only if any raw
  heard row is held (`Store.MeshHeardHasRaw`), the namer is built; with
  none held the store's namer is CLEARED, so a Grid nobody reports to
  reads no mesh events here and keeps no namer from an earlier tick. Then
  the `heardForget` purge, unconditionally: a host asked for it, and it
  runs whether or not the namer could be built (built first only so the
  hours it recomputes are classed with this tick's nodes). Then the rollup,
  the check matching and the prune, as before. **The namer can fail and
  nothing waits for it**: if the events cannot be listed the store gets no
  namer, the hours counted this tick keep or lack their origin row as it
  was (published as not classed), and a later tick computes them. Until
  0f5a152's review this returned early instead, and one unreadable stored
  event stopped the purge, the rollup, the checks and the prune on every
  tick (`TestMeshMaintenanceSurvivesAnUnreadableMeshEvent`).
- **A stored event that does not unmarshal is skipped, counted and
  logged** (`Store.EventsBySourceReadable`), and the namer is built from
  the rest. Its key stays a candidate with no role, so it keeps a prefix
  ambiguous, and a hop that names it alone is unknown: the node is there,
  whose it is cannot be said.
- **Naming a hop is rule 1 of relay attribution, through the same code**
  (`meshcore.RelayResolver` wraps `relayIndex` and `resolveByPrefix`;
  `meshcore.PathIsRelayHops` is `RelayHops`' test, so a TRACE is never
  read as hops): a hop of 2+ bytes that exactly one known relay-capable
  node carries. A 1-byte hop is never named. Rule 2 (the neighbour graph)
  is not used: it is the registry's memory, anchored at an MQTT observer,
  and a gateway radio's record has none. So a large `unknown` is expected
  wherever 1-byte paths are common; do not "fix" it with a second resolver.
- **A SIERRA node is one listed, or one a monitor reads now.** Listed:
  its full key is in `grid.meshcore.sierraNodes`. Read now: its event is
  ACTIVE and its `mesh.telemetry.admin.readAt` (or `lastSuccessAt` on a
  reading stored without one) is within 7 days (`heardOriginMonitored`).
  The read time, not `reportedAt`: a repeater a monitor lists and cannot
  reach ages out. A reading carried forward while a monitor is
  silent keeps its old time and ages out; an EXPIRED node is never SIERRA's
  on a reading (it still makes a prefix ambiguous, and a hop that names it
  is "another's"); `readVia` alone is not a reading. Never a name match:
  anyone can name a node "SIERRA ...".
- **It errs both ways; never write that it only understates.** Monitored
  is not owned: a host's own repeater shared with the relay is `viaSierra`
  while it is monitored, and a SIERRA repeater nobody monitors or listed is
  `viaOther`. And an uncatalogued repeater that shares 2 bytes with a known
  one is counted as the known one. A retired node's event is RESOLVED and
  is not in the catalog: its prefix names nobody.

### And a fourth: `mesh.check` (2026-12-10)

`mesh.check` (`internal/pushingest/check.go`) is the relay telling the Grid
that a gateway's radio sent a radio check: id, sending radio, time, packet
hash, channel name, never the text. It stages rows in `mesh_checks`, writes
no event and has no poller; `heardMaintenance` matches each check with the
raw heard rows (`ComputeMeshCheckResults`) between the rollup and the
prune, and a failure there skips the prune as a failed rollup does.

- **Its own stream, not a list on the `mesh.heard` report.** That stream's
  contract is built for a firehose that must never be refused over one
  message and is drained from a queue under back-pressure; four checks a
  day per radio need none of it, and a `checks` list would have meant
  reports with no messages and a second queue inside the forwarder. Same
  reporter and token; the grant is `mesh.check` on the `relay` reporter.
- It follows `mesh.heard` where the relay depends on it: a bad check is
  skipped with a warning, a well-formed report is a 202 even with nothing
  taken, too many checks is a 413, a store failure a 503 with
  `Retry-After`, and storing is idempotent on the check id.
- **Two things are refused, warned about and not counted in `accepted`**:
  an id already held (or given earlier in the report) for another sender or
  hash, and a packet (sender, hash, send time) already held under another
  id. The first used to be counted as accepted while the second check was
  silently lost; the second let a replayed report count every check twice.
- The maintenance tick names, as a warning, every sender none of whose
  checks any radio has recorded (`logUnverifiedCheckSenders`): the only
  sign that the relay's worked-out hash does not match what a firmware
  transmits.
- It uses `WithMeshHeard`'s radios and age limit: nothing is taken from a
  retired or forgotten radio, and a check sent longer ago than the raw
  rows are kept (less a day) is refused, since nothing could match it.
- It touches no health: not the reporter's `/sources` row, not the heard
  stream's. A refused report shows in the request log and the relay's log.
- The contract both ends read is `internal/meshcheck`.
