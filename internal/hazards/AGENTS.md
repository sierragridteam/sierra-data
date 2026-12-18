# Hazard model + condition-layer projection

Originally this package served the unified GeoJSON hazard feed at
`GET /api/v1/hazards/{area}/{layer}.geojson` (plus `/api/v1/situation` and
`/api/v1/scanners`). **That HTTP surface was removed on 2026-07-08** along with
the rest of `/api/v1`. What remains, and what this package is now, is two things:

1. **The shared hazard model** (`geojson.go`, `properties.go`, `severity.go`) —
   RFC 7946 GeoJSON types, the common `Properties` envelope + per-kind blocks,
   and the one severity scale. `internal/gridapi` reuses these to project the
   grid store's events into map layers, so the envelope stays identical to what
   the old feed emitted.
2. **The live condition-layer builder** (`(*Service).BuildLayer`) — the only
   runtime entry point now. `internal/gridapi` calls it for the four
   **condition** layers only: `road_segment`, `chain_control`, `fire_weather`,
   `message_sign` (see `conditionLayers` in `internal/gridapi/maplayers.go`).
   The five **event** layers (wildfire, evacuation, weather_alert, earthquake,
   road_incident) are projected from the grid store by
   `internal/gridapi.ProjectEvents` / the per-kind `project*` helpers — **not
   here**. Two layers are neither: `mesh_link` and `camera` are built by
   `internal/gridapi` itself (`mesh.go`, `cameras.go`) and only borrow this
   package's envelope (`MeshLinkProps`, `CameraProps`). The live event builders and the store-backed path that used to live
   in this package were deleted with the endpoints.

## The model (don't break the envelope)

- `geojson.go` — RFC 7946 types + geometry constructors. **Coordinates are
  `[longitude, latitude]`** (the inverse of the service's internal
  `{latitude, longitude}`); build geometry via `PointGeom` / `LineStringGeom`
  (or `RawGeom` to pass upstream `[lon,lat]` GeoJSON through), which do the swap
  and trim to 5 decimals.
- `properties.go` — the common `Properties` envelope shared by every layer, plus
  a namespaced per-kind block (`incident`, `road`, `chain_control`, `weather`,
  `fire_weather`, `earthquake`, `wildfire`, `evacuation`, `mesh`, `meshLink`,
  `power`, `camera`). The envelope is
  identical across layers — that's the unification; a client renders any card
  from `headline/severity/source`. `gridapi`'s projection builds these same
  structs.
- `severity.go` — the one severity scale (`INFO..EXTREME`, rank 0–4) every source
  maps onto. Editorial response-urgency, not magnitude. Use `setSeverity` so
  `severity_rank` stays in sync. The `SeverityFrom*` / `NormFireName` /
  `NormalizeEvacLevel` wrappers in `severity_export.go` are the exported seam the
  ingest normalizers (`internal/ingest`) use. `SeverityFromLaneClosure` grades
  a CWWP2 closure from its fields alone (no AI). The closure TYPE wins over the
  lane list: "Alternating Lanes" lists every lane it will ever close but closes
  them in turn, so counting lanes would call it a full closure. The work type
  wins over both: a "Winter Closure" (the pass closures, Ebbetts, Sonora,
  Monitor, Tioga) is `INFO`, the road's yearly state, as the Ebbetts gate on
  `chain_control` and `road.beyond[]` already are.

## Fail-loud (still enforced for the condition layers)

`buildLayer` applies the fail-loud rules for the condition layers. On a
source **error** it returns `source_status = UNAVAILABLE` with empty features —
never a fabricated clear state. The load-bearing property is **"an error never
becomes a 0"**: `UNAVAILABLE` means the source genuinely failed (consumer shows
"unknown / check the official source"), distinct from `OK` + 0 features (source
healthy, currently reports nothing). Status resolution:

- fresh cache hit → `OK` (no upstream call)
- builder OK (incl. a clean empty) → `OK`; non-empty results cached for `layerTTL`
- builder returns `partialData(err)` → `STALE`, features kept; a non-empty
  partial is cached for `layerTTL` tagged partial (cache `Source`
  `hazard:<layer>:partial`), so a fresh hit stays `STALE` + its fetch time and
  a degraded upstream is refetched at most once per TTL; the next clean fetch
  overwrites it
- builder hard error **with** a cached value → `STALE`, last-good features served
- builder hard error, nothing cached → `UNAVAILABLE`, empty

Caching uses the shared `internal/cache`; `layerTTL` returns 0 for layers already
cached by their underlying service (no double-caching — `road_segment` is the
example: `ListRoads` is cached by the roads service, so a layer TTL here would be
a second copy of the same data). What `road_segment` reads beyond the roads
service has to keep itself: see `road.chains` below.

**Clean empties ARE cached, except for `evacuation`.** Non-empty successes are
always cached; `cacheEmptyResults` governs the "source healthy, reports nothing"
case:

- The invariant "an error never becomes a 0" is enforced on the **error** path,
  by the `len(stale) > 0` guard in `buildLayer` — an upstream failure can never
  be answered from a cached empty, whatever is stored. **That guard is
  load-bearing; do not simplify it away.** What gets cached is a *success*, not
  an absence of information, and a fresh cached empty is served as `OK` + 0
  ("healthy, currently reports nothing"), never as `STALE` or `OK` after an error.
- Not caching empties cost a full upstream fetch on **every request** for any
  layer that is legitimately empty most of the time. `chain_control` outside snow
  season re-parsed the Caltrans KML on every `/summary` and every
  `chain_control.geojson` — 36-49 ms each, indefinitely, for a 212-byte answer
  that never changed. Caching empties took `chain_control` to ~0.7 ms and
  `/summary` from ~26-40 ms to ~2-4 ms.
- **`evacuation` is deliberately excluded.** Caching an empty means the FIRST
  evacuation order takes up to the TTL to appear, and that is the one transition
  on the service where delay is least acceptable — the layer tolerates 2 minutes
  of staleness once zones exist but keeps "nothing → something" instant. It is
  also not a performance problem (Cal OES answers in ~1 ms), so there is nothing
  to buy and something real to lose. `TestBuildLayer_EvacEmptyIsOK` pins it.

## Served through prefab's HTTP security wrapper

The package no longer registers any handler itself; `gridapi` serves `/api/v1`
(via prefab's gRPC-Gateway) and calls `BuildLayer` in-process. CORS is applied by
prefab's `securityMiddleware` on the mounted handlers from `prefab.yaml`
(`server.security`) — now open (`corsOrigins: ["*"]`, GET-only; see the CORS note
in the root `AGENTS.md`) — do not add manual `SecurityHeaders` calls.

## `chain_control` sources

Caltrans CWWP2 (every checkpoint, explicit `R-0`) MERGED with cc.kml — neither
source overrides the other's controls; see the `cwwp2` section of
`internal/clients/AGENTS.md` for the rules. On a quiet day `OK` + 0 features is
a **confirmed** "no chain controls", not an empty KML taken on faith. Degraded
cases keep features and return `partialData` (→ `STALE`): either source down
(`caltrans.PartialError`), an in-area checkpoint whose status CWWP2 sent as
garbage and cc.kml doesn't explain (`Unrecognized` — dropped from the map, never
shown as a level), or a row with no position. Controls cc.kml reports where
CWWP2 says R-0 are SHOWN and logged ("cc.kml reports chain controls CWWP2 does
not"). Road closures (`Closed`) render as `"<highway> road closed"`, category
`closed`, severity `MINOR` — one notch above a clear checkpoint, below R-1,
(and `/summary`'s roads domain counts it as active). A closure point that
is a gate of a configured seasonal closure (`seasonalClosures[].gates` in
`prefab.yaml`; today the Ebbetts Pass winter closure) is instead `INFO`
with `chainControl.seasonal` and `chainControl.closure`, headline
`"<highway>: <closure name>"`, and so is not active in `/summary`.
`seasonalClosureOf` (`seasonalgate.go`) recognizes one by highway plus
EITHER the pass named in its place text OR its position in the configured
box, because Caltrans renames and moves the gate through the season
(Mount Reba Road, east end of Lake Alpine, Raymond Meadows). Keep both
tests and add each new wording to `TestSeasonalClosureOf`. Sign ids are `cc:<checkpoint index>` for CWWP2 (e.g.
`cc:10-ALP-4-0.65-W-14W`, Bear Valley WB), `cc:<district>-<message id>` for
cc.kml (`cc:10-2515`; message ids repeat across districts), and `cc:<lat>,<lng>`
when either part is missing (`chainControlID`); `source.attribution` names the host.
A sign id is the feature id only for closures and truck/hold levels.

### One feature per stretch (since 2026-11-14)

Caltrans reports chain control per sign: one row per checkpoint and
direction. The layer used to emit a feature per row, so one stretch was seven
features with one headline and `/summary` counted seven. It now emits **one
feature per stretch**: a run of one highway under one level
(`groupChainStretches` in `chainstretch.go`, pure and tested against the
2026-11-13 storm captures; `chainStretchFeature` projects it). The rules, all
of which have a test:

- **Signed** (both signs have a CWWP2 milepost): a sign speaks for its
  direction of travel from where it stands to the next sign facing the same
  way, active or not; the last one covers to the end of the signed route.
  Spans that overlap, or come within `chainTouchMiles` (1.5), are one
  stretch. Order is by **milepost**, the portal's route-wide odometer, never
  by postmile, which restarts at each county line.
- **The R-0 sign facing the other way at the edge is the exit sign**, not a
  gap (Poison Springs WB R-0 beside Poison Springs EB R-2). A gap is road no
  direction's signs put under the requirement.
- **Gates are not signs.** A pass-closure gate (`ChainControlData.Gate`) reads
  R-0 or "ROAD CLOSED" a metre from a chain sign reading R-2. It is left out
  of the walk, so it can neither end a span nor split a stretch.
- **Levels are separate stretches**, even end to end (Hwy 88: R2, then R1 at
  Pickett's Junction). Snow tires get a driver through one and not the other.
- **Inferred** (either sign has no milepost: all of cc.kml, so Districts 3
  and 9, and everything when CWWP2 is down): cc.kml lists active signs only,
  so nothing reports where a stretch ends. Signs within `chainJoinMeters`
  (15 km) are one stretch and the feature carries `chainControl.inferred`.
  The number is a judgment; see its comment before changing it.
- **Nothing is dropped.** Every sign handed in is in exactly one stretch
  (`TestChainControlLayer_StormDropsNoSign`). One that can't be joined (no
  highway, no neighbour) is a stretch of one.
- **Truck and hold levels (MAX, MIN, TS, HT, TTA) and closures are not
  stretch members.** They stay one Point each, as before. cc.kml gives the
  truck levels no level we parse and no end, and a "hold all traffic" folded
  into an R2 stretch would be buried.

The feature: id `cc:<route>:<level>` (`cc:hwy4:r2`; a second stretch of the
same route and level is `:2`, numbered from the west or south over
everything Caltrans reported, so the id means the same stretch in every
area), a **Point at the low end**, headline "Hwy 4 chains required, Poison
Springs to Mount Reba Road (R2)", `effective` the earliest sign, and every
sign in `chainControl.signs`. A stretch is on the map of every area it has a
sign in, whole. Keep the geometry a Point: straight lines between
checkpoints are not the road, and consumers that take only Points from this
layer would show no chain controls at all for anything else.

## `road_segment`: the chain requirements on a road (`road.chains`)

A road under a chain requirement is OPEN, and that is decided: chains never
change a road's `status` or `severity`, nor the map feature's headline. (The
stored road EVENT says them beside its status: `roadSegment.chains`, the
headline "open, chains required (R2)", category `chains`. It reads them with
`Service.RoadChainsOn`, the function this layer writes `road.chains` with,
so the two cannot place a stretch differently; see "Monitored roads as
events" in `internal/ingest/AGENTS.md`.) Since 2026-11-19 each
`road_segment` feature says which chain-control stretches lie on it, so no
client has to match stretches to roads itself (`roadchains.go`; the website,
matching on a road id the stretches never carried, printed "Chains: None"
through an R2 storm).

- **The entry is the stretch's own.** `RoadChainProps` is read off
  `chainStretchFeature` for a stretch grouped and numbered over everything
  Caltrans reported (`newRoadChainRead`, the grouping the layer and
  `ChainRequirements` use), so `eventId` is that stretch's id in every area
  and `from`/`to`/`since`/`inferred`/`headline` cannot differ from the
  `chain_control` feature of the same read. `from` and `to` are the whole
  stretch's ends, not clipped to the road. R1, R2 and R3 only: gates and
  truck or hold levels are not stretches. Sorted by level descending, then id.
- **Absent is not empty** (`RoadProps.Chains` is a pointer to a slice).
  Absent: not known. `[]`: Caltrans reports no chain requirement on this
  road. It is absent when the registry read failed; when it came from one
  source only (`caltrans.PartialError`, either way round); when a sign on the
  road's highway, or one with no readable highway, has an unreadable status
  or no position (the layer's `STALE` cases, scoped by highway where the
  layer scopes by area); when a requirement with no readable highway stands
  on the road's path; when the road's name gives no highway number; and when
  the road has only the two-point fallback line, on which nothing can be
  placed. Never write an empty list on any of those paths.
- **Which stretch is on which road** (`chainStretchOnRoad`, pure, tested on
  the 2026-11-13 captures and the configured roads). Same highway by
  `highwayKey` (Hwy 4 is never Hwy 49). A sign is on the road within
  `roadChainMaxOffsetMeters` (250) of the road's path; a stretch with a sign
  on the road is on it. A stretch with no sign on the road is on it when its
  signs stand past both ends (off the path, each nearer one end). Nothing
  else attaches. The 250 m is a judgment: against the routes Google returned
  on 2026-11-19 every checkpoint on a configured road sat within 30 m of its
  path. **A stretch that only reaches a road's end is not on it**
  (`roadChainMinReachKm`, 1 km): when the rest of the stretch lies past one
  end, it must cover at least that much of the road from that end. On
  2026-11-18 Hwy 4 was under R2 from Blue Lake Springs up, and Blue Lake
  Springs westbound stands 170 m short of where Murphys to Arnold ends and
  Arnold to Bear Valley begins; the stretch is the upper road's alone.
  **Known edge:** a stretch of one sign within 250 m of such a junction is
  on both roads. **Known
  limits:** the last sign in a direction covers road past it that no sign
  marks, so a lone westbound sign above a road is not on that road by this
  rule; and "nearer one end" is a straight line, not a milepost.
- **Cost: one registry read per 5 minutes per process, not per request.**
  `road_segment` has no layer TTL, so `roadChainRegistry` keeps its read for
  `layerTTL(chain_control)`, and a failed read for `roadChainRetry` (1
  minute), bounded by `roadChainReadTimeout` (10 s). The `chain_control`
  layer's cache cannot be borrowed: it is one area's features, and a road
  needs the whole registry and which signs were unreadable. This is a third
  reader of Caltrans beside the layer and `ChainRequirements`; the three
  agree per read and can differ by a TTL. A failed read is never answered
  from an older good one.
- The repository holds no route polyline for the configured roads (Google's
  are not ours to commit), so the tests build each road's path from the
  capture's checkpoints (`roadCheckpoints`).

## `message_sign` — context, never a hazard

What each Caltrans changeable message sign inside the area is showing, from
the CWWP2 `cms` feed (`messagesign.go`; the parser's rules are in the `cwwp2`
section of `internal/clients/AGENTS.md`). Wired by `UseMessageSigns` from
`roads.caltransFeeds.cwwp2.messageSignDistricts`. Without districts the layer
is `UNAVAILABLE`, since it has no other source.

**Every feature is `INFO` and `/summary` does not read the layer.** Keep it
that way until a storm capture shows how real messages look. On 2026-10-01, 82
of District 10's 107 signs showed one statewide safety campaign, and the
campaign rotates, so filtering by a fixed list would go stale and ranking by
text would let boilerplate move the summary. A "CHAINS REQUIRED" sign stays
`INFO` too: `chain_control` carries the requirement, and two layers ranking
the same fact would double-count it. `TestSummary_IgnoresMessageSigns`
(gridapi) pins the summary half.

- `category` is `message` | `blank` | `unknown`. A sign the portal can't read
  (out of service, `Not Reported`) is LISTED as `unknown` and does not degrade
  the layer: the layer still knows every sign in the area and says which one
  it can't read. That differs from `chain_control`, where an unreadable status
  could hide a requirement.
- A fetch failure in any configured district is a hard error (all or nothing,
  like `chain_control`). A sign with no position degrades to `STALE`.
- Ids are `cms:<district>:<index>`, falling back to the sign's position when
  the index isn't unique in its district's file (D12 numbers every sign `1`).
- Scoped by `area.Bounds` like the other condition layers, so `ebbetts-pass`
  gets the six D10 signs in its fetch rectangle. Only two of them (Hwy 108 at
  Soulsbyville, Hwy 4 west of Murphys) are inside the hand-drawn area polygon.
  The Hwy 88 signs (Pine Grove, Dew Drop and its "Virtual CMS" twin) and
  `43 - EB 120 W/O YOSEMITE` are outside it.

## Changing a condition layer

1. If it needs a new per-kind block, add it in `properties.go` and the severity
   mapping in `severity.go` (cover every enum value; use `setSeverity`).
2. Write/adjust the `builder` method `func (s *Service) <layer>(ctx, area)
   ([]Feature, error)` and its `layerRegistry()` entry (the single source of
   truth for the dispatch map). Give it a `layerTTL` if it hits a new upstream.
   **Scope to the area** — `area.Bounds.Contains` for geocoded sources,
   `zonesMatch(area.Zones, …)` for zone-based data — or a second configured area
   inherits the first's data.
3. **Event layers do not live here.** A new event-shaped source is a normalizer
   in `internal/ingest` + a projection case in `internal/gridapi` (see those
   packages' guides), not a builder in this package.
