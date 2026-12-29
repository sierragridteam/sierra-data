# The Grid — Development Guidelines

The Grid is the S.I.E.R.R.A data service (primary domain `data.sierragridteam.org`;
`info.ersn.net`, the former name, no longer resolves; ersn.net is a consuming site). The Go module
path and GitHub repo are `github.com/sierragridteam/sierra-data` (renamed 2026-07-06 from
`github.com/dpup/info.ersn.net/server`).

These notes live in `AGENTS.md` files (this one and one per subsystem:
`internal/{clients,hazards,ingest,mcp,services,store}/`). Each sits beside a
one-line `CLAUDE.md` containing `@AGENTS.md`, so Claude Code loads the same text.
Edit the `AGENTS.md`; leave the `CLAUDE.md` stubs alone.

Last updated: 2026-07-06

## Commits

- Don't add `Co-Authored-By:` trailers naming an agent or model, or any other AI attribution (such as a "Generated with" footer), to commit messages or pull request descriptions. `.claude/settings.json` turns off Claude Code's default commit trailer; follow the same rule with any other tool.

## Active Technologies

**Language/Version**: Go 1.27.3 (`go.mod` and the Docker builder use Go 1.27.3)
**Primary Dependencies**: gRPC, gRPC Gateway, Prefab framework (github.com/dpup/prefab), Protocol Buffers  
**Storage**: PostgreSQL 18 (pgx v5, pure Go) is the grid event store's system of record — events, revision history, the place directory, and source health — at `grid.database.url` (`PF__GRID__DATABASE__URL`). Locally it runs in Docker (`make db-up`; `make test`/`make run` use it). The mesh relay keeps its own store: a SQLite file (`meshRelay.dbPath`, the default) or a DynamoDB table (`meshRelay.store: dynamodb`, the hosted relay). The SQLite-on-EFS Grid store that ran until 2026-11-13 is archived at the git tag `legacy-efs-archived`. In-memory TTL caches remain on the read path for the roads/weather/hazards services.  
**Testing**: Go testing framework with testify, contract tests for gRPC services  
**Target Platform**: Linux/macOS server, containerizable

## Project Structure
```
/
├── api/v1/                     # Protocol Buffer definitions (grpc-gateway services)
│   ├── roads.proto            # gRPC service for road conditions
│   ├── weather.proto          # gRPC service for weather data
│   └── common.proto           # Shared proto definitions
├── api/grid/v1/                # grid.v1 messages (Event/Place/...) + the GridService /api/v1 surface
├── bin/                        # Compiled binaries
├── cmd/                       # CLI applications
│   ├── server/                # Main API server (main.go, site.go, gridadapter.go; landing/ = the / page)
│   ├── mesh-relay/            # SIERRA Mesh Relay — a SEPARATE service (see below)
│   ├── test-google/           # Google Routes API testing tool
│   ├── test-caltrans/         # Caltrans data testing tool
│   ├── test-weather/          # Weather API testing tool
│   ├── test-pge/              # PG&E outage/PSPS testing tool (+ freshness probe)
│   └── test-mesh-relay/       # Mesh relay E2E tool (+ manual bridge/client modes)
├── internal/                  # Private application code
│   ├── services/              # gRPC service implementations
│   ├── clients/               # External API clients
│   ├── cache/                 # In-memory caching with TTL
│   ├── config/                # Configuration management
│   ├── hazards/               # /api/v1 unified GeoJSON hazard layers
│   ├── store/                 # PostgreSQL grid event store (events, revisions, places, sources)
│   ├── storetest/             # Per-test PostgreSQL databases (TEST_DATABASE_URL)
│   ├── ingest/                # Poller scheduler + per-source normalizers → the store
│   ├── pushingest/            # Authenticated push ingest (POST /api/v1/ingest/{stream})
│   ├── gridapi/               # /api/v1 GridService impl (gRPC) + hand-built GeoJSON
│   ├── mcp/                   # /mcp: MCP tools for LLM clients, each a view of /api/v1
│   ├── places/                # Grid place directory seeder (areas/counties/towns/corridors)
│   └── lib/                   # Shared libraries (incl. lib/geojson: geometry + PIP)
├── data/places/               # Checked-in Census county polygons (counties.geojson)
├── tests/                     # Test files and test data
├── docs/design/               # design docs & specs for work that has shipped (historical record)
├── docs/solutions/            # documented solutions to past problems (bugs, best practices, patterns), by category with YAML frontmatter (module, tags, problem_type)
├── CONCEPTS.md                # shared domain vocabulary (entities, named processes, status concepts)
├── changelog.go               # embeds CHANGELOG.md (package sierradata) for /changelog
└── Makefile                   # Build automation
```

The Grid's database is PostgreSQL (locally the Docker container from
`docker-compose.test.yml`); `data/` is git-ignored except `data/places/`, and
holds the relay's local `relay.db`.

**Landing page.** `data.sierragridteam.org/` is one hand-written page for API
consumers, not an app: `cmd/server/landing/index.html`, `style.css` and
`llms.txt`, embedded by `cmd/server/site.go` (`siteHandler`, mounted at `/`),
which also renders `CHANGELOG.md` at `/changelog` with goldmark (GFM; raw HTML
is dropped). There is no build step and no Node: edit the file, `go build`,
reload. Keep it small and honest — monospace, the brand's ink-strong, cream,
green and brass, no external requests, no JavaScript beyond the optional copy
button — and keep `index.html`, `llms.txt` and the OpenAPI description saying
the same things. `cmd/server/site_test.go` pins the routes. The MCP setup
page (`landing/mcp.html`: adding the server to Claude, ChatGPT and Gemini) is
served at `/mcp` itself, only to a GET that asks for `text/html` and not for
an event stream (`mcpRoute` in `site.go`); every other request reaches the MCP
handler unchanged, so do not loosen that rule to `*/*`. The page lists the
MCP tools; `internal/mcp/AGENTS.md` names every place that does. Its steps quote each
vendor's menus and go stale: re-check them against the linked help pages when
touching the page. The data explorer
that used to live here (an Astro site under `web/`) was removed on 2026-11-12;
browsing the data is the separate sierra-grid project at
grid.sierragridteam.org. A fuller docs site is planned; until then the OpenAPI
spec is the reference.

## Commands

Whenever possible you MUST use a command provided by the makefile. If you need additional functionality
discuss with the operator improvements to the makefile commands.

**Toolchain note**: The sandbox does not ship Go or protoc preinstalled. To build
or run tests you need Go 1.27.3+ on `PATH`; nothing here needs Node.
`make proto` additionally requires
`protoc` plus the plugins `protoc-gen-go`, `protoc-gen-go-grpc`,
`protoc-gen-grpc-gateway`, and `protoc-gen-openapiv2` — installed at pinned
versions by `make proto-tools` (a prerequisite of `make proto`; versions are
declared as vars in the `Makefile`, aligned to `go.mod`). Proto generation is
deterministic — regenerating unchanged protos produces no diff. `make proto`
generates both `api/v1` (the older grpc-gateway services) and `api/grid/v1`, which
now carries the `grid.v1` messages **and** the `GridService` (gateway + openapi) —
the proto-defined `/api/v1` data surface. Generated `*.pb.go` (incl.
`*_grpc.pb.go`, `*.pb.gw.go`, `*.swagger.json`) are committed. The grid store uses pgx (pure Go)
and the relay `modernc.org/sqlite`, so the `CGO_ENABLED=0` cross-compile in the
Dockerfile still works — do not introduce a cgo database driver. `make test`
and `make run` need Docker for the PostgreSQL container (`make db-up`); plain
`go test ./...` skips store-backed tests with a `SKIP: TEST_DATABASE_URL unset`
line.

### Build & Development
```bash
# Generate protobuf code
make proto

# Build all binaries
make build

# Build specific components
make server
make tools

# Run server in foreground
make run

# Run server in background for testing
make run-bg

# Stop background server
make stop

# Clean build artifacts
make clean
```

**IMPORTANT**: Always use `make run-bg` to start the server in background, not manual `./bin/server &` commands. The Makefile handles proper process management.

**Server management inside the container**: the Moat sandbox has **no `pkill`
and no working `ps`** for finding these processes, so `make stop` (and `make
run-bg`, which stops any existing server first) is the only reliable lifecycle
path — prefer it over ad-hoc kills. When you must kill a server by hand:

- Find PIDs by scanning `/proc` for the command line, not `ps`/`pgrep`:
  ```bash
  for d in /proc/[0-9]*; do tr '\0' ' ' < "$d/cmdline" 2>/dev/null \
    | grep -q './bin/server' && echo "${d#/proc/}"; done
  ```
  then `kill -9 <pid>` (a bash builtin — available even though `pkill` isn't).
- Do **not** rely on `pkill -f`: it is absent, and even where present it matches
  argv, so an env-var prefix like `PF__SERVER__PORT=8188 ./bin/server` is **not**
  matchable that way (the process argv is just `./bin/server`). Killing by a
  port set via env therefore fails silently and leaks servers that keep the port
  bound — the next launch then hits "address already in use" and you unknowingly
  test the stale binary.
- Port `8181` may be served by an instance **outside** the sandbox (forwarded
  in) that this container cannot see or kill. To verify a local build, run it on
  a different port (`PF__SERVER__PORT=<port> make run-bg`) rather than fighting
  8181, and confirm you bound it by checking the "Listening for traffic" log
  line. Only one process at a time writes a database (the writer lease): a
  second server against the same `PF__GRID__DATABASE__URL` starts as a
  reader and takes over writing when the first stops, so two servers on one
  database are a blue/green pair, not two independent dev servers. Give an
  independent instance its own database (`CREATE DATABASE ... TEMPLATE
  template0 LC_COLLATE 'C' LC_CTYPE 'C'` in the container, and its URL).

### Testing
```bash
# Run all tests
make test

# Test external API clients
./bin/test-google
./bin/test-caltrans  
./bin/test-weather
./bin/test-pge
```

### API Testing
```bash
# Test live endpoints (local dev defaults to port 8181)
curl http://localhost:8181/api/v1/events
curl http://localhost:8181/api/v1/conditions

# Format JSON responses
curl -s http://localhost:8181/api/v1/events?layer=road_incident | jq .
```

## Code Style

**Go Conventions**:
- Follow standard Go formatting: `go fmt`, `go vet`
- Use structured logging via Prefab framework
- gRPC-first design with Protocol Buffers
- Environment variables for sensitive configuration
- Graceful error handling with proper context

**API Design**:
- REST endpoints via gRPC Gateway
- **One write endpoint, and only one**: `POST /api/v1/ingest/{stream}`
  (`internal/pushingest`) — the sole authenticated route (bearer token per
  reporter, hash-only in config). Streams today: `mesh.repeater` (operator
  repeater telemetry), `mesh.packet` (forwarded adverts), `burn.line` (county
  burn-day readings), `mesh.heard` (what the relay's gateway radios
  received) and `mesh.check` (the radio checks those radios sent). None
  writes events: mesh buffers in memory, burn and heard stage
  store rows, and the ingest scheduler remains the only writer of events. It stays browser-unreachable
  cross-origin because `corsAllowMethods: [GET]` denies the POST preflight.
  Do not add POST to that list.
- **CORS is open**: `corsOrigins: ["*"]` in `prefab.yaml` emits a literal
  `Access-Control-Allow-Origin: *` for every origin (prefab >= v0.6.1's wildcard
  sentinel). Safe here because the API is public, read-only, and keyless — a
  cross-origin page gets only what `curl` already gets. Two invariants keep it
  safe and MUST hold: `corsAllowMethods: [GET]` (this, not the origin list, is
  what keeps the `/mcp` POST surface browser-unreachable cross-origin — POST
  preflights are denied) and `corsAllowCredentials: false` (required with `*`;
  prefab refuses to start on `*` + credentials). Never reflect an origin *with*
  credentials — that's the CORS hole this deliberately avoids.
  A cross-origin script sees only what the two header lists grant:
  `corsAllowHeaders` includes `if-none-match` (the preflight a script's
  conditional GET triggers) and `corsExposeHeaders` is `ETag`, `Retry-After`
  (a browser hides every other non-safelisted response header from the page).
  They work as a pair, and a response header a page should read must be added
  to the second; `TestConditionalGetFromAnotherOrigin` (`cmd/server`) pins
  both on every kind of route, including the 304.
- Consistent JSON response format
- No authentication required
- Cache-friendly with appropriate TTLs

**Errors a client reads (prefab >= v0.7.0).** prefab decides what a client learns from an
error: the message of a client-facing code (`InvalidArgument`, `NotFound`, ...) is sent as
written, and anything with a server-fault code (`Unavailable`, `DeadlineExceeded`,
`Internal`, `Unknown`) or no code at all is answered with a generic message
(`service unavailable`, `internal error`), its own text kept for the log. So
`status.Error(codes.Unavailable, "... retry shortly")` compiles, looks right, and never
reaches the caller. When such a message tells the caller what to do, return
`httperr.Presentable(code, msg)` (`internal/lib/httperr`); a test there fails on a
`status.Error`, `status.Errorf` or prefab `errors.NewC` call that names a server-fault code
(it cannot see a code in a variable, a plain Go error, or a dependency such as the relay
library, which follows the same rule in its own repository). Never pass it another error's text.

## Deploys, and the archived legacy branch

`main` is the only line. It runs on PostgreSQL in the Grid AWS account,
where it has served `data.sierragridteam.org` since the 2026-11-13 cutover.

**main deploys through GitHub Actions**, never from a laptop's AWS
credentials: CI passing on a push to `main` starts the Deploy workflow
(`.github/workflows/deploy.yml`), which runs in the GitHub Environment
`production` (a required reviewer can be set on it; none is at the moment),
pushes the Grid and relay images to ECR through OIDC, registers a
task-definition revision per family with only the image changed (the
infrastructure code owns the rest) and updates the ECS services (the Grid
blue/green with a bake and automatic rollback; the relay rolling, old task
first). `make deploy` runs it by hand for HEAD (the guards in
`scripts/deploy.py`, `branch_drift`: on `main`, pushed and equal to origin,
clean tree, CI green) or `REF=<tag or commit on main>` to redeploy an
earlier release. Images are tagged with the full commit and the git tag, so
what runs is always a commit anyone can find. Flow, variables and rollback:
`docs/deploy-handoff.md`. Runbooks for Sierra's own hosting live in the
private workspace, not in this repository.

The SQLite-on-EFS stack that ran in the old AWS account until the cutover
is **archived** in git history: the tag `legacy-efs-final` marks where the
lines parted, `legacy-efs-archived` its last commit (its coordinator deploy
client, `make ecs-deploy`, lived only there). The branch is gone; nothing
deploys from the tags, and a change belongs on `main`.

The importer that moved the data (`gridctl` with `internal/sqliteimport` and
its legacy fixture) was removed on 2026-11-13 once the move was accepted; it
lives in git history up to the commit that removed it. The Grid links no
SQLite. `make apidiff LEGACY=<url> NEW=<url>`
(`scripts/apidiff.py`, stdlib Python) compares two servers endpoint by
endpoint, which is how the two stacks were proved equal before the cutover.

## Development Workflow

For new features, follow this structured approach:

1. **Plan**: Understand requirements and design approach
2. **Implement**: Write tests first, then implementation
3. **Test**: Validate with unit tests and integration tests
4. **Document**: Update relevant documentation

**Development Principles**:
- **Test-Driven Development**: Write failing tests before implementation
- **Library-First**: Build standalone, testable libraries
- **CLI Testing Tools**: Each external API gets a dedicated test tool
- **Integration Focus**: Validate external API contracts

## Environment Setup

**Required Environment Variables**:
```bash
# API Keys (required for production)
export PF__GOOGLE_ROUTES__API_KEY="your-google-routes-api-key"
export PF__OPENWEATHER__API_KEY="your-openweather-api-key"
# AI enhancement has no key: it uses AWS credentials (AWS_PROFILE, or the task
# role when hosted). Without any, set the model empty to turn it off:
# export PF__AI__MODEL=""

# Optional Configuration (local dev defaults to 8181 via prefab.yaml)
export PORT=8181

# Grid event store: a PostgreSQL URL (required; prefab.yaml leaves it empty).
# Production injects it from a secret; make run / run-bg default it to the
# Docker database (make db-url). Pool and lock: PF__GRID__DATABASE__MAX_CONNS,
# __MIN_CONNS, __LOCK_TIMEOUT. Writer role: PF__GRID__WRITER__ENABLED (false =
# reader only), __ADVERTISE_ADDR (docs/deploy-handoff.md). The database must use C collation (see
# internal/store/migrations/0001_baseline.sql). The SQLite-era
# PF__GRID__DB_PATH / JOURNAL_MODE / CACHE_SIZE_MB / LOCK_TIMEOUT are gone and
# now stop the server (ValidateEnvOverrides).
export PF__GRID__DATABASE__URL="postgres://user:password@host:5432/grid?sslmode=verify-full"

# Push-ingest credentials are NOT env vars: a reporter's token hash lives in
# prefab.yaml (grid.ingest.reporters[].tokenSha256) and the token itself only on
# the operator's machine. Mint with `make ingest-token`.
```

**Env-var naming — a camelCase config key needs an underscore.** prefab maps
`PF__A__B_C` → `a.bC`, so `grid.database.maxConns` is
**`PF__GRID__DATABASE__MAX_CONNS`**; `PF__GRID__DATABASE__MAXCONNS` maps to
`grid.database.maxconns` and matches nothing. This is **enforced,
not just documented**: `config.ValidateEnvOverrides` (called from `LoadConfig`)
reflects over `Config` and refuses to start on a `PF__` override in our
namespaces that resolves to no real key, naming the variable you meant. You don't
need to remember the rule or register new keys — just read the error.

**Push-ingest credentials (a public repo holds only hashes)**: a reporter
authenticates with a bearer token whose **SHA-256 hash alone** lives in
`prefab.yaml` (`grid.ingest.reporters[].tokenSha256`). A hash of a 256-bit random
token cannot be replayed or reversed, so committing it is safe and adding a
reporter stays an ordinary PR — while the token itself exists only on the
operator's machine. `make ingest-token REPORTER=<id> NAME="..."` mints one and
writes the config entry (re-run with an existing id to ROTATE that reporter's
token in place, keeping its other settings); bare `make ingest-token` just prints
a pair. Never put the token in config, env, or a commit; a bad/typo'd hash is
FATAL at startup by design (a skipped reporter would silently never
authenticate). A reporter whose token the deploy generates (today: `relay`)
is marked `tokenSuppliedAtDeploy: true` with no committed hash; its hash comes
from `PF__GRID__INGEST__REPORTER_TOKEN_SHA256__<ID>`. Without that variable it
stays listed but nothing authenticates as it, so a local server still starts
(with a warning).

**Configuration Files**:
- `prefab.yaml` - Application configuration (API refresh intervals, route
  definitions, and the `grid` section: `database` (url, pool, lock timeout), per-source poll intervals +
  disappearance policy, NWS-alert enhancement budget, and `grid.wildfire` —
  the fire layer's own, deliberately **wider** geography: `marginDegrees`
  grows the `hazards.areas` union for fire ingest, `placeBufferMeters` lets an
  approaching fire attach to an area/town it has not reached yet. Fire is the
  only layer with its own geography; see `internal/ingest/AGENTS.md`.) Also
  `grid.power.outageStaleAfter` — the PG&E freeze detector, not a fetch timeout;
  see the PG&E notes below. And `grid.burn` — the tracked `counties`, the
  recorded `lines` (id, phone, the counties each speaks for, and whether we dial
  it) plus `burnDayStaleAfter`, the equivalent freeze detector for a pushed
  burn-line reading. And the recorded-state flags, each of which turns a
  layer's events on (`grid.sourceHealth.enabled`, `grid.chainControl.record`,
  `grid.roadSegments.record`, `grid.weather.record`); off, the layer's events
  are expired and its source row hidden at the next start.
  `grid.weather.record` (on since 2026-11-21) also starts the weather sampler
  (`weather_samples`); see "Weather locations as events" in
  `internal/ingest/AGENTS.md`.
- Environment variables override config file values for secrets
- Use the parent workspace `.envrc` for local development (loaded by direnv; keep secrets outside the repository)

## External API Integration

**Google Routes API**:
- Rate limit: 3,000 QPM (queries per minute)
- Requires field mask for optimal performance
- Coordinate-based POST requests to `/directions/v2:computeRoutes`
- **Billing/SKU**: the request uses `routingPreference: TRAFFIC_AWARE_OPTIMAL`
  (Compute Routes **Pro** SKU, 5,000 free/month). Do NOT add
  `extraComputations: TRAFFIC_ON_POLYLINE` or request
  `routes.travelAdvisory.speedReadingIntervals` — those bump it to the
  **Enterprise** SKU (only 1,000 free/month) and that per-segment speed data is
  not exposed by the API. A 45m per-road cache keeps total calls under 5k/month.

**OpenWeatherMap API**:
- Rate limit: 60 calls/minute (free tier)
- Current weather: `/data/2.5/weather` — the ONLY endpoint the server uses.
  One call per location per `weather.refreshInterval` (15m), request-driven:
  7 locations ≈ 672 calls/day worst case. The weather sample archive
  (`grid.weather.record`) stores those same reads and adds no calls.
- **Do NOT use `/data/3.0/onecall`** (One Call 3.0): it has a separate 1,000
  calls/day free cap that per-location alert fetching blew through (2026-07).
  For US locations its alerts are relabeled NWS data — alerts come from NWS
  directly instead (each `weather.locations` entry carries a `zone`). The
  client method survives only for the `test-weather` diagnostic CLI.

**Caltrans KML Feeds**:
- Chain control status, lane closures, CHP incidents
- XML parsing with geographic filtering
- Refresh intervals: 5-15 minutes based on data type
- NOTE: As of 2026 these feeds use a new `iw-*` HTML layout with blank `<name>`
  elements and Pacific-time stamps. See `internal/clients/AGENTS.md` before
  touching KML parsing.

**Caltrans CWWP2 portal** (`cwwp2.dot.ca.gov`, JSON per district):
- Chain-control levels (merged with `cc.kml`) and **the `road_incident` layer's
  lane closures** (`roads.caltransFeeds.cwwp2.laneClosureDistricts: [3, 10]`,
  replacing `lcs2way.kml` there). One event per work window, SCHEDULED until the
  crew radios it set up; deterministic text and severity, no AI. Undocumented
  (the docs page answers 403), hand-templated JSON, no gzip.
- See the CWWP2 section of `internal/clients/AGENTS.md` and "Lane closures" in
  `internal/ingest/AGENTS.md`. Probe live with `./bin/test-caltrans -feed=cwwp2`.

**National Weather Service** (`api.weather.gov`):
- Authoritative zone alerts (watches/warnings) and fire-weather products
- No API key; requires a descriptive `User-Agent` (`weather.nws.userAgent`)
- Zones for the service area (NWS Sacramento/STO, elevation-banded, cover both
  Calaveras & Tuolumne): CAZ137 (1000–3000 ft), CAZ138 (3000–5000 ft), CAZ139
  (above 5000 ft). Always verify a zone with `api.weather.gov/points/{lat},{lng}`
  — do NOT guess codes (the old CAZ064/065/258/259 were wrong; CAZ065 is a SoCal
  zone that leaked out-of-area alerts).
- Powers `/weather/alerts` zone alerts and the `fire_weather` classification

**MeshCore MQTT bridges** (mesh-node presence, `MESH` layer — renamed from
`NETWORK` 2026-07-25; the enum number 13 is unchanged and `?layer=network`
survives as a legacy alias):
- MeshCore has **no native MQTT and no official broker/topic spec** — we
  subscribe to community bridges (`grid.meshcore.brokers`, several for
  resilience). **Live** (`grid.meshcore.enabled: true`) against
  `wss://mqtt.gomesh.dev:443/mqtt`; the subscriber credential is injected as
  `PF__GRID__MESHCORE__USERNAME`/`PASSWORD`, never committed.
- The map-ecosystem bridges publish a JSON envelope per packet to
  `meshcore/{IATA}/{PUBLIC_KEY}/packets` with `packet_type`, `SNR`, `RSSI`,
  `path`, and a hex `raw` payload. We ingest **only ADVERT packets
  (`packet_type` 4)** — unencrypted, carrying pubkey/role/location/name — and
  decode `raw` in `internal/clients/meshcore` (std-lib crypto; no heavy dep).
- **`mqtt.bayme.sh` is Bay Area Mesh's Meshtastic broker — a different protocol,
  not usable here.** MeshCore brokers: `mqtt.gomesh.dev` (ours; operator
  "gomesh.dev" — it was mislabeled "LetsMesh" until 2026-10-09),
  `mqtt.meshmapper.net`, LetsMesh US/EU, `mqttmc01.bostonme.sh` (all WSS+TLS on
  :443).
- **Auth: subscribing is operator-gated, not self-serve.** These brokers split
  auth (michaelhart/meshcore-mqtt-broker model): *publishing* is self-sovereign
  (username `v1_{PUBKEY}` + a self-signed Ed25519 JWT password, no allowlist),
  but *subscribing* — what we do — needs a **separate operator-issued
  `username:password`** account (`SUBSCRIBER_N=user:pass:role`). So a device key
  alone can't read the feed; request a subscriber credential (meshmapper: a
  Region Onboarding form → creds via Discord). Our client already supports this —
  the operator drops the issued user/pass into `grid.meshcore.brokers[]`; the
  device-key JWT path is not needed for a read-only subscriber. Before trusting a
  bridge, confirm the `raw` framing against a live capture, then flip
  `requireValidSignature` on. For local testing, self-host a broker + a publishing
  observer (Cisien/meshcoretomqtt) rather than waiting on access.
- Architecture: a long-lived subscriber (`meshcore.Registry`) buffers node state;
  **Liveness is read liberally** (people compare us with CoreScope): relay
  credit, including a direct-routed packet's remaining route, revives an
  EXPIRED node from its stored identity for `relayPresence`.
  **An operator monitor (`mesh.repeater`, e.g. alanpi) is additional data,
  never canonical**: it decorates mesh-established nodes, never creates or
  renames one, never pauses the sweep, and its last readings ride forward
  while it is silent (see "A monitor is additional data" in
  `internal/ingest/AGENTS.md`).
  `ingest.NetworkNormalizer` serves a snapshot on each scheduler tick (a push
  source wrapped as a poller). Lifecycle is `disappearance: expire` (no goodbye
  packet). **A configured broker that is not delivering fails the `meshcore`
  source** (`PerSource`: no sweep, STALE/UNAVAILABLE on `/sources`), even while
  a monitor is live, and with nothing else live `Poll` hard-errors. "Delivering"
  = a session that is really open (paho `IsConnectionOpen`, NOT `IsConnected`,
  which is true while reconnecting) and carried a message within
  `grid.meshcore.silenceAfter` (15m). That gap hid a six-day outage in
  2026-10; see "A deaf broker" in `internal/ingest/AGENTS.md`. The MQTT client
  id gets a random per-process suffix so two of our processes never share a
  broker session.
- **A node taken out of service goes in `grid.meshcore.retired`** (full key,
  in `prefab.yaml`): its event is RESOLVED with its history kept, and no
  advert, relay credit or monitor report brings it back until the entry is
  removed. Do not delete rows to remove a node; see "Retired nodes" in
  `internal/ingest/AGENTS.md`.
- **Cross-check the feed with CoreScope** (`corescope.stonekitty.net`, open
  source: Kpa-clawbot/CoreScope): a keyless analyzer subscribed to the same
  gomesh broker. `/api/nodes?limit=5000` is every node with `last_heard` (ANY
  packet, not just adverts), `last_relayed` and `relay_count_24h`, the list to
  diff against ours; `/api/nodes/{pubkey}` lists a node's recent adverts with
  every receiving observer and path; `/api/packets?limit=N` is recent packets
  with `route_type` (0/1 flood, 2/3 direct), `path_json` and `observer_name`;
  `/api/observers`, `/api/mqtt/status`. If it sees activity our store does not,
  the problem is ours. Each mesh event's `canonicalUrl` is the node's CoreScope
  page (`grid.meshcore.nodeUrl`). Both sides count direct-route hops, but
  CoreScope also resolves 1-byte hops more freely than we do, so it still reads
  fresher for nodes that relay only as 1-byte hops.
- **Sniff the broker yourself** with `./bin/test-meshcore` (env-configured, see
  its header): `MC_TOPICS='meshcore/<IATA>/#'` narrows to one observer region,
  `MC_OUT` captures JSONL, and its own client id never collides with the
  server's session. The subscriber credentials are in the operator's hands,
  never in the repo.
- **Don't diagnose from the first ~10 minutes after a deploy.** The old task
  keeps ingesting until it stops, so packets in that window may have been
  handled by the old code: Eagle One's direct-route sightings at 22:17 on
  2026-11-03 looked uncredited and were simply pre-cutover. After every deploy
  a mesh reporter (alanpi) also reads "no report received yet" until its next
  push: mesh reporter health is in memory only (burn's is persisted).
- **A node's freshness is `telemetry.lastRelayedAt` / `lastHeardAt`, never
  `observedAt`** (which moves only with a revision). Both are read-time overlays
  from the store's `mesh_activity` table; relays come from the flood path of
  EVERY packet type, not just adverts. See "Two activity clocks" in
  `internal/ingest/AGENTS.md`.
- **A relay is presence** (`grid.meshcore.relayPresence`, default the 14h
  `graceFloor`): a node stays in the snapshot, and so ACTIVE, while relays are
  attributed to it, not only for a window after each advert. It can only extend
  a node a signed advert established. Ambient INFO only; see "Relay presence"
  in `internal/ingest/AGENTS.md` before copying it anywhere. A hop is credited
  only when exactly one relay-capable node fits it: a unique 2+ byte prefix,
  or for a 1-byte hop the one known NEIGHBOUR of the next hop along (anchored
  at the observer) that carries the byte. The graph is learned only from
  unambiguous paths, and rebuilt at boot by replaying the stored raw
  receptions (48h) through the same rule — never from the link rollup, whose
  edges written before 2026-11-30 were pinned on 1-byte prefixes (observation
  paths now resolve by this same rule, `DrainObservations`)
  (`internal/clients/meshcore/relay.go`). Only a catalogued relay-capable node
  is credited, and an MQTT broker URL is never an observer anchor.

**PG&E ArcGIS** (`ags.pge.esriemcs.com`, the `POWER` layer):
- Keyless and public, but **entirely undocumented** — no contract, no version,
  no published terms, no robots.txt. Same risk posture as the Caltrans KML
  feeds. Two sources, one poller: `pge` (outages) and `psps` (Public Safety
  Power Shutoffs), which are separate services that fail independently.
- **These endpoints fail by FREEZING, not by erroring** — the ETL stalls while
  the layers keep answering 200 with the last set. PG&E's own `lastupdate_time`
  stamp is the only way to see it, and `grid.power.outageStaleAfter` (1h) turns
  a stalled stamp into a source failure. Do NOT apply that gate to `psps`: its
  stamp legitimately idles for weeks between shutoff events.
- **Never consume `43/psps_staging`** — it holds PG&E's TEST events
  (`PSPS_05312024_SKN9_TEST52`, future-dated windows). It is only useful for
  reading the PSPS schema when no real event is running.
- Severity is customer-count driven and the **statewide median outage affects
  ONE customer**, so most rows are `INFO` by design; consumers filter with
  `severity_min`. We ingest every row regardless — dropping small ones would
  make the `resolve` sweep fabricate restorations.
- ETOR / de-energization end are **estimates PG&E routinely overruns** and are
  deliberately never mapped onto `Event.expires`.
- Diagnose with `./bin/test-pge` (`make test-pge`); see
  `internal/clients/AGENTS.md` for field-type traps and query hygiene.

**CAL FIRE burn permits** (`burnpermit.fire.ca.gov`, the `calfire-burn` source):
- Per-county suspension of residential burning on State Responsibility Area land.
- **No API — an HTML scrape behind Akamai bot management.** The host 403s any
  client that does not present as a browser navigation, and a descriptive bot
  User-Agent is refused with otherwise identical headers; the required
  `Sec-Fetch-*` + Chrome UA header set is load-bearing. Its own `robots.txt` has
  ZERO Disallow rules, so the declared crawl policy permits what the edge blocks.
  Polled twice a day. Expect breakage; it is deliberately the SECONDARY source.
- An empty table is an ERROR, never "no county is suspended". Effective times are
  Pacific with no zone marker. See `internal/clients/AGENTS.md`.

**County burn line** (a recorded phone line, the `burnline` source):
- The daily permissive-burn-day call. **The authority is a phone number, not an
  API** (Calaveras: 209-754-6600). `cmd/burn-line` places a recorded call via
  Twilio, transcribes it, and extracts the status with a structured-output
  chat call: Whisper and `gpt-4o` (`-provider=openai`, the default), or Amazon
  Transcribe and a Bedrock model (`-provider=aws`, no key). See the `burnline`
  section of `internal/clients/AGENTS.md`.
- **It never runs in the server** and PUSHES the readings to `POST /api/v1/ingest/burn.line` in ONE
  batched report (the endpoint rate-limits per reporter, so a push per line would
  429 everything after the first). A phone call costs
  money and must happen once a day; a scheduled run has those semantics, a
  restarting server does not. `-not-before=06:00` makes a run dial only lines with
  no reading since 6am Pacific (checked against the public API), so the first
  run after 6:00 reads the day and every later one no-ops. A failing line (usually
  "busy") is retried in-run, then by the next scheduled run.
- **A scheduled task in the hosting account starts it**: the image is
  the Dockerfile's `burn-line` target, the Deploy workflow pushes it, registers
  a task-definition revision and points the schedule at it (`scripts/deploy.py`,
  `release_scheduled`; the three `DEPLOY_BURN_LINE_*` variables, all or none).
  When it fires, how often it retries, which provider and model it reads
  with (it is meant to run `-provider=aws`) and its credentials belong to the
  infrastructure code, not to this repository. A deploy never starts the task,
  so a deploy never places a call. `.github/workflows/burn-line.yml` is
  **manual only** (its hourly cron ran until 2026-11; GitHub started only ~3
  of the 15 runs a day, so the morning read landed 8 to noon Pacific): it is
  the way to force a read, and always dials unless given `not_before`.
- Runs must not overlap: a run that is still dialing has pushed nothing, so a
  second run sees no reading and dials too. The schedule must space its
  retries wider than the longest run (per line: `-attempts` x `-timeout` plus
  the waits, 34 minutes by default; the scheduled task passes `-attempts=2`,
  22 minutes a line, for its hourly retries), and a manual dispatch during
  the morning read should pass `not_before` or wait.
- The value can therefore be wrong in ways an API cannot (a `confidence` and the
  cleaned transcript ride along), and a stopped pipeline is INVISIBLE except by
  age — `grid.burn.burnDayStaleAfter` (36h, one missed run plus slack) turns an
  old reading into a source failure and blanks the facet to UNKNOWN.
- **A LINE is the config unit, not a county** (`grid.burn.lines`): a county can
  have several relevant recordings, and one air-district line routinely covers
  several counties (list them all and it is dialed ONCE). A county's lines merge
  taking the MOST RESTRICTIVE answer; each line's own answer stays visible in
  `burnStatus.burnLines[]`.
- Both Calaveras (209-754-6600) and Tuolumne (209-533-5598, enabled 2026-10-15)
  are dialed. **`prefab.yaml` is the single source of truth** — the
  workflow enumerates no numbers, it just runs the tool, so adding or enabling a
  line is one edit in one file.

**Amazon Bedrock** (AI enhancement; optional):
- The server's two enhancers, CHP road incidents (`internal/lib/alerts`) and NWS
  weather alerts (`internal/ingest/enhance_nws.go`), call one model through
  `internal/lib/llm`, configured at `ai` in `prefab.yaml` (`model`, `region`,
  `timeout`). OpenAI did this until 2026-12-28; the server reads no OpenAI key.
- **No key**: calls use the process's AWS credentials, in production the Grid
  task role. Its policy names the one model it may invoke and the task
  definition sets `PF__AI__MODEL` to the same id, both in the infrastructure
  code: a model change is made there first. Without permission every call fails
  and events are served with their source's own text.
- An empty `ai.model` turns both enhancers off (use it to run locally without
  AWS credentials).
- **Schemas must fit Bedrock** (`llm.CheckBedrockSchema`, held by a test beside
  each schema): no `maxLength`/`minimum` and the like, every property required
  (nullable instead of optional), `additionalProperties: false`, at most 16
  nullable properties. Anything else is a 400 on every call.
- **The first call with a schema in 24 hours is slow** (Bedrock compiles it:
  usually seconds, up to ~90 s by its documentation), hence `ai.timeout: 60s` (doubled for CHP and road alerts).
  A call that times out ends enhancement for that tick or refresh, so a model
  that hangs delays the feed once and not once per alert.
- **Before changing the model, compare it on real alerts**: `make test-llm
  PROVIDER=bedrock MODELS=a,b OUT=probe.md` runs the server's own enhancers and
  replays published alerts beside the answers the Grid published. It also
  scores labelled real reports (`cmd/test-llm/cases.json`: closures, chain
  controls, reopened roads, paired weather alerts): no **WRONG** road or chain
  status is the bar. Run it after a prompt change too. Read the
  prose for facts the source does not state; that is how DeepSeek's smaller
  model failed in 2026-10 (`docs/design/lunaroute-compatibility.md` §6b).
- Incident answers are cached 24 hours by content hash (`internal/services`).

## API Endpoints

**When you change the API surface** (add/rename/retype a JSON field, change a
status code or URL, add an endpoint), record it in `CHANGELOG.md` as a new dated
section at the top (no formal releases — we deploy from `main`, so entries are
timestamped). That's how consuming sites (ersn.net, sierragridteam.org) learn
what to update. Flag anything that changes an existing response shape as a
breaking change: start its `###` heading with `BREAKING:` and include a
migration note. The file is also published at `/changelog` (rendered by
`cmd/server/site.go`; there is nothing to rebuild).

**`/api/openapi.json` must stay a complete, accurate description** — it is what
a consumer (or an agent) builds a client or UI from. It is OpenAPI 3.0.3,
committed as `api/grid/v1/openapi.json` and built by `cmd/openapi-merge` from
the generated `grid.swagger.json` plus the hand-written
`api/grid/v1/openapi.overlay.yaml` (`make proto` runs it; `make openapi` alone
after an overlay edit). Proto-defined RPCs are documented in `grid.proto`
comments and `openapiv2_*` annotations; hand-built routes (`.geojson`,
`/mesh/links`, `/mesh/path`, ingest, `/mcp`) in the overlay. CI fails if the committed spec is
stale or a hand-mounted route has no spec path. When you change behaviour,
update its description and examples in the same PR.

**Nullability is derived, except for one annotation.** Every field outside a
oneof is listed in its schema's `required` (EmitUnpopulated always writes the
key), and every message-typed field (Timestamp, wrappers, nested messages) is
`nullable` unless grid.proto marks it `(google.api.field_behavior) =
REQUIRED`, which means the server sets it on every path
(`internal/openapispec/presence.go`). Mark a field REQUIRED only when no layer,
source or error path leaves it unset: a wrong "never null" breaks generated
clients. Two contract tests hold the annotations to the code by reading them off
the descriptor: `TestResponsesHonorFieldPresence` (every RPC, `internal/gridapi`)
and `TestNormalizersHonorFieldPresence` (every poller through a scheduler tick,
`internal/ingest`). A REQUIRED field no fixture produces fails them too, so a
new one needs a fixture.

**One surface: `/api/v1`, proto-defined gRPC + gRPC-Gateway** (migrated 2026-07-09;
see `docs/design/grpc-gateway-migration-plan.md`, `docs/design/v2-api-spec.md`). The `GridService`
proto (`api/grid/v1/grid.proto`) is served over the gateway that Prefab mounts at
`/api/`; the impl is `internal/gridapi` (`GridServer` wrapping `Service`), reading
everything from the grid event store. Field names are **camelCase** (protojson
`UseProtoNames:false`), timestamps RFC 3339, errors gRPC-standard
`{code, codeName, message, details}` with the mapped HTTP status. gRPC reflection
is on. Conditional GET (ETag/If-None-Match -> 304) is wired via prefab's `etag`
plugin on most read RPCs — event detail, the event/history lists, an event's
samples, places, and cameras (`GetPlaceSummary`/`GetConditions`/`ListSources`/`ResolvePlace`/
`ListScanners` are not yet guarded). Headers an RPC sets with prefab's
`serverutil.SendHeader` (the `ETag`, and `Cache-Control: public, max-age=30`
from `gridapi.CacheControlInterceptor`) reach HTTP clients only through
`gridapi.OutgoingHeaderMatcher`, installed on the gateway mux in
`cmd/server/grid.go`: prefab's own outgoing matcher drops them (grpc-gateway
v2.33's `DefaultHeaderMatcher` has no `Grpc-Metadata-` branch), which is why
no client saw either header until 2026-11-12. `TestConditionalGetThroughTheGateway`
pins 200 + ETag, 304 and cross-process agreement over HTTP. The `.geojson` and `/mesh/links` keep
their own weak ETag over the body's data (features + metadata, everything but
`generatedAt`, which moves every second). Event validators fold in
`EventStamp.Refreshes` / `RefreshVersion`, because the store rewrites some
fields in place without a revision (see `internal/store/AGENTS.md`). The prior
hand-built REST surfaces (the old `/api/v1/roads|weather|
hazards|situation|incidents` and the snake_case `/v1`) have all been **removed** —
they fold into the endpoints below.

The whole surface is **camelCase**. **One endpoint stays hand-built** (mounted on
the gateway mux via `mux.HandlePath`, `gridapi.RegisterGatewayRoutes`): the
`.geojson` map layers (RFC 7946 geometry, which proto3 models poorly) — its
`properties`/`metadata` are camelCase too (json struct tags in `internal/hazards`).
The place `summary` is now the `GetPlaceSummary` proto RPC; its
`activeEvacuations` is a `google.protobuf.Int32Value` so it still serializes as an
explicit JSON `null` (null=UNAVAILABLE vs 0=confirmed-empty vs N) under the
gateway's `EmitUnpopulated` marshaler.

**Grid Info Service** (`/api/v1/...`), the `GridService` RPCs:
- `GET /api/v1/events` - cross-layer event query
  (`place,layer,status,severity_min,since,page_token,page_size,geometry_format`;
  default status `ACTIVE,SCHEDULED`; keyset pagination → `{events, nextPageToken}`).
  **`page_size` is a ceiling**: the three paged RPCs also cut a page at
  `gridapi.PageByteBudget` (3 MiB encoded, measured after every rewrite incl. the
  geometry format) and hand back a token, and the gateway's loopback dial gets
  `gridapi.GatewayDialOptions()` (64 MiB receive) so an item over the budget is
  served alone. Without both, a perimeter-heavy page was a 429 at gRPC's 4 MiB
  default. `geometry_format=OBJECT` (every event/revision/place RPC) puts GeoJSON
  in `Geometry.object` (a proto3-`optional` Struct, so the default JSON has no
  such key) instead of base64 `geojson`; the default stays byte-identical, pinned
  by `internal/gridapi/testdata/geometry_default.golden.json`. **`place`
  accepts the slug (`hwy4-murphys-arnold`) or the namespaced id
  (`corridor:hwy4-murphys-arnold`)** — both resolve (`Store.GetPlace` keys on `id`
  when the value contains `:`, else `slug`); the bare slug is the intended form.
  Events attach to a place geometrically: point events fall inside a polygon place
  (county/area) or within `corridorBufferMeters` (~1.5 km) of a corridor
  LineString. This is the road-incident feed (`layer=road_incident`, scope by
  corridor `place`) and the
  weather-alert listing (`layer=weather_alert`) — there is no separate roads or
  incidents endpoint. CHP road incidents are AI-enhanced (`enhancement`:
  description/summary/impact/metadata), with `severity` driven by the model's
  impact assessment. Caltrans lane closures (CWWP2) are not: their text and
  severity are composed from Caltrans's fields, and a planned window not yet set
  up is `SCHEDULED` (excluded from the place summary's rollups). A pass's
  winter closure (work type "Winter Closure") is `INFO` and excluded the same way.
- `GET /api/v1/events/{id}` / `GET /api/v1/events/{id}/history` - current revision /
  revision timeline.
- `GET /api/v1/history` - cross-event revision archive (`place,from,to,layer`).
- `GET /api/v1/places` / `GET /api/v1/places/{place}` - directory (`kind`,`q`);
  places addressable by slug (`ebbetts-pass`) or id (`county:calaveras-county`),
  slugs globally unique.
- `GET /api/v1/places:resolve?lat=&lng=` or `?address=` - point/address →
  containing places, most-specific first (AIP colon custom-verb, so it doesn't
  collide with `/places/{place}`; address path geocodes via the keyless Census
  geocoder, `internal/clients/census`). Response `query.matchedAddress`.
- `GET /api/v1/conditions` - `GetConditions`: current weather + the region's
  `fireWeather` classification, optional `?place=` bbox filter. **Drops
  per-location alerts** — alerts are events (`/api/v1/events?layer=weather_alert`).
  There is no roads-conditions passthrough (road conditions are the `road_segment`
  / `chain_control` geojson layers).
- `GET /api/v1/scanners?place=` - Broadcastify feed config.
- `GET /api/v1/cameras?place=` - `ListCameras`: Caltrans CCTV cameras (CWWP2
  `cctv`, District 10) within `roads.caltransFeeds.cwwp2.cameras.nearMeters`
  (25 km) of a coverage area; `?place` keeps those within the same radius of
  the place, nearest first (`distanceMeters`). Snapshot `imageUrl` + HLS
  `streamUrl` are **links to Caltrans, never proxied**. Out-of-service cameras
  are dropped. Not events. The list is near-static, refreshed in the
  background every 6h (`services.CameraService`); a failed refresh serves
  the last good list as `sourceStatus: STALE`.
- `GET /api/v1/sources` - the source registry + per-source health (a source's own
  health is `status`: `OK|STALE|UNAVAILABLE`, last success/attempt, poll interval,
  last error). Each row has a `kind`: `FEED` for a polled upstream source,
  `REPORTER` for the one **health-only** row per configured push reporter
  (`alanpi`, `relay`, `burn-line`). A reporter is not data: judge it by
  `status`/`staleAfterSeconds`, never by `pollIntervalSeconds`. Note `burn-line`
  (the CI dialer's reporter row) and `burnline` (the burn-day data's freshness)
  are two different rows on purpose.
- `POST /api/v1/ingest/{stream}` - **the one WRITE endpoint**, and the only one
  requiring a credential (`Authorization: Bearer`). Operator-run monitors push
  data no upstream feed publishes. Two streams: `mesh.repeater` carries MeshCore
  repeater admin telemetry + explicit reachability; `mesh.packet` forwards the
  raw advert frames a companion radio heard (the SIERRA backbone reaches the
  community MQTT brokers only every few days; a companion in Arnold hears it
  daily), handed to the MeshCore registry through the same decode and
  signature check as an MQTT reception. Not mounted unless
  `grid.ingest.reporters` is non-empty. It does NOT write the store — it buffers
  (or, for packets, updates the in-memory registry),
  and the mesh poller merges on its next tick, so single-writer discipline holds.
  `corsAllowMethods: [GET]` is what keeps it browser-unreachable cross-origin;
  never add POST there. See `internal/pushingest` and `internal/ingest/AGENTS.md`;
  **`docs/mesh-reporter-guide.md` is the shareable setup guide** to hand an
  operator who is wiring up a monitor (payload, headers, rules, error handling).

**Summary + map:**
- `GET /api/v1/places/{place}/summary` - `GetPlaceSummary` RPC (camelCase): a
  one-fetch place rollup — `mode` (QUIET/WATCH/ACTIVE), a cross-layer `summary`,
  per-`domains[]` status (`fire`/`evacuation`/`weather`/`roads`/`seismic`/`power`,
  plus `comms` when the MeshCore source is enabled), `topEvents`, and a `sources[]`
  health sidecar. The `comms` domain also carries `meshHeard`, the best and
  worst share heard among the place's gateway radios over the last 24 whole
  hours (`null` when unknown; it moves nothing else; cached 60 s per place
  in the `Service`'s `heard`, by the injected clock, and not cleared when
  `heardForget` changes: a minute is shorter than the purge's own tick). Mesh-node presence (`MESH`) is ambient `INFO` state: it is
  excluded from `totalActive`/`severityCounts`/`topEvents`/`mode` (like baseline
  conditions) and appears only in the `comms` domain.
- `GET /api/v1/places/{place}/map/{layer}.geojson` - hand-built, one RFC 7946
  `FeatureCollection` per layer for a maps client (MapLibre/Leaflet). Layers:
  `road_incident`, `chain_control`, `road_segment`, `message_sign`,
  `weather_alert`, `fire_weather`, `earthquake`, `wildfire`, `evacuation`,
  `power`, `mesh_node`, `mesh_link`, `camera` (these are layer *values*, still snake_case; `power` matches its enum name so
  `properties.layer` and `Event.layer` read identically). Every feature shares a camelCase `properties` envelope
  (`id, layer, kind, severity, severityRank, headline, source, …`) on the unified
  severity scale `INFO..EXTREME` (rank 0–4). Coordinates
  are `[lng, lat]`. Event layers project from the store
  (`internal/gridapi.ProjectEvents`); the four condition layers (`road_segment`,
  `chain_control`, `fire_weather`, `message_sign`) are live projections of the
  roads/weather services and the Caltrans CWWP2 portal. `message_sign` (what
  Caltrans's roadside message signs are showing) is always `INFO` and `/summary`
  never reads it: the text is context, mostly safety-campaign boilerplate.
  See `docs/design/hazard-aggregation-design.md` and `internal/hazards/AGENTS.md`.
  Two more layers are served by `gridapi` itself: `mesh_link` (relay topology,
  `internal/gridapi/mesh.go`; the same links as the hand-built JSON routes
  `GET /api/v1/mesh/delivery` (proto RPC `GetMeshDelivery`,
  `internal/gridapi/mesh_delivery.go`: from `mesh_heard_hourly`, the share
  each gateway radio heard of what the OTHER receivers heard while it was
  listening, and per place the best and worst of its radios, never one
  number; a radio that was not listening has no bucket, one with nobody to
  compare with (under 20 packets from the others, `minComparedPackets`) a
  null share, never a zero or a one; `activity[].origin` splits each
  bucket's flood packets by where they were first repeated or heard, an
  inference that can be wrong either way and is never the sender, with
  `unknown` explicit and `null` while a bucket is not classed
  (`mesh_heard_origin_hourly`; "via SIERRA" is a node a monitor read in
  the last 7 days or one in `grid.meshcore.sierraNodes`; SIERRA's radio
  checks are left out of the activity counts); only whole hours the rollup has passed
  are answered or named; a town is scoped by radius, and a radio
  with no mesh event is never listed),
  `GET /api/v1/mesh/packets` and `/mesh/packets/{hash}` (proto RPCs
  `ListMeshPackets`, `GetMeshPacket`, `internal/gridapi/mesh_packets.go`:
  single BROADCAST packets out of the raw `mesh_heard` rows, so only the
  raw retention, and for one packet each listed radio's copy, its path by
  key prefix, the radios that were listening and have no copy and the
  ones nothing can be said about; a packet is the copies of a hash up to
  ten minutes after the first, reach's bound; every filter is an index
  walk, a request reads at most `store.MeshPacketScanLimit` records and
  runs under a 5 s deadline, the list pages by `nextBefore`, and a hash
  with more than `store.MeshPacketHashCap` records is shown in ten-minute
  pieces marked `copiesCapped`, never read whole; a packet addressed to one node is never
  listed or returned and its hash gets the 404 of an unknown one; no
  content and no sender, with the two exceptions of "Public channel
  messages" below: `message` on a text packet of a listed public channel
  and `sender` on an advert; `channel` and `hasMessage` filter to the
  messages),
  `GET /api/v1/mesh/messages` (proto RPC `ListMeshMessages`,
  `internal/gridapi/mesh_messages.go`: the same messages as a
  conversation, each with the listed radios that received it and their
  hops; it IS the packet list under the message filter, so the same
  cursor, scan limit and deadline),
  `GET /api/v1/mesh/advert-reach` and `/mesh/reach-of?node=` (proto RPCs
  `GetMeshAdvertReach`, `GetMeshReachOf`: from adverts' senders, which
  listed nodes the gateway radios hear and, for one node, which radios
  and over how many hops; `advert-reach` takes heard-from's slots, row
  budget and 60 s cache; `reach-of` is a cheap read with its own slots
  (`store.MeshReachOfSlots`) and caps, never behind the heavy two; both
  count an advert by one rule, a radio's record of it inside the window;
  they name only nodes the events route serves),
  `GET /api/v1/mesh/heard-from` (proto RPC `GetMeshHeardFrom`,
  `internal/gridapi/mesh_heard_from.go`: per listed gateway radio, the
  key prefixes its broadcast copies last came through, with counts and
  median signal, and one `fromSender` row for copies with no hops; a row
  is a PREFIX, named by the packet route's rule, never a sender or a
  recipient; one SQL aggregate over a window of whole hours, shortened
  when it holds more than `store.MeshHeardFromRowBudget` rows. It reads
  every row of its window, so it is made unable to starve the process:
  an answer is kept 60 s per scope and window and identical requests
  share one computation, the store runs at most
  `store.MeshHeardFromSlots` (2) at once, and a request with no slot is
  a 503 with `Retry-After`. Keep all three; needs no index of its own),
  `GET /api/v1/mesh/links`, its `?node=` form for one node's links with the
  nodes they name, and `GET /api/v1/mesh/path` for a route between two sets of
  nodes, `internal/gridapi/mesh_path.go`) and `camera` (Caltrans traffic cameras,
  `serveCameraLayer` in `internal/gridapi/cameras.go`). `camera` is the place-scoped
  `ListCameras` as GeoJSON — same cameras, distances and ids, every feature
  `INFO`, `sourceStatus` from the camera directory — and stays out of the
  place summary: cameras are reference views, not hazards.

**Burn status** (`layer=burn_status`, no geojson layer): per-county residential
burning status from TWO independent authorities that must BOTH permit a burn —
the county air district's permissive-burn-day call (daily) and CAL FIRE's
seasonal suspension on SRA land (twice a year). Carried as separate facets on one
ambient, permanently-ACTIVE event per county, so the **revision history is the
product** ("when did it change"). Excluded from the summary hazard rollup like
mesh presence; surfaces in its own `burn` domain. `permission` is deliberately
pessimistic: PROHIBITED is conclusive from either facet alone, ALLOWED needs both
known and permissive, everything else UNKNOWN. See `internal/ingest/AGENTS.md`.

**Fire-weather** (`conditions.fireWeather`, and the `fire_weather` geojson layer):
`state` escalates `normal` → `elevated` (Fire Weather Watch) → `red-flag` (Red Flag
Warning), derived only from authoritative NWS products — never a Red Flag NWS
hasn't issued.

**`sourceStatus` honesty (geojson `metadata`, summary `domains[]`)** is
`OK | STALE | UNAVAILABLE` — a layer is fail-loud: on source error it returns
`UNAVAILABLE` with empty features (or `STALE` + `lastSourceUpdate` when serving a
cached last-good fetch), never a fabricated clear state.

- **Evacuation is life-safety / fail-loud** on `summary`: the invariant is *an error
  never becomes a `0`*. A Cal OES failure is `UNAVAILABLE` →
  `summary.activeEvacuations: null` (with `evacuationStatus: UNAVAILABLE`; render
  "unknown — check Genasys"); a clean fetch with no active zones is `OK` →
  `activeEvacuations: 0` (render "no active evacuations reported", a caveated
  confirmed-empty, not a guarantee); `N>0` for active zones. `metadata.sourceUrl`
  always links the authoritative Genasys viewer. Areas configured under
  `hazards.areas` in `prefab.yaml`.

**Persistence** (`internal/store`, PostgreSQL at `grid.database.url`): **the
store is the system of record** for grid events. The canonical value is the proto
blob (`grid.v1.Event`) — scalar columns exist only as query indexes and every
read rehydrates from the blob. Writes are single-writer (the ingest scheduler,
serialized through a mutex, and one writer process per database via the
writer lease, an advisory lock plus an epoch every write transaction checks);
every process serves reads, concurrently under MVCC. Every content
change or lifecycle transition is a revision snapshot in `event_revisions`, so a
restart rehydrates events + history with no re-fetch. The in-memory TTL caches
(`internal/cache`) remain on the read path for the roads/weather/hazards services
— they are not the source of truth. See `internal/store/AGENTS.md` and
`internal/ingest/AGENTS.md` before touching the store or a poller.

## Mesh Relay (separate service)

`cmd/mesh-relay` runs the relay library `github.com/sierragridteam/sierra-meshrelay/relay`
(imported as `meshrelay`; code, tests and docs live in
[sierragridteam/sierra-meshrelay](https://github.com/sierragridteam/sierra-meshrelay) alongside the
wire protocol and the bridge). It is the meeting point for MeshCore gateway
bridges at volunteers' houses (they dial OUT over WSS) and the authenticated
clients that use a node through them, at `/mesh/relay/*`. **It is not part of
the Grid server process and must stay that way**: its own binary, its own image
target (`docker build --target relay`), its own store (`meshRelay.store`:
`sqlite`, the file at `meshRelay.dbPath`, never `grid.db`; or `dynamodb`, the
table at `meshRelay.dynamodb.table`, which the hosted relay in the Grid
account runs on with no file system at all; `cmd/mesh-relay/store.go`), and
`cmd/server` never imports it — a relay crash must not touch the hazard feeds.
One relay owns the store at a time: the SQLite file lock, or the DynamoDB
instance lease (heartbeat 10 s, taken over after 45 s without one); a starting
relay waits `meshRelay.lockTimeout` for the previous one, and a relay whose
lease is lost exits (`OnLost` -> the controller's `Fail`). Store tests on
DynamoDB Local are opt-in through `MESHRELAY_TEST_DYNAMO_ENDPOINT`
(sierra-meshrelay's `make dynamo-up`).
**It is still a prefab app**: prefab owns its HTTP server, config (the
`meshRelay:` section of the shared `prefab.yaml`, `PF__MESH_RELAY__*`, checked
by `ValidateEnvOverrides`), logging, errors, and lifecycle — the `Relay` is a
prefab plugin (`OptionProvider` mounts its routes; `Init`/`Shutdown` run its
loop and close the hijacked websockets prefab's drain can't see). Admin API
routes are prefab JSON handlers (the `/api/v1` error envelope); the websockets
are plain handlers using gorilla/websocket (prefab has no websocket support;
its gzip wrapper passes `Hijack` through). Both processes read `prefab.yaml`,
so a new top-level namespace goes in `config.RegisterPrefabNamespaces`. `make
mesh-relay`, `make run-relay` (:8090), `make relay-token NAME=<you>` (prints a
`meshRelay.admins` entry — hash only, safe to commit), `make test-mesh-relay
TOKEN=<admin> [RELAY_URL=...]` (E2E over the wire against a running relay — an
independent protocol implementation, not the relay's own types; its test runs
the same scenario in-process, so tool and relay can't drift).

Invariants: no unauthenticated route reaches a node (only `/healthz` and
`GET /mesh/relay/api/status` are public — the
last is the public gateway summary and withholds pubkeys, node names, notes and
lease holders, because a gateway sits at a volunteer's house); **never log frame payloads** (they carry
private messages and channel keys — `CHANNEL_INFO` returns the secret); tokens
are stored as SHA-256 only and shown once; one exclusive lease per gateway, and
only onto a node that reports its pinned pubkey. The frame path never touches
the DB (audit writes are queued). Wire protocol
(`PROTOCOL.md`), service spec, decisions and the deploy checklist
(`docs/relay.md`) are all in sierra-meshrelay. **To change relay behaviour,
change it there** (one PR covers the protocol, relay, bridge and their
end-to-end tests), tag it, then `go get github.com/sierragridteam/sierra-meshrelay@<tag>`
here and deploy. What stays here: `cmd/mesh-relay` (prefab app wiring,
`relayConfigFrom` for `prefab.yaml`'s `meshRelay:` section, and the
`internal/handoff` gate passed in as `Config.Gate`), the Docker target, and
the deploy.

**Gateway node telemetry** (`internal/relaytelemetry`, run by `cmd/mesh-relay`):
the relay polls the companion node behind every paired gateway and pushes it
to the Grid as the `relay` `mesh.repeater` reporter, the same contract as
alanpi. There is no per-gateway opt-in (since 2026-11-11): pairing with SIERRA
is the host's consent, and published telemetry can tie a node to its gateway,
which the public status alone withholds. `meshRelay.telemetry.excludeGateways`
lists exceptions, by radio: excluding a gateway also stops its radio being read
through another gateway that pins it (shared-repeater checks may still use
it). The old `gateways` opt-in key fails startup. Each radio is
reported once, by pinned key: several gateways can pin one radio (a host
moving it to a new computer), tried most recently seen first. A gateway not
seen for `gatewayStaleAfter` (7d) is skipped. The Grid never creates a node
from a report, so the poller also exports the node's own signed advert
(`CMD_EXPORT_CONTACT` with no key; nothing is transmitted) and forwards it on
`mesh.packet` when its content changes or every 12h, never after a failed
read; `enumerates` admits it even without a location. "Changed" compares
role, name and location rounded to 0.001° (~100 m), so GPS wander isn't a
change. Known limits: a node that stops sharing its location keeps the last
one on the Grid (ingest carries a position forward; it never clears it); a
forwarded self-advert counts as a 0-hop reception by `relay` (hop count,
observation row), as the shared-repeater adverts already do; and a gateway
held by someone for over 14h forwards no advert, so its node can lapse.
A paused gateway records no attempt only if it last read the radio or no
other gateway failed: a pause doesn't hide a radio that is offline elsewhere. It holds an in-process lease at `PriorityBackground` (`relay.Acquire`
+ `relay.Send`), so anyone connecting takes the node over, and it needs no
relay client token; its only credential is the ingest token
(`PF__MESH_RELAY__TELEMETRY__INGEST_TOKEN`, unset locally, so a local relay
never pushes). The deploy generates that token and gives the Grid its SHA-256
as `PF__GRID__INGEST__REPORTER_TOKEN_SHA256__RELAY`. Busy or preempted polls record no attempt (paused: above); an offline
bridge or disconnected node is a failed attempt. It starts on activation and
`relayApp.Quiesce` stops it before relay.db is released.

**Shared repeaters** (`internal/relaytelemetry/repeaters.go`): hosts give
SIERRA a repeater's password with `meshbridge repeater add` (the relay
checks it by logging in, then seals it in relay.db with
`PF__MESH_RELAY__SECRET_KEY`, 32 bytes base64; without the key sharing is
off). Every `meshRelay.telemetry.repeaterInterval` (30m) the poller logs in
over the mesh with `relay.CheckRepeater` and reports each repeater in the same
`mesh.repeater` report. The schedule is `schedule.go`: each repeater's cycle
sits at an offset from its pubkey; it only uses gateways whose node already
has the repeater as a contact (`OnlyIfKnown`: never adds contacts to a
host's node), primary (last-good) gateway first, at most 3 transmitting per
cycle. A check that gets no answer is retried after 30s/60s/120s on that
gateway (flooding at once: `FloodFirst`), then the next gateway; retries
only for a repeater read in its last cycle, so a dead one costs at most 3
floods a cycle. A busy/paused/offline gateway isn't a failure. A refused
password stops polling until the share is updated. Cycles in which no
gateway could try (offline, paused, busy) aren't failures; the state marks
the repeater waiting, with why, until a cycle transmits. Unread for
`repeaterHibernateAfter` (6) cycles with no advert or other monitor's read
on the Grid in that window: polled daily, and woken when the Grid shows it
alive. The schedule is saved in the relay (`SetRepeaterPollState`) with the
last reading, so a restart resumes it and the report keeps each repeater's
readings until its next cycle (a node missing from a report loses its
telemetry on the Grid). The relay records every check
(`meshbridge admin repeaters` shows each gateway's last 24h). Outcomes go back to the registry
(`RecordRepeaterPoll`) so hosts and admins see the last read and problem.
With `meshRelay.telemetry.repeaterPush` (off; `push.go`) a repeater shared
with a read-only or admin password on firmware 1.19 is asked to send its
voltage and temperature changes by itself, and is then polled less: a
renewal every 55 minutes with no login, the status with every second one,
and every 30 minutes only a check that the subscribing gateway is still
there (`Relay.GatewayUsable`, nothing sent). Anything else is polled as
before. The report says what each success was (`how`: a read, `push`,
`alive`) and lists the last hour's pushes (`pushes`), which the Grid
archives once each in `mesh_pushed_readings` (`internal/store/AGENTS.md`). The setting also makes the relay keep
what gateways' radios hear while unleased (`Listen: ["pushes"]`), which is
how a push arrives.
**Heard packets** (`internal/relayheard`, `meshRelay.telemetry.heard`, off
until hosts have been told): the relay asks bridges for a record of every
packet their radio receives while nobody uses the gateway (`Listen:
["heard"]`) and forwards the records to the Grid's `mesh.heard` stream with
the same ingest token. A record is which packet, its route, hops, path and
signal. It carries nothing of a payload, with two exceptions decided by
the owner on 2026-12-10 ("Public channel messages", the first rule): an
advert's sender key, and the text and sender name of a message on a PUBLIC
channel the relay was configured to ask for. The rules:

- **Public channel messages: what is read, and the limits that stay.**
  - *Asked by name, on the relay*: `meshRelay.telemetry.heardChannels`
    (default empty: nothing asked). The relay sends bridges NAMES only
    (`relay.Config.HeardChannels`); a bridge derives the key from the name
    (`Public`'s published key, or a hashtag name's own hash), so a private
    channel's key never exists on our side and cannot be asked for. A name
    that is not a public channel's stops the relay (`checkTelemetry`). A
    host declines with `host.share_messages = false` on their bridge.
  - *Kept by name, on the Grid*: `grid.meshcore.messageChannels` (default
    empty: nothing kept). Two lists because `cmd/server` never reads the
    `meshRelay` section; set both. The ingest validates
    (`heardFacts`, `internal/pushingest/heard.go`): right kind, the
    channel listed and its hash equal to the record's, the proof (next
    rule), at most
    `meshheard.MaxTextBytes`/`MaxSenderBytes`, and `meshheard.CleanText`
    takes out the characters a reader cannot see: Unicode Cc, Cf, Zl, Zp
    (the relay library's set), and MORE than the relay does: the rest of
    Default_Ignorable_Code_Point (variation selectors, U+034F, the Hangul
    fillers) and the braille blank U+2800. The relay's cleaner is
    released and stays as it is, so a bridge can show its host a name
    the Grid keeps shorter. A name or text with nothing left is no
    message.
    A bad or unlisted fact is dropped and **the record is always kept**.
  - **The Grid verifies every fact itself and takes nobody's word**
    (`heardFacts`): a message is kept only when its plaintext
    (`message.plain`), sealed with a LISTED public channel's key, is the
    packet of the record's hash (`meshproto.VerifyHeardMessage`), and
    name, text and time are read from that plaintext alone; an advert's
    sender only from a payload (`advert`) that hashes to the record's
    hash and carries the key's signature (`VerifyHeardAdvert`). The
    fields a relay sends beside the proofs are not even decoded. No
    proof (an older relay or bridge) or a proof that fails: the fact is
    dropped, the record kept, and it is counted (`StreamHealth.Facts`,
    `FactsUnproven`, `FactsRefused`; the tick's line). The proofs are
    not stored, only their SHA-256.
  - **What that proves, exactly. Say no more than this anywhere.** The
    served text is what a packet with that hash says on that public
    channel. NOT that the packet was on the air: the channel key is
    public, so a gateway host can make a packet up (as anyone with a
    radio can transmit one); a message one radio reported rests on that
    host, and `corroboratedBy` counts the listed radios whose own record
    carried the same plaintext. And a hash is 8 bytes: two plaintexts
    with one hash cost about 2^32 work, a chosen text under one of N
    recorded hashes about 2^64/N. So "the first fact for a hash stands"
    is not safe alone: a second DIFFERENT verified content for a hash
    marks the fact `disputed` (`insertHeardFacts`), nothing settles it,
    and no route reads it (the packet stays listed without `message` or
    `sender`); the tick warns with counts. Hops, path, signal, times and
    which radio heard a packet are each gateway's word.
  - **Direct messages and private channels: nothing, ever.** Not asked,
    not decodable, and the Grid only accepts a plaintext that verifies
    under a listed public channel's key on a kind-5 record; the store
    writes a message only for kind 5 (`insertHeardFacts`).
  - **A sender name is not an identity.** It is the name in front of the
    message: whatever was typed into a radio. Every description, tool
    text and UI must say "as typed, not verified"; never join it to a
    node, and never treat two messages under one name as one person.
  - **Text is untrusted.** It can hold markup and is served as data
    (`TestMeshMessageTextIsData`); consumers escape. Direction marks and
    zero-width characters are removed at ingest (`TestCleanText`), not
    at read: a row written another way is served as it is.
    For a model it is also untrusted instructions: the MCP says so.
  - **Never log text or names**, and never put them in an error or an
    ingest warning (`TestHeardDropsAFactAndKeepsTheRecord` holds the
    warnings to that). Counts and channel names (configuration) only.
  - **An advert's sender is the key the advert itself announces**, read
    by the Grid from the verified payload. Public already
    (the MQTT feed carries the same adverts); it is served only as a node
    the events route serves, like a path hop.
  - **Retention is the raw record's.** One row per packet hash
    (`mesh_heard_messages`, `mesh_heard_adverts`), deleted when the last
    raw row of the hash is pruned. `heardForget` of a radio removes a
    message only that radio heard, and keeps one another radio heard too.
  - **Taking things down.** Remove a channel from `messageChannels`: its
    messages stop being served once that configuration is DEPLOYED
    (read-time filter; not "at once": responses are cacheable for 30 s,
    `Cache-Control: public, max-age=30`, and the previous release's tasks
    answer from the old list until they drain) and the next
    maintenance tick deletes them (`PurgeMeshMessages`).
    `grid.meshcore.messageForget` (`hash:<16 hex>`, `sender:<name>`) does
    the same for one message or one name, and keeps them out at ingest.
    A name is compared by `meshheard.SenderKey` at ingest, read and purge
    alike (the `sender_key` column): NFKC, case-folded, unseen characters
    out, white space collapsed, punctuation at the end ignored
    (`TestMeshMessageTakedownMatchesTheNameHoweverTyped`). **A lookalike
    from another script (Cyrillic "м") is another name and cannot be
    folded in; `hash:` is the exact tool.** Changing `SenderKey` changes
    what stored rows match: rows keep the key they were written with.
    A relay that still asks for a channel the Grid dropped costs nothing
    but bytes: the Grid does not keep it.
  - **Blue/green.** The released ingest ignores JSON fields it does not
    know (`decodeJSON` sets no `DisallowUnknownFields`; keep it so), so a
    new relay may post to an old Grid: the record is stored and the two
    facts are lost for it, never resent. An old relay sends neither.

- **Excluded hosts never leave the relay.** An excluded gateway's records,
  and those of any gateway pinning the same radio (`relaytelemetry.Excluded`,
  the poller's own sets), are acknowledged and dropped. Which radios the
  excluded gateways pin comes from the gateway list, re-read before every
  post, and it **fails closed**: before the first read nothing is taken
  (except from a gateway excluded by name, which is dropped from the config
  alone), and while a read fails or hangs (bounded, 5 s) nothing is posted;
  the queue fills and `Heard` refuses. A report is only posted on a list
  whose read BEGAN in that step: a read that timed out and answers later
  tells who was excluded when it began, so its answer is thrown away and the
  list read again. A read that never returns is parked after three timeouts
  and a fresh one started; only one is ever parked, so two stuck reads stop
  posting (logged at every step) until one returns. Excluding a gateway
  later does not reach records the Grid already holds: add the radio's key
  to `grid.meshcore.heardForget` on the Grid, which deletes its raw and
  hourly rows and drops what still arrives. Without that the raw rows age
  out (7 days) and the hourly counts stay, and stay PUBLISHED: the radio is
  still listed by `GET /api/v1/mesh/delivery` with every hour it has on
  record. Excluding a gateway on the relay unpublishes nothing; only
  `heardForget` does. Even then, hours older than the raw retention keep
  what the radio contributed to the OTHER receivers' comparison counts
  (`others_packets`, `other_receivers`) and to the network-wide counts
  (`network_messages`, and the origin classes in
  `mesh_heard_origin_hourly`), which name nobody. `grid.meshcore.retired` is NOT
  the tool: it stops new records and keeps the history, like everything
  else about a retired node.
- **Single packets are published, broadcasts only
  (`GET /api/v1/mesh/packets`).** What is shown of a packet is what any
  radio in range receives without a key: its hash, its kind, the key
  prefixes of the repeaters on its path, and when and how strongly each
  listed gateway radio received it. Its payload is not held and its
  sender is not known (a path starts at the first repeater, and the code
  never infers one), with three exceptions: a radio check's sender is
  SIERRA's own gateway radio; an advert's `sender` is the node the signed
  advert announces; and a text message on a listed PUBLIC channel carries
  its text and the name its sender typed (see "Public channel messages"
  above). **A packet addressed to one node is never
  shown one by one**, by list or by hash: direct text, request, response,
  ack, returned path, trace, and every payload type not on the allowlist
  `store.MeshKindIsBroadcast` (advert, channel text, channel data). The
  filter is in the SQL of both store reads, and the 404 for such a hash is
  the 404 for an unknown one (`TestGetMeshPacketNeverReturnsADirectPacket`):
  a timed list of when two radios exchanged packets is a record of who
  talks to whom, and "this hash exists but is private" would confirm one.
  Adding a kind to the allowlist is a privacy decision for the user, not
  a code cleanup. A hop is named from what the public events route serves,
  no more and no fewer (decided in review, 2026-12-10, reversing an
  earlier exclusion the same day): the meshcore events that are ACTIVE or
  EXPIRED. A node whose event is resolved (what retiring one does) or
  unreadable is not a candidate, so a prefix only it carries reads as one
  nobody carries (`candidates: 0`). `heardForget` is NOT a reason to leave
  a node out of naming: it removes a radio's record as a RECEIVER, and on
  other radios' paths the node is a catalogued repeater like any other,
  named and counted, so the counts never contradict public data
  (`TestMeshPacketHopsAreNamedFromServedEvents`). A hosts' note: each copy also says that gateway radio
  was on and idle at that second, which the hourly buckets already said
  by the hour.
- **What the public route says about a host's gateway, which hosts must
  be told before `heard` is turned on.** `GET /api/v1/mesh/delivery` lists
  each gateway radio by its node (name, key, and its position if it shares
  one) with a bucket for every hour it was listening. A record is only
  kept while nobody is using the gateway, so those hours are also the
  hours the gateway was powered, online and idle, and the gaps are when it
  was off, offline or in use: a daily pattern of someone's house. With one
  gateway radio listening in an hour, that hour's `firstHand` counts
  (`activity[].origin`) are the packets sent within radio range of that
  one radio, hour by hour, split into channel text, direct text and the
  rest: how much is transmitted near that house, though never by whom.
  Neither is hidden or coarsened today (no minimum number of receivers per
  hour, no daily-only publication); that is a product decision still open.
  Excluding a gateway on the relay stops new records, and
  `grid.meshcore.heardForget` removes the radio's own rows, but not the
  network-wide counts of hours already frozen.
- The receiver is its radio's key; no gateway name is sent or logged. Logs
  carry counts only.
- `Listener.Heard` runs on the bridge socket's goroutine, so it only queues
  (2,000 messages). A full queue returns an error, the relay does not
  acknowledge and the bridge resends: that is the back-pressure. `Heard`
  also returns an error whenever the forwarder is not running (before
  `Run`, once it is told to stop, after it returns, and while its loop is
  down after a panic: `Run` logs the panic and starts the loop again after
  5 s, doubling to 5 min, with the queue as it was), so nothing is
  acknowledged that nobody will post.
- A message the Grid could never take (the limits in `internal/meshheard`,
  which both ends read: seq past int64, boot, records a message, stretch,
  lost) is acknowledged and dropped at the door, counted.
- **A refusal never drops a message.** The Grid does not refuse a
  `mesh.heard` report because of a message in it: it skips a bad one with a
  warning and answers 202, also when every message was skipped, and a 202
  settles the whole report. So a 400 or 422 means the envelope or the
  server (a schema version the two disagree on, a Grid without the stream,
  a proxy), and the forwarder keeps the report whole, backs off (to 10 min)
  and logs the Grid's reason and the counts. It halved such a report once,
  to find "the bad message", and a wrong schema version emptied a full
  queue one message at a time. Only a 413 halves: the Grid answers it for a
  report over a count or size limit (too many messages or records, a body
  too large), and its own limit can be below the forwarder's report size
  (`grid.ingest.maxItems` under 180), which as a 400 would hold the queue
  for good. A report of ONE message answered 413 is kept when the message
  is within the shared size rules (its records, and
  `meshheard.MaxMessageBytes` encoded): then the 413 is not about the
  message (a proxy, a body limit below one message) and the next would be
  answered the same. Only a lone message over those rules is dropped, which
  the check at the door rules out.
  Anything else (429, 5xx, 401/403/404, no answer) keeps the report too.
- It posts every 10 s; the Grid limits this stream to one report per 5 s
  whatever the reporter's `minInterval` (`meshheard.MinInterval`).
- **What can still be lost:** the queue is memory. On a stop the forwarder
  has ONE deadline of 8 s from the stop signal itself, for the gateway read
  and the posting together: a step that is reading the gateway list when
  the signal comes gives up on the read at once (it is left pending, and
  waited for inside the deadline), so `Run` returns within those 8 s
  whatever it was doing, inside the 10 s the relay waits for its workers. It waits out the Grid's 5 s limit when the wait
  fits, so it sends one report of up to 180 messages (ten seconds' worth,
  normally everything), two at most; it does not empty a long queue. Any
  answer but a 202 or a rate limit ends it at once.
  Whatever is still queued when the process ends was acknowledged to its
  bridge and is gone: everything queued on a crash or kill, and on a clean
  stop whatever did not fit in those seconds, which after a Grid outage is
  most of a full queue.

**Radio checks** (`internal/relaychecks`, `meshRelay.telemetry.checks`,
**off, and it stays off until hosts have agreed to their radios
transmitting for SIERRA**): each paired gateway's radio sends a short
message on a hashtag channel (`#sierra-test`) `perDay` times a day (4 a day
while we verify it; 1 a day is the intended baseline), and
the relay reports each one sent to the Grid's `mesh.check` stream: check id,
sending radio's key, time, packet hash, never the text. The Grid matches the
hash with what the other radios recorded (`mesh.heard`, so checks without
`heard` measure nothing) and publishes `reach` on `GET /api/v1/mesh/delivery`.
This is the one thing the relay does that transmits from a host's radio on
a schedule and writes to a host's node (a channel slot, for the moment of
the send). Enabled without `heard` is a startup error. The rules:

- **Background priority, and no catching up.** `Relay.SendChannelCheck`
  takes a background lease: a gateway in use is `ErrBusy`, a paused or
  offline one an `UnavailableError`, and that send is skipped. A send is
  tried once, within a minute of when it is due; one due before the
  scheduler first saw the radio (a restart, a gateway just paired) or that
  the loop reached late is skipped too. So a restart, an outage or a long
  lease never ends in a burst.
- **Exclusions are the poller's** (`relaytelemetry.Excluded`): an excluded
  gateway never sends, through any gateway pinning its radio, and a check
  its radio sent before it was excluded is dropped before the next report.
  The gateway list is read every step; if it cannot be read nothing is sent
  or reported.
- **A radio's minute comes from its key alone** (`Offset`): a whole number
  of 2-minute places into the cycle (24 h / `perDay`), the same whoever
  else is paired. It used to depend on the set of radios, and a gateway
  paired mid-cycle shifted another radio's place past the clock again: one
  radio sent twice in a period. Two radios whose keys give the same place
  **take turns** (`turn`, by cycle number), each sending half as often;
  nothing is shifted. About one deployment in four has such a pair at 10
  radios and 4 a day. And whatever the schedule says, a radio asked to send
  less than half a period ago is skipped (the last send is in the saved
  state, so a restart or a changed `perDay` cannot double up).
- **The text names nobody**: `sierra check <16 hex>` (the id is 64 random
  bits). The node puts its own advertised name in front, as on any channel
  message; the hashtag channel's key derives from its name, so anyone can
  read it.
- **What is left on a host's radio is a setting, `checks.keepChannel`, and
  both answers cost the host something.** Under the one lease the channel
  is found (a host that has it, by key, is used and never written) or
  written to an EMPTY slot, and the message is sent. A slot in use is never
  written; a node with no empty slot sends no checks (logged once). Then:
  `false` (transient, the default) writes the slot back to empty: two
  channel writes per check, and the firmware answers every
  `CMD_SET_CHANNEL` by deleting and rewriting the node's whole channel file
  (`saveChannels`), so a reset mid-write can lose the host's channels.
  `true` (resident) leaves it: one rewrite for the write and one the day
  it is removed, but the firmware then
  decrypts every other gateway's check into the host's 16-entry offline
  queue ((N-1) x perDay a day, evicting the host's own unread channel
  messages when full) and pushes `MSG_WAITING` to their app. Which is the
  lesser harm is the user's call; do not change the default without it.
  `prefab.yaml` states both costs.
- **A channel we put on a radio is owed a removal, never forgotten**
  (`Remover`, `remover.go`). The debt (radio, gateway, slot, whether the
  write was answered, whether it was kept on purpose) is saved in relay.db
  (settings key `sierra_checks`) BEFORE the channel is written, via
  `ChannelCheckRequest.WillAdd`; if it cannot be saved nothing is written
  or sent. Rules the tests hold:
  - **Memory is the truth, the disk follows.** A debt leaves memory only
    on a clear the node answered or a read showing the slot does not hold
    the channel. A debt is updated in place, never dropped and re-added. A
    failed save keeps memory as it is and is retried every pass
    (`TestOwedRemovalSurvivesAnyOneFailedWrite` fails each write in turn).
  - A debt that is not a kept channel is paid before anything else on every
    step, retried every minute, on whichever gateway has that radio now
    (`RemoveChannel` refuses another node), and the radio sends nothing
    meanwhile. A kept channel's debt stays, and is paid when it stops
    applying: `keepChannel` false, the gateway excluded, another channel,
    or checks off. **Turning checks off or excluding the gateway cancels
    sends, never a removal**: with checks off `cmd/mesh-relay` builds no
    scheduler (`buildChecks`) and runs only the `Remover`, which returns
    once nothing is owed and the disk says so.
  - **Confirmed is saved when the node answers the write, before the
    send** (`ChannelCheckRequest.DidAdd`, `Remover.confirm`): a process
    that dies mid-send comes back knowing the channel is ours. If that
    save fails the channel is taken off and nothing is sent.
  - **A write the node never answered is only read, never cleared.** If the
    slot then holds the channel, nothing tells our write from one the host
    made since: it is left, the debt is dropped, and a warning says to tell
    the host. Only the node's "no such slot" answer counts as "not there".
  - **A confirmed debt is cleared on trust for one period only**
    (`TrustUntil`: the write, or a keepChannel send that found the channel
    in its slot, plus a period). Past it the removal only reads, as for an
    unconfirmed write. The window that stays open: a host who deletes ours
    and adds the same hashtag channel in the same slot within a period has
    theirs cleared; nothing on the node tells them apart.
  - **A host who deletes a kept channel has said no** (`Declined` in the
    saved state): found when a keepChannel send would have to write the
    channel while a confirmed kept debt exists. Nothing is written, the
    debt is dropped, the radio sends no checks, until its gateway is named
    in `checks.retry` (the mark is removed once at start). In transient
    mode a channel that vanished is just a paid debt.
  - A pass of removals has ONE budget for all of them (`removeBudget` 20
    s; a removal gets what is left, at most 15 s; least recently tried
    first) so the sends after it keep inside `sendGrace`. Any debt whose
    channel was not seen in place for 30 days is dropped with an error
    log, tried or not (a kept channel on a radio that stopped sending is
    never tried).
- **Radios on one place take turns by send and by day** (`turn`): the
  send's number within its UTC day plus the day number, so quiet hours over
  fixed hours cannot silence one radio for good.
- **Only a send the node answered is reported.** The packet hash is worked
  out by the relay (the node answers a send with OK only) from the node
  name's RAW bytes (`SelfInfo.RawName`; the cleaned-up name gave a hash no
  receiver reports when the firmware had cut the name mid-character), and
  the time is read by the relay just before the send command. It is empty
  on every error. A send whose command went out and whose answer never came
  (`MaybeSent`: a timeout, a lease taken after it) is NOT reported: had it
  not gone out, every listening receiver would get a miss that never
  happened, while leaving a check out costs one sample and biases nothing.
  It is logged as "may have been sent" with its id, and counts as
  a send for the half-period rule.
- **A log line names a gateway or a radio, never both, and never a packet
  hash.** Published telemetry can tie a radio's key to a place; the
  gateway's name is the host's. A line that concerns a gateway says the
  gateway's name only, as the relay's own logs do; a line with no gateway
  to name gives the first 8 hex of the radio's key. A check's hash would
  let anyone holding the logs find the packet in every receiver's record.
- **A wrong hash would read as 0% delivered, so the Grid watches for it.**
  Every reach row has `senderEvidence`: a sender none of whose checks any
  radio has ever recorded, its own included, has no share from its first
  check, and the maintenance tick warns about one with 8 such checks (see
  `internal/store/AGENTS.md`).
- **Airtime** (from the LoRa formula, not measured): about 55 bytes with a
  short node name (up to 85 with a 31-byte one), 0.2 s
  at SF7/62.5 kHz to 0.6 s at SF11/250 kHz, so 1 to 2.5 s a day per
  gateway radio at 4 a day; each repeater that carries the flood sends it
  once more. `prefab.yaml` has the sum for the whole mesh.
- Reports wait in memory (200 at most, 5 days) and are posted each minute
  until a 202; a stop makes one last attempt. Lost on a crash: the checks
  sent and not yet reported, which then count for nothing.
- **Not tried on a radio.** The packet hash and the hashtag key are derived
  from the MeshCore source (`companion-v1.19.0`) and its documented test
  vector, in sierra-meshrelay (`meshproto/grouptext.go`). If a firmware
  builds the packet differently, every check reads as missed or unknown
  for every receiver: look for that before believing a mesh-wide miss.

The relay has ONE listener (`listener` in `cmd/mesh-relay/main.go`) routing
pushes to the poller and heard records to the forwarder; the forwarder
stops with the poller. On the Grid: `internal/pushingest/heard.go` and
"What gateway radios heard" in `internal/store/AGENTS.md`.

The key must stay stable across deploys: a new one makes every stored
password unreadable. Each check also exports the repeater's last signed advert
from the gateway's node; the poller forwards new ones on `mesh.packet` (no
observer, so gateway nodes stay unnamed), which establishes island repeaters
whose adverts never reach a broker. The `relay` reporter has `enumerates:
true`, so the repeaters it lists are admitted without a location (shadow
repeaters, no geometry) or outside the geofence; see internal/ingest/AGENTS.md.

**Which gateway read which repeater** rides in the same report: each
repeater's `read_via` lists the pinned keys of the gateway radios that read
it (the last one, plus any within 7 days; saved with the reading in the
relay's poll state), and only radios the report also lists as nodes, so an
excluded gateway's radio is never named. The Grid stores it as
`mesh.telemetry.readVia` (hash-excluded, the union over monitors, carried
while a monitor is silent), and `internal/related/mesh.go` relates mesh
nodes along those reads only: a gateway and its repeaters, repeaters of one
gateway, gateways of one repeater. Never "same monitor": the relay's
gateways sit in parts of the mesh that cannot hear each other (Pinebrook,
Eagle), and those must stay disjoint. Only a monitor that states no gateways
(alanpi) falls back to "its nodes are peers".
The report also carries `via`, the radio that took the entry's reading
(`MeshAdminTelemetry.via`). It is archived per read (`mesh_telemetry.via`),
and that archive is the history of a node's read path: the timeline's
`TIMELINE_READ_PATH` entries come from `Store.MeshReadPathChanges`. Do not
hash either field to get that history; a failover would mint a revision.

## Deploys: readers and the writer lease

Every Grid process serves every read from boot (`gridApp.Serve`:
`store.OpenReader`, then the listener). At most one holds the **writer
lease** (`internal/store/lease.go`: a session advisory lock plus a
`writer_lease` epoch that every write transaction checks, so a writer that
lost its session cannot land a write in its successor's term). Only the
holder runs the ingest scheduler, the MeshCore subscriber, push-ingest
buffers, seeding and cache warming (`cmd/server/writer.go`); it
heartbeats every 2 s, and on a lost lease drops to reader and campaigns
again. Schema migrations are not the writer's: every process runs
them at boot in `OpenReader` under the migration advisory lock, which is
safe only because migrations stay backwards compatible for the previous
release's readers and writer (rules in `internal/store/AGENTS.md`). Every process campaigns at boot in the background; `grid.writer.enabled: false` makes a reader-only task. Push
ingest that lands on a reader is forwarded to `writer_lease.address`, or
answered 503 + `Retry-After` with no live writer. SIGTERM releases the lease,
then drains and exits; `/livez` and `/readyz` (read-path readiness, never the
writer role) are on the production port. A blue/green deploy is just two task
sets: the writer moves when the old one stops, or on the control API's
authenticated `yield`. In the Grid account that is ECS's native blue/green
(`make deploy`, the Deploy workflow). Rules: a new background goroutine that writes belongs
in the writer term (`startTerm`) and must be stopped and waited for in
`stopTerm`; a new production route must go through the admission gate; a
cache that is only valid while writing must be keyed to the lease term (the
store's place-geometry cache is). `POST /quiesce` (and SIGTERM) release the lease for good. Deploy flow,
control API, the remap and the rehearsal (`make rehearse-bluegreen`):
`docs/deploy-handoff.md`. The mesh relay keeps the original
`internal/handoff` standby/quiesce lifecycle on its own store.

## One-off jobs

Work that is too slow, or too rare, for a migration or a poller is a named
**job** (`internal/jobs`): a backfill, a repair. `sierra-server job` lists them;
`sierra-server job [-limit N] [-since DATE] NAME` asks for one and prints its
progress until it ends. That process writes only the request (table `jobs`,
`store.EnqueueJob`, the one write made without the writer lease). The writer
looks for requests every 10 s and does the work, one job at a time, so a job may
use `inTx` like any other write. Against the hosted Grid the command runs as a
one-off ECS task from the service's own image.

To add one: write a `jobs.Job` and list it in `gridJobs` (`cmd/server/job.go`).
Its `Run` **must be idempotent**: find what still needs doing, do it, call
`report` once per item. Running it again does only what is left, and a deploy in
the middle leaves the request `running` for the next writer to start over (a
`-limit` counts across those attempts). Return `report`'s error, and stop when
`ctx` ends.

- `enhance-missing` (`internal/ingest/enhance_missing.go`): AI text for CHP
  incidents and weather alerts stored without any, as after a model outage; the
  last 30 days unless `-since` says otherwise. Weather alerts in effect go first;
  an incident still in the feed is left to its poller. It writes in place
  (`store.FillEnhancement`): no revision, no new timestamps. It gives up when the model
  leaves five calls in a row unanswered; a bad answer only fails its own event.

## Performance & Monitoring

**Response Time Targets**:
- Weather API: < 1 second
- Roads API: < 2 seconds  
- Cache refresh: 15-minute intervals for weather (API-budget driven), 5–15 min for road feeds
- Stale data: cache serves stale up to 2× the refresh interval on upstream failure

**Logging**:
- Structured JSON logs via Prefab framework
- Request/response logging with sensitive data masking
- External API call tracking with rate limit monitoring

## Development Tips

**Testing External APIs**:
- Use CLI tools (`test-google`, `test-caltrans`, `test-weather`) for debugging
- Check API key restrictions in Google Cloud Console (no HTTP referrer blocks)
- Monitor rate limits and implement proper backoff strategies

**Debugging Common Issues**:
- **Google Routes API 403**: Check API key referrer restrictions
- **Server won't start**: Verify environment variables are set
- **Slow responses**: Check external API timeouts and cache hit rates
- **Stale data**: Verify background refresh goroutines are running

**Adding New Roads**:
1. Update `prefab.yaml` with new road coordinates
2. Test with `./bin/test-google` using new coordinates
3. Restart server to pick up configuration changes
4. Restart server; verify the road's incidents/segments appear via
   `/api/v1/events?layer=road_incident` and the `road_segment` map layer

**Adding New Weather Locations**:
1. Update `prefab.yaml` weather locations section, including the `zone` field
   (the NWS forecast zone containing the location — must also be listed in
   `weather.nws.zones`, or the location gets no alerts)
2. Test with `./bin/test-weather` using new coordinates
3. Restart server and verify in the `/api/v1/conditions` response
4. Note each location adds one `/data/2.5/weather` call per refresh interval

## AI Enhancement System

**Road Status Determination**:
- AI analyzes Caltrans incident data to determine accurate road status
- Distinguishes between mainline closures (status: CLOSED) vs ramp closures (status: RESTRICTED)
- Provides clear explanations in `status_explanation` field when roads are not fully open
- Examples: "Right lane blocked due to accident" vs "Off-ramp closure to Treasure Island"

**Alert Processing Pipeline**:
1. **Content Hashing**: Generate hash of raw alert content for caching
2. **Cache Check**: Check 24-hour cache to avoid duplicate model calls
3. **AI Analysis**: If cache miss, send to the model for enhancement and status determination. A CHP log is first put in time order, newest last, and patrol call signs are replaced (`readableCHPLog`): models misread newest-first logs and took unit `44-R1` for chain level R1. An entry that is nothing but a reopening ("RDWY CLR") gets a note that older blockages are over (`reopenedNote`); it is only a hint, and code never turns a closed road open. After the call, a chain control is dropped when the log gives no level and its only chains are an object (`chainStatusFor`: they took a truck's own chains for one) and impact is made to agree with road status (`impactFor`)
4. **Response Processing**: Parse the structured response into API-ready format
5. **Cache Storage**: Store enhanced result with 24-hour TTL

**AI Enhancement Features**:
- **Human-Readable Descriptions**: Converts technical Caltrans language to clear, actionable information
- **Impact Assessment**: Categorizes impact as none/light/moderate/severe
- **Duration Estimates**: Provides duration context (unknown/< 1 hour/several hours/ongoing)
- **Condensed Summaries**: Creates mobile-friendly short descriptions
- **Structured Metadata**: Extracts additional context (lanes affected, emergency services, etc.)

**Development Best Practices**:
- Test AI enhancements with `make test-llm PROVIDER=bedrock`
- Verify status determination logic with different incident types
- Check cache hit rates to ensure efficient AI usage
- Validate structured output parsing for robustness

**Security Guidelines**:
- API keys are stored in the parent workspace `.envrc`, outside the repository
- Never commit real API keys to the repository
- Use placeholder examples in documentation and configs
- Rotate API keys if they're accidentally exposed

