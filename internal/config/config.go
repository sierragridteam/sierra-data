package config

import (
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/dpup/prefab"

	api "github.com/sierragridteam/sierra-data/api/v1"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-meshrelay/meshproto"
)

// Config represents the complete server configuration
type Config struct {
	GoogleRoutes GoogleRoutesClient `koanf:"googleRoutes"`
	AI           AIConfig           `koanf:"ai"`
	OpenWeather  OpenWeatherClient  `koanf:"openweather"`
	Roads        RoadsConfig        `koanf:"roads"`
	Weather      WeatherConfig      `koanf:"weather"`
	Hazards      HazardsConfig      `koanf:"hazards"`
	Grid         GridConfig         `koanf:"grid"`
	// MeshRelay is read only by cmd/mesh-relay, a separate process that loads
	// this same prefab.yaml. It lives on Config so ValidateEnvOverrides polices
	// PF__MESH_RELAY__* exactly like every other namespace.
	MeshRelay MeshRelayConfig `koanf:"meshRelay"`
}

// ControlConfig is a process's deployment-control listener: the private API
// a deployment coordinator uses to hand database ownership from one task to
// the next (internal/handoff, docs/deploy-handoff.md). It is off unless
// TokenSha256 is set, and --standby refuses to start without it.
type ControlConfig struct {
	// Port of the control listener (Grid 8081, relay 8091). Never route it
	// from the public load balancer.
	Port int `koanf:"port"`
	// TokenSha256 is the hex SHA-256 of the deployment token that POST
	// /activate and /quiesce require. Only the hash is configured; the token
	// lives with the coordinator. PF__GRID__CONTROL__TOKEN_SHA256 /
	// PF__MESH_RELAY__CONTROL__TOKEN_SHA256.
	TokenSha256 string `koanf:"tokenSha256"`
	// DrainTimeout is how long quiescence lets in-flight requests finish
	// before cancelling them (default 10s). It is downtime during a handoff,
	// so keep it short.
	DrainTimeout time.Duration `koanf:"drainTimeout"`
	// WorkerStopTimeout is the one budget quiescence gives every background
	// database user to stop (default 10s, including a 2s grace before a running
	// ingest tick is cancelled). Past it the release FAILS and the database
	// counts as held. With DrainTimeout the worst case is 20s, inside ECS's
	// default 30s stop timeout.
	WorkerStopTimeout time.Duration `koanf:"workerStopTimeout"`
}

// Drain is DrainTimeout with its default.
func (c ControlConfig) Drain() time.Duration {
	if c.DrainTimeout > 0 {
		return c.DrainTimeout
	}
	return 10 * time.Second
}

// WorkerStop is WorkerStopTimeout with its default.
func (c ControlConfig) WorkerStop() time.Duration {
	if c.WorkerStopTimeout > 0 {
		return c.WorkerStopTimeout
	}
	return 10 * time.Second
}

// Enabled reports whether the control listener should run.
func (c ControlConfig) Enabled() bool { return c.TokenSha256 != "" }

// MeshRelayConfig is the meshRelay section: the SIERRA Mesh Relay
// (internal/meshrelay). Zero durations and rates take the relay's defaults.
type MeshRelayConfig struct {
	// Port the relay listens on (prefab's server.port belongs to the Grid).
	Port int `koanf:"port"`
	// Control is the relay's deployment-control plane (internal/handoff). Its
	// port must differ from the Grid's whenever the two processes share a
	// network namespace.
	Control ControlConfig `koanf:"control"`
	// Store selects the relay's store: "sqlite" (DBPath; the default, for
	// local and self-hosted relays) or "dynamodb" (DynamoDB.Table; the
	// hosted relay in the Grid account). PF__MESH_RELAY__STORE.
	Store string `koanf:"store"`
	// DBPath is the relay's OWN SQLite file — never grid.db.
	DBPath      string        `koanf:"dbPath"`
	LockTimeout time.Duration `koanf:"lockTimeout"`
	// DynamoDB configures the dynamodb store.
	DynamoDB MeshRelayDynamoDBConfig `koanf:"dynamodb"`
	// ClientIPHeader names the header carrying the real client IP behind the
	// reverse proxy (X-Forwarded-For uses its rightmost entry). Empty uses the
	// socket address, which behind a proxy makes every client look the same to
	// the auth lockout.
	ClientIPHeader string `koanf:"clientIpHeader"`
	// Admins are bootstrap admins: name + SHA-256 of the token, never the
	// token. A bad hash is fatal at startup.
	Admins []MeshRelayAdmin `koanf:"admins"`
	// DebugPayloadGateways log frame payloads for these gateways. Never in prod.
	DebugPayloadGateways []string `koanf:"debugPayloadGateways"`
	// Telemetry is the relay's in-process poller of gateway nodes
	// (internal/relaytelemetry), which reports to the Grid as a mesh.repeater
	// reporter.
	Telemetry MeshRelayTelemetryConfig `koanf:"telemetry"`
	// SecretKey (base64, 32 bytes) seals shared repeaters' passwords in
	// relay.db. Without it hosts can't share repeaters. Secret:
	// PF__MESH_RELAY__SECRET_KEY only, never prefab.yaml. Keep it stable: a new
	// key makes the stored passwords unreadable.
	SecretKey string `koanf:"secretKey"`

	LeaseDuration    time.Duration `koanf:"leaseDuration"`
	LeaseIdleTimeout time.Duration `koanf:"leaseIdleTimeout"`
	LeaseWarning     time.Duration `koanf:"leaseWarning"`
	MaxLeaseTotal    time.Duration `koanf:"maxLeaseTotal"`
	HelloTimeout     time.Duration `koanf:"helloTimeout"`
	PingInterval     time.Duration `koanf:"pingInterval"`
	FrameRate        float64       `koanf:"frameRate"`
	FrameBurst       float64       `koanf:"frameBurst"`
	AuthFailLimit    int           `koanf:"authFailLimit"`
	AuthFailWindow   time.Duration `koanf:"authFailWindow"`
	AuthLockout      time.Duration `koanf:"authLockout"`
}

// MeshRelayDynamoDBConfig is meshRelay.dynamodb: the table the relay's
// DynamoDB store (sierra-meshrelay relay/dynamostore) runs on. The AWS
// region and credentials come from the environment (on ECS: the task's
// region and task role). Zero durations take the store's defaults
// (heartbeat 10 s, stale after 45 s).
type MeshRelayDynamoDBConfig struct {
	// Table is the relay table's name. PF__MESH_RELAY__DYNAMODB__TABLE.
	Table string `koanf:"table"`
	// Heartbeat is how often this relay renews its instance lease;
	// StaleAfter is how long a lease without a heartbeat is honoured before
	// another relay takes it (at least twice Heartbeat).
	Heartbeat  time.Duration `koanf:"heartbeat"`
	StaleAfter time.Duration `koanf:"staleAfter"`
	// Endpoint overrides the DynamoDB endpoint (DynamoDB Local in tests and
	// development). Empty in production.
	Endpoint string `koanf:"endpoint"`
}

// MeshRelayTelemetryConfig is meshRelay.telemetry. The poller runs only when
// GridURL and IngestToken are set; it then reads every paired gateway's node
// (except ExcludeGateways) and, with Repeaters, the shared repeaters.
type MeshRelayTelemetryConfig struct {
	// Gateways was the per-gateway opt-in list. Removed 2026-11-11: every
	// paired gateway is polled (pairing is the consent). It stays only so a
	// leftover setting fails startup instead of being silently ignored.
	Gateways []string `koanf:"gateways"`
	// ExcludeGateways' radios are never read or published as gateway nodes
	// (through any gateway pinning them). Shared-repeater checks may still
	// use these gateways.
	ExcludeGateways []string `koanf:"excludeGateways"`
	// GatewayStaleAfter skips gateways not seen for this long (7 days).
	GatewayStaleAfter time.Duration `koanf:"gatewayStaleAfter"`
	Interval          time.Duration `koanf:"interval"`
	// GridURL is the Grid the report is pushed to (its ingest endpoint).
	GridURL string `koanf:"gridUrl"`
	// IngestToken is the Grid mesh.repeater reporter token for the relay.
	// Secret: PF__MESH_RELAY__TELEMETRY__INGEST_TOKEN only, never prefab.yaml.
	IngestToken string `koanf:"ingestToken"`
	// Repeaters polls the relay's shared repeaters (hosts opt in per
	// repeater with `meshbridge repeater add`) every RepeaterInterval.
	Repeaters        bool          `koanf:"repeaters"`
	RepeaterInterval time.Duration `koanf:"repeaterInterval"`
	// RepeaterHibernateAfter is how many cycles a repeater can go unread,
	// with nothing else reporting it alive, before it's polled daily.
	RepeaterHibernateAfter int `koanf:"repeaterHibernateAfter"`
	// RepeaterPush asks shared repeaters that allow it (a read-only or
	// admin password, firmware 1.19) to report voltage and temperature
	// changes by themselves, and polls those less. It makes the relay ask
	// bridges for what their node sends while nobody is using the gateway.
	RepeaterPush bool `koanf:"repeaterPush"`
	// Heard asks bridges for a record of every packet their radio receives
	// while nobody is using the gateway, and forwards the records to the
	// Grid's mesh.heard stream (internal/relayheard): which packet, hops,
	// path and signal, never content, the receiver named by its radio only,
	// ExcludeGateways left out. Off until hosts have been told.
	Heard bool `koanf:"heard"`
	// HeardChannels names the PUBLIC channels whose text messages bridges
	// are asked to put in their heard records: "Public" (the firmware's
	// built-in channel, whose key is published) or a hashtag name such as
	// "#fire" (its key derives from its name). Only a name is sent; there
	// is no way to ask for a private channel or a direct message. Empty by
	// default: nothing is asked. Needs Heard. A name the relay library
	// would not take stops the relay at startup. The Grid keeps and
	// publishes only the channels in grid.meshcore.messageChannels.
	HeardChannels []string `koanf:"heardChannels"`
	// Checks has each gateway's radio send a few short test messages a day
	// (internal/relaychecks). Off by default, and it stays off until hosts
	// have agreed to their radios transmitting for SIERRA.
	Checks MeshRelayChecksConfig `koanf:"checks"`
}

// MeshRelayChecksConfig is meshRelay.telemetry.checks: radio checks, the
// one thing here that TRANSMITS from a host's radio on a schedule. Each
// paired, non-excluded gateway's radio sends PerDay short messages a day
// on a hashtag channel, at background priority (a gateway in use, paused
// or offline skips that send), and the relay tells the Grid each one sent
// (the mesh.check stream) so it can say which other gateway radios
// received it. Needs Heard on to be of any use: the receivers' records are
// what a check is matched with.
type MeshRelayChecksConfig struct {
	Enabled bool `koanf:"enabled"`
	// Channel is the hashtag channel, "#" included ("#sierra-test" when
	// empty). Its key derives from its name, so anyone can read it; the
	// message is a fixed prefix and a random id. It is added to a node
	// only into a free channel slot.
	Channel string `koanf:"channel"`
	// KeepChannel chooses what happens to the channel on a node that did
	// not have it. false (transient): written for each send and taken off
	// again, two rewrites of the node's channel file per check. true
	// (resident): written once and left, and the node then takes in every
	// other gateway's checks as channel messages. Either way it is removed
	// when checks stop for that radio. prefab.yaml has both costs.
	KeepChannel bool `koanf:"keepChannel"`
	// Retry names gateways whose radio is tried again after its host
	// deleted a kept channel: the relay's saved "declined" mark for it is
	// removed once when the relay starts.
	Retry []string `koanf:"retry"`
	// PerDay is how many checks each radio sends a day (4 when 0; at most 24).
	// 4 a day while we verify it; 1 a day is the intended baseline.
	PerDay int `koanf:"perDay"`
	// QuietStart and QuietEnd ("HH:MM", in TimeZone) bound a daily stretch
	// in which nothing is sent; it may cross midnight. Both empty: none.
	QuietStart string `koanf:"quietStart"`
	QuietEnd   string `koanf:"quietEnd"`
	// TimeZone is the IANA zone the quiet hours are read in
	// ("America/Los_Angeles" when empty).
	TimeZone string `koanf:"timeZone"`
}

// Enabled reports whether the poller has everything it needs to run.
func (t MeshRelayTelemetryConfig) Enabled() bool {
	return t.GridURL != "" && t.IngestToken != ""
}

// MeshRelayAdmin is one bootstrap admin.
type MeshRelayAdmin struct {
	Name        string `koanf:"name"`
	TokenSHA256 string `koanf:"tokenSha256"`
}

// GridConfig holds the grid event store + ingest scheduler configuration
// (docs/design/v2-implementation-plan.md). Database locates the PostgreSQL
// store (production injects grid.database.url as PF__GRID__DATABASE__URL);
// Sources keys are source registry ids ("usgs", "nws", ...) — a poller may
// span several.
type GridConfig struct {
	Database GridDatabaseConfig `koanf:"database"`
	// Writer is the process's writer role (the lease campaign, push-ingest
	// forwarding). docs/deploy-handoff.md.
	Writer GridWriterConfig `koanf:"writer"`
	// Control is the Grid's deployment-control plane (internal/handoff).
	Control     ControlConfig           `koanf:"control"`
	Enhancement GridEnhancement         `koanf:"enhancement"`
	Sources     map[string]SourceTuning `koanf:"sources"`
	Meshcore    MeshcoreConfig          `koanf:"meshcore"`
	Wildfire    WildfireConfig          `koanf:"wildfire"`
	Places      PlacesConfig            `koanf:"places"`
	Readings    ReadingsConfig          `koanf:"readings"`
	// SourceHealth records each feed's status changes as SOURCE_HEALTH events
	// (one long-lived event per feed, owned by the `grid` source row). Turn it
	// on only once every deployed consumer of the SDK knows the SOURCE_HEALTH
	// layer and the INTERNAL source kind.
	SourceHealth ReadingsConfig `koanf:"sourceHealth"`
	// ChainControl.Record stores chain requirements as CHAIN_CONTROL events
	// (source caltrans-cc), so a storm's sequence is kept. The chain_control
	// map layer does not depend on it. Turn it on only once every deployed
	// consumer of the SDK knows the CHAIN_CONTROL layer.
	ChainControl ChainControlRecordConfig `koanf:"chainControl"`
	// RoadSegments.Record stores each monitored road's state as a
	// ROAD_SEGMENT event (source roads), revised when it closes, reopens or
	// its congestion level changes. Turn it on only once every deployed
	// consumer of the SDK knows the ROAD_SEGMENT layer.
	RoadSegments ChainControlRecordConfig `koanf:"roadSegments"`
	// Weather.Record archives each weather location's readings in
	// weather_samples and stores one WEATHER event per location (source
	// openweather), the handle the samples are read through. The event has
	// no derived state yet. Turn it on only once every deployed consumer of
	// the SDK knows the WEATHER detail block and the openweather source.
	Weather ChainControlRecordConfig `koanf:"weather"`
	Power   PowerConfig              `koanf:"power"`
	Burn    BurnConfig               `koanf:"burn"`
	Ingest  IngestConfig             `koanf:"ingest"`
}

// GridDatabaseConfig is the Grid store's PostgreSQL connection.
type GridDatabaseConfig struct {
	// URL is a PostgreSQL URL or keyword/value DSN. Required. Production gets
	// it from a secret as PF__GRID__DATABASE__URL; `make run` points it at the
	// Docker database (make db-url). The database must use C collation (see
	// internal/store/migrations/0001_baseline.sql).
	URL string `koanf:"url"`
	// MaxConns bounds the connection pool (0 => store.DefaultMaxConns). The
	// writer lease holds one more, dedicated connection and the validator
	// LISTEN another: a process uses at most MaxConns + 2 backends (the
	// arithmetic for db.t4g.small is in internal/store/AGENTS.md).
	MaxConns int `koanf:"maxConns"`
	// MinConns keeps this many connections open while idle (0 =>
	// store.DefaultMinConns).
	MinConns int `koanf:"minConns"`
	// LockTimeout is how long a coordinator-driven activation (--standby, then
	// POST /activate) waits for the writer lease before failing and going
	// back to STANDBY. 0 => store.DefaultLockTimeout. A process activated at
	// boot campaigns in the background instead and never gives up; it serves
	// reads meanwhile, so no health check depends on this.
	LockTimeout time.Duration `koanf:"lockTimeout"`
}

// GridWriterConfig is the Grid's writer role.
type GridWriterConfig struct {
	// Enabled lets this process campaign for the writer lease (default true).
	// false makes a reader-only task: it serves every GET and forwards push
	// ingest, and never writes (the bake of a new environment against a
	// database another stack still writes, or extra read capacity).
	// PF__GRID__WRITER__ENABLED.
	Enabled *bool `koanf:"enabled"`
	// AdvertiseAddr is host:port where other tasks reach this one's
	// production listener (recorded in writer_lease.address; a reader forwards
	// push ingest there). Default: server.host, or the hostname when the host
	// is a wildcard (on Fargate awsvpc the hostname resolves to the task's
	// private IP), plus server.port. PF__GRID__WRITER__ADVERTISE_ADDR.
	AdvertiseAddr string `koanf:"advertiseAddr"`
	// ForwardTimeout bounds one forwarded push (default 10s).
	ForwardTimeout time.Duration `koanf:"forwardTimeout"`
}

// IsEnabled is Enabled with its default (true).
func (c GridWriterConfig) IsEnabled() bool { return c.Enabled == nil || *c.Enabled }

// Forward is ForwardTimeout with its default.
func (c GridWriterConfig) Forward() time.Duration {
	if c.ForwardTimeout > 0 {
		return c.ForwardTimeout
	}
	return 10 * time.Second
}

// Ingest defaults. Each is applied when the corresponding grid.ingest key is
// unset or non-positive, so a deployment that never heard of this section still
// gets safe bounds rather than an unbounded write endpoint.
const (
	// DefaultIngestMaxBodyBytes caps a pushed report. Alan's nine-repeater
	// document is ~5 KB, so 1 MB leaves room for two orders of magnitude of
	// growth while keeping a malicious body from ever reaching the JSON decoder.
	DefaultIngestMaxBodyBytes = 1 << 20
	// DefaultIngestMaxItems caps the entities in one report, bounding both the
	// decode and the in-memory buffer independently of the byte cap.
	DefaultIngestMaxItems = 1000
	// DefaultIngestUnreachableAfter is how long a monitor must be failing to
	// reach a node before we call it UNREACHABLE. Deliberately several reporting
	// cycles: reachability is HASHED, so a threshold short enough to flap would
	// mint a revision in each direction on every marginal node.
	DefaultIngestUnreachableAfter = 45 * time.Minute
	// DefaultIngestReporterStaleAfter is how long a reporter may go silent before
	// its source row degrades — and, more importantly, before its nodes' absence
	// stops being something we are willing to act on (see SweepSuppress in
	// internal/ingest). 0 in config means this.
	DefaultIngestReporterStaleAfter = 30 * time.Minute
	// DefaultIngestMinInterval rate-limits one reporter. A monitor polling a mesh
	// over LoRa cannot meaningfully report faster than this, so a burst is either
	// a bug or abuse.
	DefaultIngestMinInterval = 15 * time.Second
	// DefaultIngestTelemetryPersistInterval coalesces telemetry writes. Telemetry
	// is hash-excluded, so persisting it costs a transaction that mints no
	// revision; this is the same bounded-staleness trade the scheduler's
	// touchSeenCoalesce makes, for the same reason (on EFS every commit
	// invalidates every other connection's page cache).
	DefaultIngestTelemetryPersistInterval = 10 * time.Minute
)

// IngestConfig configures the authenticated push-ingest endpoint
// (POST /api/v1/ingest/{stream}, internal/pushingest) — the one WRITE surface on
// an otherwise public, read-only, keyless API.
//
// Reporters are operator-run monitors that observe things no upstream feed
// publishes: today, a Raspberry Pi that logs into MeshCore repeaters and reads
// their admin interface. The endpoint does not exist unless Reporters is
// non-empty, so the default build has no write surface at all.
type IngestConfig struct {
	// MaxBodyBytes / MaxItems bound one request. 0 => the defaults above.
	MaxBodyBytes int64 `koanf:"maxBodyBytes"`
	MaxItems     int   `koanf:"maxItems"`
	// UnreachableAfter is the hysteresis window behind MeshReachability. 0 =>
	// DefaultIngestUnreachableAfter.
	UnreachableAfter time.Duration `koanf:"unreachableAfter"`
	// TelemetryPersistInterval coalesces hash-excluded telemetry writes. 0 =>
	// DefaultIngestTelemetryPersistInterval.
	TelemetryPersistInterval time.Duration `koanf:"telemetryPersistInterval"`
	Reporters                []Reporter    `koanf:"reporters"`
	// ReporterTokenSha256 supplies a reporter's token hash by reporter id, in
	// place of its committed tokenSha256, so a deploy that generates the token
	// can inject the hash too: PF__GRID__INGEST__REPORTER_TOKEN_SHA256__<ID>
	// (the id lowercased, so only ids of lowercase letters and digits can be set
	// this way). A reporter takes its hash from exactly one of the two places,
	// and an entry naming no configured reporter is an error, never ignored.
	ReporterTokenSha256 map[string]string `koanf:"reporterTokenSha256"`
}

// Reporter is one authorized push client.
//
// TokenSha256 is the SHA-256 (lowercase hex) of the bearer token, and the token
// itself is NEVER stored here or anywhere else in the repo. That asymmetry is
// the whole point: this repository is public, and a SHA-256 of a 256-bit random
// token is not a credential — it cannot be replayed and cannot be reversed — so
// the committed file can carry it safely and adding a reporter stays an ordinary
// pull request. The token exists only on the reporter's own machine. Generate a
// pair with `make ingest-token`. A deploy-managed token supplies its hash
// through IngestConfig.ReporterTokenSha256 instead (see TokenSuppliedAtDeploy).
type Reporter struct {
	ID          string `koanf:"id"`
	Name        string `koanf:"name"`
	TokenSha256 string `koanf:"tokenSha256"`
	// TokenSuppliedAtDeploy marks a reporter whose hash comes only from
	// IngestConfig.ReporterTokenSha256. Without it a missing hash fails startup;
	// with it the reporter stays configured but cannot authenticate, so a local
	// server starts and a deploy that forgot the hash shows on /sources as a
	// reporter that never reports.
	TokenSuppliedAtDeploy bool `koanf:"tokenSuppliedAtDeploy"`
	// Streams this reporter may post to (e.g. "mesh.repeater"). Empty means none:
	// authorization is granted, never defaulted.
	Streams []string `koanf:"streams"`
	// StaleAfter is how long this reporter may be silent before its source row
	// degrades and its nodes' disappearance stops being actionable. 0 =>
	// DefaultIngestReporterStaleAfter.
	StaleAfter time.Duration `koanf:"staleAfter"`
	// MinInterval rate-limits this reporter (429 below it). 0 =>
	// DefaultIngestMinInterval.
	MinInterval time.Duration `koanf:"minInterval"`
	// Priority breaks ties when two reporters disagree about a node's identity —
	// higher wins, then reporter id ascending. It is deliberately a CONFIGURED
	// precedence rather than "most recent wins": recency would let two
	// disagreeing reporters flip the winner every tick, and identity fields are
	// hashed, so each flip would mint a revision.
	Priority int `koanf:"priority"`
	// PlaceIDs optionally attaches this reporter's entities to places outright.
	// Place attachment is otherwise geometric (store.matchPlaces), so a node with
	// no known coordinates attaches to nothing and is missing from every
	// place-scoped view. UpsertEvent unions caller-preset place_ids with
	// geometric matches, so this is a floor, never a ceiling. Empty by default —
	// asserting a location we do not have is worse than admitting we lack one.
	PlaceIDs []string `koanf:"placeIds"`
	// Enumerates says this reporter's mesh.repeater report is an explicit
	// list of nodes SIERRA was asked to track (the relay's shared repeaters,
	// each added by its host). A node it lists by full key is admitted on its
	// signed advert even when that advert carries no location (and so can't
	// be geofenced) or a location outside the geofence: a "shadow" repeater
	// at a sensitive site helps carry traffic without its position being
	// published. Such a node gets no geometry. Locationless adverts heard
	// passively are still dropped. Only for reporters we run.
	Enumerates bool `koanf:"enumerates"`
}

// Resolved accessors. Config carries zero values for unset keys; these apply the
// documented defaults in one place so callers never re-implement the fallback.

func (r Reporter) StaleAfterOrDefault() time.Duration {
	if r.StaleAfter <= 0 {
		return DefaultIngestReporterStaleAfter
	}
	return r.StaleAfter
}

func (r Reporter) MinIntervalOrDefault() time.Duration {
	if r.MinInterval <= 0 {
		return DefaultIngestMinInterval
	}
	return r.MinInterval
}

func (c IngestConfig) MaxBodyBytesOrDefault() int64 {
	if c.MaxBodyBytes <= 0 {
		return DefaultIngestMaxBodyBytes
	}
	return c.MaxBodyBytes
}

func (c IngestConfig) MaxItemsOrDefault() int {
	if c.MaxItems <= 0 {
		return DefaultIngestMaxItems
	}
	return c.MaxItems
}

func (c IngestConfig) UnreachableAfterOrDefault() time.Duration {
	if c.UnreachableAfter <= 0 {
		return DefaultIngestUnreachableAfter
	}
	return c.UnreachableAfter
}

func (c IngestConfig) TelemetryPersistIntervalOrDefault() time.Duration {
	if c.TelemetryPersistInterval <= 0 {
		return DefaultIngestTelemetryPersistInterval
	}
	return c.TelemetryPersistInterval
}

// Default wildfire geography. Both are applied when the corresponding
// grid.wildfire key is unset or non-positive, so a deployment that never heard
// of this section still gets the wide fire scope — the narrow, footprint-only
// behaviour is not something anyone should fall back into by omission.
const (
	// DefaultWildfireMarginDegrees ~ 55 km on a side, which keeps the fire box
	// comfortably outside the CHP/Caltrans incident box (roads.incidentAreas,
	// ~27 km) — the intent being that fire is the widest thing we watch. The
	// two margins exist for DIFFERENT reasons and should not be collapsed: a
	// fire outside the footprint is a threat because it MOVES, whereas a road
	// incident outside it matters only because of where it sits, on an approach
	// route in.
	DefaultWildfireMarginDegrees = 0.5
	// DefaultWildfirePlaceBufferMeters ~ 20 km: far enough that a fire gets on
	// the board while there is still time to act on it, close enough that a fire
	// on the far side of a county is not "at" a town.
	DefaultWildfirePlaceBufferMeters = 20000
)

// WildfireConfig widens the wildfire layer's geography relative to every other
// source. Fire is the one hazard where something OUTSIDE the coverage footprint
// is a threat TO it — it moves, it closes the highways out, and an hour of
// warning changes what people do. Every other source only matters where it
// actually happens, so only this layer gets its own, wider geography.
type WildfireConfig struct {
	// MarginDegrees grows the hazards.areas union bbox on every side to form the
	// wildfire INGEST scope: the FIRIS perimeter query envelope and the in-scope
	// test applied to CAL FIRE's statewide incident list. Expressed in degrees
	// (not metres) because it feeds bounding boxes, like every other bounds key.
	// Unset/<=0 => DefaultWildfireMarginDegrees. It can only widen the union,
	// never narrow it.
	MarginDegrees float64 `koanf:"marginDegrees"`
	// PlaceBufferMeters is how close a wildfire has to come to an AREA or TOWN
	// place to ATTACH to it — so an approaching fire shows on that place's map
	// and summary before its perimeter crosses the boundary. Counties and
	// corridors are excluded: counties tile the map (a nearby fire already
	// attaches to some county exactly) and corridors have their own tuned 1.5 km
	// buffer for point events. Unset/<=0 => DefaultWildfirePlaceBufferMeters.
	PlaceBufferMeters float64 `koanf:"placeBufferMeters"`
}

// Margin is MarginDegrees with the default applied.
func (w WildfireConfig) Margin() float64 {
	if w.MarginDegrees > 0 {
		return w.MarginDegrees
	}
	return DefaultWildfireMarginDegrees
}

// PlaceBuffer is PlaceBufferMeters with the default applied.
func (w WildfireConfig) PlaceBuffer() float64 {
	if w.PlaceBufferMeters > 0 {
		return w.PlaceBufferMeters
	}
	return DefaultWildfirePlaceBufferMeters
}

// ReadingsConfig turns on READING revisions: a reading that confirms an
// unchanged state (a burn line's daily call) is kept as a revision of its
// own kind instead of overwriting the last one. Off, the store behaves as it
// did before revision kinds. Turn it on only once every deployed consumer of
// the SDK knows the READING kind (the SDK's enums are closed).
type ReadingsConfig struct {
	Enabled bool `koanf:"enabled"`
}

// ChainControlRecordConfig is grid.chainControl.
type ChainControlRecordConfig struct {
	Record bool `koanf:"record"`
}

// PlacesConfig tunes the place directory's geometry rules.
type PlacesConfig struct {
	// TownRadiusMeters is how close to a TOWN place's point (its weather
	// location) a location must be for GET /api/v1/places:resolve to return
	// that town. Towns are points, so without a radius no location resolves to
	// one. Resolve only: it does not change which events attach to a town.
	// Unset/<=0 => store.DefaultTownRadiusMeters (3 km).
	TownRadiusMeters float64 `koanf:"townRadiusMeters"`
}

// DefaultPowerOutageStaleAfter is how long PG&E's own outage ETL stamp may go
// without advancing before we treat the feed as FROZEN rather than quiet. It
// advances every few minutes in normal operation (observed trailing real time
// by ~3 minutes), so an hour is far outside the noise band while staying short
// enough to catch a stall within one news cycle.
const DefaultPowerOutageStaleAfter = time.Hour

// PowerConfig tunes the PG&E power layer. The only knob is the upstream
// freshness gate, because the layer's geography is the plain hazards union
// (unlike wildfire, an outage outside the footprint is not a threat to it).
type PowerConfig struct {
	// OutageStaleAfter is the maximum age of PG&E's own outage ETL stamp before
	// the `pge` source is reported as failing for the tick. This exists because
	// a frozen ETL is INVISIBLE without it: the layers keep serving the last
	// set, so a restored outage stays listed and a new one never appears, and
	// "still listed" becomes indistinguishable from "still out". It is not
	// hypothetical — the Cal OES statewide mirror of this same data was measured
	// 26 h stale while reporting every row as Active.
	//
	// Unset (0) => DefaultPowerOutageStaleAfter. A NEGATIVE value disables the
	// gate outright and is returned verbatim — an explicit opt-out, deliberately
	// distinct from an omitted key, which must not silently drop a safety check.
	// Do NOT "fix" OutageStale to clamp negatives to the default: that would
	// silently re-enable a gate an operator turned off on purpose.
	OutageStaleAfter time.Duration `koanf:"outageStaleAfter"`
}

// OutageStale is OutageStaleAfter with the default applied. A negative
// configured value disables the gate and is returned as-is (the caller treats
// <= 0 as off).
func (p PowerConfig) OutageStale() time.Duration {
	if p.OutageStaleAfter != 0 {
		return p.OutageStaleAfter
	}
	return DefaultPowerOutageStaleAfter
}

// DefaultBurnDayStaleAfter is how old the county burn line's reading may be
// before the burn-day facet is treated as unusable. The upstream pipeline calls
// the line once daily, so a healthy reading is always under 24 h old; 36 h
// allows one missed run plus clock slack before we stop trusting it.
const DefaultBurnDayStaleAfter = 36 * time.Hour

// BurnConfig configures the burn status layer (county permissive-burn-day plus
// CAL FIRE's seasonal suspension).
type BurnConfig struct {
	// Counties are the places that get a burn status event.
	Counties []BurnCounty `koanf:"counties"`

	// Lines are the recorded phone lines we know about.
	//
	// A line is its own entity rather than a field on a county because the
	// mapping is not 1:1 in EITHER direction: a county can have more than one
	// relevant recording, and one air-district line routinely speaks for several
	// counties. Modelling it the other way forces you to either duplicate a
	// shared line per county (and dial it N times) or flatten two real lines into
	// one field.
	Lines []BurnLine `koanf:"lines"`

	// BurnDayStaleAfter is the maximum age of a burn-line reading before that
	// line's facet degrades to UNKNOWN and the `burnline` source is reported as
	// failing for the tick.
	//
	// This is the PG&E freeze problem in a starker form: the reading is PUSHED,
	// so there is no fetch to fail. A pipeline that silently stops looks exactly
	// like one that has not run yet — the staged row simply sits there. Age is
	// the only signal. A stale "no-burn" is merely over-cautious; a stale "burn
	// day" tells someone holding a match that today is fine when the district may
	// since have said otherwise.
	//
	// Unset (0) => DefaultBurnDayStaleAfter. A NEGATIVE value disables the gate
	// outright and is returned verbatim — an explicit opt-out, deliberately
	// distinct from an omitted key. Same rule as PowerConfig.OutageStaleAfter:
	// do not clamp negatives to the default, or an operator's deliberate opt-out
	// silently turns a safety check back on.
	BurnDayStaleAfter time.Duration `koanf:"burnDayStaleAfter"`

	// NOTE: there is no token here. Burn readings arrive on the shared
	// push-ingest endpoint (POST /api/v1/ingest/burn.line), so the credential is
	// a grid.ingest reporter granted the "burn.line" stream — minted by
	// `make ingest-token`, with only its SHA-256 hash committed.
}

// BurnCounty is a county that gets a burn status event.
type BurnCounty struct {
	// Place is the county place slug ("calaveras-county") the event attaches to.
	Place string `koanf:"place"`
	// Name is the display name used in headlines ("Calaveras County").
	Name string `koanf:"name"`
}

// BurnLine is one recorded burn-information phone line.
type BurnLine struct {
	// ID is a stable identifier ("calaveras-apcd"). It keys the staged reading,
	// so changing it orphans that line's history — treat it as immutable.
	ID string `koanf:"id"`
	// Name is the display name ("Calaveras County APCD burn line").
	Name string `koanf:"name"`
	// Phone is the number a resident can call. It is published on every event
	// this line speaks for, WHETHER OR NOT we dial it — a number next to an
	// UNKNOWN answer is the honest thing to show.
	Phone string `koanf:"phone"`
	// Counties lists the county place slugs this line speaks for.
	Counties []string `koanf:"counties"`
	// Enabled says this deployment DIALS the line: cmd/burn-line calls it on a
	// schedule and pushes the reading, so the layer EXPECTS readings and degrades
	// the `burnline` source when none arrives.
	//
	// Deliberately separate from Phone. Keying "do we expect readings" off the
	// presence of a number would make merely publishing a county's phone number
	// flip its source unhealthy.
	Enabled bool `koanf:"enabled"`
}

// LinesForCounty returns the lines that speak for a county place slug, in
// config order (which is the order they are published in).
func (b BurnConfig) LinesForCounty(place string) []BurnLine {
	var out []BurnLine
	for _, l := range b.Lines {
		for _, c := range l.Counties {
			if strings.EqualFold(c, place) {
				out = append(out, l)
				break
			}
		}
	}
	return out
}

// EnabledLines returns every line this deployment dials.
func (b BurnConfig) EnabledLines() []BurnLine {
	var out []BurnLine
	for _, l := range b.Lines {
		if l.Dialed() {
			out = append(out, l)
		}
	}
	return out
}

// Line returns the configured line with this id.
func (b BurnConfig) Line(id string) (BurnLine, bool) {
	for _, l := range b.Lines {
		if strings.EqualFold(l.ID, id) {
			return l, true
		}
	}
	return BurnLine{}, false
}

// Dialed reports whether this deployment calls the line, and so expects pushed
// readings for it.
func (l BurnLine) Dialed() bool { return l.Enabled && l.Phone != "" && l.ID != "" }

// BurnDayStale is BurnDayStaleAfter with the default applied. A negative
// configured value disables the gate and is returned as-is (the caller treats
// <= 0 as off).
func (b BurnConfig) BurnDayStale() time.Duration {
	if b.BurnDayStaleAfter != 0 {
		return b.BurnDayStaleAfter
	}
	return DefaultBurnDayStaleAfter
}

// MeshcoreConfig configures the MeshCore mesh-node presence source: a set of
// community MQTT bridges we subscribe to (several for resilience). It maps to
// the meshcore.Config client struct in cmd/server. Poll cadence and lifecycle
// (disappearance: expire, expireAfter) live in the grid.sources.meshcore
// SourceTuning entry, not here.
type MeshcoreConfig struct {
	Enabled bool `koanf:"enabled"`
	// ActiveWindow is DEPRECATED and ignored: presence is now cadence-aware (each
	// node stays in the snapshot for CadenceK × its own advert interval, clamped
	// to [GraceFloor, GraceCeil]), so a single global window no longer applies.
	// See docs/design/mesh-topology-design.md §9.
	ActiveWindow time.Duration `koanf:"activeWindow"`
	// CadenceK / GraceFloor / GraceCeil tune cadence-aware presence. A node stays
	// present for CadenceK × its measured inter-advert interval, clamped to
	// [GraceFloor, GraceCeil]; a node with no cadence yet (one-shot / brand-new)
	// gets GraceFloor, so drive-through transients evaporate while a slow backbone
	// repeater is protected in proportion to its rhythm. Defaults (cmd/server):
	// k=3, floor=3h, ceil=72h. The registry's memory retention is GraceCeil.
	CadenceK   float64       `koanf:"cadenceK"`
	GraceFloor time.Duration `koanf:"graceFloor"`
	GraceCeil  time.Duration `koanf:"graceCeil"`
	// RequireValidSignature drops adverts whose Ed25519 signature fails to verify
	// (on by default; framing confirmed against a live capture, 2026-07-17).
	RequireValidSignature bool `koanf:"requireValidSignature"`
	// Bounds is the geofence for node inclusion — nodes whose advertised location
	// falls inside any box are ingested. When empty, the normalizer falls back to
	// the union of hazards.areas. Mesh presence is deliberately monitored over a
	// WIDER area than the hazard region (e.g. the Bay Area too) so there is enough
	// traffic to confirm the source is live; tighten once it's noisy.
	Bounds []GeoBounds `koanf:"bounds"`
	// Username/Password are the subscriber credentials applied to every broker
	// that doesn't set its own. These are SECRETS: inject them per-environment
	// (dev .env, prod terraform) via PF__GRID__MESHCORE__USERNAME /
	// PF__GRID__MESHCORE__PASSWORD — a scalar env key merges reliably, unlike a
	// per-broker key inside the brokers array. Never commit real credentials.
	Username string           `koanf:"username"`
	Password string           `koanf:"password"`
	Brokers  []MeshcoreBroker `koanf:"brokers"`
	// SpamFloor is the minimum gap between persisted raw receptions from the SAME
	// node on the SAME gateway — a guard so a pathological fast-adverting node
	// can't flood the relay-observation store (Tier 0). Multi-gateway copies of
	// one advert are unaffected (different gateways are kept — resilience signal).
	// Defaults to 30s in cmd/server when unset. See docs/design/mesh-topology-design.md.
	SpamFloor time.Duration `koanf:"spamFloor"`
	// CompactionInterval is the cadence of the relay-topology maintenance tick
	// (fold Tier 0 receptions into the Tier 1 per-link-per-day rollup, then prune).
	// Defaults to 1h in cmd/server when unset.
	CompactionInterval time.Duration `koanf:"compactionInterval"`
	// ObservationRetention caps the age of Tier 0 raw receptions (they survive
	// only long enough for live-map freshness + hop re-resolution once compacted).
	// Defaults to 48h.
	ObservationRetention time.Duration `koanf:"observationRetention"`
	// RollupRetention caps the age of Tier 1 link history — the interesting,
	// cheap-to-keep topology record. Defaults to 2 years.
	RollupRetention time.Duration `koanf:"rollupRetention"`
	// TelemetryRetention caps the age of archived monitor samples (battery,
	// temperature, airtime, counters). Defaults to 1 year.
	//
	// Unlike the two above this is not a cache size. Observations re-accumulate
	// from the live MQTT feed and the rollup is derived from them; a monitor
	// report is neither — it reports the present and never replays, so anything
	// pruned here is a battery curve nobody can reconstruct. At ~864 rows/day
	// for nine nodes a year costs tens of megabytes, which is why the default is
	// generous.
	TelemetryRetention time.Duration `koanf:"telemetryRetention"`
	// HeardRetention caps the age of the raw heard-packet rows (mesh_heard,
	// mesh_heard_windows: what gateway radios received, from the mesh.heard
	// stream). Defaults to 7 days. The hourly record made from them
	// (mesh_heard_hourly) is never pruned. A stretch that ended within a
	// day of this is refused at ingest, and an hour the prune has reached
	// is never recomputed, also after this is raised. Under 48 hours is a
	// startup error (HeardRetentionChecked).
	HeardRetention time.Duration `koanf:"heardRetention"`
	// SilenceAfter is how long a connected broker may carry no message at all
	// before the `meshcore` source is reported as failing (and its sweep held
	// off). The subscription is the global firehose — several messages a second
	// — so silence is a dead pipe, not a quiet mesh. It exists because a session
	// can be up and deliver nothing; from 2026-10-03 to 2026-10-09 ours did, and
	// nothing noticed. Narrow the subscribe topic to a quiet region and this
	// needs widening with it.
	//
	// Unset (0) => DefaultMeshcoreSilenceAfter. A NEGATIVE value disables the
	// silence check (a closed session still fails the source) and is returned
	// verbatim, the same explicit-opt-out rule as PowerConfig.OutageStaleAfter.
	SilenceAfter time.Duration `koanf:"silenceAfter"`
	// RelayPresence is how long a RELAY keeps a node present: a flood packet
	// whose path names the node (exactly one fitting candidate; see
	// internal/clients/meshcore/relay.go) counts toward
	// presence the way an advert does, for this long. Unset means GraceFloor,
	// so one relay buys a node what one advert of unknown cadence does; a
	// negative value turns relay presence off. Relays can keep a node whose
	// identity a signed advert established; they never create, move or rename
	// one. See "Relay presence" in internal/ingest/AGENTS.md.
	RelayPresence time.Duration `koanf:"relayPresence"`
	// NodeURL is the template for each node event's canonical_url, with
	// `{publicKey}` replaced by the node's full 64-hex public key: the node's
	// own page on a packet analyzer that reads the same broker feed we do, so a
	// reader lands on that node's recent packets rather than a world map. Unset,
	// or a node known only by a key prefix, falls back to the community map.
	// canonical_url is hashed, so changing this mints one revision per node.
	NodeURL string `koanf:"nodeUrl"`
	// Retired lists nodes their operator has taken out of service for good.
	// A mesh has no goodbye packet, and the Grid reads liveness liberally (a
	// relay credit revives an EXPIRED node from its stored identity), so a
	// node that is gone can come back on a misattributed hop, a monitor that
	// still lists it, or an old advert a gateway's radio kept. An entry here
	// is the operator's word, and it wins over all of them: the node's event
	// is RESOLVED with its history kept, and no advert, relay or report
	// brings it back until the entry is removed. See "Retired nodes" in
	// internal/ingest/AGENTS.md.
	Retired []MeshcoreRetiredNode `koanf:"retired"`
	// HeardForget lists radios (full public keys) whose heard-packet record
	// is removed and no longer taken: a gateway host who asks for what their
	// radio heard to be deleted. The mesh maintenance tick deletes the
	// radio's raw and hourly rows (store PurgeMeshHeardReceivers) and the
	// mesh.heard stream drops its new records. Unlike Retired it deletes
	// history, and it is about the radio as a RECEIVER only: its node event
	// is untouched. Empty by default. The relay should exclude the gateway
	// too (meshRelay.telemetry.excludeGateways): otherwise it keeps sending
	// the radio's records, which are dropped here, and logs a warning for
	// every report that carried one.
	HeardForget []string `koanf:"heardForget"`
	// MessageChannels names the PUBLIC channels whose text messages the
	// Grid keeps and publishes (text, and the sender's name as typed):
	// "Public" or a hashtag name, the same names the relay asks its bridges
	// for (meshRelay.telemetry.heardChannels). Empty by default: no message
	// is kept. A message on any other channel is dropped at the ingest (its
	// heard record stays), and the mesh maintenance tick DELETES the stored
	// messages of a channel that is no longer listed: removing a name takes
	// its messages down within the hour. Private channels and direct
	// messages cannot be named. A name that is not a public channel's stops
	// the server.
	MessageChannels []string `koanf:"messageChannels"`
	// MessageForget lists messages to take down and keep down: each entry
	// is "hash:<16 hex>" (one packet's message) or "sender:<name>" (every
	// message under that sender name, on every channel; compared by
	// meshheard.SenderKey, so case, spacing, unseen characters and
	// punctuation at the end make no difference, and a lookalike letter
	// of another script does: that needs the hash). The ingest stops keeping what matches and the maintenance
	// tick deletes what is stored. The heard record of the packet (when,
	// hops, signal) is not touched. A sender name is whatever was typed
	// into a radio, so this removes a name, not a person: someone else
	// using the name is removed with it.
	MessageForget []string `koanf:"messageForget"`
	// SierraNodes lists nodes (full public keys) to count as SIERRA's in the
	// heard packets' origin split (/api/v1/mesh/delivery, activity[].origin)
	// besides the ones a monitor reads. A flooded packet is "via SIERRA"
	// when the first repeater on its path is listed here or is an ACTIVE
	// node an operator monitor read in the last 7 days; any other known
	// node is "via another". Monitored is not owned: a host's repeater
	// shared with the relay counts, a SIERRA repeater nobody monitors does
	// not until it is listed. The split is an inference and can be wrong
	// both ways. A malformed key stops the server.
	SierraNodes []string `koanf:"sierraNodes"`
}

// HeardForgetKeys returns grid.meshcore.heardForget's keys, lowercased, or
// an error naming the first entry that is not a full key (a skipped entry
// would leave a record the config says is removed).
func (m MeshcoreConfig) HeardForgetKeys() (map[string]bool, error) {
	if len(m.HeardForget) == 0 {
		return nil, nil
	}
	out := make(map[string]bool, len(m.HeardForget))
	for i, k := range m.HeardForget {
		key := strings.ToLower(strings.TrimSpace(k))
		if len(key) != 64 || strings.Trim(key, "0123456789abcdef") != "" {
			return nil, fmt.Errorf("grid.meshcore.heardForget[%d]: must be the radio's full public key, 64 hex characters, got %q", i, k)
		}
		out[key] = true
	}
	return out, nil
}

// MessageChannelNames returns grid.meshcore.messageChannels with each
// channel's 1-byte hash (2 hex, what a heard record carries), or an error
// naming the first entry that is not a public channel's name.
func (m MeshcoreConfig) MessageChannelNames() (map[string]string, error) {
	return publicChannels("grid.meshcore.messageChannels", m.MessageChannels)
}

// HeardChannelNames returns meshRelay.telemetry.heardChannels, or an error
// naming the first entry that is not a public channel's name. The relay
// process checks the list with the relay library too (checkTelemetry).
func (t MeshRelayTelemetryConfig) HeardChannelNames() ([]string, error) {
	if _, err := publicChannels("meshRelay.telemetry.heardChannels", t.HeardChannels); err != nil {
		return nil, err
	}
	return t.HeardChannels, nil
}

// publicChannels maps each name to its channel hash. A name is "Public" or
// a hashtag name exactly as the firmware spells it: nothing is trimmed or
// folded, since the key derives from the bytes.
func publicChannels(setting string, names []string) (map[string]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	if len(names) > meshproto.MaxHeardChannels {
		return nil, fmt.Errorf("%s: %d names, at most %d", setting, len(names), meshproto.MaxHeardChannels)
	}
	out := make(map[string]string, len(names))
	for i, name := range names {
		key, ok := meshproto.PublicChannel(name)
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("%s[%d]: %q is listed twice", setting, i, name)
		}
		if !ok {
			return nil, fmt.Errorf("%s[%d]: %q is not a public channel's name: \"Public\" or a hashtag name such as \"#fire\"", setting, i, name)
		}
		out[name] = hex.EncodeToString([]byte{meshproto.ChannelHash(key)})
	}
	return out, nil
}

// MessageForgetRules is grid.meshcore.messageForget, parsed.
type MessageForgetRules struct {
	// Hashes are packet hashes (16 lowercase hex) and Senders sender names
	// as stored (control characters out, blanks trimmed).
	Hashes  []string
	Senders []string
}

// Empty says there is nothing to forget.
func (r MessageForgetRules) Empty() bool { return len(r.Hashes) == 0 && len(r.Senders) == 0 }

// MessageForgetRules parses grid.meshcore.messageForget, or returns an
// error naming the first entry it cannot read (a skipped entry would leave
// up what the config says is taken down).
func (m MeshcoreConfig) MessageForgetRules() (MessageForgetRules, error) {
	var out MessageForgetRules
	for i, e := range m.MessageForget {
		kind, value, _ := strings.Cut(e, ":")
		switch strings.TrimSpace(kind) {
		case "hash":
			h := strings.ToLower(strings.TrimSpace(value))
			if len(h) != 16 || strings.Trim(h, "0123456789abcdef") != "" {
				return MessageForgetRules{}, fmt.Errorf("grid.meshcore.messageForget[%d]: a hash is 16 hex characters", i)
			}
			out.Hashes = append(out.Hashes, h)
		case "sender":
			name, ok := meshheard.CleanText(value, meshheard.MaxSenderBytes)
			if !ok {
				return MessageForgetRules{}, fmt.Errorf("grid.meshcore.messageForget[%d]: a sender name is 1 to %d bytes of text", i, meshheard.MaxSenderBytes)
			}
			// Compared by key, so that a name typed a little differently
			// (case, spacing, a zero-width character, a full stop) is the
			// same name: see meshheard.SenderKey for what that cannot do.
			out.Senders = append(out.Senders, meshheard.SenderKey(name))
		default:
			// The entry is not echoed: it may hold a name.
			return MessageForgetRules{}, fmt.Errorf("grid.meshcore.messageForget[%d]: must start with \"hash:\" or \"sender:\"", i)
		}
	}
	return out, nil
}

// MeshcoreRetiredNode is one grid.meshcore.retired entry. Only Key acts; the
// rest is the record of who decided what, for whoever reads the config next.
type MeshcoreRetiredNode struct {
	// Key is the node's FULL public key, 64 hex characters. A prefix is
	// refused: it could name a second node.
	Key string `koanf:"key"`
	// Name, Since (a date) and Note document the entry.
	Name  string `koanf:"name"`
	Since string `koanf:"since"`
	Note  string `koanf:"note"`
}

// MinHeardRetention is the least grid.meshcore.heardRetention the server
// starts with. The ingest refuses a stretch that ended within a day of the
// retention (it would be pruned before it was counted), bridges hand over
// records hours late, and a radio check is matched for a day after it was
// sent: under two days the raw rows are gone before those have run.
const MinHeardRetention = 48 * time.Hour

// HeardRetentionChecked returns an error for a grid.meshcore.heardRetention
// that is set and under MinHeardRetention. Unset (0) is the 7-day default.
func (m MeshcoreConfig) HeardRetentionChecked() error {
	if m.HeardRetention > 0 && m.HeardRetention < MinHeardRetention {
		return fmt.Errorf("grid.meshcore.heardRetention is %s: it must be at least %s (records arrive late and radio checks are matched for a day), or unset for the 7-day default",
			m.HeardRetention, MinHeardRetention)
	}
	return nil
}

// SierraNodeKeys returns grid.meshcore.sierraNodes' keys, lowercased, or an
// error naming the first entry that is not a full key.
func (m MeshcoreConfig) SierraNodeKeys() (map[string]bool, error) {
	if len(m.SierraNodes) == 0 {
		return nil, nil
	}
	out := make(map[string]bool, len(m.SierraNodes))
	for i, k := range m.SierraNodes {
		key := strings.ToLower(strings.TrimSpace(k))
		if len(key) != 64 || strings.Trim(key, "0123456789abcdef") != "" {
			return nil, fmt.Errorf("grid.meshcore.sierraNodes[%d]: must be a node's full public key, 64 hex characters, got %q", i, k)
		}
		out[key] = true
	}
	return out, nil
}

// RetiredKeys returns the retired nodes' public keys, lowercased, or an error
// naming the first entry that is not a full key. A malformed entry is an
// error rather than a skip: a skipped one would leave the node on the map
// while the config says it is retired.
func (m MeshcoreConfig) RetiredKeys() (map[string]bool, error) {
	if len(m.Retired) == 0 {
		return nil, nil
	}
	out := make(map[string]bool, len(m.Retired))
	for i, r := range m.Retired {
		key := strings.ToLower(strings.TrimSpace(r.Key))
		if len(key) != 64 || strings.Trim(key, "0123456789abcdef") != "" {
			return nil, fmt.Errorf("grid.meshcore.retired[%d] (%q): key must be the node's full public key, 64 hex characters, got %q", i, r.Name, r.Key)
		}
		out[key] = true
	}
	return out, nil
}

// DefaultMeshcoreSilenceAfter is the default grid.meshcore.silenceAfter. The
// global topic carries several messages a second, so 15 minutes of nothing is
// far outside any lull and still catches a dead subscription within a tick or
// three of the mesh source's 60s poll.
const DefaultMeshcoreSilenceAfter = 15 * time.Minute

// RelayPresenceWindow resolves RelayPresence: GraceFloor (or its 3h default)
// when unset, 0 (disabled) when negative.
func (m MeshcoreConfig) RelayPresenceWindow() time.Duration {
	switch {
	case m.RelayPresence < 0:
		return 0
	case m.RelayPresence > 0:
		return m.RelayPresence
	case m.GraceFloor > 0:
		return m.GraceFloor
	default:
		return 3 * time.Hour
	}
}

// Silence is SilenceAfter with the default applied. A negative configured value
// disables the check and is returned as-is (the registry treats <= 0 as off).
func (m MeshcoreConfig) Silence() time.Duration {
	if m.SilenceAfter != 0 {
		return m.SilenceAfter
	}
	return DefaultMeshcoreSilenceAfter
}

// MeshcoreBroker is one MQTT endpoint. URL scheme selects transport
// (tcp:// | ssl:// | ws:// | wss://). Secrets should come from PF__ env, not
// the committed prefab.yaml.
type MeshcoreBroker struct {
	URL      string   `koanf:"url"`
	ClientID string   `koanf:"clientId"`
	Username string   `koanf:"username"`
	Password string   `koanf:"password"`
	Topics   []string `koanf:"topics"`
	QoS      uint8    `koanf:"qos"`
	// Operator identifies who runs this MQTT server, for event provenance —
	// a human-readable name and an https page (not the wss:// broker URL). A
	// node's events attribute to the operator(s) of the broker(s) that heard it.
	Operator    string `koanf:"operator"`
	OperatorURL string `koanf:"operatorUrl"`
}

// GridEnhancement gates the NWS weather-alert AI enhancer. BudgetPerTick caps
// model calls per scheduler tick — cost scales with alert change rate, and
// deferred alerts pick up enhancement on a later content change.
type GridEnhancement struct {
	Enabled       bool `koanf:"enabled"`
	BudgetPerTick int  `koanf:"budgetPerTick"`
}

// SourceTuning is one source's poll cadence and lifecycle policy.
// Disappearance is "resolve" (authoritative active-only feed: missing =>
// RESOLVED) or "expire" (missing AND past expires/ExpireAfter => EXPIRED);
// StaleAfter 0 defaults to 3x PollInterval, ExpireAfter 0 means no time-based
// grace (only an event's own expires timestamp can expire it).
type SourceTuning struct {
	PollInterval  time.Duration `koanf:"pollInterval"`
	StaleAfter    time.Duration `koanf:"staleAfter"`
	ExpireAfter   time.Duration `koanf:"expireAfter"`
	Disappearance string        `koanf:"disappearance"`
}

// HazardsConfig holds the unified hazard/situation feed configuration
// (docs/design/hazard-aggregation-design.md). Each area is a named region the
// /api/v1/hazards/{area}/{layer}.geojson endpoints serve.
type HazardsConfig struct {
	Areas []HazardArea `koanf:"areas"`
}

// HazardArea is a named region for the hazard feed.
type HazardArea struct {
	ID     string    `koanf:"id"`
	Name   string    `koanf:"name"`
	Bounds GeoBounds `koanf:"bounds"`
	// IncidentArea is the roads.incidentAreas id reused for the road_incident
	// layer (so we don't re-implement region filtering).
	IncidentArea string `koanf:"incidentArea"`
	// Zones are the NWS forecast zones (e.g. "CAZ064") this area covers. The
	// weather_alert and fire_weather layers — which carry zones, not coordinates —
	// are scoped to these. Empty means unscoped (every alert matches), which is
	// only correct for a single-area deployment.
	Zones []string `koanf:"zones"`
	// ScannerFeeds is operator-authored Broadcastify config (no upstream fetch).
	ScannerFeeds []ScannerFeed `koanf:"scannerFeeds"`
}

// ScannerFeed is one Broadcastify dispatch feed (operator-authored).
type ScannerFeed struct {
	FeedID       string `koanf:"feedId"`
	ChannelLabel string `koanf:"channelLabel"`
	Agency       string `koanf:"agency"`
}

// Client configurations - moved to top level
type GoogleRoutesClient struct {
	APIKey string `koanf:"apiKey"`
}

// AIConfig is the Amazon Bedrock model behind both enhancers (CHP road
// incidents and NWS weather alerts). There is no key: calls use the process's
// AWS credentials, which in the hosting account are the task role's.
type AIConfig struct {
	// Model is the Bedrock model id. Empty turns AI enhancement off: every
	// event is served with its source's own text.
	Model string `koanf:"model"`
	// Region is where the model is called; empty takes the environment's.
	Region string `koanf:"region"`
	// Timeout bounds one call, the SDK's own retries included.
	Timeout time.Duration `koanf:"timeout"`
}

type OpenWeatherClient struct {
	APIKey string `koanf:"apiKey"`
}

// RoadsConfig holds road monitoring configuration
type RoadsConfig struct {
	CaltransFeeds   CaltransConfig  `koanf:"caltransFeeds"`
	MonitoredRoads  []MonitoredRoad `koanf:"monitoredRoads"`
	IncidentAreas   []IncidentArea  `koanf:"incidentAreas"`
	RefreshInterval time.Duration   `koanf:"refreshInterval"`
}

// IncidentArea defines a named geographic region for the region-wide incidents
// feed (GET /api/v1/incidents/{area}). Incidents whose coordinates fall inside
// Bounds are included.
type IncidentArea struct {
	ID     string    `koanf:"id"`
	Name   string    `koanf:"name"`
	Bounds GeoBounds `koanf:"bounds"`
}

// GeoBounds is an axis-aligned latitude/longitude bounding box.
type GeoBounds struct {
	MinLatitude  float64 `koanf:"minLatitude"`
	MaxLatitude  float64 `koanf:"maxLatitude"`
	MinLongitude float64 `koanf:"minLongitude"`
	MaxLongitude float64 `koanf:"maxLongitude"`
}

// Contains reports whether the given coordinate falls within the bounds.
func (b GeoBounds) Contains(lat, lon float64) bool {
	return lat >= b.MinLatitude && lat <= b.MaxLatitude &&
		lon >= b.MinLongitude && lon <= b.MaxLongitude
}

// CaltransConfig holds Caltrans KML feed settings
type CaltransConfig struct {
	LaneClosures   CaltransFeedConfig `koanf:"laneClosures"`
	CHPIncidents   CaltransFeedConfig `koanf:"chpIncidents"`
	RoadConditions CaltransFeedConfig `koanf:"roadConditions"`
	CWWP2          CWWP2Config        `koanf:"cwwp2"`
}

// CWWP2Config configures Caltrans's CWWP2 data portal (internal/clients/cwwp2).
type CWWP2Config struct {
	// BaseURL is the portal's data root; empty uses cwwp2.DefaultBaseURL.
	BaseURL string `koanf:"baseUrl"`
	// ChainControlDistricts are the Caltrans districts whose per-checkpoint
	// chain-control status replaces cc.kml's levels. Empty keeps cc.kml alone.
	ChainControlDistricts []int `koanf:"chainControlDistricts"`
	// LaneClosureDistricts are the districts whose lane-closure windows feed
	// the road_incident layer (source `caltrans`), scheduled ones included.
	// Non-empty REPLACES lcs2way.kml for that layer: the incidents pipeline
	// stops reading it and a dedicated poller reads these districts instead.
	// Per-road segment status then reads these districts' ACTIVE (set-up)
	// windows too, instead of lcs2way.kml.
	// Every district that reaches roads.incidentAreas must be listed — a
	// closure in an unlisted district is simply never seen. Empty keeps the
	// lcs2way.kml path.
	LaneClosureDistricts []int `koanf:"laneClosureDistricts"`
	// LaneClosureOverrunGrace bounds an overrun: a closure window that was set
	// up (10-97) and never picked up (10-98) stays ACTIVE until its planned end
	// plus this, then is presumed completed and resolves. Indefinite windows
	// are exempt. 0 uses cwwp2.DefaultOverrunGrace (12h).
	LaneClosureOverrunGrace time.Duration `koanf:"laneClosureOverrunGrace"`
	// MessageSignDistricts are the Caltrans districts whose changeable message
	// signs back the message_sign map layer. Empty leaves that layer
	// UNAVAILABLE — it has no other source.
	MessageSignDistricts []int `koanf:"messageSignDistricts"`
	// StaleAfter fails a feed whose newest record is older than this (the
	// portal can keep serving a file it has stopped regenerating). 0 uses
	// cwwp2.DefaultStaleAfter.
	StaleAfter time.Duration `koanf:"staleAfter"`
	// Cameras configures the CCTV camera directory (GET /api/v1/cameras).
	Cameras CWWP2CamerasConfig `koanf:"cameras"`
}

// DefaultCameraNearMeters is how close a camera must be to a coverage area to
// be listed when roads.caltransFeeds.cwwp2.cameras.nearMeters is unset. At 25 km
// the Ebbetts Pass area lists exactly its four approach-road cameras (Hwy 108
// Soulsbyville inside it; Hwy 88 Pine Grove 13.2 km, Hwy 120 Ferretti Rd
// 13.9 km, Hwy 120 Buck Meadows 23.9 km). The next camera out is US-50 at
// Wrights Lake (26.5 km, District 3), on a different corridor.
const DefaultCameraNearMeters = 25000

// CWWP2CamerasConfig configures the Caltrans CCTV camera directory.
type CWWP2CamerasConfig struct {
	// Districts are the Caltrans districts whose camera lists are fetched.
	// Empty disables the directory: ListCameras then answers UNAVAILABLE.
	Districts []int `koanf:"districts"`
	// NearMeters is the camera geography, and the ?place radius. A camera is
	// listed when it is within this distance of a configured hazards area's
	// polygon, and ?place keeps the listed cameras within this distance of
	// that place. A camera watches the road INTO a place, so it is useful well
	// outside it. Unset/<=0 => DefaultCameraNearMeters.
	NearMeters float64 `koanf:"nearMeters"`
	// RefreshInterval is how often each district's camera list is refetched.
	// 0 uses services.DefaultCameraRefresh (6h): the list is near-static.
	RefreshInterval time.Duration `koanf:"refreshInterval"`
}

// Near is NearMeters with the default applied.
func (c CWWP2CamerasConfig) Near() float64 {
	if c.NearMeters > 0 {
		return c.NearMeters
	}
	return DefaultCameraNearMeters
}

// CaltransFeedConfig holds individual feed configuration
type CaltransFeedConfig struct {
	RefreshInterval time.Duration `koanf:"refreshInterval"`
	URL             string        `koanf:"url"`
}

// MonitoredRoad represents a road to monitor
type MonitoredRoad struct {
	Name             string      `koanf:"name"`
	Section          string      `koanf:"section"`
	ID               string      `koanf:"id"`
	Origin           Coordinates `koanf:"origin"`
	Destination      Coordinates `koanf:"destination"`
	LocationKeywords []string    `koanf:"locationKeywords"`
	// SeasonalClosures are named closures past this segment's end that recur
	// at the same place every year. A roads.dot.ca.gov closure matching one
	// exactly leaves the segment's status alone and is reported beside it
	// (Road.beyond); every other condition is matched as usual.
	SeasonalClosures []SeasonalClosure `koanf:"seasonalClosures"`
}

// SeasonalClosure is one named closure past a monitored segment's end: the
// Ebbetts Pass winter closure past Bear Valley.
type SeasonalClosure struct {
	Name string `koanf:"name"`
	// Side is the end of the segment it lies past: "end" (the destination,
	// the default) or "start" (the origin).
	Side string `koanf:"side"`
	// Start and End are the names Caltrans gives the closure's two ends. A
	// condition is this closure only when its span runs from Start to End.
	Start []string `koanf:"start"`
	End   []string `koanf:"end"`
	// Caltrans may put the start a short way on ("0.5 mi east of ..."): an
	// offset is accepted only in StartOffsetDirection (north, south, east or
	// west: the direction away from the segment) and up to
	// MaxStartOffsetMiles. Without a direction no offset is accepted.
	StartOffsetDirection string  `koanf:"startOffsetDirection"`
	MaxStartOffsetMiles  float64 `koanf:"maxStartOffsetMiles"`
	// Caltrans may also stop the closure short of End ("to 2.4 mi west of
	// ..."): accepted only in EndOffsetDirection (the direction back towards
	// Start) and up to MaxEndOffsetMiles, which must stay well under the
	// closure's length. Without a direction no offset is accepted.
	EndOffsetDirection string  `koanf:"endOffsetDirection"`
	MaxEndOffsetMiles  float64 `koanf:"maxEndOffsetMiles"`
	// Gates says which of Caltrans's closure points (cc.kml "Road Closed"
	// entries, the chain_control layer's closed points) are this closure's
	// gates. Unset: none is.
	Gates *SeasonalClosureGates `koanf:"gates"`
}

// SeasonalClosureGates recognizes a seasonal closure's gates among cc.kml's
// closure points. Caltrans names the gate it has shut, and moves it through
// the season ("MOUNT REBA ROAD - EBBETTS PASS", "EAST END OF LAKE ALPINE -
// EBBETTS PASS", from the other side "RAYMOND MEADOWS - EBBETTS PASS"), so a
// closure point on Highway is a gate when its place names one of Names OR it
// lies inside Bounds: either is enough, so a gate under a new name or at a
// new spot is still recognized.
type SeasonalClosureGates struct {
	// Highway is the route number alone ("4").
	Highway string `koanf:"highway"`
	// Names are matched in the point's place text, case and punctuation
	// aside, as whole words.
	Names []string `koanf:"names"`
	// Bounds is the box the closed part of the highway lies in. It must not
	// reach the monitored segment: a closure point on the segment is not
	// the seasonal closure. All four zero: no box, names only.
	Bounds struct {
		South float64 `koanf:"south"`
		West  float64 `koanf:"west"`
		North float64 `koanf:"north"`
		East  float64 `koanf:"east"`
	} `koanf:"bounds"`
}

// WeatherConfig holds weather monitoring configuration
type WeatherConfig struct {
	Locations []WeatherLocation `koanf:"locations"`
	NWS       NWSConfig         `koanf:"nws"`
	// RefreshInterval is the cache TTL; entries are servable-stale until 2x
	// this value (the "very stale" bound), then eligible for eviction.
	RefreshInterval time.Duration  `koanf:"refreshInterval"`
	Forecast        ForecastConfig `koanf:"forecast"`
}

// ForecastConfig gates the per-location NWS fire-weather forecast (wind/gust/RH,
// on conditions + the fire_weather layer). Keyless, reuses NWS.UserAgent. See
// docs/design/fire-weather-forecast-design.md. Zero RefreshInterval/HorizonHours default
// to 1h / 48h.
type ForecastConfig struct {
	Enabled         bool          `koanf:"enabled"`
	RefreshInterval time.Duration `koanf:"refreshInterval"`
	HorizonHours    int           `koanf:"horizonHours"`
}

// NWSConfig holds National Weather Service (api.weather.gov) settings used for
// authoritative zone alerts (issue #4) and fire-weather classification (issue #5).
type NWSConfig struct {
	// UserAgent identifies the app to api.weather.gov (required by NWS).
	UserAgent string `koanf:"userAgent"`
	// Zones is the set of NWS forecast zones covering the service area
	// (e.g. CAZ137, CAZ138, CAZ139 — verify with api.weather.gov/points).
	Zones []string `koanf:"zones"`
}

// WeatherLocation represents a location to monitor for weather
type WeatherLocation struct {
	ID          string      `koanf:"id"`
	Name        string      `koanf:"name"`
	Coordinates Coordinates `koanf:"coordinates"`
	// Zone is the NWS forecast zone containing this location (e.g. CAZ065).
	// Per-location alerts are the NWS alerts active in this zone, so it must be
	// one of the zones listed in weather.nws.zones or no alerts will attach.
	Zone string `koanf:"zone"`
	// ElevationMeters is the ground elevation at Coordinates (USGS 3DEP via
	// the National Map EPQS). 0 = not configured.
	ElevationMeters float64 `koanf:"elevationMeters"`
}

// Coordinates represents lat/lon coordinates - unified structure
type Coordinates struct {
	Latitude  float64 `koanf:"latitude"`
	Longitude float64 `koanf:"longitude"`
}

// ToProto converts Coordinates to protobuf Coordinates
func (c Coordinates) ToProto() *api.Coordinates {
	return &api.Coordinates{
		Latitude:  c.Latitude,
		Longitude: c.Longitude,
	}
}

// ToProto converts WeatherLocation to protobuf Coordinates
func (w WeatherLocation) ToProto() *api.Coordinates {
	return w.Coordinates.ToProto()
}

// LoadMeshRelayConfig loads only the meshRelay section, for cmd/mesh-relay. It
// applies the same env-override check as LoadConfig.
func LoadMeshRelayConfig() *MeshRelayConfig {
	if err := ValidateEnvOverrides(os.Environ()); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	cfg := &MeshRelayConfig{}
	if err := prefab.Config.Unmarshal("meshRelay", cfg); err != nil {
		log.Fatalf("Failed to unmarshal meshRelay section: %v", err)
	}
	return cfg
}

// RegisterPrefabNamespaces registers this repo's top-level config namespaces
// with prefab's key validator. They live in prefab.yaml but aren't prefab's own
// keys, so without this prefab logs every one as an unknown key on startup.
// Both processes that read prefab.yaml (cmd/server and cmd/mesh-relay) call it,
// since each sees the other's section. Registered as namespace prefixes —
// prefab's HasRegisteredPrefix allows any key beneath a registered namespace.
// Must run before prefab.New (which validates on build).
func RegisterPrefabNamespaces() {
	for _, ns := range []string{
		"grid", "roads", "weather", "hazards",
		"ai", "openweather", "googleRoutes", "google_routes", "meshRelay",
	} {
		prefab.RegisterConfigKey(prefab.ConfigKeyInfo{
			Key:         ns,
			Description: "The Grid application config namespace (see internal/config)",
			Type:        "object",
		})
	}
}

// LoadConfig loads configuration using Prefab's config system
// Configuration is loaded from prefab.yaml and environment variables with PF__ prefix
func LoadConfig() *Config {
	// Fail before reading anything: an env override that maps to no real key is
	// silently dropped by koanf, so the value below would be prefab.yaml's while
	// the operator believes it is theirs. See ValidateEnvOverrides — this is a
	// hard stop precisely because the symptom is "it works" (the wrong DB path
	// costs the entire event history on the next container replacement).
	if err := ValidateEnvOverrides(os.Environ()); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	appConfig := &Config{}
	// Unmarshal client configurations
	if err := prefab.Config.Unmarshal("googleRoutes", &appConfig.GoogleRoutes); err != nil {
		log.Fatalf("Failed to unmarshal googleRoutes section: %v", err)
	}
	if err := prefab.Config.Unmarshal("ai", &appConfig.AI); err != nil {
		log.Fatalf("Failed to unmarshal ai section: %v", err)
	}
	if err := prefab.Config.Unmarshal("openweather", &appConfig.OpenWeather); err != nil {
		log.Fatalf("Failed to unmarshal openweather section: %v", err)
	}
	// Unmarshal service configurations
	if err := prefab.Config.Unmarshal("roads", &appConfig.Roads); err != nil {
		log.Fatalf("Failed to unmarshal roads section: %v", err)
	}
	if err := prefab.Config.Unmarshal("weather", &appConfig.Weather); err != nil {
		log.Fatalf("Failed to unmarshal weather section: %v", err)
	}
	if err := prefab.Config.Unmarshal("hazards", &appConfig.Hazards); err != nil {
		log.Fatalf("Failed to unmarshal hazards section: %v", err)
	}
	if err := prefab.Config.Unmarshal("grid", &appConfig.Grid); err != nil {
		log.Fatalf("Failed to unmarshal grid section: %v", err)
	}
	if _, err := appConfig.Grid.Meshcore.RetiredKeys(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	if _, err := appConfig.Grid.Meshcore.HeardForgetKeys(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	if _, err := appConfig.Grid.Meshcore.MessageChannelNames(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	if _, err := appConfig.Grid.Meshcore.MessageForgetRules(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	if _, err := appConfig.Grid.Meshcore.SierraNodeKeys(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	if err := appConfig.Grid.Meshcore.HeardRetentionChecked(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}
	return appConfig
}
