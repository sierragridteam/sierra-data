// Package ingest normalizes upstream hazard feeds into canonical grid.v1
// Events for the event store (docs/design/v2-implementation-plan.md Tier C). Each
// Normalizer owns one poller scope and reproduces the shipped
// /api/v1/hazards envelope semantics — id namespaces, headline formats, and
// severity mappings (delegated to internal/hazards' exported wrappers) — so
// the store-backed GeoJSON projection can stay byte-compatible with the live
// builders.
package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/lib/geojson"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Normalizer is one poller's contract: fetch its upstream(s) and return the
// full current set of events in scope. The scheduler diffs that set against
// the store to apply per-source disappearance policy.
type Normalizer interface {
	// SourceIDs lists the source-registry rows this poller updates. A poller
	// may update several (wildfire → calfire + firis); poller ≠ source.
	SourceIDs() []string
	// Poll fetches the upstream(s). prior is the store's current active set
	// for this poller's sources — normalizers use it to carry identity and
	// state across ticks (e.g. keeping a joined fire's id stable while one
	// sibling feed is down). It is never nil when called by the scheduler.
	Poll(ctx context.Context, prior Prior) (*PollResult, error)
}

// Prior is a read-only view of the active events already in the store for a
// poller's sources, built by the scheduler from ActiveEventsBySource before
// each tick.
type Prior interface {
	// ByID returns the active/scheduled event with this id, or nil.
	ByID(id string) *gridv1.Event
	// ForSource returns the active/scheduled events for one source id.
	ForSource(sourceID string) []*gridv1.Event
}

// PollResult carries a poll's events plus per-source partial failures. A
// source id maps to an error only when that source failed while another in
// the same poller succeeded (its events are still returned); a fully-failed
// poll returns an error from Poll instead. Nil/absent entries mean success.
type PollResult struct {
	Events    []*gridv1.Event
	PerSource map[string]error
	// SweepSuppress lists source ids whose fetch SUCCEEDED this tick but
	// whose disappearance sweep must be skipped anyway: the poller could not
	// compute that source's full current set (e.g. wildfire can't tell which
	// perimeters are standalone while the sibling CAL FIRE feed is down), so
	// an event missing from Events proves nothing. RecordAttempt still
	// records the success — health and lifecycle are deliberately separate.
	SweepSuppress []string
	// Superseded lists event ids this poll proves are GONE rather than merely
	// absent from Events — the poller knows exactly what replaced them. They
	// transition to RESOLVED immediately, bypassing the source's disappearance
	// grace, and only for sources whose fetch succeeded and wasn't suppressed.
	//
	// This is the deliberate INVERSE of SweepSuppress, and it does not weaken the
	// fail-loud invariant: the grace on an `expire` source exists because absence
	// is AMBIGUOUS (a perimeter upload lags, an alert drops at end-of-product).
	// When the poller can name the successor, absence is unambiguous, and holding
	// the old id ACTIVE for the full grace just shows the same hazard twice.
	//
	// Only populate this from positive evidence — never from "I didn't see it".
	// The one producer today: a fire whose FIRIS perimeter was standalone
	// (`firis:<name>`) and is now ADOPTED by a CAL FIRE incident (`calfire:<uuid>`),
	// where the perimeter is still in the feed and we know precisely where it went.
	Superseded []string
	// ReplacedBy optionally names, for ids in Superseded, the event id that
	// replaced each (retired id -> replacing id). The scheduler records it on
	// the retired event, in the same revision as the RESOLVED transition, where
	// the event's detail has a field for it (today WeatherAlertDetail's
	// replaced_by_event_id). Ids without an entry are retired without a pointer.
	ReplacedBy map[string]string
	// Retired lists event ids the poller's own CONFIGURATION says are over:
	// a mesh node its operator took out of service (grid.meshcore.retired).
	// They transition to RESOLVED from whatever status they hold, ACTIVE or
	// EXPIRED, and the poller stops emitting them, so nothing reactivates
	// them while the entry stands.
	//
	// Unlike Superseded this does not wait for a clean fetch: it is not read
	// off the feed, so a failed or suppressed source changes nothing about
	// it. The scheduler only accepts ids of the poller's own sources.
	Retired []string
	// MeshObservations is the mesh-node reception firehose drained from the push
	// source's buffer this tick (nil for every other poller). Receptions are
	// measurements, not events — the scheduler batch-inserts them into the
	// append-only observation store (Tier 0) in the same writer context as the
	// presence upserts, never touching the revisioned event path. See
	// docs/design/mesh-topology-design.md.
	MeshObservations []store.MeshObservation
	// MeshActivity is each node's activity clocks that ADVANCED this tick: when
	// we last received its own advert, and when we last received a packet it
	// relayed. Written in the same transaction as MeshObservations (one commit)
	// and merged by MAX, so a replay never moves a clock backwards. It is not
	// event content, so it never reaches the event blob; the API overlays it at
	// read time. See store.RecordMeshTick and the mesh section of
	// internal/ingest/AGENTS.md.
	MeshActivity []store.MeshActivity
	// MeshActivityUnwritten, when set, is called if MeshActivity could not be
	// written. The normalizer sends only clocks that moved since what it last
	// handed over, so it must forget that on a failed write, or a node that
	// goes quiet right after would keep the older time in the store for good.
	MeshActivityUnwritten func()
	// MeshTelemetry is this tick's monitor samples, appended to the mesh telemetry
	// archive in the same writer context as MeshObservations above. They are
	// MEASUREMENTS, not event content: the event carries the latest sample, this
	// carries every sample, and only the second can be graphed.
	//
	// The poller re-offers the same sample on every tick until a new report
	// arrives, so the insert is keyed on the monitor's own timestamp and ignores
	// duplicates — see store.InsertMeshTelemetry.
	MeshTelemetry []store.MeshTelemetrySample
	// MeshPushed is what monitored nodes sent their monitors by themselves
	// (store.InsertMeshPushed): offered on every tick while a report carries
	// them, stored once.
	MeshPushed []store.MeshPushedReading
	// MeshTelemetryRenames moves a node's archived samples from a provisional
	// prefix-derived key onto its full public key, applied BEFORE the insert.
	// Paired with Superseded: the same promotion retires the provisional event.
	MeshTelemetryRenames []MeshKeyRename
	// ForceWrite lists event ids whose HASH-EXCLUDED content changed this tick
	// and must be persisted even though the content hash did not move.
	//
	// The scheduler skips the write path entirely for hash-equal events
	// (shouldUpsert) — that skip is what keeps a 400-node mesh tick from opening
	// 400 pointless transactions. But some content is deliberately outside the
	// hash precisely BECAUSE it changes constantly and must not mint revisions:
	// mesh telemetry is the case this was added for. Such a field would otherwise
	// be written only on the ticks where something else about the event changed,
	// which for a fixed repeater is close to never — so a battery reading would
	// sit frozen at whatever was current the last time someone renamed the node.
	//
	// Listing an id here writes the blob WITHOUT minting a revision (the store's
	// hash-equal refresh path). Populate it sparingly and on a coalesced cadence,
	// not every tick: each id is a transaction, and on a network filesystem each
	// commit invalidates every reader's page cache.
	ForceWrite []string
	// Readings is for a poller whose events take readings: for an event id,
	// the test that says whether THIS event carries a reading newer than the
	// stored one (store.ReadingAdvanced; it is asked only when the two are
	// hash-equal). When it reports true and readings are on, the store keeps
	// the reading as a READING revision instead of writing it over the last
	// one. The ids must also be in ForceWrite, or a hash-equal event never
	// reaches the store. One producer today: burn status, one reading per
	// call to a burn line.
	Readings map[string]store.ReadingAdvanced
}

// MeshKeyRename names a node whose public key became known in full, so its
// archived telemetry can follow it.
type MeshKeyRename struct {
	From string // provisional prefix-derived key
	To   string // full public key
}

// NewEvent builds an event with the envelope fields every normalizer sets.
func NewEvent(id string, layer gridv1.Layer, sev gridv1.Severity, status gridv1.EventStatus, headline string) *gridv1.Event {
	return &gridv1.Event{
		Id:       id,
		Layer:    layer,
		Severity: sev,
		Status:   status,
		Headline: headline,
	}
}

// SeverityFromLabel maps a unified severity label ("INFO".."EXTREME", the
// shipped string scale from internal/hazards) onto the proto enum. Unknown
// labels map to INFO (rank 0), mirroring severityRank's default.
func SeverityFromLabel(label string) gridv1.Severity {
	if v, ok := gridv1.Severity_value[label]; ok {
		return gridv1.Severity(v)
	}
	return gridv1.Severity_INFO
}

// GeometryFromGeoJSON wraps a raw RFC 7946 geometry object with its derived
// bbox + centroid (promoted at ingest per spec §3, so the store can index
// without re-parsing).
func GeometryFromGeoJSON(raw []byte) (*gridv1.Geometry, error) {
	g, err := geojson.Parse(raw)
	if err != nil {
		return nil, err
	}
	minLat, minLng, maxLat, maxLng := g.Bbox()
	lat, lng := g.Centroid()
	return &gridv1.Geometry{
		Geojson:  raw,
		Bbox:     &gridv1.BoundingBox{MinLat: minLat, MinLng: minLng, MaxLat: maxLat, MaxLng: maxLng},
		Centroid: &gridv1.LatLng{Lat: lat, Lng: lng},
	}, nil
}

// GeometryFromPoint builds a Point geometry from internal (lat, lng). The
// encoded GeoJSON is trimmed to 5 decimals (~1.1 m, the repo convention);
// bbox/centroid keep full precision — they are indexing anchors, not wire data.
func GeometryFromPoint(lat, lng float64) *gridv1.Geometry {
	return &gridv1.Geometry{
		Geojson:  geojson.PointGeoJSON(lat, lng),
		Bbox:     &gridv1.BoundingBox{MinLat: lat, MinLng: lng, MaxLat: lat, MaxLng: lng},
		Centroid: &gridv1.LatLng{Lat: lat, Lng: lng},
	}
}

// geometryFromTyped assembles a geometry object from an upstream type + raw
// coordinates pair (the ArcGIS clients return them split) and derives
// bbox/centroid. Coordinates are passed through verbatim ([lng, lat] order,
// already simplified server-side).
func geometryFromTyped(geomType string, coords json.RawMessage) (*gridv1.Geometry, error) {
	if geomType == "" || len(coords) == 0 {
		return nil, fmt.Errorf("ingest: empty geometry")
	}
	t, err := json.Marshal(geomType)
	if err != nil {
		return nil, err
	}
	var raw []byte
	raw = append(raw, `{"type":`...)
	raw = append(raw, t...)
	raw = append(raw, `,"coordinates":`...)
	raw = append(raw, coords...)
	raw = append(raw, '}')
	return GeometryFromGeoJSON(raw)
}

// tsProto converts a time to a proto timestamp, nil for the zero value (so
// absent upstream times stay absent on the wire).
func tsProto(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// NewProvenance builds an event's provenance. Per-source constants (name,
// attribution) live with each normalizer and match the shipped envelope's
// Source blocks exactly. FetchedAt is stamped now — the content hash zeroes
// it, so a re-poll without content change never creates a revision.
func NewProvenance(sourceID, sourceName, attribution, sourceURL string) *gridv1.Provenance {
	return &gridv1.Provenance{
		SourceId:    sourceID,
		SourceName:  sourceName,
		Attribution: attribution,
		SourceUrl:   sourceURL,
		FetchedAt:   timestamppb.Now(),
	}
}

// errEmptyScope is what a poller returns when its configured scope is empty
// (no hazard/incident areas). It MUST be a hard Poll error, never a
// success-empty PollResult: a "successful" empty poll would let the
// scheduler's disappearance sweep RESOLVE every stored active event (a
// fabricated all-clear written into history) and RecordAttempt mark the
// source healthy — all from a config regression, with no fetch ever made.
func errEmptyScope(what string) error {
	return fmt.Errorf("ingest: no %s configured; refusing to poll an empty scope", what)
}

// unionBounds is the union bbox of the configured hazard areas — the single
// spatial scope ingest polls (per-area scoping happens at query time via the
// store's place joins). ok is false when no areas are configured.
func unionBounds(areas []config.HazardArea) (minLat, minLng, maxLat, maxLng float64, ok bool) {
	for i, a := range areas {
		b := a.Bounds
		if i == 0 {
			minLat, minLng, maxLat, maxLng = b.MinLatitude, b.MinLongitude, b.MaxLatitude, b.MaxLongitude
			continue
		}
		minLat = math.Min(minLat, b.MinLatitude)
		minLng = math.Min(minLng, b.MinLongitude)
		maxLat = math.Max(maxLat, b.MaxLatitude)
		maxLng = math.Max(maxLng, b.MaxLongitude)
	}
	return minLat, minLng, maxLat, maxLng, len(areas) > 0
}

// wildfireScope is the wildfire layer's rectangle: the hazard areas' union bbox
// grown by grid.wildfire.marginDegrees on every side. ok is false when no areas
// are configured (the caller must then fail loud — see errEmptyScope).
//
// Fire is deliberately the WIDEST source we ingest — wider than the
// CHP/Caltrans incident box, wider than the earthquake/evacuation box, which
// both stay on the bare hazards union. A fire outside the coverage footprint is
// a threat TO the footprint: it moves, it closes the roads out, and it is the
// one hazard where an hour of warning changes what people do. Scoping fire to
// the footprint itself (what we did before) meant a fire on the region's edge
// was invisible until it had already crossed the line.
func wildfireScope(cfg *config.Config) (config.GeoBounds, bool) {
	minLat, minLng, maxLat, maxLng, ok := unionBounds(cfg.Hazards.Areas)
	if !ok {
		return config.GeoBounds{}, false
	}
	m := cfg.Grid.Wildfire.Margin()
	return config.GeoBounds{
		MinLatitude:  math.Max(minLat-m, -90),
		MaxLatitude:  math.Min(maxLat+m, 90),
		MinLongitude: math.Max(minLng-m, -180),
		MaxLongitude: math.Min(maxLng+m, 180),
	}, true
}

// zonesMatch reports whether a zone-carrying record belongs to an area, by
// NWS forecast zone (same semantics as the shipped hazards builder):
//   - area has no configured zones -> matches (unscoped single-area deployment)
//   - record has no zones          -> matches (can't be scoped; keep it)
//   - otherwise                    -> the zone sets intersect
func zonesMatch(areaZones, recordZones []string) bool {
	if len(areaZones) == 0 || len(recordZones) == 0 {
		return true
	}
	set := make(map[string]bool, len(areaZones))
	for _, z := range areaZones {
		set[z] = true
	}
	for _, z := range recordZones {
		if set[z] {
			return true
		}
	}
	return false
}

// safeURL returns u only if it is an http(s) URL; upstream data is untrusted
// and a javascript:/data: URL rendered by a client is an XSS vector (the
// shipped hazards rule).
func safeURL(u string) string {
	u = strings.TrimSpace(u)
	if strings.HasPrefix(u, "https://") || strings.HasPrefix(u, "http://") {
		return u
	}
	return ""
}

// firstNonZeroTime returns the first time that isn't the zero value — for
// upstreams that publish the same fact in more than one column and populate
// whichever one they currently feel like.
func firstNonZeroTime(times ...time.Time) time.Time {
	for _, t := range times {
		if !t.IsZero() {
			return t
		}
	}
	return time.Time{}
}

// nonEmpty returns the first value that isn't blank.
func nonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
