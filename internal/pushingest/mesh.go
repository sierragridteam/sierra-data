package pushingest

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
)

// MeshStream is the stream name for operator-monitored MeshCore repeaters:
// POST /api/v1/ingest/mesh.repeater.
const MeshStream = "mesh.repeater"

// meshSchemaVersion is the payload contract this handler understands. The
// version lives in the BODY rather than the URL so a reporter's document is
// self-describing wherever it ends up (a file, a queue, a log) — the stream name
// says what kind of thing it is, the schema version says which revision of it.
const meshSchemaVersion = 1

// Bounds on an individual node id: a full public key or a prefix of one. The
// rule is shared with the read side (GET /api/v1/mesh/telemetry), so it lives
// in internal/clients/meshcore.
const (
	minNodeIDHex = meshcore.MinNodeIDHex
	maxNodeIDHex = meshcore.MaxNodeIDHex
)

// MeshNodeReport is one monitor's view of one node, normalized and
// clock-clamped. It is the unit the mesh normalizer merges with MQTT presence.
type MeshNodeReport struct {
	ReporterID string
	Priority   int
	PlaceIDs   []string
	// Enumerates: the reporter lists nodes it was explicitly asked to track
	// (config.Reporter.Enumerates).
	Enumerates bool

	// NodeID is the reported identifier, lowercased hex — a FULL public key or,
	// far more often, a prefix of one. Resolving a prefix to the full key is the
	// normalizer's job (it owns the node catalog); this package never guesses.
	NodeID string
	Name   string

	// ReceivedAt is our clock: when the report was accepted. It is the ceiling
	// for every reporter-supplied timestamp below, so a monitor with a skewed
	// clock can never claim to have seen something in the future.
	ReceivedAt  time.Time
	ReportedAt  time.Time // report generation time (generated_at)
	LastAttempt time.Time // monitor's last attempt on this node
	LastSuccess time.Time // monitor's last successful read; zero if never

	// Telemetry is the sample read off the node, or NIL when the monitor has
	// never reached it. Nil rather than a zeroed struct is the point: "never
	// read" and "read as zero" are different facts, and a row of zero counters
	// would assert the second.
	//
	// It is the proto message itself rather than an intermediate struct. The
	// wire shape belongs to the reporter and the proto is our normalized one;
	// a third representation in between bought nothing but two copies of every
	// field. Treat it as immutable once buffered — the normalizer only reads it.
	Telemetry *gridv1.MeshAdminTelemetry

	// ReadVia is the gateway nodes (lowercased hex keys or prefixes) the
	// monitor says it has read this node through. Empty when it states none.
	ReadVia []string

	// Pushed is what the node sent the monitor by itself lately (the report
	// repeats them for a while; the archive stores each once).
	Pushed []PushedReading
}

// PushedReading is one telemetry push from a node, as its monitor received
// it. A value is nil when that push did not carry it.
type PushedReading struct {
	At           time.Time
	BatteryVolts *float64
	TemperatureC *float64
}

// MeshSnapshot is what the normalizer reads each tick.
type MeshSnapshot struct {
	// Reports holds the buffered reports from reporters that are currently OK.
	// A STALE or DEAD reporter's reports are deliberately EXCLUDED: replaying a
	// silent monitor's last set would refresh last_seen_at and fabricate liveness
	// for nodes nobody has checked on in hours. Absence here is honest, and it
	// does not blank anything either: the normalizer carries the last readings
	// forward while the monitor is silent (MonitorSilent).
	Reports []MeshNodeReport
	// Reporters is every configured mesh reporter's health, for the source rows.
	Reporters []ReporterHealth
	// SuppressSweep is true while a mesh.packet forwarder is STALE. A forwarder
	// is a door for mesh evidence (signed adverts), like a broker, so nodes only
	// it heard would age out for OUR reason. A mesh.repeater monitor never sets
	// it: monitors are additional data, not presence (see MonitorSilent).
	SuppressSweep bool
	// MonitorSilent is true while a mesh.repeater monitor is STALE or has not
	// reported since this process started. The normalizer then carries each
	// node's last monitor readings (reachability, admin telemetry) forward
	// instead of blanking them, so a restart or a monitor hiccup mints no
	// revision. A DEAD monitor's readings are dropped: by then we no longer know.
	MonitorSilent bool
	// Live counts reporters currently OK. Zero means push contributes nothing
	// this tick, which (with no MQTT broker connected) is what makes the poll
	// fail loud rather than report an empty mesh.
	Live int

	// PacketReporters is every reporter authorized for mesh.packet, for the
	// source rows, and PacketLive counts those currently OK. A packet forwarder
	// is a door into the MeshCore registry, not a source of reports: its packets
	// are already in the registry by the time the normalizer looks, so a live
	// forwarder keeps the registry's Snapshot in play when no MQTT broker is
	// connected, and a STALE one sets SuppressSweep — the nodes only it heard
	// are about to age out for OUR reason.
	PacketReporters []ReporterHealth
	PacketLive      int
}

// meshPayload is the wire contract, matching the document an operator monitor
// already generates. Every numeric is a pointer because the source emits JSON
// null for "I could not read this" — and null must not decode to zero.
type meshPayload struct {
	SchemaVersion int              `json:"schema_version"`
	GeneratedAt   string           `json:"generated_at"`
	Repeaters     []meshRepeaterIn `json:"repeaters"`
}

type meshRepeaterIn struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	LastAttempt *int64 `json:"last_attempt"`
	LastSuccess *int64 `json:"last_success"`

	BatteryVoltage       *float64 `json:"battery_voltage"`
	BatteryPercent       *float64 `json:"battery_percent"`
	BatteryPercentSource string   `json:"battery_percent_source"`
	TemperatureC         *float64 `json:"temperature_c"`
	Humidity             *float64 `json:"humidity"`
	Pressure             *float64 `json:"pressure"`
	UptimeS              *int64   `json:"uptime_s"`
	AirtimeMs            *int64   `json:"airtime_ms"`
	RxAirtimeMs          *int64   `json:"rx_airtime_ms"`
	NoiseFloorDBm        *int32   `json:"noise_floor_dbm"`
	LastRSSIdBm          *int32   `json:"last_rssi_dbm"`
	LastSNRdB            *float64 `json:"last_snr_db"`
	TxQueueLen           *int32   `json:"tx_queue_len"`
	NbSent               *int64   `json:"nb_sent"`
	NbRecv               *int64   `json:"nb_recv"`
	SentFlood            *int64   `json:"sent_flood"`
	SentDirect           *int64   `json:"sent_direct"`
	RecvFlood            *int64   `json:"recv_flood"`
	RecvDirect           *int64   `json:"recv_direct"`
	DirectDups           *int64   `json:"direct_dups"`
	FloodDups            *int64   `json:"flood_dups"`
	FullEvts             *int64   `json:"full_evts"`
	RecvErrors           *int64   `json:"recv_errors"`

	// Online is the monitor's own boolean. We deliberately do NOT use it for the
	// hashed reachability field: it flips per poll on a marginal repeater, and
	// every flip would mint a revision. Reachability is derived from
	// last_success's age instead, which has hysteresis built in. Kept in the
	// contract because rejecting a field the reporter already sends would be
	// gratuitous, and it is useful in logs.
	Online *bool `json:"online"`

	// ReadVia names the monitor's own radios (gateway nodes, by public key or
	// prefix) it has read this node through. Optional: a monitor with one
	// vantage point has nothing to say here.
	ReadVia []string `json:"read_via"`
	// Via is the one of them that took THIS reading (the read at
	// last_success). Optional, like read_via.
	Via string `json:"via"`
	// How says what last_success was when it was not a read of the node's
	// status: "push", the node sent telemetry by itself, or "alive", the
	// node answered the monitor without being read. Either way the entry's
	// values are the latest the monitor has, not a read at last_success.
	// Optional; absent or empty is a read.
	How string `json:"how"`
	// ReadAt is when the status the entry's values come from was read, for
	// an entry whose how says last_success was something else (unix
	// seconds). Optional; without it such an entry's values have no known
	// time and are never preferred over, or archived as, a read.
	ReadAt *int64 `json:"read_at"`
	// Pushes is what the node sent by itself lately. Optional. Repeating one
	// in later reports is harmless and expected: the next report may be the
	// first to get through.
	Pushes []meshPushIn `json:"pushes"`
}

type meshPushIn struct {
	At             *int64   `json:"at"`
	BatteryVoltage *float64 `json:"battery_voltage"`
	TemperatureC   *float64 `json:"temperature_c"`
}

// maxPushes bounds the pushed readings one entry may carry.
const maxPushes = 32

// maxPushAge is how old a pushed reading may be when it is reported.
const maxPushAge = 24 * time.Hour

// ingestMesh parses, validates and buffers one mesh.repeater report. It returns
// the number of accepted and rejected nodes plus per-node warnings; a malformed
// ENVELOPE is an error (the whole request is rejected), while a malformed NODE
// is a warning (the rest of the report still lands). A monitor that adds a
// repeater with a typo'd id should not lose the other eight.
func (r *Registry) ingestMesh(_ context.Context, rep *reporter, body []byte, maxItems int) (accepted int, warnings []string, err error) {
	payload, err := decodeJSON[meshPayload](body)
	if err != nil {
		return 0, nil, err
	}
	if payload.SchemaVersion != meshSchemaVersion {
		return 0, nil, fmt.Errorf("unsupported schema_version %d (want %d)",
			payload.SchemaVersion, meshSchemaVersion)
	}
	if len(payload.Repeaters) > maxItems {
		return 0, nil, fmt.Errorf("report carries %d repeaters, limit is %d",
			len(payload.Repeaters), maxItems)
	}

	now := r.now()
	generatedAt := clampPast(parseRFC3339(payload.GeneratedAt), now)

	set := make(map[string]MeshNodeReport, len(payload.Repeaters))
	for i, in := range payload.Repeaters {
		id := strings.ToLower(strings.TrimSpace(in.ID))
		if !validNodeID(id) {
			warnings = append(warnings, fmt.Sprintf(
				"repeaters[%d]: id %q is not %d-%d hex characters; skipped",
				i, in.ID, minNodeIDHex, maxNodeIDHex))
			continue
		}
		if _, dup := set[id]; dup {
			warnings = append(warnings, fmt.Sprintf("repeaters[%d]: duplicate id %q; keeping the first", i, id))
			continue
		}

		nr := MeshNodeReport{
			ReporterID:  rep.cfg.ID,
			Priority:    rep.cfg.Priority,
			PlaceIDs:    rep.cfg.PlaceIDs,
			Enumerates:  rep.cfg.Enumerates,
			NodeID:      id,
			Name:        strings.TrimSpace(in.Name),
			ReceivedAt:  now,
			ReportedAt:  generatedAt,
			LastAttempt: clampPast(unixOrZero(in.LastAttempt), now),
			LastSuccess: clampPast(unixOrZero(in.LastSuccess), now),
		}
		// A sample exists only if the monitor actually got a reading. Without
		// this gate a never-reached node (every metric null) would be published
		// with zeroed counters, asserting that it has sent and received nothing.
		// The gateway of this reading is one of the gateways it is read through.
		last := strings.ToLower(strings.TrimSpace(in.Via))
		if last != "" && (!validNodeID(last) || last == id) {
			warnings = append(warnings, fmt.Sprintf("repeaters[%d]: via %q is not another node's id; ignored", i, in.Via))
			last = ""
		}
		if !nr.LastSuccess.IsZero() && hasAnyMetric(in) {
			nr.Telemetry = adminProto(in, nr)
			nr.Telemetry.Via = last
			switch how := strings.ToLower(strings.TrimSpace(in.How)); how {
			case "":
				nr.Telemetry.ReadAt = nr.Telemetry.LastSuccessAt
			case HowPush, HowAlive:
				nr.Telemetry.How = how
				if at := clampPast(unixOrZero(in.ReadAt), nr.LastSuccess); !at.IsZero() {
					nr.Telemetry.ReadAt = timestamppb.New(at)
				}
			default:
				nr.Telemetry.ReadAt = nr.Telemetry.LastSuccessAt
				warnings = append(warnings, fmt.Sprintf("repeaters[%d]: how %q is not \"push\" or \"alive\"; taken as a read", i, in.How))
			}
		}
		badPushes := 0
		for _, pi := range in.Pushes {
			// A time ahead of ours is left for a later report, when it has
			// passed: clamping it to now would store the push again under
			// each report's time. One older than a day is not recent.
			at := unixOrZero(pi.At)
			if at.IsZero() || at.After(now) || now.Sub(at) > maxPushAge ||
				(pi.BatteryVoltage == nil && pi.TemperatureC == nil) || len(nr.Pushed) >= maxPushes {
				badPushes++
				continue
			}
			nr.Pushed = append(nr.Pushed, PushedReading{At: at, BatteryVolts: pi.BatteryVoltage, TemperatureC: pi.TemperatureC})
		}
		if badPushes > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"repeaters[%d]: %d pushes entries have no at, an at ahead of this server's clock or over a day old, no value, or exceed the limit of %d; ignored",
				i, badPushes, maxPushes))
		}
		all := in.ReadVia
		if last != "" {
			all = append([]string{last}, all...)
		}
		via, bad := readVia(all, id)
		nr.ReadVia = via
		if bad > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"repeaters[%d]: %d read_via entries are not node ids, name the node itself, or exceed the limit of %d; ignored",
				i, bad, maxReadVia))
		}
		set[id] = nr
	}

	r.mu.Lock()
	// REPLACE, never merge: a report is this reporter's complete current set, the
	// same contract PollResult.Events has with the disappearance sweep. Merging
	// would make a node immortal the moment a monitor stopped listing it.
	r.mesh[rep.cfg.ID] = set
	rep.lastAcceptedAt = now
	rep.lastAcceptedByStream[MeshStream] = now
	rep.lastError = ""
	rep.reports++
	r.mu.Unlock()

	return len(set), warnings, nil
}

// MeshReports returns the current snapshot for the mesh normalizer.
func (r *Registry) MeshReports() MeshSnapshot {
	if r == nil {
		return MeshSnapshot{}
	}
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()

	var snap MeshSnapshot
	for _, rep := range r.order {
		if !rep.streams[MeshStream] && !rep.streams[MeshPacketStream] {
			continue
		}
		// Health is per reporter, not per stream: a reporter that posts on either
		// stream is alive. A reporter on both streams appears in both lists below
		// with the same health, and the normalizer folds them onto one source row.
		h := r.healthLocked(rep, now)
		if rep.streams[MeshStream] {
			snap.Reporters = append(snap.Reporters, h)
			switch h.State {
			case ReporterOK:
				snap.Live++
				for _, nr := range r.mesh[rep.cfg.ID] {
					snap.Reports = append(snap.Reports, nr)
				}
			case ReporterStale, ReporterUnknown:
				// Silent (or not heard from since this process started):
				// contribute nothing. Deliberately NOT a sweep suppression: a
				// monitor is additional data about nodes the mesh establishes,
				// never what keeps the layer's lifecycle alive, so its silence
				// must not freeze every mesh node's expiry. The normalizer
				// carries its last readings forward instead (MonitorSilent).
				snap.MonitorSilent = true
			case ReporterDead:
				// Silent long enough that we must admit we no longer know.
			}
		}
		if rep.streams[MeshPacketStream] {
			snap.PacketReporters = append(snap.PacketReporters, h)
			switch h.State {
			case ReporterOK:
				snap.PacketLive++
			case ReporterStale:
				snap.SuppressSweep = true
			case ReporterDead, ReporterUnknown:
			}
		}
	}
	return snap
}

// adminProto maps one reporter's wire fields onto the canonical telemetry
// message. This is the ONLY place the two vocabularies meet — the reporter's
// names ("nb_sent") on one side, ours ("packets_sent") on the other — which is
// what a per-stream schema_version is for.
//
// Gauges become wrapper types so a metric the device did not report (a repeater
// with no humidity sensor) stays ABSENT rather than becoming a plausible zero.
// Counters are plain: they are only set alongside a successful read, where zero
// is a real measurement.
func adminProto(in meshRepeaterIn, nr MeshNodeReport) *gridv1.MeshAdminTelemetry {
	a := &gridv1.MeshAdminTelemetry{
		ReporterId:           nr.ReporterID,
		BatteryPercentSource: strings.TrimSpace(in.BatteryPercentSource),
		BatteryVolts:         doubleValue(in.BatteryVoltage),
		BatteryPercent:       doubleValue(in.BatteryPercent),
		TemperatureC:         doubleValue(in.TemperatureC),
		Humidity:             doubleValue(in.Humidity),
		Pressure:             doubleValue(in.Pressure),
		NoiseFloorDbm:        int32Value(in.NoiseFloorDBm),
		LastSnrDb:            doubleValue(in.LastSNRdB),
		LastRssiDbm:          int32Value(in.LastRSSIdBm),
		TxQueueLen:           int32Value(in.TxQueueLen),
		UptimeSeconds:        deref(in.UptimeS),
		AirtimeMs:            deref(in.AirtimeMs),
		RxAirtimeMs:          deref(in.RxAirtimeMs),
		PacketsSent:          deref(in.NbSent),
		PacketsReceived:      deref(in.NbRecv),
		SentFlood:            deref(in.SentFlood),
		SentDirect:           deref(in.SentDirect),
		RecvFlood:            deref(in.RecvFlood),
		RecvDirect:           deref(in.RecvDirect),
		DirectDups:           deref(in.DirectDups),
		FloodDups:            deref(in.FloodDups),
		FullEvents:           deref(in.FullEvts),
		RecvErrors:           deref(in.RecvErrors),
	}
	if !nr.ReportedAt.IsZero() {
		a.ReportedAt = timestamppb.New(nr.ReportedAt)
	}
	if !nr.LastSuccess.IsZero() {
		a.LastSuccessAt = timestamppb.New(nr.LastSuccess)
	}
	if !nr.LastAttempt.IsZero() {
		a.LastAttemptAt = timestamppb.New(nr.LastAttempt)
	}
	return a
}

func doubleValue(v *float64) *wrapperspb.DoubleValue {
	if v == nil {
		return nil
	}
	return wrapperspb.Double(*v)
}

func int32Value(v *int32) *wrapperspb.Int32Value {
	if v == nil {
		return nil
	}
	return wrapperspb.Int32(*v)
}

// What a report's how may say (MeshAdminTelemetry.how).
const (
	HowPush  = "push"
	HowAlive = "alive"
)

// maxReadVia bounds the gateways one node's report may name.
const maxReadVia = 16

// readVia normalizes a node's read_via list: lowercased, deduplicated, sorted,
// valid node ids only, never the node itself. bad counts the entries dropped.
func readVia(in []string, self string) (out []string, bad int) {
	seen := map[string]bool{}
	for _, v := range in {
		v = strings.ToLower(strings.TrimSpace(v))
		switch {
		case seen[v]:
		case !validNodeID(v) || v == self || len(seen) >= maxReadVia:
			bad++
		default:
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out, bad
}

// validNodeID accepts an even-length lowercase hex string within the bounds a
// pubkey prefix can meaningfully carry.
func validNodeID(id string) bool { return meshcore.ValidNodeID(id) }

func hasAnyMetric(in meshRepeaterIn) bool {
	return in.BatteryVoltage != nil || in.BatteryPercent != nil || in.TemperatureC != nil ||
		in.Humidity != nil || in.Pressure != nil || in.UptimeS != nil || in.AirtimeMs != nil ||
		in.RxAirtimeMs != nil || in.NoiseFloorDBm != nil || in.LastRSSIdBm != nil ||
		in.LastSNRdB != nil || in.TxQueueLen != nil || in.NbSent != nil || in.NbRecv != nil
}

func deref(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

func unixOrZero(v *int64) time.Time {
	if v == nil || *v <= 0 {
		return time.Time{}
	}
	return time.Unix(*v, 0).UTC()
}

func parseRFC3339(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// clampPast caps a reporter-supplied stamp at our own clock.
//
// A monitor's clock is not ours, and mesh deployments have a documented history
// of skew (the MQTT path already refuses to trust node-stamped advert times for
// exactly this reason). A future stamp that survived here would propagate into
// last_seen_at and keep a node alive past any grace, so the ceiling is applied
// once, at the boundary, rather than defended against everywhere downstream.
func clampPast(t, now time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	if t.After(now) {
		return now
	}
	return t
}
