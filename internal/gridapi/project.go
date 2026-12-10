package gridapi

import (
	"encoding/json"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/caloes"
	"github.com/sierragridteam/sierra-data/internal/hazards"
)

// ProjectEvents projects stored grid events onto the shipped GeoJSON envelope
// (docs/design/v2-implementation-plan.md T13). The output must stay byte-compatible
// with the live internal/hazards builders — internal/hazards/
// project_compat_test.go is the gate — modulo exactly the plan §5 exclusion
// list. Read the builders before changing any field here.
//
// layer is the shipped layer slug (hazards.Layer*); events not of an
// event-backed layer are skipped (condition layers are never store-backed).
// Lifecycle is the CALLER's concern: this projects whatever it is given, so a
// caller serving the live map must query only ACTIVE/SCHEDULED events.
func ProjectEvents(layer string, events []*gridv1.Event) []hazards.Feature {
	out := make([]hazards.Feature, 0, len(events))
	for _, ev := range events {
		var f hazards.Feature
		switch layer {
		case hazards.LayerWildfire:
			f = projectWildfire(ev)
		case hazards.LayerEvacuation:
			f = projectEvacuation(ev)
		case hazards.LayerWeatherAlert:
			f = projectWeatherAlert(ev)
		case hazards.LayerEarthquake:
			f = projectEarthquake(ev)
		case hazards.LayerRoadIncident:
			f = projectRoadIncident(ev)
		case hazards.LayerMesh:
			f = projectNetwork(ev)
		case hazards.LayerPower:
			f = projectPower(ev)
		default:
			continue // not an event-backed layer
		}
		out = append(out, f)
	}
	return out
}

// projectWildfire mirrors the shipped wildfires builder. The source block is a
// projection constant derived from the provenance source id (plan §5 item 5):
// CAL FIRE incidents (adopted-perimeter or point) emit the calfire block with
// the event's canonical URL; standalone FIRIS perimeters emit the firis block.
func projectWildfire(ev *gridv1.Event) hazards.Feature {
	d := ev.GetWildfire()
	p := baseProps(ev, hazards.LayerWildfire, "Wildfire")
	p.Status = lifecycleStatus(ev) // UPPERCASE lifecycle (ACTIVE/SCHEDULED/…); matches Event.status
	p.Effective = rfc3339(ev.GetEffective())
	p.UpdatedAt = rfc3339(ev.GetObservedAt())
	if ev.GetProvenance().GetSourceId() == "firis" {
		p.Source = hazards.Source{ID: "firis", Name: "CAL FIRE / FIRIS", Attribution: "CAL FIRE / FIRIS / NIFC"}
	} else {
		p.Source = hazards.Source{ID: "calfire", Name: "CAL FIRE", URL: safeURL(ev.GetCanonicalUrl()), Attribution: "CAL FIRE / FIRIS"}
	}
	p.Wildfire = &hazards.WildfireProps{
		Acres:        d.GetAcres(),
		Containment:  d.GetContainment(),
		County:       d.GetCounty(),
		Cause:        d.GetCause(),
		HasPerimeter: d.GetHasPerimeter(),
	}
	return feature(ev, p)
}

// projectEvacuation mirrors the shipped evacuations builder. properties.status
// is the coded evacuation LEVEL (ORDER|WARNING|ADVISORY|SHELTER_IN_PLACE), not
// the event lifecycle — that is the shipped contract. Description is the
// Cal OES PUBLIC_INFO carried verbatim (life-safety: never paraphrased). The
// per-feature source url deep-links into the specific Genasys zone when the
// ZONE_ID is Genasys-hosted, else the generic viewer (caloes.ZoneURL) — the
// same value the event's provenance carries. The layer-level
// metadata.source_url stays generic for the fail-loud contract.
func projectEvacuation(ev *gridv1.Event) hazards.Feature {
	d := ev.GetEvacuation()
	p := baseProps(ev, hazards.LayerEvacuation, "Evacuation")
	p.Description = ev.GetDescription()
	p.Status = d.GetLevel()
	p.UpdatedAt = rfc3339(ev.GetObservedAt())
	p.Source = hazards.Source{ID: "caloes", Name: "Cal OES", URL: caloes.ZoneURL(d.GetZoneId(), d.GetCounty()), Attribution: "Cal OES — reference only"}
	p.Evacuation = &hazards.EvacuationProps{
		ZoneID:    d.GetZoneId(),
		Level:     d.GetLevel(),
		EventType: d.GetEventType(),
		County:    d.GetCounty(),
	}
	return feature(ev, p)
}

// projectWeatherAlert mirrors the shipped weatherAlerts builder: null-geometry
// banner features (NWS zone alerts carry zones, not polygons — an event
// without geometry projects a null geometry), source name = the NWS sender from
// provenance.
//
// properties.status carries the lifecycle enum, same as every other layer. It
// was omitted here only to stay byte-compatible with the pre-2026-07 live
// builder, and that builder — and its compat gate — are gone. Omitting it had
// become actively harmful: the 2026-08-11 change made an advance watch report
// SCHEDULED until its onset precisely so consumers could tell a watch for
// Thursday from a warning in force now, and told them to read `status` to do
// it. A map client reading this layer had no such field, so every alert looked
// equally live.
func projectWeatherAlert(ev *gridv1.Event) hazards.Feature {
	d := ev.GetWeatherAlert()
	p := baseProps(ev, hazards.LayerWeatherAlert, "Weather alert")
	p.Description = ev.GetDescription()
	p.Status = lifecycleStatus(ev)
	p.Effective = rfc3339(ev.GetEffective())
	p.Expires = rfc3339(ev.GetExpires())
	p.Source = hazards.Source{ID: "nws", Name: ev.GetProvenance().GetSourceName()}
	p.Weather = &hazards.WeatherProps{
		Event: ev.GetCategory(), // NWS event name lives in the envelope category
		// The shipped block carried the api.AlertSource enum name; every stored
		// weather alert is NWS-sourced (OpenWeatherMap alerts were removed
		// 2026-07-04), so this is a projection constant.
		Source:      "NWS",
		Zones:       d.GetZones(),
		NWSSeverity: d.GetNwsSeverity(),
		Certainty:   d.GetCertainty(),
		Urgency:     d.GetUrgency(),
		Instruction: d.GetInstruction(),
	}
	return feature(ev, p)
}

// projectEarthquake mirrors the shipped earthquakes builder. updated_at rule
// (plan §5 item 4): ingest falls observed_at back to the event time when USGS
// never revised the record, and the shipped builder omitted updated_at exactly
// when the Updated stamp was zero — so the projection omits it when
// observed_at == effective.
func projectEarthquake(ev *gridv1.Event) hazards.Feature {
	d := ev.GetEarthquake()
	p := baseProps(ev, hazards.LayerEarthquake, "Earthquake")
	// Carried for the same reason as every other layer: `status` is the field
	// consumers are told to read, and a layer that omits it forces a client to
	// special-case which layers have it. A quake is always ACTIVE until it ages
	// out of the query window, so this is uniform rather than informative — but
	// uniform is the point.
	p.Status = lifecycleStatus(ev)
	p.Effective = rfc3339(ev.GetEffective())
	if obs, eff := ev.GetObservedAt(), ev.GetEffective(); obs != nil && !(eff != nil && obs.AsTime().Equal(eff.AsTime())) {
		p.UpdatedAt = rfc3339(obs)
	}
	p.Source = hazards.Source{ID: "usgs", Name: "USGS", URL: safeURL(ev.GetCanonicalUrl()), Attribution: "U.S. Geological Survey"}
	p.Earthquake = &hazards.EarthquakeProps{
		Magnitude: d.GetMagnitude(),
		DepthKm:   d.GetDepthKm(),
		Felt:      d.GetFelt(),
	}
	return feature(ev, p)
}

// projectRoadIncident projects CHP incidents and Caltrans closures.
// properties.status is the UPPERCASE lifecycle enum: ACTIVE, or SCHEDULED for
// a planned closure window that has not been set up yet.
//
// The source block follows the event's provenance, as wildfire's does. It was
// once a per-layer constant ("chp", "CHP / Caltrans", quickmap), kept for byte
// compatibility with a live builder that no longer exists. Once closures moved
// to the CWWP2 portal (2026-10), that constant credited the wrong feed and the
// wrong source id for most of the layer.
func projectRoadIncident(ev *gridv1.Event) hazards.Feature {
	d := ev.GetRoadIncident()
	p := baseProps(ev, hazards.LayerRoadIncident, "Road incident")
	// The GeoJSON envelope shows the readable narrative (event.summary), not the
	// raw verbatim original (event.description) — map popups stay readable; the
	// original is a /v1-event-only field. A CWWP2 closure has no AI narrative and
	// no raw original: its description is composed from structured fields, so it
	// IS the readable text.
	p.Description = ev.GetSummary()
	if p.Description == "" && d.GetClosure() != nil {
		p.Description = ev.GetDescription()
	}
	p.Status = lifecycleStatus(ev)
	p.Effective = rfc3339(ev.GetEffective())
	p.UpdatedAt = rfc3339(ev.GetObservedAt())
	p.Source = hazards.Source{ID: "chp", Name: "CHP / Caltrans", Attribution: "quickmap.dot.ca.gov"}
	if prov := ev.GetProvenance(); prov.GetSourceId() == "caltrans" {
		p.Source = hazards.Source{ID: "caltrans", Name: "Caltrans", Attribution: nonEmptyString(prov.GetAttribution(), "quickmap.dot.ca.gov")}
	}
	p.Incident = &hazards.IncidentProps{LogNumber: d.GetLogNumber()}
	if c := d.GetClosure(); c != nil {
		p.Incident.Closure = &hazards.ClosureProps{
			WindowID:              c.GetWindowId(),
			ClosureType:           c.GetClosureType(),
			WorkType:              c.GetWorkType(),
			LanesClosed:           c.GetLanesClosed(),
			TotalLanes:            c.GetTotalLanes(),
			EstimatedDelayMinutes: c.GetEstimatedDelayMinutes(),
			PlannedStart:          rfc3339(c.GetPlannedStart()),
			PlannedEnd:            rfc3339(c.GetPlannedEnd()),
			SetUpAt:               rfc3339(c.GetSetUpAt()),
		}
	}
	return feature(ev, p)
}

func nonEmptyString(s, fallback string) string {
	if s != "" {
		return s
	}
	return fallback
}

// projectNetwork projects a MeshCore mesh-node presence event. This is a new
// layer (no legacy live builder to stay byte-compatible with). The source block
// is the per-layer constant; per-feature signal metrics come from the volatile
// telemetry block. properties.status is the UPPERCASE lifecycle enum.
func projectNetwork(ev *gridv1.Event) hazards.Feature {
	d := ev.GetMesh()
	t := d.GetTelemetry()
	p := baseProps(ev, hazards.LayerMesh, "Mesh node")
	p.Status = lifecycleStatus(ev)
	p.UpdatedAt = rfc3339(ev.GetObservedAt())
	p.Source = hazards.Source{ID: "meshcore", Name: "MeshCore Mesh", URL: safeURL(ev.GetCanonicalUrl()), Attribution: "MeshCore community mesh"}
	p.Mesh = &hazards.MeshProps{
		PublicKey:     d.GetPublicKey(),
		NodeType:      d.GetNodeType(),
		Name:          d.GetName(),
		SNR:           wrapDouble(t.GetSnr()),
		RSSI:          wrapInt32(t.GetRssi()),
		HopCount:      wrapUint32(t.GetHopCount()),
		Gateways:      t.GetGateways(),
		LastHeardAt:   rfc3339(t.GetLastHeardAt()),
		LastRelayedAt: rfc3339(t.GetLastRelayedAt()),
		Reachability:  meshReachability(d.GetReachability()),
		Admin:         meshAdminProps(t.GetAdmin()),
	}
	return feature(ev, p)
}

// wrapDouble / wrapInt32 / wrapUint32 carry a wrapper's "unset" through to the
// GeoJSON layer as an omitted property rather than flattening it to zero. The
// whole point of the wrapper on the wire is lost if the projection unwraps it
// with GetValue(), which returns 0 for nil.
func wrapDouble(v *wrapperspb.DoubleValue) *float64 {
	if v == nil {
		return nil
	}
	f := v.GetValue()
	return &f
}

func wrapInt32(v *wrapperspb.Int32Value) *int32 {
	if v == nil {
		return nil
	}
	n := v.GetValue()
	return &n
}

func wrapUint32(v *wrapperspb.UInt32Value) *uint32 {
	if v == nil {
		return nil
	}
	n := v.GetValue()
	return &n
}

// meshReachability renders the reachability enum, omitting the unspecified case
// entirely. "no monitor watches this node" is not a reachability verdict, and
// emitting a placeholder for it would invite a client to render a node nobody
// checks as one that is fine.
func meshReachability(r gridv1.MeshReachability) string {
	switch r {
	case gridv1.MeshReachability_REACHABLE:
		return "REACHABLE"
	case gridv1.MeshReachability_UNREACHABLE:
		return "UNREACHABLE"
	default:
		return ""
	}
}

// meshAdminProps renders the operator-reported sample. The map layer carries a
// readable subset — battery, thermals, airtime and the headline counters; the
// full set (flood/direct splits, dup counts, queue overflows) stays on the event
// detail at /api/v1/events, where a diagnostician is looking, rather than
// inflating every feature in a map response.
func meshAdminProps(a *gridv1.MeshAdminTelemetry) *hazards.MeshAdminProps {
	if a == nil {
		return nil
	}
	return &hazards.MeshAdminProps{
		ReporterID:           a.GetReporterId(),
		ReportedAt:           rfc3339(a.GetReportedAt()),
		LastSuccessAt:        rfc3339(a.GetLastSuccessAt()),
		How:                  a.GetHow(),
		BatteryVolts:         doublePtr(a.BatteryVolts),
		BatteryPercent:       doublePtr(a.BatteryPercent),
		BatteryPercentSource: a.GetBatteryPercentSource(),
		TemperatureC:         doublePtr(a.TemperatureC),
		NoiseFloorDBm:        int32Ptr(a.NoiseFloorDbm),
		TxQueueLen:           int32Ptr(a.TxQueueLen),
		UptimeSeconds:        a.GetUptimeSeconds(),
		AirtimeMs:            a.GetAirtimeMs(),
		RxAirtimeMs:          a.GetRxAirtimeMs(),
		PacketsSent:          a.GetPacketsSent(),
		PacketsReceived:      a.GetPacketsReceived(),
		RecvErrors:           a.GetRecvErrors(),
	}
}

func doublePtr(v *wrapperspb.DoubleValue) *float64 {
	if v == nil {
		return nil
	}
	f := v.GetValue()
	return &f
}

func int32Ptr(v *wrapperspb.Int32Value) *int32 {
	if v == nil {
		return nil
	}
	i := v.GetValue()
	return &i
}

// Projection constants for the power layer (plan §5 item 5: the envelope's
// source block is derived from the provenance source id, not stored per event).
const (
	powerCategoryPSPS = "psps"
	powerKindOutage   = "Power outage"
	powerKindPSPS     = "Public Safety Power Shutoff"
)

// projectPower projects a PG&E outage or Public Safety Power Shutoff. This is a
// new layer (no legacy live builder to stay byte-compatible with). Both feeds
// share the layer because they answer one question — is the power on? — and the
// envelope `category` (unplanned|planned|psps) separates them; `kind` spells the
// distinction out for a client rendering a card title.
//
// properties.status is the UPPERCASE lifecycle enum, so an announced-but-not-yet
// started shutoff reads SCHEDULED and a live one reads ACTIVE.
func projectPower(ev *gridv1.Event) hazards.Feature {
	d := ev.GetPower()
	isPSPS := ev.GetCategory() == powerCategoryPSPS
	kind := powerKindOutage
	if isPSPS {
		kind = powerKindPSPS
	}
	p := baseProps(ev, hazards.LayerPower, kind)
	p.Status = lifecycleStatus(ev)
	p.Effective = rfc3339(ev.GetEffective())
	p.UpdatedAt = rfc3339(ev.GetObservedAt())
	if isPSPS {
		p.Source = hazards.Source{ID: "psps", Name: "PG&E PSPS", URL: safeURL(ev.GetCanonicalUrl()), Attribution: "Pacific Gas and Electric"}
	} else {
		p.Source = hazards.Source{ID: "pge", Name: "PG&E", URL: safeURL(ev.GetCanonicalUrl()), Attribution: "Pacific Gas and Electric"}
	}
	p.Power = &hazards.PowerProps{
		OutageID:                d.GetOutageId(),
		Cause:                   d.GetCause(),
		CustomersAffected:       d.GetCustomersAffected(),
		CrewStatus:              d.GetCrewStatus(),
		EstimatedRestoration:    rfc3339(d.GetEstimatedRestoration()),
		EventName:               d.GetEventName(),
		Stage:                   d.GetStage(),
		MedicalBaselineAffected: d.GetMedicalBaselineAffected(),
		DeEnergizationStart:     rfc3339(d.GetDeEnergizationStart()),
		DeEnergizationEnd:       rfc3339(d.GetDeEnergizationEnd()),
		AllClear:                rfc3339(d.GetAllClear()),
	}
	return feature(ev, p)
}

// --- shared projection plumbing ---

// baseProps fills the envelope fields every layer derives the same way:
// id/category/headline/area_label pass through from the event, severity is the
// enum name (the proto enum IS the shipped INFO..EXTREME scale) and its rank
// is the enum value (INFO=0 .. EXTREME=4, pinned by the proto). layer is the
// UPPERCASE enum name (ToUpper of the routing slug) so properties.layer reads
// identically to Event.layer on the /events RPCs; the lowercase slug lives only
// in URLs and the metadata block.
func baseProps(ev *gridv1.Event, layer, kind string) hazards.Properties {
	return hazards.Properties{
		ID:           ev.GetId(),
		Layer:        strings.ToUpper(layer),
		Kind:         kind,
		Category:     ev.GetCategory(),
		Severity:     ev.GetSeverity().String(),
		SeverityRank: int(ev.GetSeverity().Number()),
		Headline:     ev.GetHeadline(),
		AreaLabel:    ev.GetAreaLabel(),
		Summary:      ev.GetSummary(),
		Subhead:      ev.GetSubhead(),
		// Provenance only labels a summary that exists: an enhancement that
		// produced no summary has nothing on the feature to badge.
		SummaryEnhanced: summaryEnhanced(ev),
	}
}

// summaryEnhanced is the feature-level marker that the summary was written by a
// model, or nil when there is no summary or it did not come from a model.
func summaryEnhanced(ev *gridv1.Event) *hazards.SummaryEnhanced {
	e := ev.GetEnhancement()
	if ev.GetSummary() == "" || e == nil {
		return nil
	}
	return &hazards.SummaryEnhanced{EnhancedAt: rfc3339(e.GetEnhancedAt())}
}

// feature wraps props with the event's geometry as an RFC 7946 Feature.
func feature(ev *gridv1.Event, p hazards.Properties) hazards.Feature {
	return hazards.Feature{Type: "Feature", Geometry: geometryFromEvent(ev), Properties: p}
}

// geometryFromEvent decodes the stored RFC 7946 geometry bytes into the
// envelope Geometry WITHOUT re-encoding coordinates: the coordinates stay a
// json.RawMessage passed through verbatim (the shipped RawGeom convention), so
// upstream number formatting survives the store round-trip byte-for-byte. A
// missing geometry projects as null (banner feature, valid per the model).
func geometryFromEvent(ev *gridv1.Event) *hazards.Geometry {
	raw := ev.GetGeometry().GetGeojson()
	if len(raw) == 0 {
		return nil
	}
	var g struct {
		Type        string          `json:"type"`
		Coordinates json.RawMessage `json:"coordinates"`
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		// Ingest validated these bytes; unparseable here means a corrupt row —
		// degrade to a null-geometry banner rather than emit broken GeoJSON.
		return nil
	}
	return hazards.RawGeom(g.Type, g.Coordinates)
}

// lifecycleStatus renders the event lifecycle as the proto enum name
// (UPPERCASE "ACTIVE", "SCHEDULED", "RESOLVED", "EXPIRED") — the same value
// Event.status carries on the /events RPCs, so `status` reads identically
// across the JSON and GeoJSON surfaces.
func lifecycleStatus(ev *gridv1.Event) string {
	return ev.GetStatus().String()
}

// rfc3339 formats a proto timestamp as the shipped RFC 3339 string, "" for
// nil/zero (matching the builders' tsToRFC3339/tsOrEmpty omit-when-zero).
func rfc3339(ts *timestamppb.Timestamp) string {
	if ts == nil || ts.GetSeconds() == 0 {
		return ""
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

// safeURL keeps only http(s) URLs — the shipped builders scrub untrusted
// upstream URLs (javascript:/data: XSS vectors) and the projection re-applies
// the rule as defense in depth even though ingest already scrubbed.
func safeURL(u string) string {
	u = strings.TrimSpace(u)
	if strings.HasPrefix(u, "https://") || strings.HasPrefix(u, "http://") {
		return u
	}
	return ""
}
