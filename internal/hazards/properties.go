package hazards

// Layer identifiers (docs/design/hazard-aggregation-design.md §4.4).
const (
	LayerRoadIncident = "road_incident"
	LayerRoadSegment  = "road_segment"
	LayerChainControl = "chain_control"
	LayerWeatherAlert = "weather_alert"
	LayerFireWeather  = "fire_weather"
	LayerEarthquake   = "earthquake"
	LayerWildfire     = "wildfire"
	LayerEvacuation   = "evacuation"
	LayerMesh         = "mesh_node"
	LayerMeshLink     = "mesh_link"
	// LayerPower carries BOTH electric outages and Public Safety Power
	// Shutoffs — they are one question to a reader ("is the power on?") and the
	// per-feature `category` (unplanned|planned|psps) separates them. The slug
	// deliberately matches the Layer enum name so properties.layer ("POWER")
	// reads identically to Event.layer on the /events RPCs.
	LayerPower = "power"
	// LayerBurnStatus is per-county residential burning status. It is NOT a map
	// layer: the events carry no geometry (burn status is an administrative fact
	// about a county, expressed through preset place_ids), so it appears in
	// layerSourceIDs for source health but deliberately not in eventLayers.
	LayerBurnStatus = "burn_status"
	// LayerMessageSign is what each Caltrans changeable message sign is
	// showing — context, never a hazard: every feature is INFO.
	LayerMessageSign = "message_sign"
	// LayerCamera is the Caltrans traffic cameras near a place: reference
	// views, not hazards — every feature is INFO, and the layer never feeds the
	// place summary. Same cameras, same radius, as GET /api/v1/cameras?place=.
	LayerCamera = "camera"
)

// Properties is the common envelope shared by every hazard feature, plus a
// namespaced per-kind block (only the relevant one is set).
type Properties struct {
	ID           string `json:"id"`
	Layer        string `json:"layer"`
	Kind         string `json:"kind"`
	Category     string `json:"category,omitempty"`
	Severity     string `json:"severity"`
	SeverityRank int    `json:"severityRank"`
	Headline     string `json:"headline"`
	Description  string `json:"description,omitempty"`
	// Summary is the event's AI-written plain-language summary, the same value
	// as Event.summary on /api/v1/events. Omitted (never "") when the event has
	// none, so a client can fall back to description. SummaryEnhanced is set
	// alongside it when a model wrote it, so a client can label it as such.
	Summary         string           `json:"summary,omitempty"`
	SummaryEnhanced *SummaryEnhanced `json:"summaryEnhanced,omitempty"`
	// Subhead is Event.subhead: what is particular to this event among events
	// with the same headline (today only on weather_alert, where one NWS
	// product arrives as several alerts). Omitted (never "") when the event
	// has none. A model wrote it when the event's enhancement.fields lists
	// `subhead` (/api/v1/events/{id}); the feature does not carry that.
	Subhead   string `json:"subhead,omitempty"`
	Status    string `json:"status,omitempty"`
	Effective string `json:"effective,omitempty"`
	Expires   string `json:"expires,omitempty"`
	UpdatedAt string `json:"updatedAt,omitempty"`
	AreaLabel string `json:"areaLabel,omitempty"`
	Source    Source `json:"source"`

	// Per-kind typed blocks (exactly one populated).
	Incident     *IncidentProps     `json:"incident,omitempty"`
	Road         *RoadProps         `json:"road,omitempty"`
	ChainControl *ChainControlProps `json:"chainControl,omitempty"`
	Weather      *WeatherProps      `json:"weather,omitempty"`
	FireWeather  *FireWeatherProps  `json:"fireWeather,omitempty"`
	Earthquake   *EarthquakeProps   `json:"earthquake,omitempty"`
	Wildfire     *WildfireProps     `json:"wildfire,omitempty"`
	Evacuation   *EvacuationProps   `json:"evacuation,omitempty"`
	Mesh         *MeshProps         `json:"mesh,omitempty"`
	MeshLink     *MeshLinkProps     `json:"meshLink,omitempty"`
	Power        *PowerProps        `json:"power,omitempty"`
	MessageSign  *MessageSignProps  `json:"messageSign,omitempty"`
	Camera       *CameraProps       `json:"camera,omitempty"`
}

// SummaryEnhanced is the minimal provenance of a machine-written summary: when
// the model ran. The model name and its I/O stay on /api/v1/events.
type SummaryEnhanced struct {
	EnhancedAt string `json:"enhancedAt,omitempty"`
}

// Source identifies the upstream feed a feature came from.
type Source struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	URL         string `json:"url,omitempty"`
	Attribution string `json:"attribution,omitempty"`
	FetchedAt   string `json:"fetchedAt,omitempty"`
}

// IncidentProps is the road_incident kind block.
type IncidentProps struct {
	LogNumber string `json:"logNumber,omitempty"`
	// Closure is set on Caltrans planned closures (CWWP2) only.
	Closure *ClosureProps `json:"closure,omitempty"`
}

// ClosureProps is one Caltrans planned lane-closure window (the store's
// grid.v1.LaneClosureDetail, trimmed to what a map popup or list row shows).
// plannedEnd is an estimate crews overrun: an ACTIVE closure past it is still
// in place until Caltrans records it picked up.
type ClosureProps struct {
	WindowID              string `json:"windowId"`
	ClosureType           string `json:"closureType,omitempty"`
	WorkType              string `json:"workType,omitempty"`
	LanesClosed           string `json:"lanesClosed,omitempty"`
	TotalLanes            int32  `json:"totalLanes,omitempty"`
	EstimatedDelayMinutes int32  `json:"estimatedDelayMinutes,omitempty"`
	PlannedStart          string `json:"plannedStart,omitempty"`
	PlannedEnd            string `json:"plannedEnd,omitempty"`
	SetUpAt               string `json:"setUpAt,omitempty"`
}

// RoadProps is the road_segment kind block. The numeric fields are pointers so a
// segment with no live data yet (the source hasn't reported) omits them entirely,
// distinct from a genuine 0 (e.g. zero delay on a clear road).
type RoadProps struct {
	RoadID          string `json:"roadId"`
	Congestion      string `json:"congestion,omitempty"`
	DelayMinutes    *int32 `json:"delayMinutes,omitempty"`
	DurationMinutes *int32 `json:"durationMinutes,omitempty"`
	DistanceKm      *int32 `json:"distanceKm,omitempty"`
	// StatusSince is when the segment entered its current status, from the
	// Grid's own samples (RFC 3339). StatusSinceAtLeast: the status already
	// held at the first sample we have, so it began no later than this.
	// Omitted until the segment has been sampled.
	StatusSince        string `json:"statusSince,omitempty"`
	StatusSinceAtLeast bool   `json:"statusSinceAtLeast,omitempty"`
	// TypicalMinutes is the median travel time when OPEN over the last eight
	// weeks of samples, at this hour of the week when there are enough of
	// those (TypicalBasis HOUR_OF_WEEK), else across all hours (ALL_HOURS).
	// Omitted until there are enough samples.
	TypicalMinutes *int32 `json:"typicalMinutes,omitempty"`
	TypicalBasis   string `json:"typicalBasis,omitempty"`
	// StatusCauses are the items that set a non-OPEN status, so a client can
	// draw the part of the segment they cover instead of painting all of it.
	// Omitted when OPEN.
	StatusCauses []RoadStatusCauseProps `json:"statusCauses,omitempty"`
	// Beyond are the named seasonal closures past one of the segment's ends
	// that are in effect (the Ebbetts Pass winter closure past Bear Valley).
	// They do not change the segment's status. Omitted when there are none.
	Beyond []RoadBeyondProps `json:"beyond,omitempty"`
	// Chains are the chain-control stretches (R1, R2, R3) that lie on this
	// road, one entry per stretch, highest level first. They do not change
	// the segment's status or severity: a road under R2 is OPEN.
	//
	// A pointer, because absent and empty say different things. Absent: not
	// known (the chain-control read failed or could not vouch for this
	// highway, or the road has no measured path to place signs on). Present
	// and empty: Caltrans reports no chain requirement on this road. An error
	// never becomes a 0, so never set this to an empty list on a failed read.
	Chains *[]RoadChainProps `json:"chains,omitempty"`
}

// RoadChainProps is one chain-control stretch that lies on a road segment.
// Every field is the stretch's own, as the chain_control layer's feature for
// it carries it (chainStretchFeature): the stretch is not clipped to the road.
type RoadChainProps struct {
	Level string `json:"level"` // R1 | R2 | R3
	// EventID is the stretch's id: the chain_control feature's id, and the
	// /api/v1/events id while the stretch is recorded as an event.
	EventID  string `json:"eventId"`
	Headline string `json:"headline"`
	// From and To are the whole stretch's two ends (low end first), which
	// may be past the road's own ends.
	From string `json:"from"`
	To   string `json:"to"`
	// Since is the stretch's earliest sign (RFC 3339), omitted when no sign
	// in it reports a time.
	Since string `json:"since,omitempty"`
	// Inferred is the stretch's chainControl.inferred. Always written.
	Inferred bool `json:"inferred"`
}

// RoadBeyondProps is one named seasonal closure past a segment's end.
type RoadBeyondProps struct {
	Name   string `json:"name"`   // the closure's configured name
	Status string `json:"status"` // CLOSED
	// Side: END (past the segment's destination) or START (before its origin).
	Side string `json:"side"`
	// Seasonal says this is a closure that recurs every year at this place
	// and is expected at this time of year: a standing condition, to show as
	// context and not as a hazard. Always true today.
	Seasonal bool `json:"seasonal"`
	// Severity is the closure's own: INFO, because it is seasonal. The
	// segment's severity does not include it.
	Severity     string `json:"severity"`
	SeverityRank int    `json:"severityRank"`
	// Headline says it in one line without calling the segment closed: "Hwy
	// 4: Ebbetts Pass winter closure (past Bear Valley) — snow".
	Headline    string `json:"headline"`
	Source      string `json:"source"` // road_condition
	Description string `json:"description,omitempty"`
	Reason      string `json:"reason,omitempty"`
	// From and To are where it applies, in the source's words.
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
}

// RoadStatusCauseProps is one item that set a road segment's status.
type RoadStatusCauseProps struct {
	Status string `json:"status"` // CLOSED | RESTRICTED
	// Source: incident (CHP), lane_closure (Caltrans), road_condition
	// (Caltrans highway-conditions text, which has no position).
	Source   string `json:"source"`
	SourceID string `json:"sourceId,omitempty"` // CHP log number or Caltrans closure id
	// EventID is the matching /api/v1/events id when known (CHP incidents).
	EventID     string `json:"eventId,omitempty"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	// Begin and End are [lng, lat]. End only for a closure with an extent.
	Begin []float64 `json:"begin,omitempty"`
	End   []float64 `json:"end,omitempty"`
	// Extent: SPAN (fromKm..toKm; a closure running past the segment is cut
	// at the segment's end),
	// POINT (one place: fromKm = toKm), UNKNOWN (no position on the segment,
	// e.g. a text-only condition; the segment's whole status rests on it but
	// where it applies is not known).
	Extent string `json:"extent"`
	// FromKm and ToKm are distances along the segment from its start (the
	// configured origin), present when Extent is SPAN or POINT.
	FromKm *float64 `json:"fromKm,omitempty"`
	ToKm   *float64 `json:"toKm,omitempty"`
}

// ChainControlProps is the chain_control kind block. A chain requirement is
// one feature per STRETCH of highway (From, To and Signs set); a road closure
// or a cc.kml truck/hold level is one feature per reported point (they are
// not).
type ChainControlProps struct {
	Level   string `json:"level,omitempty"` // R1 | R2 | R3
	Highway string `json:"highway,omitempty"`
	// Direction is set on a stretch only when every sign in it faces the same
	// way; a stretch signed in both directions has none.
	Direction string `json:"direction,omitempty"`
	// From and To are the stretch's two ends, low end first (west to east,
	// south to north). Equal when the stretch is one place.
	From *ChainPlace `json:"from,omitempty"`
	To   *ChainPlace `json:"to,omitempty"`
	// Inferred: the stretch was put together from signs lying near each
	// other, because the source lists active signs only and nothing reports
	// the road between them (every cc.kml-only district). Unset when Caltrans's
	// own signs establish it.
	Inferred bool `json:"inferred,omitempty"`
	// Signs is every checkpoint Caltrans reported in the stretch, From to To.
	Signs []ChainSign `json:"signs,omitempty"`
	// Seasonal and Closure are set on a closure point (category "closed")
	// that is a gate of a named seasonal closure: the closure recurs every
	// year at this place and is expected at this time of year, a standing
	// condition to show as context and not as a hazard. Closure is its name
	// ("Ebbetts Pass winter closure"), the same as road.beyond[].name on the
	// road_segment layer. Absent on every other feature, which says only
	// that the closure point is not a recognized gate.
	Seasonal bool   `json:"seasonal,omitempty"`
	Closure  string `json:"closure,omitempty"`
}

// ChainPlace is one end of a chain-control stretch.
type ChainPlace struct {
	Place       string    `json:"place"`
	Coordinates []float64 `json:"coordinates,omitempty"` // [lng, lat]
}

// ChainSign is one Caltrans checkpoint inside a stretch, as reported.
type ChainSign struct {
	// ID is the id this sign had as a feature of its own before 2026-11-14:
	// cc:<CWWP2 checkpoint index> or cc:<district>-<cc.kml message id>.
	ID          string    `json:"id"`
	Place       string    `json:"place"` // verbatim
	Direction   string    `json:"direction,omitempty"`
	Level       string    `json:"level"`
	Since       string    `json:"since,omitempty"`       // RFC 3339
	Coordinates []float64 `json:"coordinates,omitempty"` // [lng, lat]
	Source      string    `json:"source"`                // the host that reported it
	County      string    `json:"county,omitempty"`      // CWWP2 only
	Postmile    string    `json:"postmile,omitempty"`    // CWWP2 only; restarts at each county line
}

// WeatherProps is the weather_alert kind block.
type WeatherProps struct {
	Event  string   `json:"event,omitempty"`
	Source string   `json:"source,omitempty"` // NWS | OPENWEATHERMAP
	Zones  []string `json:"zones,omitempty"`
	// NWS CAP fields, verbatim (same values as weatherAlert.* on /api/v1/events).
	// NWSSeverity is NWS's own vocabulary (Extreme..Minor), distinct from the
	// unified envelope severity. Instruction is never paraphrased.
	NWSSeverity string `json:"nwsSeverity,omitempty"`
	Certainty   string `json:"certainty,omitempty"`
	Urgency     string `json:"urgency,omitempty"`
	Instruction string `json:"instruction,omitempty"`
}

// FireWeatherProps is the fire_weather kind block. On the region banner it carries
// the issued State/zones; on a per-location forecast Point it carries Forecast
// (State empty) — informational, never an issued warning.
type FireWeatherProps struct {
	State       string           `json:"state,omitempty"` // normal | elevated | red-flag (banner only)
	SourceEvent string           `json:"sourceEvent,omitempty"`
	Zones       []string         `json:"zones,omitempty"`
	Forecast    *ForecastSummary `json:"forecast,omitempty"`
}

// ForecastSummary is the at-a-glance NWS fire-weather forecast for a location:
// worst wind gust + lowest humidity over the horizon. Informational only — it
// never sets/escalates the feature's severity.
type ForecastSummary struct {
	Source             string `json:"source,omitempty"`
	IssuedAt           string `json:"issuedAt,omitempty"`
	HorizonHours       int    `json:"horizonHours,omitempty"`
	PeakWindGustKmh    int32  `json:"peakWindGustKmh,omitempty"`
	PeakWindGustAt     string `json:"peakWindGustAt,omitempty"`
	MinHumidityPercent int32  `json:"minHumidityPercent,omitempty"`
}

// EarthquakeProps is the earthquake kind block.
type EarthquakeProps struct {
	Magnitude float64 `json:"magnitude"`
	DepthKm   float64 `json:"depthKm"`
	Felt      int32   `json:"felt,omitempty"`
}

// WildfireProps is the wildfire kind block.
type WildfireProps struct {
	Acres        float64 `json:"acres,omitempty"`
	Containment  int32   `json:"containment"` // 0-100
	County       string  `json:"county,omitempty"`
	Cause        string  `json:"cause,omitempty"`
	HasPerimeter bool    `json:"hasPerimeter"`
}

// EvacuationProps is the evacuation kind block.
type EvacuationProps struct {
	ZoneID    string `json:"zoneId,omitempty"`
	Level     string `json:"level"` // ORDER | WARNING | ADVISORY | SHELTER_IN_PLACE
	EventType string `json:"eventType,omitempty"`
	County    string `json:"county,omitempty"`
}

// MeshProps is the mesh_node (MeshCore) kind block. The signal metrics are
// the last-heard values (volatile; not part of the event's content hash). The
// relay path is NOT here — a path is per-reception, not per-node; the drawable
// topology is served derived at GET /api/v1/mesh/links.
type MeshProps struct {
	PublicKey string `json:"publicKey"`
	NodeType  string `json:"nodeType,omitempty"` // companion | repeater | room_server | sensor
	Name      string `json:"name,omitempty"`
	// Pointers, so the layer says the same thing the event does: absent means no
	// MQTT bridge heard this node, and a present 0 is a reading. `omitempty` on
	// the bare scalars used to drop a genuine "0 hops" (heard direct) along with
	// the unset case — the right answer for an unheard node, silently wrong for
	// a directly-heard one.
	SNR      *float64 `json:"snr,omitempty"`
	RSSI     *int32   `json:"rssi,omitempty"`
	HopCount *uint32  `json:"hopCount,omitempty"`
	Gateways []string `json:"gateways,omitempty"` // observers that heard the node
	// LastHeardAt is when we last received the node's own advert; LastRelayedAt
	// when we last received a flood packet it relayed. Both RFC 3339, our clock,
	// omitted when none is on record. These, not the feature's updatedAt (the
	// last REVISION), say whether a node is talking now. See the MeshTelemetry
	// proto for what counts as a relay.
	LastHeardAt   string `json:"lastHeardAt,omitempty"`
	LastRelayedAt string `json:"lastRelayedAt,omitempty"`
	// InRegion is set ONLY on the mesh_link topology layer: true for a node inside
	// the queried place, false for a 1-hop neighbour pulled in because it links to
	// one. Nil (omitted) on the plain mesh_node layer, where every node is in-place.
	InRegion *bool `json:"inRegion,omitempty"`
	// Reachability is an operator monitor's verdict on the node's admin interface:
	// "REACHABLE" | "UNREACHABLE", omitted when no monitor watches it. Unlike the
	// signal metrics above it is part of the event's content hash, so a transition
	// is a real revision in the node's history.
	Reachability string `json:"reachability,omitempty"`
	// Admin is the last sample an operator monitor read off the node itself
	// (battery, airtime, counters). Omitted for a node no monitor has reached.
	Admin *MeshAdminProps `json:"admin,omitempty"`
}

// MeshAdminProps is the operator-reported telemetry block. Gauges are pointers
// so a metric the device did not report stays absent rather than rendering as a
// plausible zero — a 0% battery and an unknown battery must not look alike.
type MeshAdminProps struct {
	ReporterID    string `json:"reporterId"`
	ReportedAt    string `json:"reportedAt,omitempty"`
	LastSuccessAt string `json:"lastSuccessAt,omitempty"`
	// How is set when LastSuccessAt was not a read: "push" or "alive"
	// (grid.v1.MeshAdminTelemetry.how). The values are then older than it.
	How                  string   `json:"how,omitempty"`
	BatteryVolts         *float64 `json:"batteryVolts,omitempty"`
	BatteryPercent       *float64 `json:"batteryPercent,omitempty"`
	BatteryPercentSource string   `json:"batteryPercentSource,omitempty"`
	TemperatureC         *float64 `json:"temperatureC,omitempty"`
	NoiseFloorDBm        *int32   `json:"noiseFloorDbm,omitempty"`
	TxQueueLen           *int32   `json:"txQueueLen,omitempty"`
	UptimeSeconds        int64    `json:"uptimeSeconds,omitempty"`
	AirtimeMs            int64    `json:"airtimeMs,omitempty"`
	RxAirtimeMs          int64    `json:"rxAirtimeMs,omitempty"`
	PacketsSent          int64    `json:"packetsSent,omitempty"`
	PacketsReceived      int64    `json:"packetsReceived,omitempty"`
	RecvErrors           int64    `json:"recvErrors,omitempty"`
}

// MeshLinkProps is the mesh_link kind block — one relay link (LineString) on the
// derived topology layer. A/B are node public keys (canonical A < B). DaysActive
// (distinct days observed) and LastSeen let a client weight and recency-fade the
// link; BestSnr is the peak SNR of an advert seen traversing it.
type MeshLinkProps struct {
	A            string  `json:"a"`
	B            string  `json:"b"`
	Observations int     `json:"observations"`
	DaysActive   int     `json:"daysActive"`
	FirstSeen    string  `json:"firstSeen,omitempty"`
	LastSeen     string  `json:"lastSeen,omitempty"`
	BestSnr      float64 `json:"bestSnr,omitempty"`
}

// PowerProps is the power kind block, covering both PG&E feeds. The outage
// fields and the PSPS fields are mutually exclusive in practice — the feature's
// `category` (unplanned|planned|psps) says which set is populated — but they
// share one block because they answer the same question and a client renders
// them from one card.
type PowerProps struct {
	// Outage (category unplanned|planned).
	OutageID          string `json:"outageId,omitempty"`
	Cause             string `json:"cause,omitempty"` // raw PG&E code, often blank upstream
	CustomersAffected int32  `json:"customersAffected,omitempty"`
	CrewStatus        string `json:"crewStatus,omitempty"`
	// EstimatedRestoration is PG&E's ETOR — an ESTIMATE that is routinely
	// overrun, which is why it is not the feature's `expires`.
	EstimatedRestoration string `json:"estimatedRestoration,omitempty"`

	// PSPS (category psps).
	EventName string `json:"eventName,omitempty"`
	Stage     string `json:"stage,omitempty"` // Watch | Warning
	// MedicalBaselineAffected is customers whose medical equipment depends on
	// grid power. No other feed we carry reports this.
	MedicalBaselineAffected int32  `json:"medicalBaselineAffected,omitempty"`
	DeEnergizationStart     string `json:"deEnergizationStart,omitempty"`
	DeEnergizationEnd       string `json:"deEnergizationEnd,omitempty"`
	// AllClear is PG&E's PLANNED all-clear, not proof the shutoff ended (it is
	// populated on rows still at stage Watch). Render it as an estimate.
	AllClear string `json:"allClear,omitempty"`
}

// MessageSignProps is the message_sign kind block: one Caltrans changeable
// message sign and what it is showing, verbatim. The envelope's `category`
// says whether it is showing a message, is blank, or can't be read.
type MessageSignProps struct {
	// SignID is the portal's index, verbatim ("V42"). Unique within District
	// 10 but not in every district, so the feature `id` is the identity.
	SignID   string `json:"signId"`
	District int    `json:"district"`
	// Route names ONE route where routes share the road (the Moccasin sign on
	// EB 49 is filed under SR-120).
	Route string `json:"route,omitempty"`
	// Routes is every route the sign is on when that is more than Route:
	// the filed route first, then the one in the sign's name ("SR-108",
	// "SR-120" at Yosemite Junction). Omitted otherwise.
	Routes    []string `json:"routes,omitempty"`
	Direction string   `json:"direction,omitempty"`
	InService bool     `json:"inService"`
	// Pages is what the sign is showing: one or two pages of exactly three
	// lines, a blank line kept as "" so a client can draw the sign face.
	// Omitted when the sign is blank or its message is unknown.
	Pages [][3]string `json:"pages,omitempty"`
}

// CameraProps is the camera kind block: one Caltrans CCTV camera. The image
// and stream URLs are links to Caltrans, never proxied; a client loads them
// directly. Field names match the ListCameras RPC's Camera message.
type CameraProps struct {
	ImageURL            string `json:"imageUrl"`
	ImageRefreshMinutes int32  `json:"imageRefreshMinutes,omitempty"` // absent = not reported
	StreamURL           string `json:"streamUrl,omitempty"`           // HLS .m3u8; absent = image-only
	Route               string `json:"route,omitempty"`
	Direction           string `json:"direction,omitempty"`
	County              string `json:"county,omitempty"`
	ElevationFeet       int32  `json:"elevationFeet,omitempty"`
	// DistanceMeters is from the requested place; 0 means inside it.
	DistanceMeters int32 `json:"distanceMeters"`
}

// setSeverity sets both Severity and the derived SeverityRank.
func (p *Properties) setSeverity(s string) {
	p.Severity = s
	p.SeverityRank = severityRank(s)
}
