package gridapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dpup/prefab"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/cwwp2"
	"github.com/sierragridteam/sierra-data/internal/clients/nws"
	"github.com/sierragridteam/sierra-data/internal/openapispec"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// TestResponsesHonorFieldPresence holds the `(google.api.field_behavior) =
// REQUIRED` annotations in grid.proto to what the RPCs really serve. The spec
// types an annotated field as always present and never null, so a client
// generated from it skips the null check; a path that leaves one unset breaks
// that client. This builds every GridService response over the shared
// fixtures plus one event per remaining layer, marshals it with the gateway's
// own marshaler, and checks it against the contract with openapispec.CheckWire,
// which reads the annotations off the descriptor (no hand-kept list).
//
// It also fails when an annotated field is never observed: a REQUIRED field on
// a path these fixtures do not reach is a claim nothing checks, so add a
// fixture for it. The normalizer side of the same contract (every layer as the
// pollers build it) is TestNormalizersHonorFieldPresence in internal/ingest.
func TestResponsesHonorFieldPresence(t *testing.T) {
	s := newTestService(t)
	seedPresenceFixtures(t, s)
	// With the mesh source on, a summary carries the comms domain and its
	// meshHeard block.
	s.Cfg.Grid.Meshcore.Enabled = true
	g := NewGridServer(s)
	ctx := rpcBG()

	seen := map[string]bool{}
	check := func(what string, m proto.Message, err error) {
		t.Helper()
		require.NoError(t, err, what)
		body, err := prefab.JSONMarshalOptions.Marshal(m)
		require.NoError(t, err, what)
		problems, err := openapispec.CheckWire(m.ProtoReflect().Descriptor(), body, seen)
		require.NoError(t, err, what)
		assert.Empty(t, problems, "%s violates the spec's presence contract", what)
	}

	allStatuses := []string{"ACTIVE", "SCHEDULED", "RESOLVED", "EXPIRED"}
	// Both geometry encodings: the default base64 `geojson`, and OBJECT, which
	// empties it and fills the optional `object` instead.
	for _, format := range []string{"", "OBJECT"} {
		f := " format=" + format
		events, err := g.ListEvents(ctx, &gridv1.ListEventsRequest{Status: allStatuses, PageSize: 200, GeometryFormat: format})
		check("ListEvents"+f, events, err)
		require.NotEmpty(t, events.GetEvents())
		for _, ev := range events.GetEvents() {
			got, err := g.GetEvent(rpcBG(), &gridv1.GetEventRequest{Id: ev.GetId(), EnhancementIo: true, GeometryFormat: format})
			check("GetEvent "+ev.GetId()+f, got, err)
			hist, err := g.GetEventHistory(rpcBG(), &gridv1.GetEventHistoryRequest{Id: ev.GetId(), GeometryFormat: format})
			check("GetEventHistory "+ev.GetId()+f, hist, err)
		}
		hist, err := g.ListHistory(rpcBG(), &gridv1.ListHistoryRequest{PageSize: 200, GeometryFormat: format})
		check("ListHistory"+f, hist, err)
		places, err := g.ListPlaces(rpcBG(), &gridv1.ListPlacesRequest{GeometryFormat: format})
		check("ListPlaces"+f, places, err)
		for _, p := range places.GetPlaces() {
			got, err := g.GetPlace(rpcBG(), &gridv1.GetPlaceRequest{Place: p.GetSlug(), GeometryFormat: format})
			check("GetPlace "+p.GetSlug()+f, got, err)
		}
		res, err := g.ResolvePlace(rpcBG(), &gridv1.ResolvePlaceRequest{Lat: "38.2552", Lng: "-120.3512", GeometryFormat: format})
		check("ResolvePlace lat/lng"+f, res, err)
	}

	places, err := g.ListPlaces(rpcBG(), &gridv1.ListPlacesRequest{})
	check("ListPlaces", places, err)
	require.NotEmpty(t, places.GetPlaces())
	for _, p := range places.GetPlaces() {
		slug := p.GetSlug()
		sum, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: slug})
		check("GetPlaceSummary "+slug, sum, err)
		// The same builder with condition layers wired (the concrete GridServer
		// binds the live hazards service, which tests cannot construct).
		sum, err = s.buildPlaceSummary(rpcBG(), condOKBuilder("red-flag"), slug)
		check("buildPlaceSummary(conditions) "+slug, sum, err)
		list, err := g.ListEvents(rpcBG(), &gridv1.ListEventsRequest{Place: slug, Status: allStatuses})
		check("ListEvents place="+slug, list, err)
		cams, err := g.ListCameras(rpcBG(), &gridv1.ListCamerasRequest{Place: slug})
		check("ListCameras place="+slug, cams, err)
		cond, err := g.GetConditions(rpcBG(), &gridv1.GetConditionsRequest{Place: slug})
		check("GetConditions place="+slug, cond, err)
		scan, err := g.ListScanners(rpcBG(), &gridv1.ListScannersRequest{Place: slug})
		check("ListScanners place="+slug, scan, err)
	}

	res, err := g.ResolvePlace(rpcBG(), &gridv1.ResolvePlaceRequest{Address: "1 Main St, Arnold, CA"})
	check("ResolvePlace address", res, err)
	res, err = g.ResolvePlace(rpcBG(), &gridv1.ResolvePlaceRequest{Lat: "0", Lng: "0"})
	check("ResolvePlace outside every place", res, err)

	cams, err := g.ListCameras(rpcBG(), &gridv1.ListCamerasRequest{})
	check("ListCameras", cams, err)
	unconfigured := *s
	unconfigured.Cameras = nil
	cams, err = NewGridServer(&unconfigured).ListCameras(rpcBG(), &gridv1.ListCamerasRequest{})
	check("ListCameras unconfigured", cams, err)

	cond, err := g.GetConditions(rpcBG(), &gridv1.GetConditionsRequest{})
	check("GetConditions", cond, err)
	srcs, err := g.ListSources(rpcBG(), &gridv1.ListSourcesRequest{})
	check("ListSources", srcs, err)
	stats, err := g.GetStats(rpcBG(), &gridv1.GetStatsRequest{})
	check("GetStats", stats, err)
	tl, err := g.GetEventTimeline(rpcBG(), &gridv1.GetEventTimelineRequest{Id: "caltrans:d10-1"})
	check("GetEventTimeline", tl, err)
	seedRelatedFire(t, s)
	rel, err := g.ListRelatedEvents(rpcBG(), &gridv1.ListRelatedEventsRequest{Id: "calfire:presence"})
	check("ListRelatedEvents", rel, err)
	seedRoadSamples(t, s, s.Cfg.Roads.MonitoredRoads[0].ID)
	rh, err := g.GetRoadHistory(rpcBG(), &gridv1.GetRoadHistoryRequest{Road: s.Cfg.Roads.MonitoredRoads[0].ID})
	check("GetRoadHistory", rh, err)
	require.NoError(t, s.Store.SeedSources(context.Background(), []store.SourceSeed{{ID: "roads", Name: "Road conditions", PollInterval: 5 * time.Minute}}))
	upsert(t, s.Store, &gridv1.Event{
		Id: "road:" + s.Cfg.Roads.MonitoredRoads[0].ID, Layer: gridv1.Layer_ROAD_SEGMENT, Category: "open",
		Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE, Headline: "Hwy 4: open",
		Provenance: &gridv1.Provenance{SourceId: "roads", SourceName: "Road conditions", FetchedAt: timestamppb.New(base)},
		Detail:     &gridv1.Event_RoadSegment{RoadSegment: &gridv1.RoadSegmentDetail{RoadId: s.Cfg.Roads.MonitoredRoads[0].ID, Status: "OPEN"}},
	})
	es, err := g.GetEventSamples(rpcBG(), &gridv1.GetEventSamplesRequest{Id: "road:" + s.Cfg.Roads.MonitoredRoads[0].ID})
	check("GetEventSamples", es, err)
	require.NoError(t, s.Store.SeedSources(context.Background(), []store.SourceSeed{{ID: "openweather", Name: "OpenWeatherMap", PollInterval: 5 * time.Minute}}))
	upsert(t, s.Store, &gridv1.Event{
		Id: "weather:murphys", Layer: gridv1.Layer_WEATHER, Category: "weather",
		Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE, Headline: "Weather at Murphys, CA",
		Provenance: &gridv1.Provenance{SourceId: "openweather", SourceName: "OpenWeatherMap", FetchedAt: timestamppb.New(base)},
		Detail:     &gridv1.Event_Weather{Weather: &gridv1.WeatherDetail{LocationId: "murphys", LocationName: "Murphys, CA"}},
	})
	require.NoError(t, s.Store.InsertWeatherSamples(rpcBG(), []store.WeatherSample{{LocationID: "murphys", At: base.Add(-time.Hour), TemperatureCelsius: 9.4, WeatherMain: "Clouds"}}))
	ws, err := g.GetEventSamples(rpcBG(), &gridv1.GetEventSamplesRequest{Id: "weather:murphys"})
	check("GetEventSamples (weather)", ws, err)
	scan, err := g.ListScanners(rpcBG(), &gridv1.ListScannersRequest{})
	check("ListScanners", scan, err)

	for _, node := range []string{presenceMeshNode, "ffffffffffffffff"} { // with samples, and an empty archive
		arch, err := g.GetMeshTelemetry(rpcBG(), &gridv1.GetMeshTelemetryRequest{Node: node})
		check("GetMeshTelemetry "+node, arch, err)
	}

	for _, req := range []*gridv1.GetMeshDeliveryRequest{{}, {Bucket: gridv1.MeshDeliveryBucketSize_WINDOW, Place: "calaveras"}, {Place: "high-country"}, {Place: "murphys"}} {
		dlv, err := g.GetMeshDelivery(rpcBG(), req)
		check("GetMeshDelivery "+req.GetBucket().String()+" "+req.GetPlace(), dlv, err)
	}

	// Single packets: the list, by place and by kind, and each packet's
	// detail (a flooded text with a path, and a radio check).
	for _, req := range []*gridv1.ListMeshPacketsRequest{{}, {Place: "calaveras"}, {Place: "murphys"}, {Kind: gridv1.MeshPacketKind_RADIO_CHECK}} {
		pkts, err := g.ListMeshPackets(rpcBG(), req)
		check("ListMeshPackets "+req.GetPlace()+" "+req.GetKind().String(), pkts, err)
		if req.GetPlace() == "" {
			require.NotEmpty(t, pkts.GetPackets())
		}
		for _, p := range pkts.GetPackets() {
			one, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: p.GetHash(), At: p.GetFirstHeardAt()})
			check("GetMeshPacket "+p.GetHash(), one, err)
		}
	}

	// Who each radio heard from, whole and by place.
	for _, place := range []string{"", "calaveras"} {
		hf, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{Place: place})
		check("GetMeshHeardFrom "+place, hf, err)
		if place == "" {
			require.NotEmpty(t, hf.GetRadios())
			require.NotEmpty(t, hf.Radios[0].GetHeardFrom())
		}
	}

	// Public channel messages, and which radios hear a node's adverts.
	for _, place := range []string{"", "calaveras"} {
		msgs, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Place: place})
		check("ListMeshMessages "+place, msgs, err)
		require.NotEmpty(t, msgs.GetMessages())
		require.NotEmpty(t, msgs.Messages[0].GetReceivers())
		reach, err := g.GetMeshAdvertReach(rpcBG(), &gridv1.GetMeshAdvertReachRequest{Place: place})
		check("GetMeshAdvertReach "+place, reach, err)
		require.NotEmpty(t, reach.GetNodes())
	}
	of, err := g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: "meshcore:51e2" + strings.Repeat("1", 60)})
	check("GetMeshReachOf", of, err)
	require.NotEmpty(t, of.GetRadios())

	// Text search, in each of its response forms.
	indexSearch(t, s)
	found, err := g.ListEvents(rpcBG(), &gridv1.ListEventsRequest{Q: "earthquake", Status: allStatuses})
	check("ListEvents q", found, err)
	require.NotEmpty(t, found.GetEvents())
	counted, err := g.ListEvents(rpcBG(), &gridv1.ListEventsRequest{Counts: true, Layer: []string{"EARTHQUAKE"}})
	check("ListEvents counts", counted, err)
	revs, err := g.ListHistory(rpcBG(), &gridv1.ListHistoryRequest{Q: "earthquake"})
	check("ListHistory q", revs, err)
	require.NotEmpty(t, revs.GetRevisions())
	collapsed, err := g.ListHistory(rpcBG(), &gridv1.ListHistoryRequest{Q: "earthquake", Collapse: "event"})
	check("ListHistory q collapsed", collapsed, err)
	require.NotEmpty(t, collapsed.GetCollapsed())

	finder, err := g.Search(rpcBG(), &gridv1.SearchRequest{Q: "arnold"})
	check("Search", finder, err)
	require.NotEmpty(t, finder.GetHits())

	// Every annotation a GridService response can carry was seen holding a value.
	svc := gridv1.File_grid_proto.Services().ByName("GridService")
	var roots []protoreflect.MessageDescriptor
	for i := 0; i < svc.Methods().Len(); i++ {
		roots = append(roots, svc.Methods().Get(i).Output())
	}
	for _, f := range openapispec.RequiredFieldsReachable(roots...) {
		assert.True(t, seen[f], "%s is REQUIRED in grid.proto but no fixture here produced it; add one", f)
	}
}

const presenceMeshNode = "a2d649457de4481a"

// seedPresenceFixtures adds what newTestService lacks for the presence sweep:
// one event of each layer it does not seed (the ones with REQUIRED fields
// inside their detail blocks among them), a mesh node with archived
// telemetry, cameras, a forecast and a geocoder answer. The events carry what
// the pollers always set (provenance with fetchedAt, geometry with bbox and
// centroid) and nothing the pollers leave optional.
func seedPresenceFixtures(t *testing.T, s *Service) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.Store.SeedSources(ctx, []store.SourceSeed{
		{ID: "caloes", Name: "Cal OES", PollInterval: 5 * time.Minute},
		{ID: "caltrans", Name: "Caltrans", PollInterval: 10 * time.Minute},
		{ID: "pge", Name: "PG&E", PollInterval: 5 * time.Minute},
		{ID: "burnline", Name: "County burn line", PollInterval: time.Hour},
		store.GridSourceSeed(),
		{ID: "caltrans-cc", Name: "Caltrans (chain control)", PollInterval: 5 * time.Minute},
	}))
	upsert(t, s.Store, &gridv1.Event{
		Id: "cc:hwy4:r2", Layer: gridv1.Layer_CHAIN_CONTROL, Category: "r2",
		Severity: gridv1.Severity_MODERATE, Status: gridv1.EventStatus_ACTIVE,
		Headline: "Hwy 4 chains required, Poison Springs to Mount Reba Road (R2)",
		Geometry: pointGeom(38.389, -120.183), Provenance: &gridv1.Provenance{SourceId: "caltrans-cc", SourceName: "Caltrans", FetchedAt: timestamppb.New(base)},
		Detail: &gridv1.Event_ChainControl{ChainControl: &gridv1.ChainControlDetail{
			Level: "R2", Highway: "Highway 4",
			From:  &gridv1.ChainControlPlace{Place: "Poison Springs", Location: &gridv1.LatLng{Lat: 38.389, Lng: -120.183}},
			To:    &gridv1.ChainControlPlace{Place: "Mount Reba Road"},
			Signs: []*gridv1.ChainControlSign{{Id: "cc:10-CAL-4-56.3-E-12E", Place: "POISON SPRINGS", Level: "R2", Since: timestamppb.New(base)}},
		}},
	})
	upsert(t, s.Store, &gridv1.Event{
		Id: "source:caloes", Layer: gridv1.Layer_SOURCE_HEALTH, Category: "unavailable",
		Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE, Headline: "Cal OES: unavailable",
		Provenance: &gridv1.Provenance{SourceId: store.GridSourceID, SourceName: "The Grid", FetchedAt: timestamppb.New(base)},
		Detail: &gridv1.Event_SourceHealth{SourceHealth: &gridv1.SourceHealthDetail{
			SourceId: "caloes", Status: gridv1.SourceStatus_UNAVAILABLE, Since: timestamppb.New(base), Error: "HTTP 503",
		}},
	})
	require.NoError(t, s.Store.RecordAttempt(ctx, "caloes", nil))
	prov := func(id string) *gridv1.Provenance {
		return &gridv1.Provenance{SourceId: id, SourceName: id, FetchedAt: timestamppb.New(base)}
	}

	evac := evacEvent("evac:CAL-E-1", "ORDER", gridv1.EventStatus_ACTIVE)
	evac.Provenance = prov("caloes")
	upsert(t, s.Store, evac)

	upsert(t, s.Store, &gridv1.Event{
		Id: "caltrans:d10-1", Layer: gridv1.Layer_ROAD_INCIDENT, Category: "closure",
		Severity: gridv1.Severity_MINOR, Status: gridv1.EventStatus_SCHEDULED,
		Headline: "Lane closure — SR-4", Geometry: pointGeom(38.2, -120.4), Provenance: prov("caltrans"),
		Detail: &gridv1.Event_RoadIncident{RoadIncident: &gridv1.RoadIncidentDetail{
			Closure: &gridv1.LaneClosureDetail{
				WindowId: "d10-1", PlannedStart: timestamppb.New(base.Add(24 * time.Hour)), EndIndefinite: true,
			},
		}},
	})

	// A CHP incident with its parsed log (every entry's `at` is REQUIRED).
	upsert(t, s.Store, &gridv1.Event{
		Id: "chp:261109MR0185", Layer: gridv1.Layer_ROAD_INCIDENT, Category: "incident",
		Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE,
		Headline: "Report of fire", Geometry: pointGeom(37.98, -120.38), Provenance: prov("chp"),
		Detail: &gridv1.Event_RoadIncident{RoadIncident: &gridv1.RoadIncidentDetail{
			LogNumber: "261109MR0185",
			Log:       []*gridv1.IncidentLogEntry{{Number: 1, At: timestamppb.New(base), Text: "BLK SMOKE"}},
		}},
	})

	upsert(t, s.Store, &gridv1.Event{
		Id: "pge:1", Layer: gridv1.Layer_POWER, Category: "unplanned",
		Severity: gridv1.Severity_MINOR, Status: gridv1.EventStatus_ACTIVE,
		Headline: "Power outage — 40 customers", Geometry: pointGeom(38.15, -120.45), Provenance: prov("pge"),
		Detail: &gridv1.Event_Power{Power: &gridv1.PowerDetail{OutageId: "1", CustomersAffected: 40}},
	})

	upsert(t, s.Store, &gridv1.Event{
		Id: "burn:calaveras-county", Layer: gridv1.Layer_BURN_STATUS, Category: "burn_status",
		Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE,
		Headline: "Calaveras County: no-burn day", PlaceIds: []string{"county:calaveras-county"},
		ObservedAt: timestamppb.New(base), Provenance: prov("burnline"),
		Detail: &gridv1.Event_BurnStatus{BurnStatus: &gridv1.BurnStatusDetail{
			BurnDay: gridv1.BurnDay_BURN_DAY_NO,
			BurnLines: []*gridv1.BurnLineReading{
				{Id: "calaveras-apcd", BurnDay: gridv1.BurnDay_BURN_DAY_NO,
					Observation: &gridv1.BurnObservation{Message: "Not a burn day.", ObservedAt: timestamppb.New(base)}},
				{Id: "undialed"}, // a line with no reading: observation null
			},
		}},
	})

	seedMeshNode(t, s, presenceMeshNode)
	recordActivity(t, s, store.MeshActivity{PubKey: presenceMeshNode, LastHeardAt: base, LastRelayedAt: base})
	require.NoError(t, s.Store.InsertMeshTelemetry(ctx, []store.MeshTelemetrySample{
		telemetryAt(presenceMeshNode, base.Add(-time.Hour), 97, 1000),
		telemetryAt(presenceMeshNode, base.Add(-45*time.Minute), 96, 1900),
	}))
	require.NoError(t, s.Store.InsertMeshPushed(ctx, []store.MeshPushedReading{
		{PubKey: presenceMeshNode, Reporter: "relay", At: base.Add(-50 * time.Minute), ReceivedAt: base.Add(-48 * time.Minute), BatteryVolts: f64(4.0)},
	}))

	// A gateway radio that listened for an hour and heard a flood another
	// receiver heard too, rolled up.
	dlvNode(t, s, dlvA, "Gateway A")
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		dlvWin(dlvA, 1, base.Add(-2*time.Hour), time.Hour, pk("fa", 20)...), dlvWin(dlvC, 1, base.Add(-2*time.Hour), time.Hour, pk("fa", 22)...)})
	require.NoError(t, err)
	s.Store.SetMeshHeardOrigin(dlvNamer()) // activity[].origin and its REQUIRED kinds
	_, err = s.Store.RollupMeshHeard(ctx, time.Time{}, time.Time{}, base)
	require.NoError(t, err)
	// A radio check another listed radio sent while that one listened.
	dlvNode(t, s, dlvB, "Gateway B")
	_, err = s.Store.InsertMeshChecks(ctx, []store.MeshCheck{{ID: "7f3a9c21", Sender: dlvB, SentAt: base.Add(-90 * time.Minute),
		Hash: "d8a02454762c254b", Channel: "#sierra-test", ReceivedAt: base}})
	require.NoError(t, err)
	_, _, err = s.Store.ComputeMeshCheckResults(ctx, base)
	require.NoError(t, err)
	// The check's packet as radio A recorded it, through a repeater the
	// Grid knows, so a packet's detail has a named hop, a link and a check.
	_, err = s.Store.UpsertEvent(ctx, &gridv1.Event{
		Id: "meshcore:51e2" + strings.Repeat("1", 60), Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO,
		Status: gridv1.EventStatus_ACTIVE, Headline: "Ridge (repeater)", ObservedAt: timestamppb.New(base.Add(-time.Hour)),
		Provenance: &gridv1.Provenance{SourceId: "meshcore", FetchedAt: timestamppb.New(base)},
		Detail:     &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{PublicKey: "51e2" + strings.Repeat("1", 60), NodeType: "repeater", Name: "Ridge"}},
	})
	require.NoError(t, err)
	_, _, err = s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: dlvA, Boot: "b", Seq: 9, From: base.Add(-95 * time.Minute),
		To: base.Add(-85 * time.Minute), ReceivedAt: base, Packets: []store.MeshHeardPacket{{Idx: 0, HeardAt: base.Add(-90*time.Minute + time.Second),
			Hash: "d8a02454762c254b", Kind: 5, Route: 1, Hops: 1, HashSize: 2, Path: "51e2", SNR: 5, RSSI: -90},
			// A public channel message, and the advert of a node the Grid
			// serves: a packet's `message` and `sender`, the messages
			// list, and both reach routes.
			{Idx: 1, HeardAt: base.Add(-89 * time.Minute), Hash: "e100000000000001", Kind: 5, Route: 1, Hops: 1, HashSize: 2, Path: "51e2", SNR: 5, RSSI: -90,
				Message: &store.MeshHeardMessage{Channel: "Public", Sender: "Ridge 2", Text: "smoke seen to the north", SentAt: base.Add(-89 * time.Minute)}},
			{Idx: 2, HeardAt: base.Add(-88 * time.Minute), Hash: "ad00000000000001", Kind: 4, Route: 1, Hops: 0, SNR: 5, RSSI: -90,
				Sender: "51e2" + strings.Repeat("1", 60)}}}})
	require.NoError(t, err)
	s.Cfg.Grid.Meshcore.MessageChannels = []string{"Public"}

	s.Cameras = &fakeCameras{cams: []cwwp2.Camera{camSoulsbyville, camPineGrove}, status: "OK", last: base}
	s.Census = &fakeCensus{lat: 38.2552, lng: -120.3512, matched: "1 MAIN ST, ARNOLD, CA, 95223"}
	s.Weather = &fakeWeather{resp: weatherResp(), forecasts: map[string]*nws.Forecast{
		"arnold": {Source: "nws", IssuedAt: base, HorizonHours: 24,
			Points: []nws.ForecastPoint{{Time: base.Add(time.Hour), TempC: 20}}},
	}}
}
