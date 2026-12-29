package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	api "github.com/sierragridteam/sierra-data/api/v1"
	"github.com/sierragridteam/sierra-data/internal/cache"
	"github.com/sierragridteam/sierra-data/internal/clients/caltrans"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/lib/alerts"
	"github.com/sierragridteam/sierra-data/internal/lib/routing"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestListIncidents_EnhancementIOOptIn: the large AI I/O fields are omitted by
// default and included only when the request asks (enhancement_io=true). The
// lightweight ai_enhanced_at provenance is always kept.
func TestListIncidents_EnhancementIOOptIn(t *testing.T) {
	svc, c := newIncidentsFeedService(&caltransFeedDoer{chpBody: chpFeedKML})
	// Pre-seed the cache with an already-enhanced incident (fresh TTL) so no
	// refresh or AI call is needed; the response is served straight from cache.
	when := timestamppb.Now()
	c.Set("incidents:mother-lode", []*api.Incident{{
		Id:           "260705SA0001",
		AiRequest:    "prompt that was sent",
		AiResponse:   `{"impact":"severe"}`,
		AiEnhancedAt: when,
	}}, time.Minute, "incidents")

	// Default: request/response stripped, enhanced_at kept.
	resp, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"})
	if err != nil {
		t.Fatalf("ListIncidents: %v", err)
	}
	if len(resp.Incidents) != 1 {
		t.Fatalf("expected 1 incident, got %d", len(resp.Incidents))
	}
	if resp.Incidents[0].AiRequest != "" || resp.Incidents[0].AiResponse != "" {
		t.Errorf("AI I/O should be stripped by default, got request=%q response=%q",
			resp.Incidents[0].AiRequest, resp.Incidents[0].AiResponse)
	}
	if resp.Incidents[0].AiEnhancedAt == nil {
		t.Error("ai_enhanced_at (lightweight provenance) should be kept")
	}

	// Opt in: the I/O is included (cache still holds the full incident).
	resp, err = svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode", EnhancementIo: true})
	if err != nil {
		t.Fatalf("ListIncidents(enhancement_io): %v", err)
	}
	if resp.Incidents[0].AiRequest != "prompt that was sent" {
		t.Errorf("AI request should be included when opted in, got %q", resp.Incidents[0].AiRequest)
	}
}

// motherLode mirrors the prefab.yaml incident box: the hazards ebbetts-pass
// area grown by ~0.25 deg for the approach routes.
func motherLode() config.IncidentArea {
	return config.IncidentArea{
		ID:   "mother-lode",
		Name: "Mother Lode",
		Bounds: config.GeoBounds{
			MinLatitude:  37.62,
			MaxLatitude:  38.84,
			MinLongitude: -120.97,
			MaxLongitude: -119.64,
		},
	}
}

// TestIncidentAreaExcludesCentralValley pins what the box is FOR. The previous
// bounds claimed in a comment to exclude the Central Valley floor while
// actually reaching Merced, Modesto and Turlock — 41 of 60 live rows were
// out-of-area, and the box is the only gate before an AI enhancement call.
func TestIncidentAreaExcludesCentralValley(t *testing.T) {
	b := motherLode().Bounds
	for name, c := range map[string][2]float64{
		"Angels Camp":  {38.0678, -120.5402},
		"Sonora":       {37.9841, -120.3827},
		"Copperopolis": {37.9799, -120.6396},
		"Jackson":      {38.3488, -120.7741},
		"Groveland":    {37.8399, -120.2260},
	} {
		if !b.Contains(c[0], c[1]) {
			t.Errorf("%s is an approach into the service area and must be covered", name)
		}
	}
	for name, c := range map[string][2]float64{
		"Modesto":    {37.6391, -120.9969},
		"Merced":     {37.3022, -120.4830},
		"Turlock":    {37.4947, -120.8466},
		"Stockton":   {37.9577, -121.2908},
		"Sacramento": {38.5816, -121.4944},
		"Auburn":     {38.8966, -121.0769},
	} {
		if b.Contains(c[0], c[1]) {
			t.Errorf("%s is Central Valley / out of region and must not be ingested", name)
		}
	}
}

// chpDescription mirrors the real quickmap CHP CDATA structure.
const chpDescription = `
<div style="font-size:1.15em;"><img src="x" style="float:left"><p align="left">Sep 16 2025  8:36AM <br> 1182-Trfc Collision-No Inj <br> Hwy 49 / Parrotts Ferry Rd </p>
<p align="left">Sep 16 2025  8:37AM [1] UNITS EN ROUTE <br /> </p><p>Information courtesy of CHP</p>
<p class="update-stamp">Last updated: 09/16/2025 9:17am </p></div>`

func TestBuildIncident_CHPParsing(t *testing.T) {
	s := &RoadsService{}
	in := caltrans.CaltransIncident{
		FeedType:        caltrans.CHP_INCIDENT,
		Name:            "CHP Incident 250916ST0066",
		DescriptionHtml: chpDescription,
		DescriptionText: "Trfc Collision",
		StyleUrl:        "#chp",
		Coordinates:     &api.Coordinates{Latitude: 38.0671, Longitude: -120.5402}, // Angels Camp
	}

	inc := s.buildIncident(in, motherLode())
	if inc == nil {
		t.Fatal("expected incident, got nil")
	}
	if inc.LogNumber != "250916ST0066" {
		t.Errorf("log number = %q, want 250916ST0066", inc.LogNumber)
	}
	// Ids are namespaced by FEED, not by whichever feed happened to be first:
	// a CHP incident is chp:, a Caltrans closure is caltrans:.
	if inc.Id != "chp:250916ST0066" {
		t.Errorf("id = %q, want chp:250916ST0066", inc.Id)
	}
	if inc.Type != api.AlertType_INCIDENT {
		t.Errorf("type = %v, want INCIDENT", inc.Type)
	}
	if inc.LocationDescription != "Hwy 49 / Parrotts Ferry Rd" {
		t.Errorf("location = %q, want 'Hwy 49 / Parrotts Ferry Rd'", inc.LocationDescription)
	}
	if inc.Description != "Traffic Collision-No Injury" {
		t.Errorf("description = %q (want humanized)", inc.Description)
	}
	if inc.Severity != api.AlertSeverity_WARNING {
		t.Errorf("severity = %v, want WARNING (collision)", inc.Severity)
	}
	if inc.Started == nil {
		t.Error("expected Started to be parsed")
	}
	if inc.LastUpdated == nil {
		t.Error("expected LastUpdated to be parsed")
	}
	if inc.Area != "mother-lode" {
		t.Errorf("area = %q", inc.Area)
	}
}

func TestBuildIncident_OutsideBoundsExcluded(t *testing.T) {
	s := &RoadsService{}
	in := caltrans.CaltransIncident{
		FeedType:    caltrans.CHP_INCIDENT,
		Name:        "CHP Incident 250916ST0099",
		Coordinates: &api.Coordinates{Latitude: 38.4951, Longitude: -121.4413}, // Sacramento (Central Valley)
	}
	if inc := s.buildIncident(in, motherLode()); inc != nil {
		t.Errorf("expected nil for out-of-bounds incident, got %+v", inc)
	}
}

func TestBuildIncident_NilCoordinates(t *testing.T) {
	s := &RoadsService{}
	in := caltrans.CaltransIncident{FeedType: caltrans.CHP_INCIDENT, Name: "no coords"}
	if inc := s.buildIncident(in, motherLode()); inc != nil {
		t.Error("expected nil for incident without coordinates")
	}
}

func TestIncidentSeverity(t *testing.T) {
	tests := []struct {
		name     string
		feed     caltrans.CaltransFeedType
		typeText string
		style    string
		want     api.AlertSeverity
	}{
		{"injury collision", caltrans.CHP_INCIDENT, "1183-Trfc Collision-Injury", "#chp", api.AlertSeverity_CRITICAL},
		{"no-injury collision", caltrans.CHP_INCIDENT, "1182-Trfc Collision-No Inj", "#chp", api.AlertSeverity_WARNING},
		{"assist", caltrans.CHP_INCIDENT, "Assist CT with Maintenance", "#chp", api.AlertSeverity_INFO},
		{"lane closure", caltrans.LANE_CLOSURE, "", "#closure", api.AlertSeverity_WARNING},
		{"full closure", caltrans.LANE_CLOSURE, "", "#full-closure", api.AlertSeverity_CRITICAL},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := caltrans.CaltransIncident{FeedType: tt.feed, StyleUrl: tt.style}
			got := incidentSeverity(in, tt.typeText)
			if got != tt.want {
				t.Errorf("severity = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNormalizeIncidents_DedupAndSkipGeometry(t *testing.T) {
	s := &RoadsService{}
	area := motherLode()
	coord := &api.Coordinates{Latitude: 38.07, Longitude: -120.54}

	chp := []caltrans.CaltransIncident{
		{FeedType: caltrans.CHP_INCIDENT, Name: "CHP Incident 260625SA0982",
			DescriptionHtml: chpDescription2026, Coordinates: coord},
	}
	lanes := []caltrans.CaltransIncident{
		// Info placemark (kept).
		{FeedType: caltrans.LANE_CLOSURE, Name: "Route 4 One-way Traffic Operation",
			DescriptionHtml: laneClosure2026, Coordinates: coord},
		// Same closure repeated for the other direction (deduped by id C4TA).
		{FeedType: caltrans.LANE_CLOSURE, Name: "Route 4 One-way Traffic Operation",
			DescriptionHtml: laneClosure2026, Coordinates: coord},
		// Geometry-only "path" placemark: no description -> dropped.
		{FeedType: caltrans.LANE_CLOSURE, Name: "C4TA Log 42 path",
			DescriptionHtml: "", DescriptionText: "", Coordinates: coord},
	}

	got := s.normalizeIncidents(testCtx(), area, nil, chp, lanes)
	if len(got) != 2 {
		t.Fatalf("got %d incidents, want 2 (1 CHP + 1 deduped closure)", len(got))
	}
	// CHP first, then the single closure.
	if got[0].Type != api.AlertType_INCIDENT || got[1].Type != api.AlertType_CLOSURE {
		t.Errorf("ordering/types wrong: %v, %v", got[0].Type, got[1].Type)
	}
	for _, inc := range got {
		if inc.Description == "" {
			t.Errorf("incident %s has empty description", inc.Id)
		}
	}
}

func TestHumanizeIncidentType(t *testing.T) {
	cases := map[string]string{
		"1182-Trfc Collision-No Inj":        "Traffic Collision-No Injury",
		"1183-Trfc Collision-Unkn Inj":      "Traffic Collision-Unknown Injury",
		"1125-Traffic Hazard":               "Traffic Hazard",
		"CFIRE-Car Fire":                    "Car Fire",
		"CZP-Assist with Construction":      "Assist with Construction",
		"Route 4 One-way Traffic Operation": "Route 4 One-way Traffic Operation",
		"":                                  "",
	}
	for in, want := range cases {
		if got := humanizeIncidentType(in); got != want {
			t.Errorf("humanizeIncidentType(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestExtractLogNumber(t *testing.T) {
	cases := map[string]string{
		"CHP Incident 250916ST0066": "250916ST0066",
		"CHP Incident 250911GG0206": "250911GG0206",
		"Some Lane Closure":         "",
	}
	for name, want := range cases {
		in := caltrans.CaltransIncident{Name: name}
		if got := extractLogNumber(in, ""); got != want {
			t.Errorf("extractLogNumber(%q) = %q, want %q", name, got, want)
		}
	}
}

// chpDescription2026 mirrors the 2026 quickmap "infowindow" CHP markup, where
// <name> is blank and details live in iw-* elements.
const chpDescription2026 = `<div class="infowindow-content">
  <div class="iw-header"><div class="iw-header-left">
    <img class="iw-icon" src="x" /> CHP Incident 260625SA1034
  </div></div>
  <div class="iw-body">
    <h2 class="iw-title">1183-Trfc Collision-Injury</h2>
    <p class="iw-text">Jun 25 2026  6:24PM <br> Hwy 49 / Parrotts Ferry Rd</p>
    <p class="iw-text">Jun 25 2026  6:20PM [2] units en route<br /></p>
    <p class="iw-attribution">Information courtesy of <strong>CHP</strong></p>
  </div>
  <div class="iw-footer"><span class="iw-timestamp">Last updated: <strong>06/25/2026</strong> 6:27pm</span></div>
</div>`

func TestBuildIncident_CHP2026Format(t *testing.T) {
	s := &RoadsService{}
	// Name blank as in the live feed - relies on description parsing.
	in := caltrans.CaltransIncident{
		FeedType:        caltrans.CHP_INCIDENT,
		Name:            "CHP Incident 260625SA1034", // backfilled by the client
		DescriptionHtml: chpDescription2026,
		Coordinates:     &api.Coordinates{Latitude: 38.0671, Longitude: -120.5402},
	}
	inc := s.buildIncident(in, motherLode())
	if inc == nil {
		t.Fatal("expected incident")
	}
	if inc.LogNumber != "260625SA1034" {
		t.Errorf("log = %q, want 260625SA1034", inc.LogNumber)
	}
	if inc.Description != "Traffic Collision-Injury" {
		t.Errorf("description = %q (want humanized)", inc.Description)
	}
	if inc.LocationDescription != "Hwy 49 / Parrotts Ferry Rd" {
		t.Errorf("location = %q", inc.LocationDescription)
	}
	if inc.Severity != api.AlertSeverity_CRITICAL {
		t.Errorf("severity = %v, want CRITICAL (injury)", inc.Severity)
	}
	if inc.Started == nil {
		t.Error("expected Started parsed from iw-text")
	}
	if inc.LastUpdated == nil {
		t.Error("expected LastUpdated parsed from iw-timestamp")
	}
}

// laneClosure2026 mirrors the 2026 lane-closure markup.
const laneClosure2026 = `<div class="infowindow-content">
  <div class="iw-header"><div class="iw-header-left"><img class="iw-icon" src="x" /> Lane Closure</div></div>
  <div class="iw-body">
    <h2 class="iw-title">Route 4 One-way Traffic Operation</h2>
    <p class="iw-text">From 0.5 mi E of Murphys to 0.8 mi E / Expect 20-minute delays</p>
    <p class="iw-text"> Due to Emergency Work</p>
    <div style='font-size:xx-small;'>Closure ID: C4TA, Log Number: 42</div>
  </div>
</div>`

func TestBuildIncident_LaneClosure2026Format(t *testing.T) {
	s := &RoadsService{}
	in := caltrans.CaltransIncident{
		FeedType:        caltrans.LANE_CLOSURE,
		Name:            "Route 4 One-way Traffic Operation",
		DescriptionHtml: laneClosure2026,
		Coordinates:     &api.Coordinates{Latitude: 38.139, Longitude: -120.456},
	}
	inc := s.buildIncident(in, motherLode())
	if inc == nil {
		t.Fatal("expected incident")
	}
	if inc.Type != api.AlertType_CLOSURE {
		t.Errorf("type = %v, want CLOSURE", inc.Type)
	}
	if inc.LogNumber != "C4TA" {
		t.Errorf("log = %q, want C4TA", inc.LogNumber)
	}
	if inc.Description != "Route 4 One-way Traffic Operation" {
		t.Errorf("description = %q", inc.Description)
	}
	if !strings.Contains(inc.LocationDescription, "Murphys") {
		t.Errorf("location = %q, want to contain Murphys", inc.LocationDescription)
	}
	if inc.Severity != api.AlertSeverity_WARNING {
		t.Errorf("severity = %v, want WARNING", inc.Severity)
	}
}

// caltransFeedDoer serves canned KML per quickmap feed, with per-feed failure
// injection, so tests can kill exactly one of the two incident feeds.
type caltransFeedDoer struct {
	chpBody  string
	laneBody string
	failCHP  bool
	failLane bool
}

func (d *caltransFeedDoer) Do(req *http.Request) (*http.Response, error) {
	u := req.URL.String()
	switch {
	case strings.Contains(u, "chp-only"):
		if d.failCHP {
			return nil, errors.New("simulated CHP feed outage")
		}
		return kmlResponse(d.chpBody), nil
	case strings.Contains(u, "lcs2way"):
		if d.failLane {
			return nil, errors.New("simulated lane-closure feed outage")
		}
		return kmlResponse(d.laneBody), nil
	}
	return nil, fmt.Errorf("unexpected feed URL: %s", u)
}

func kmlResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
	}
}

// chpFeedKML is a minimal chp-only.kml with one incident inside the
// mother-lode bounds (2026 iw-* markup).
const chpFeedKML = `<?xml version="1.0" encoding="UTF-8"?>
<kml xmlns="http://www.opengis.net/kml/2.2"><Document>
  <Placemark>
    <name>CHP Incident 260705SA0001</name>
    <description><![CDATA[<h2 class="iw-title">1183-Trfc Collision-Injury</h2><p class="iw-text">Jul 5 2026  8:00AM <br> Hwy 4 / Main St</p>]]></description>
    <styleUrl>#chp</styleUrl>
    <Point><coordinates>-120.5402,38.0671,0</coordinates></Point>
  </Placemark>
</Document></kml>`

// laneFeedKML is a minimal lcs2way.kml with one closure inside the bounds.
const laneFeedKML = `<?xml version="1.0" encoding="UTF-8"?>
<kml xmlns="http://www.opengis.net/kml/2.2"><Document>
  <Placemark>
    <name>Route 4 One-way Traffic Operation</name>
    <description><![CDATA[<h2 class="iw-title">Route 4 One-way Traffic Operation</h2><p class="iw-text">From 0.5 mi E of Murphys to 0.8 mi E</p><div>Closure ID: C4TA</div>]]></description>
    <styleUrl>#closure</styleUrl>
    <Point><coordinates>-120.456,38.139,0</coordinates></Point>
  </Placemark>
</Document></kml>`

// newIncidentsFeedService builds a RoadsService over fake KML feeds for
// exercising ListIncidents end to end (no AI enhancer; cache TTL 1 minute).
func newIncidentsFeedService(doer *caltransFeedDoer) (*RoadsService, *cache.Cache) {
	parser := caltrans.NewFeedParser()
	parser.HTTPClient = doer
	c := cache.NewCache()
	cfg := &config.Config{
		Roads: config.RoadsConfig{
			IncidentAreas: []config.IncidentArea{motherLode()},
			CaltransFeeds: config.CaltransConfig{
				CHPIncidents: config.CaltransFeedConfig{RefreshInterval: time.Minute},
			},
		},
	}
	return NewRoadsService(nil, parser, c, cfg, nil), c
}

// When exactly one KML feed fails, ListIncidents still serves the survivor's
// incidents (availability) AND IncidentFeedHealth reports the failed feed's
// error (honesty) — a consumer must be able to tell a dead feed from an
// all-clear, or it would falsely resolve every active event from that feed.
func TestListIncidents_PartialFeedFailure_ServesSurvivorAndReportsHealth(t *testing.T) {
	t.Run("lane feed down", func(t *testing.T) {
		svc, _ := newIncidentsFeedService(&caltransFeedDoer{chpBody: chpFeedKML, failLane: true})

		before := time.Now()
		resp, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"})
		if err != nil {
			t.Fatalf("expected surviving CHP feed to be served, got error: %v", err)
		}
		if len(resp.Incidents) != 1 || resp.Incidents[0].Id != "chp:260705SA0001" {
			t.Fatalf("expected the CHP incident, got %v", resp.Incidents)
		}

		chpErr, laneErr, at := svc.IncidentFeedHealth()
		if chpErr != nil {
			t.Errorf("chpErr = %v, want nil (feed succeeded)", chpErr)
		}
		if laneErr == nil {
			t.Error("laneErr should report the lane-closure feed failure")
		}
		if at.Before(before) || at.After(time.Now()) {
			t.Errorf("attempt time not recorded: %v", at)
		}
	})

	t.Run("chp feed down", func(t *testing.T) {
		svc, _ := newIncidentsFeedService(&caltransFeedDoer{laneBody: laneFeedKML, failCHP: true})

		resp, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"})
		if err != nil {
			t.Fatalf("expected surviving lane feed to be served, got error: %v", err)
		}
		if len(resp.Incidents) != 1 || !strings.HasPrefix(resp.Incidents[0].Id, "caltrans:C4TA-") {
			t.Fatalf("expected the lane closure, got %v", resp.Incidents)
		}

		chpErr, laneErr, _ := svc.IncidentFeedHealth()
		if chpErr == nil {
			t.Error("chpErr should report the CHP feed failure")
		}
		if laneErr != nil {
			t.Errorf("laneErr = %v, want nil (feed succeeded)", laneErr)
		}
	})
}

// With CWWP2 lane closures configured, lcs2way.kml is not read at all: the
// grid's lane-closure poller owns closures, so the KML would only burn
// enhancement budget. CHP is then the only feed, and its failure is the
// refresh's failure.
func TestListIncidents_CWWP2LaneClosuresSkipKML(t *testing.T) {
	doer := &caltransFeedDoer{chpBody: chpFeedKML, laneBody: laneFeedKML, failLane: true}
	svc, _ := newIncidentsFeedService(doer)
	svc.config.Roads.CaltransFeeds.CWWP2.LaneClosureDistricts = []int{10}

	resp, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"})
	if err != nil {
		t.Fatalf("ListIncidents: %v", err)
	}
	if len(resp.Incidents) != 1 || resp.Incidents[0].Id != "chp:260705SA0001" {
		t.Fatalf("expected only the CHP incident, got %v", resp.Incidents)
	}
	if _, laneErr, _ := svc.IncidentFeedHealth(); laneErr != nil {
		t.Errorf("laneErr = %v, want nil: the feed was never requested", laneErr)
	}

	svc2, _ := newIncidentsFeedService(&caltransFeedDoer{laneBody: laneFeedKML, failCHP: true})
	svc2.config.Roads.CaltransFeeds.CWWP2.LaneClosureDistricts = []int{10}
	if _, err := svc2.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"}); err == nil {
		t.Error("CHP down with no other feed must fail the refresh, not serve an empty list")
	}
}

// A healthy refresh clears previously recorded feed errors.
func TestIncidentFeedHealth_RecoveryClearsErrors(t *testing.T) {
	doer := &caltransFeedDoer{chpBody: chpFeedKML, laneBody: laneFeedKML, failLane: true}
	svc, c := newIncidentsFeedService(doer)

	if _, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"}); err != nil {
		t.Fatalf("ListIncidents: %v", err)
	}
	if _, laneErr, _ := svc.IncidentFeedHealth(); laneErr == nil {
		t.Fatal("laneErr should be set while the feed is down")
	}

	// Feed recovers; force a refresh by expiring the cache.
	doer.failLane = false
	c.Backdate("incidents:mother-lode", 90*time.Second)
	if _, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"}); err != nil {
		t.Fatalf("ListIncidents after recovery: %v", err)
	}
	chpErr, laneErr, _ := svc.IncidentFeedHealth()
	if chpErr != nil || laneErr != nil {
		t.Errorf("healthy refresh should clear feed errors, got chp=%v lane=%v", chpErr, laneErr)
	}
}

// The stale-cache fallback in ListIncidents is gated by the documented 2x
// refresh-interval bound: a stale-but-servable cache is returned when both
// feeds fail, but a very-stale one is refused (fail loud, never serve
// arbitrarily old incidents as current).
func TestListIncidents_StaleFallbackGatedByVeryStale(t *testing.T) {
	svc, c := newIncidentsFeedService(&caltransFeedDoer{failCHP: true, failLane: true})
	cached := []*api.Incident{{Id: "260705SA0009", Description: "Traffic Collision", Area: "mother-lode"}}
	if err := c.Set("incidents:mother-lode", cached, time.Minute, "incidents"); err != nil {
		t.Fatalf("seed cache: %v", err)
	}
	c.Backdate("incidents:mother-lode", 90*time.Second) // stale, within the 2x bound

	resp, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"})
	if err != nil {
		t.Fatalf("expected stale fallback, got error: %v", err)
	}
	if len(resp.Incidents) != 1 || resp.Incidents[0].Id != "260705SA0009" {
		t.Fatalf("expected the stale cached incident, got %v", resp.Incidents)
	}
	if resp.LastUpdated == nil || time.Since(resp.LastUpdated.AsTime()) < 80*time.Second {
		t.Error("LastUpdated should reflect the stale entry's original CreatedAt")
	}

	// Past the very-stale bound the fallback no longer applies.
	c.Backdate("incidents:mother-lode", 2*time.Minute)
	if _, err := svc.ListIncidents(testCtx(), &api.ListIncidentsRequest{Area: "mother-lode"}); err == nil {
		t.Fatal("expected error once cache is very stale and both feeds are down")
	}
}

// mockEnhancer counts EnhanceAlert calls and returns a canned enhancement.
type mockEnhancer struct {
	calls int
	err   error
}

var reported = "reported"

func (m *mockEnhancer) EnhanceAlert(ctx context.Context, raw alerts.RawAlert) (alerts.EnhancedAlert, error) {
	m.calls++
	if m.err != nil {
		return alerts.EnhancedAlert{}, m.err
	}
	return alerts.EnhancedAlert{
		ID:               raw.ID,
		CondensedSummary: "Injury collision, expect delays.",
		StructuredDescription: alerts.StructuredDescription{
			Details: "A collision with injuries occurred; emergency services are on scene.",
			Impact:  "moderate",
			AdditionalInfo: map[string]*string{
				"injuries": &reported,
			},
		},
	}, nil
}

func enhancementTestService(enhancer alerts.AlertEnhancer) *RoadsService {
	return &RoadsService{
		alertEnhancer: enhancer,
		cache:         cache.NewCache(),
		contentHasher: alerts.NewContentHasher(),
	}
}

// Every incident goes through AI enhancement, and the model's impact
// assessment overrides the keyword-heuristic severity. Repeat content is
// served from the content-hash cache.
func TestEnhanceIncident_AllSeveritiesAndCached(t *testing.T) {
	enhancer := &mockEnhancer{}
	s := enhancementTestService(enhancer)
	raw := caltrans.CaltransIncident{DescriptionText: "1183-Trfc Collision-Injury [2] AMB ENRT", StyleUrl: "#chp"}
	loc := &api.Coordinates{Latitude: 38.1, Longitude: -120.5}

	// Heuristic said CRITICAL; the model's "moderate" impact overrides to WARNING.
	crit := &api.Incident{Id: "c1", Severity: api.AlertSeverity_CRITICAL, Description: "Traffic Collision-Injury", Location: loc}
	apiCalls := 0
	s.enhanceIncident(testCtx(), crit, raw, &apiCalls)
	if enhancer.calls != 1 || apiCalls != 1 {
		t.Fatalf("expected one model call, got calls=%d budgetUsed=%d", enhancer.calls, apiCalls)
	}
	if crit.Description != "A collision with injuries occurred; emergency services are on scene." {
		t.Errorf("description not enhanced: %q", crit.Description)
	}
	if crit.CondensedSummary == "" || crit.Impact != api.AlertImpact_IMPACT_MODERATE || crit.Metadata["injuries"] != "reported" {
		t.Errorf("enhancement fields not applied: %+v", crit)
	}
	if crit.Severity != api.AlertSeverity_WARNING {
		t.Errorf("severity = %v, want WARNING (model impact 'moderate' overrides heuristic)", crit.Severity)
	}

	// Lower-severity incidents are enhanced too (distinct content -> new call).
	warn := &api.Incident{Id: "w1", Severity: api.AlertSeverity_INFO, Description: "Traffic Hazard", Location: loc}
	s.enhanceIncident(testCtx(), warn, caltrans.CaltransIncident{DescriptionText: "1125-Traffic Hazard", StyleUrl: "#chp"}, &apiCalls)
	if enhancer.calls != 2 || warn.CondensedSummary == "" {
		t.Fatalf("non-critical incident should be enhanced: calls=%d inc=%+v", enhancer.calls, warn)
	}

	// Same content again (e.g. next refresh): served from cache, no new call,
	// and no budget spent.
	crit2 := &api.Incident{Id: "c1", Severity: api.AlertSeverity_CRITICAL, Description: "Traffic Collision-Injury", Location: loc}
	s.enhanceIncident(testCtx(), crit2, raw, &apiCalls)
	if enhancer.calls != 2 || apiCalls != 2 {
		t.Fatalf("repeat content should hit cache: calls=%d budgetUsed=%d", enhancer.calls, apiCalls)
	}
	if crit2.CondensedSummary == "" || crit2.Severity != api.AlertSeverity_WARNING {
		t.Error("cached enhancement (incl. severity override) should still be applied")
	}
}

// When updated (re-hashed) incidents and never-enhanced incidents compete for
// the per-refresh budget, never-enhanced ones win — otherwise active incidents
// that keep appending detail lines starve the tail of the list forever.
func TestNormalizeIncidents_NeverEnhancedGetBudgetFirst(t *testing.T) {
	enhancer := &mockEnhancer{}
	s := enhancementTestService(enhancer)
	s.config = &config.Config{}
	area := motherLode()
	coord := &api.Coordinates{Latitude: 38.07, Longitude: -120.54}

	// 7 CHP incidents with distinct content; feed order 0..6.
	var chp []caltrans.CaltransIncident
	previouslyEnhanced := map[string]bool{}
	ids := []string{"260704AA0001", "260704AA0002", "260704AA0003", "260704AA0004", "260704AA0005", "260704AA0006", "260704AA0007"}
	for n, id := range ids {
		chp = append(chp, caltrans.CaltransIncident{
			FeedType:        caltrans.CHP_INCIDENT,
			Name:            "CHP Incident " + id,
			DescriptionHtml: `<h2 class="iw-title">1183-Trfc Collision-Injury</h2><p class="iw-text">Jun 25 2026  6:24PM <br> Location ` + id + `</p>`,
			DescriptionText: "collision update " + id, // distinct content -> distinct hash -> budget spent
			Coordinates:     coord,
		})
		// First 5 were enhanced on the previous refresh (their content has since
		// changed, so they'd re-consume budget); last 2 never were.
		if n < 5 {
			previouslyEnhanced["chp:"+id] = true
		}
	}

	got := s.normalizeIncidents(testCtx(), area, previouslyEnhanced, chp)
	if len(got) != 7 {
		t.Fatalf("got %d incidents, want 7", len(got))
	}
	byID := map[string]*api.Incident{}
	for _, inc := range got {
		byID[inc.Id] = inc
	}

	// The two never-enhanced incidents must have gotten budget.
	for _, id := range ids[5:] {
		if byID["chp:"+id].CondensedSummary == "" {
			t.Errorf("never-enhanced incident %s should have priority for the budget", id)
		}
	}
	// Budget is 5: exactly 3 of the previously-enhanced five get re-enhanced.
	reEnhanced := 0
	for _, id := range ids[:5] {
		if byID["chp:"+id].CondensedSummary != "" {
			reEnhanced++
		}
	}
	if reEnhanced != maxIncidentEnhancementsPerRefresh-2 {
		t.Errorf("re-enhanced = %d, want %d (budget minus the two priority incidents)", reEnhanced, maxIncidentEnhancementsPerRefresh-2)
	}
	// List order is unchanged by the budget priority (feed order preserved).
	for n, inc := range got {
		if inc.Id != "chp:"+ids[n] {
			t.Fatalf("output order changed: position %d = %s, want chp:%s", n, inc.Id, ids[n])
		}
	}
}

func TestSeverityFromImpact(t *testing.T) {
	cases := map[string]api.AlertSeverity{
		"severe":   api.AlertSeverity_CRITICAL,
		"moderate": api.AlertSeverity_WARNING,
		"light":    api.AlertSeverity_WARNING,
		"none":     api.AlertSeverity_INFO,
		" Severe ": api.AlertSeverity_CRITICAL, // case/whitespace tolerant
		"unknown":  api.AlertSeverity_ALERT_SEVERITY_UNSPECIFIED,
		"":         api.AlertSeverity_ALERT_SEVERITY_UNSPECIFIED,
	}
	for impact, want := range cases {
		if got := severityFromImpact(impact); got != want {
			t.Errorf("severityFromImpact(%q) = %v, want %v", impact, got, want)
		}
	}
}

// Once the per-refresh budget is exhausted, cache-miss enhancements are
// deferred (structural fields kept) rather than calling the model.
func TestEnhanceIncident_BudgetCap(t *testing.T) {
	enhancer := &mockEnhancer{}
	s := enhancementTestService(enhancer)
	loc := &api.Coordinates{Latitude: 38.1, Longitude: -120.5}

	apiCalls := maxIncidentEnhancementsPerRefresh // budget already spent
	inc := &api.Incident{Id: "c9", Severity: api.AlertSeverity_CRITICAL, Description: "Car Fire", Location: loc}
	s.enhanceIncident(testCtx(), inc, caltrans.CaltransIncident{DescriptionText: "CFIRE-Car Fire", StyleUrl: "#chp"}, &apiCalls)

	if enhancer.calls != 0 {
		t.Fatalf("budget-capped enhancement must not call the model, got %d calls", enhancer.calls)
	}
	if inc.Description != "Car Fire" || inc.CondensedSummary != "" {
		t.Errorf("capped incident should keep structural fields: %+v", inc)
	}
}

// A model that hangs is asked once per pass, not once per alert, and incidents
// and road alerts share the pause. Any other failure does not hold calls back,
// and neither does a caller whose own context ran out.
func TestEnhancement_TimeoutPausesTheModel(t *testing.T) {
	timeout := fmt.Errorf("alert enhancer: %w", context.DeadlineExceeded)
	expired, cancel := context.WithDeadline(testCtx(), time.Unix(0, 0))
	defer cancel()
	for name, c := range map[string]struct {
		ctx       context.Context
		err       error
		wantCalls int
	}{
		"timeout":        {testCtx(), timeout, 1},
		"other failure":  {testCtx(), errors.New("throttled"), 3},
		"caller gave up": {expired, timeout, 3},
	} {
		t.Run(name, func(t *testing.T) {
			enhancer := &mockEnhancer{err: c.err}
			s := enhancementTestService(enhancer)
			now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
			s.now = func() time.Time { return now }

			apiCalls := 0
			inc := &api.Incident{Id: "c1", Description: "Car Fire", Location: &api.Coordinates{Latitude: 38.1, Longitude: -120.5}}
			s.enhanceIncident(c.ctx, inc, caltrans.CaltransIncident{DescriptionText: "CFIRE-Car Fire"}, &apiCalls)
			for _, text := range []string{"one", "two"} {
				if _, err := s.EnhanceAlertWithAI(c.ctx, routing.ClassifiedAlert{UnclassifiedAlert: routing.UnclassifiedAlert{Title: text, Description: text}}); err == nil {
					t.Fatal("want an error")
				}
			}
			if enhancer.calls != c.wantCalls {
				t.Errorf("model calls = %d, want %d", enhancer.calls, c.wantCalls)
			}
			if inc.Description != "Car Fire" {
				t.Errorf("structural fields changed: %+v", inc)
			}

			now = now.Add(modelPause)
			_, _ = s.EnhanceAlertWithAI(c.ctx, routing.ClassifiedAlert{UnclassifiedAlert: routing.UnclassifiedAlert{Title: "three", Description: "three"}})
			if enhancer.calls != c.wantCalls+1 {
				t.Errorf("after the pause: model calls = %d, want %d", enhancer.calls, c.wantCalls+1)
			}
		})
	}
}

// An alert on the route sets the road's status, so a pause must not skip it.
func TestEnhancement_PauseSparesOnRouteAlerts(t *testing.T) {
	enhancer := &mockEnhancer{err: context.DeadlineExceeded}
	s := enhancementTestService(enhancer)
	for i, c := range []struct {
		class     routing.AlertClassification
		wantCalls int
	}{{routing.OnRoute, 1}, {routing.OnRoute, 2}, {routing.Nearby, 2}} {
		text := fmt.Sprintf("alert %d", i)
		_, _ = s.EnhanceAlertWithAI(testCtx(), routing.ClassifiedAlert{
			UnclassifiedAlert: routing.UnclassifiedAlert{Title: text, Description: text},
			Classification:    c.class,
		})
		if enhancer.calls != c.wantCalls {
			t.Errorf("%s: model calls = %d, want %d", text, enhancer.calls, c.wantCalls)
		}
	}
}

func TestStripVolatileStamp(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "strips trailing last-updated stamp",
			in:   "Route 16 One-way Traffic Operation From Route 124 to Route 49 Due to Electrical Works. Last updated: 07/08/2026 4:23pm",
			want: "Route 16 One-way Traffic Operation From Route 124 to Route 49 Due to Electrical Works.",
		},
		{
			name: "two re-stamps normalize to the same text",
			in:   "Lane Closure. Last updated: 07/08/2026 4:25pm",
			want: "Lane Closure.",
		},
		{
			name: "different stamp, same body -> identical result (no churn)",
			in:   "Lane Closure. Last updated: 07/08/2026 4:15pm",
			want: "Lane Closure.",
		},
		{
			name: "leaves text without a stamp untouched",
			in:   "Two-vehicle collision, injuries unknown, tow en route.",
			want: "Two-vehicle collision, injuries unknown, tow en route.",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := stripVolatileStamp(tc.in); got != tc.want {
				t.Fatalf("stripVolatileStamp(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
	// The core anti-churn property: two polls whose only difference is the
	// re-stamped time must yield identical verbatim text.
	a := stripVolatileStamp("Lane Closure. Last updated: 07/08/2026 4:15pm")
	b := stripVolatileStamp("Lane Closure. Last updated: 07/08/2026 4:25pm")
	if a != b {
		t.Fatalf("re-stamp still churns: %q != %q", a, b)
	}
}

// TestIncidentID_CaltransClosuresAreDistinct is the regression for the bug this
// key replaces. `Closure ID` is a route-level PROJECT id: on a live feed of 593
// closures it took only 271 distinct values, and C99CB alone covered 16
// unrelated Route 99 ramp closures. Because the id is also the dedup key, 15 of
// those 16 were dropped every poll and which one survived depended on feed
// order — so one stored event's history walked 30 km across the map.
func TestIncidentID_CaltransClosuresAreDistinct(t *testing.T) {
	// Three real C99CB rows, verbatim shape from the live feed.
	mk := func(log, from string) incidentDetail {
		return incidentDetail{closureID: "C99CB", closureLogNumber: log, location: from}
	}
	rows := []incidentDetail{
		mk("66", "From Northbound Route 59/Martin Luther King Jr. Way"),
		mk("14", "From Southbound 16th Street under-crossing"),
		mk("34", "From Winton Parkway overcrossing"),
	}
	ids := map[string]bool{}
	for _, d := range rows {
		id := incidentID(caltrans.CaltransIncident{}, d)
		if !strings.HasPrefix(id, "caltrans:C99CB-") {
			t.Errorf("id %q should stay readable and namespaced to the feed", id)
		}
		if ids[id] {
			t.Fatalf("two different closures collided on %q — the whole point of this key", id)
		}
		ids[id] = true
	}
}

// Two closures sharing BOTH Closure ID and Log Number are separated by their
// location text — the live case was C89HA/14, four rows 167 km apart that split
// cleanly into "Lake Almanor Resort Rd" and "Eagle Point Campground".
func TestIncidentID_LocationTextSeparatesSharedLogNumbers(t *testing.T) {
	a := incidentID(caltrans.CaltransIncident{}, incidentDetail{
		closureID: "C89HA", closureLogNumber: "14",
		location: "From  2.2 mi south of Lake Almanor Resort Rd to 3.2 mi south"})
	b := incidentID(caltrans.CaltransIncident{}, incidentDetail{
		closureID: "C89HA", closureLogNumber: "14",
		location: "From  Eagle Point Campground to Eagle Falls Trailhead"})
	if a == b {
		t.Fatalf("closures 167 km apart share the id %q", a)
	}
}

// The two endpoint markers of ONE closure share all three components, so they
// map to one id and collapse to one incident — that is the "2way" in
// lcs2way.kml, and 161 of 167 multi-row groups had byte-identical text.
func TestIncidentID_EndpointsOfOneClosureShareAnID(t *testing.T) {
	d := incidentDetail{closureID: "C89HA", closureLogNumber: "5",
		location: "From  Sequoia Ave (Middle) to Mackinaw Rd"}
	if incidentID(caltrans.CaltransIncident{}, d) != incidentID(caltrans.CaltransIncident{}, d) {
		t.Fatal("the id must be a pure function of the closure's identity")
	}
}

// CHP is untouched and stays chp:-namespaced — its log number is genuinely
// unique (245/245 distinct in a live capture).
func TestIncidentID_CHPKeepsItsLogNumber(t *testing.T) {
	got := incidentID(caltrans.CaltransIncident{}, incidentDetail{logNumber: "260813SA0270"})
	if got != "chp:260813SA0270" {
		t.Errorf("id = %q, want chp:260813SA0270", got)
	}
}

// TestSouthWestOf pins the endpoint tie-break. Without it, which of a closure's
// two endpoints survives depends on Caltrans's row order, and the stored
// geometry (part of the event content hash) flips between them.
func TestSouthWestOf(t *testing.T) {
	south := &api.Coordinates{Latitude: 39.14579, Longitude: -120.152136}
	north := &api.Coordinates{Latitude: 39.167189, Longitude: -120.144684}
	if !southWestOf(south, north) || southWestOf(north, south) {
		t.Error("the southern endpoint must win regardless of argument order")
	}
	if southWestOf(nil, south) || !southWestOf(south, nil) {
		t.Error("nil sorts last")
	}
}

// chpLogDescription2026 is a live-shaped CHP infowindow with three numbered log
// lines, newest first, as CHP publishes them (incident 261109MR0185).
const chpLogDescription2026 = `<div class="infowindow-content">
  <div class="iw-header"><div class="iw-header-left">CHP Incident 261109MR0185</div></div>
  <div class="iw-body">
    <h2 class="iw-title">FIRE-Report of Fire</h2>
    <p class="iw-text">Nov 9 2026 11:45AM <br> Mono Way / Sullivan Creek Rd</p>
    <p class="iw-text">Nov 9 2026 11:46AM [3] TOT FIRE<br />Nov 9 2026 11:46AM [2] UNK WHATS ON FIRE<br />Nov 9 2026 11:45AM [1] BLK SMOKE BEHIND SUBA DEALERSHIP<br /></p>
    <p class="iw-attribution">Information courtesy of <strong>CHP</strong></p>
  </div>
</div>`

func TestParseIncidentDetail_CHPLog(t *testing.T) {
	d := parseIncidentDetail(caltrans.CaltransIncident{FeedType: caltrans.CHP_INCIDENT, DescriptionHtml: chpLogDescription2026})
	want := []struct {
		n    int32
		at   string
		text string
	}{
		{1, "2026-11-09T19:45:00Z", "BLK SMOKE BEHIND SUBA DEALERSHIP"},
		{2, "2026-11-09T19:46:00Z", "UNK WHATS ON FIRE"},
		{3, "2026-11-09T19:46:00Z", "TOT FIRE"},
	}
	if len(d.log) != len(want) {
		t.Fatalf("log = %+v, want %d entries", d.log, len(want))
	}
	for i, w := range want {
		got := d.log[i]
		if got.number != w.n || got.at.UTC().Format(time.RFC3339) != w.at || got.text != w.text {
			t.Errorf("log[%d] = {%d %s %q}, want {%d %s %q}", i, got.number, got.at.UTC().Format(time.RFC3339), got.text, w.n, w.at, w.text)
		}
	}
	// The dispatch time (first iw-text) is the report time, not a log entry.
	if got := d.started.UTC().Format(time.RFC3339); got != "2026-11-09T19:45:00Z" {
		t.Errorf("started = %s", got)
	}
}

func TestParseIncidentDetail_CHPLogLegacyFormat(t *testing.T) {
	html := `<div><p align="left">Sep 16 2025  9:09AM <br> 1182-Trfc Collision-No Inj <br> 7224 55th St </p>
  <p align="left">Sep 16 2025  9:14AM [5] VEH ARE NOW AT ABOVE 1020 <br />Sep 16 2025  9:11AM [2] RED TK VS RED FORD ESCAPE <br /> </p><p>Information courtesy of CHP</p></div>`
	d := parseIncidentDetail(caltrans.CaltransIncident{FeedType: caltrans.CHP_INCIDENT, DescriptionHtml: html})
	if len(d.log) != 2 || d.log[0].number != 2 || d.log[1].number != 5 || d.log[1].text != "VEH ARE NOW AT ABOVE 1020" {
		t.Fatalf("log = %+v", d.log)
	}
}

func TestParseIncidentDetail_NoLogForClosuresOrPlainText(t *testing.T) {
	// A segment without a stamp and a [n] marker is not a log entry.
	html := `<div class="iw-body"><p class="iw-text">Nov 9 2026 11:45AM <br> Hwy 4</p><p class="iw-text">units en route<br />[2] no stamp<br /></p></div>`
	if d := parseIncidentDetail(caltrans.CaltransIncident{FeedType: caltrans.CHP_INCIDENT, DescriptionHtml: html}); len(d.log) != 0 {
		t.Fatalf("log = %+v, want none", d.log)
	}
	if d := parseIncidentDetail(caltrans.CaltransIncident{FeedType: caltrans.LANE_CLOSURE, DescriptionHtml: chpLogDescription2026}); len(d.log) != 0 {
		t.Fatalf("lane closure log = %+v, want none", d.log)
	}
}

func TestBuildIncident_CarriesCHPLog(t *testing.T) {
	s := &RoadsService{}
	inc := s.buildIncident(caltrans.CaltransIncident{
		FeedType: caltrans.CHP_INCIDENT, Name: "CHP Incident 261109MR0185", DescriptionHtml: chpLogDescription2026,
		Coordinates: &api.Coordinates{Latitude: 37.9841, Longitude: -120.3827},
	}, motherLode())
	if inc == nil || len(inc.GetLog()) != 3 || inc.GetLog()[0].GetNumber() != 1 || inc.GetLog()[2].GetText() != "TOT FIRE" {
		t.Fatalf("incident log = %+v", inc.GetLog())
	}
}
