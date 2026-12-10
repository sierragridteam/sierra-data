package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dpup/prefab"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/gridapi"
	"github.com/sierragridteam/sierra-data/internal/places"
	"github.com/sierragridteam/sierra-data/internal/store"
	"github.com/sierragridteam/sierra-data/internal/storetest"
)

// The tool against the REAL route: a store, the Grid server and the gateway
// mux in process, marshalled the way production does. The other tests here
// answer from a hand-written body, which would go on passing after a field
// of the API was renamed; this one would not.
func TestMeshDelivery_AgainstTheRealRoute(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(storetest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := &config.Config{
		Hazards: config.HazardsConfig{Areas: []config.HazardArea{{ID: "calaveras", Name: "Calaveras",
			Bounds: config.GeoBounds{MinLatitude: 37.8, MaxLatitude: 38.55, MinLongitude: -120.9, MaxLongitude: -120.0}}}},
		Weather: config.WeatherConfig{Locations: []config.WeatherLocation{
			{ID: "murphys", Name: "Murphys", Coordinates: config.Coordinates{Latitude: 38.1377, Longitude: -120.4610}},
			{ID: "bearvalley", Name: "Bear Valley", Coordinates: config.Coordinates{Latitude: 38.461, Longitude: -120.042}}}},
	}
	if err := places.Seed(ctx, st, cfg); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 1, 12, 20, 0, 0, time.UTC)
	hour := now.Truncate(time.Hour)

	const rxA, rxB, rxC = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11",
		"bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22",
		"cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"
	if err := st.SeedSources(ctx, []store.SourceSeed{{ID: "meshcore", Name: "MeshCore Mesh", PollInterval: time.Minute}}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordAttempt(ctx, "meshcore", nil); err != nil {
		t.Fatal(err)
	}
	node := func(pk, name string, lat, lng float64) {
		t.Helper()
		geom := &gridv1.Geometry{
			Geojson:  []byte(`{"type":"Point","coordinates":[` + trimFloat(lng) + `,` + trimFloat(lat) + `]}`),
			Bbox:     &gridv1.BoundingBox{MinLat: lat, MinLng: lng, MaxLat: lat, MaxLng: lng},
			Centroid: &gridv1.LatLng{Lat: lat, Lng: lng},
		}
		ev := &gridv1.Event{
			Id: "meshcore:" + pk, Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE,
			Headline: name, Geometry: geom, ObservedAt: timestamppb.New(now.Add(-time.Hour)),
			Provenance: &gridv1.Provenance{SourceId: "meshcore", FetchedAt: timestamppb.New(now)},
			Detail:     &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{PublicKey: pk, NodeType: "companion", Name: name}},
		}
		if _, err := st.UpsertEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	node(rxA, "Murphys Gateway", 38.1377, -120.4610)
	node(rxB, "Arnold Gateway", 38.2552, -120.3512) // about 16 km from Murphys
	win := func(rx string, from time.Time, d time.Duration, hashes ...string) store.MeshHeardWindow {
		w := store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: from.Unix(), From: from, To: from.Add(d), ReceivedAt: now.Add(-time.Minute)}
		for i, h := range hashes {
			// Where each packet came in, by its number: f00-f04 with no
			// hops, f05-f09 through a SIERRA repeater, f10-f14 through
			// another's, f15-f19 on a 1-byte path nobody can name.
			p := store.MeshHeardPacket{Idx: i, HeardAt: from.Add(time.Minute + time.Duration(i)*time.Second),
				Hash: h + "0000000000000", Kind: 5, Route: 1, SNR: 5, RSSI: -90}
			var n int
			_, _ = fmt.Sscanf(h, "f%d", &n)
			switch {
			case n >= 15:
				p.Hops, p.HashSize, p.Path = 1, 1, "51"
			case n >= 10:
				p.Hops, p.HashSize, p.Path = 1, 2, "07ab"
			case n >= 5:
				p.Hops, p.HashSize, p.Path = 2, 2, "51e207ab"
			}
			w.Packets = append(w.Packets, p)
		}
		return w
	}
	// Two hours ago: A heard 5 of the 20 packets the others heard while it
	// listened, B all 20. C has no mesh node and is never listed, but
	// counts. The hour in progress has data too, which must not be read.
	h := hour.Add(-2 * time.Hour)
	twenty := make([]string, 20)
	for i := range twenty {
		twenty[i] = fmt.Sprintf("f%02d", i)
	}
	if _, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		win(rxA, h, time.Hour, twenty[:5]...),
		win(rxB, h, time.Hour, twenty...),
		win(rxC, h, time.Hour, twenty...),
		win(rxA, hour, 20*time.Minute, "f9"),
	}); err != nil {
		t.Fatal(err)
	}
	st.SetMeshHeardOrigin(&store.MeshHeardOriginNamer{
		PathIsHops: func(route, kind int) bool { return true },
		FirstHop: func(hop string) store.MeshHeardOrigin {
			switch hop {
			case "51e2":
				return store.MeshOriginViaSierra
			case "07ab":
				return store.MeshOriginViaOther
			}
			return store.MeshOriginUnknown
		},
	})
	if _, err := st.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now); err != nil {
		t.Fatal(err)
	}

	// Radio checks Arnold's radio sent in that hour: Murphys recorded three
	// of the four packets and was listening for the fourth.
	var checks []store.MeshCheck
	for i, n := range []int{0, 1, 2, 10} {
		checks = append(checks, store.MeshCheck{ID: fmt.Sprintf("0000000%d", i), Sender: rxB, Hash: twenty[n] + "0000000000000",
			SentAt: h.Add(time.Minute + time.Duration(n)*time.Second - 2*time.Second), Channel: "#sierra-test", ReceivedAt: now})
	}
	if _, err := st.InsertMeshChecks(ctx, checks); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ComputeMeshCheckResults(ctx, now); err != nil {
		t.Fatal(err)
	}

	svc := gridapi.NewService(st, nil, nil, cfg, nil)
	svc.Now = func() time.Time { return now }
	mux := runtime.NewServeMux(runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{MarshalOptions: prefab.JSONMarshalOptions}))
	if err := gridv1.RegisterGridServiceHandlerServer(ctx, mux, gridapi.NewGridServer(svc)); err != nil {
		t.Fatal(err)
	}
	srv := NewHandler(mux)
	srv.clock = func() time.Time { return now }

	res := structured(t, srv, "grid_mesh_delivery", `{}`)
	honest(t, res)
	if res["resolved"] != true || res["scope"] != "every listed gateway radio" {
		t.Fatalf("res = %v", res)
	}
	win24 := res["window"].(map[string]interface{})
	if win24["to"] != stamp(hour) || win24["from"] != stamp(hour.Add(-24*time.Hour)) || win24["hours_covered"] != float64(24) {
		t.Errorf("window = %v", win24)
	}
	rec := res["record"].(map[string]interface{})
	if rec["stale"] != false || rec["computed_through"] != stamp(hour) || rec["last_received_at"] != stamp(now.Add(-time.Minute)) {
		t.Errorf("record = %v", rec)
	}
	rows := rowsByName(t, res["receivers"])
	if len(rows) != 2 {
		t.Fatalf("two listed receivers (the third has no mesh node): %v", rows)
	}
	a := rows["Murphys Gateway"]
	if a["share_heard"] != 0.25 || a["share_heard_text"] != "25%" || a["compared_with_receivers"] != float64(2) ||
		a["of_other_receivers_packets"] != float64(20) || a["hours_on_record"] != float64(1) || a["hours_counted"] != float64(1) || a["hours_compared"] != float64(1) {
		t.Errorf("Murphys Gateway = %v", a)
	}
	heard := a["heard"].(map[string]interface{})
	if heard["packets"] != float64(5) || heard["distinct_packets"] != float64(5) || heard["flood_packets"] != float64(5) || heard["not_recorded"] != float64(0) {
		t.Errorf("heard = %v", heard)
	}
	if b := rows["Arnold Gateway"]; b["share_heard"] != float64(1) || b["share_heard_text"] != "100%" {
		t.Errorf("Arnold Gateway = %v", b)
	}
	net := res["network_heard"].(map[string]interface{})
	if net["flood_packets"] != float64(20) || net["channel_text_packets"] != float64(20) || net["direct_text_packets"] != float64(0) ||
		net["receivers"] != float64(3) || net["receiver_hours"] != float64(3) || net["hours_with_a_listener"] != float64(1) || net["of_hours"] != float64(24) {
		t.Errorf("network_heard = %v", net)
	}
	origin := net["flood_packets_by_where_they_came_in"].(map[string]interface{})
	ch := origin["channel_text"].(map[string]interface{})
	if ch["heard_first_hand_by_a_receiver"] != float64(5) || ch["first_repeated_by_a_node_sierra_monitors"] != float64(5) ||
		ch["first_repeated_by_another_node"] != float64(5) || ch["first_repeater_unknown"] != float64(5) {
		t.Errorf("channel text by origin = %v", ch)
	}
	if origin["known"] != true {
		t.Errorf("origin = %v", origin)
	}
	total := origin["not_classed"].(float64)
	for _, k := range []string{"channel_text", "direct_text_flooded", "other"} {
		for _, n := range origin[k].(map[string]interface{}) {
			total += n.(float64)
		}
	}
	if total != net["flood_packets"] {
		t.Errorf("the origin counts add up to %v, flood_packets is %v", total, net["flood_packets"])
	}
	// What the note must say: it is an inference, it can be wrong either
	// way, it is never the author, and unknown is stated as unknown.
	note := origin["note"].(string)
	for _, must := range []string{"An inference", "wrong either way", "never who wrote it", "nothing names a packet's author",
		"Unknown is not a kind of traffic", "in unknown proportion", "Do not turn these counts into a share of local traffic",
		"not exactly SIERRA's repeaters", "can also be misnamed", "SIERRA's own monitors send"} {
		if !strings.Contains(note, must) {
			t.Errorf("the origin note lost %q: %s", must, note)
		}
	}
	for _, never := range []string{"understate", "overstate"} {
		if strings.Contains(strings.ToLower(note), never) {
			t.Errorf("the origin note says %q: %s", never, note)
		}
	}
	// And nothing in the block claims a sender. No field is named for one:
	// every count is named for where the packet was heard or repeated.
	var keys []string
	var walk func(v interface{})
	walk = func(v interface{}) {
		if m, ok := v.(map[string]interface{}); ok {
			for k, child := range m {
				keys = append(keys, k)
				walk(child)
			}
		}
	}
	walk(origin)
	for _, k := range keys {
		for _, claim := range []string{"sender", "sent", "author", "from", "origin", "source", "local", "user"} {
			if strings.Contains(strings.ToLower(k), claim) {
				t.Errorf("the origin block has a field named %q, which reads as a claim about who sent a packet", k)
			}
		}
	}
	for _, k := range []string{"heard_first_hand_by_a_receiver", "first_repeated_by_a_node_sierra_monitors", "first_repeated_by_another_node", "first_repeater_unknown"} {
		if _, has := ch[k]; !has {
			t.Errorf("the origin counts lost %q: %v", k, ch)
		}
	}
	// The text speaks of an author or a writer only to deny knowing one.
	lower := strings.ToLower(note)
	for _, word := range []string{"author", "who wrote", "sender", "sent by", "sent from"} {
		for rest := lower; ; {
			i := strings.Index(rest, word)
			if i < 0 {
				break
			}
			before := rest[max(0, i-30):i]
			if !strings.Contains(before, "never") && !strings.Contains(before, "nothing names") {
				t.Errorf("the origin note speaks of %q without denying it: ...%s%s...", word, before, word)
			}
			rest = rest[i+len(word):]
		}
	}
	if np := res["not_published"].(string); strings.Contains(np, "passed through") || !strings.Contains(np, "not its sender") || !strings.Contains(np, "an inference") {
		t.Errorf("not_published = %s", np)
	}
	var area map[string]interface{}
	for _, p := range res["places"].([]interface{}) {
		if p.(map[string]interface{})["slug"] == "calaveras" {
			area = p.(map[string]interface{})
		}
	}
	if area == nil || area["share_heard_best"] != float64(1) || area["share_heard_worst"] != 0.25 ||
		area["receivers_with_a_share"] != float64(2) || area["compared_with_receivers"] != float64(2) || area["hours_counted"] != float64(1) ||
		area["hours_compared"] != float64(1) || area["fewest_packets_compared"] != float64(20) {
		t.Errorf("calaveras = %v in %v", area, res["places"])
	}
	if ans := res["answer"].(string); !strings.Contains(ans, "2 of 2") || !strings.Contains(ans, "only 2 other receiver") {
		t.Errorf("answer = %s", ans)
	}

	// A town resolves to the town, and the API scopes it by radius.
	if _, has := res["location_widened"]; has {
		t.Errorf("nothing was widened: %v", res["location_widened"])
	}
	res = structured(t, srv, "grid_mesh_delivery", `{"location":"murphys"}`)
	honest(t, res)
	if res["scope"] != "gateway radios that share a position within 10 km of the place" {
		t.Errorf("scope = %v", res["scope"])
	}
	rows = rowsByName(t, res["receivers"])
	if len(rows) != 1 || rows["Murphys Gateway"]["share_heard"] != 0.25 {
		t.Errorf("only the radio near Murphys: %v", rows)
	}
	town := res["places"].([]interface{})[0].(map[string]interface{})
	if town["slug"] != "murphys" || town["share_heard_best"] != 0.25 || town["share_heard_worst"] != 0.25 || town["receivers_with_a_share"] != float64(1) {
		t.Errorf("town = %v", town)
	}

	// The reach view, from the same route: pairs of radios, the checks one
	// sent and what the other recorded, and how little that is.
	res = structured(t, srv, "grid_mesh_delivery", `{}`)
	if rc, _ := res["radio_checks"].(string); !strings.HasPrefix(rc, "1 pairs") || !strings.Contains(rc, "view=reach") {
		t.Errorf("radio_checks = %q", rc)
	}
	res = structured(t, srv, "grid_mesh_delivery", `{"view":"reach"}`)
	honest(t, res)
	for _, k := range []string{"receivers", "places", "network_heard"} {
		if _, has := res[k]; has {
			t.Errorf("the reach view carries no %s", k)
		}
	}
	pairs := res["reach"].([]interface{})
	if len(pairs) != 1 {
		t.Fatalf("one pair, Arnold to Murphys (the third radio has no mesh node): %v", pairs)
	}
	pr := pairs[0].(map[string]interface{})
	if pr["from"] != "Arnold Gateway" || pr["to"] != "Murphys Gateway" || pr["checks_sent"] != float64(4) || pr["heard"] != float64(3) ||
		pr["missed"] != float64(1) || pr["unknown"] != float64(0) || pr["share_delivered"] != 0.75 || pr["median_delay_seconds"] != float64(2) {
		t.Errorf("pair = %v", pr)
	}
	if txt, _ := pr["share_delivered_text"].(string); !strings.Contains(txt, "75%") || !strings.Contains(txt, "3 of 4") {
		t.Errorf("share_delivered_text = %q", txt)
	}
	basis, _ := res["basis"].(string)
	for _, want := range []string{"ONE message", "not a broken link", "few checks a day", "never 'not delivered'", "Direction matters"} {
		if !strings.Contains(basis, want) {
			t.Errorf("the reach basis must say %q: %s", want, basis)
		}
	}
	if ans, _ := res["answer"].(string); !strings.HasPrefix(ans, "1 of 1 pairs") || !strings.Contains(ans, "not a measure of the link") {
		t.Errorf("answer = %q", ans)
	}
	// A town: the pair has only its receiver within the radius, and says so.
	res = structured(t, srv, "grid_mesh_delivery", `{"location":"murphys","view":"reach"}`)
	pairs = res["reach"].([]interface{})
	if len(pairs) != 1 || pairs[0].(map[string]interface{})["in_scope"] != "receiver only" {
		t.Errorf("pairs = %v", pairs)
	}
	// A window with no checks is unknown, never "nothing gets through".
	res = structured(t, srv, "grid_mesh_delivery", `{"view":"reach","hours":1}`)
	if ans, _ := res["answer"].(string); !strings.HasPrefix(ans, "UNKNOWN") || len(res["reach"].([]interface{})) != 0 {
		t.Errorf("res = %v", res)
	}
	if out := call(t, srv, "tools/call", `{"name":"grid_mesh_delivery","arguments":{"view":"towns"}}`); out["isError"] != true {
		t.Errorf("an unknown view is an error: %v", out)
	}

	// A town with no radio within its radius is answered from a place that
	// contains it, and the answer says which.
	res = structured(t, srv, "grid_mesh_delivery", `{"location":"bearvalley"}`)
	honest(t, res)
	if w, _ := res["location_widened"].(string); !strings.Contains(w, `"bearvalley"`) || !strings.Contains(w, "includes its centre") || strings.Contains(w, "contains it") {
		t.Errorf("location_widened = %q", w)
	}
	if rows = rowsByName(t, res["receivers"]); len(rows) == 0 {
		t.Errorf("the wider place has receivers: %v", res)
	}
}

func trimFloat(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

// grid_mesh_packets against the real routes, on the same kind of record:
// a channel message two radios received (one through a named repeater and
// an ambiguous prefix), a direct message that must appear nowhere, a radio
// that was listening and did not receive it and one that was not listening.
func TestMeshPackets_AgainstTheRealRoutes(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(storetest.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := &config.Config{
		Weather: config.WeatherConfig{Locations: []config.WeatherLocation{
			{ID: "murphys", Name: "Murphys", Coordinates: config.Coordinates{Latitude: 38.1377, Longitude: -120.4610}}}},
	}
	if err := places.Seed(ctx, st, cfg); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 1, 12, 20, 0, 0, time.UTC)
	hour := now.Truncate(time.Hour).Add(-time.Hour)
	if err := st.SeedSources(ctx, []store.SourceSeed{{ID: "meshcore", Name: "MeshCore Mesh", PollInterval: time.Minute}}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordAttempt(ctx, "meshcore", nil); err != nil {
		t.Fatal(err)
	}
	node := func(pk, name, role string, lat, lng float64) {
		t.Helper()
		ev := &gridv1.Event{
			Id: "meshcore:" + pk, Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO, Status: gridv1.EventStatus_ACTIVE,
			Headline: name, ObservedAt: timestamppb.New(now.Add(-time.Hour)),
			Provenance: &gridv1.Provenance{SourceId: "meshcore", FetchedAt: timestamppb.New(now)},
			Detail:     &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{PublicKey: pk, NodeType: role, Name: name}},
		}
		if lat != 0 {
			ev.Geometry = &gridv1.Geometry{
				Geojson:  []byte(`{"type":"Point","coordinates":[` + trimFloat(lng) + `,` + trimFloat(lat) + `]}`),
				Bbox:     &gridv1.BoundingBox{MinLat: lat, MinLng: lng, MaxLat: lat, MaxLng: lng},
				Centroid: &gridv1.LatLng{Lat: lat, Lng: lng},
			}
		}
		if _, err := st.UpsertEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	rx := func(c string) string { return strings.Repeat(c, 32) }
	node(rx("a1"), "Murphys Gateway", "companion", 38.1377, -120.4610)
	node(rx("b2"), "Arnold Gateway", "companion", 0, 0)
	node(rx("c3"), "Quiet Gateway", "companion", 0, 0)
	node(rx("d4"), "Away Gateway", "companion", 0, 0)
	node("51e2"+strings.Repeat("1", 60), "Ridge Repeater", "repeater", 0, 0)
	node("8822"+strings.Repeat("2", 60), "Twin One", "repeater", 0, 0)
	node("8822"+strings.Repeat("3", 60), "Twin Two", "repeater", 0, 0)
	at := hour.Add(10 * time.Minute)
	const text, dm = "a100000000000000", "d100000000000000"
	win := func(r string, from, to time.Time, p ...store.MeshHeardPacket) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: r, Boot: "b", Seq: from.Unix(), From: from, To: to, ReceivedAt: now.Add(-time.Minute), Packets: p}
	}
	if _, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		win(rx("a1"), hour, hour.Add(time.Hour),
			store.MeshHeardPacket{Idx: 0, HeardAt: at, Hash: text, Kind: 5, Route: 1, Hops: 2, HashSize: 2, Path: "51e28822", SNR: 7.25, RSSI: -91},
			store.MeshHeardPacket{Idx: 1, HeardAt: at, Hash: dm, Kind: 2, Route: 1, Hops: 1, HashSize: 2, Path: "51e2", SNR: 5, RSSI: -90}),
		win(rx("b2"), hour, hour.Add(time.Hour),
			store.MeshHeardPacket{Idx: 0, HeardAt: at.Add(time.Second), Hash: text, Kind: 5, Route: 1, SNR: 5, RSSI: -90},
			store.MeshHeardPacket{Idx: 1, HeardAt: at, Hash: dm, Kind: 2, Route: 1, SNR: 5, RSSI: -90}),
		win(rx("c3"), hour, hour.Add(time.Hour)),
		win(rx("d4"), hour.Add(-2*time.Hour), hour.Add(-time.Hour)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now); err != nil {
		t.Fatal(err)
	}
	svc := gridapi.NewService(st, nil, nil, cfg, nil)
	svc.Now = func() time.Time { return now }
	mux := runtime.NewServeMux(runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{MarshalOptions: prefab.JSONMarshalOptions}))
	if err := gridv1.RegisterGridServiceHandlerServer(ctx, mux, gridapi.NewGridServer(svc)); err != nil {
		t.Fatal(err)
	}
	srv := NewHandler(mux)
	srv.clock = func() time.Time { return now }

	res := structured(t, srv, "grid_mesh_packets", `{}`)
	packets := res["packets"].([]interface{})
	if len(packets) != 1 {
		t.Fatalf("packets = %v, want the channel message alone (never the direct message)", packets)
	}
	p := packets[0].(map[string]interface{})
	if p["hash"] != text || p["kind"] != "channel message" || p["received_by_gateway_radios"] != float64(2) || p["most_hops_seen"] != float64(2) || p["flooded"] != true {
		t.Errorf("packet = %v", p)
	}
	whole, _ := json.Marshal(res)
	if strings.Contains(string(whole), dm) {
		t.Errorf("the direct message's hash is in the list: %s", whole)
	}
	for _, say := range []string{"addressed to one node", "Who sent a packet"} {
		if !strings.Contains(res["not_published"].(string), say) {
			t.Errorf("not_published must say %q: %v", say, res["not_published"])
		}
	}
	// A place: Murphys' radio recorded it; the count stays every radio's.
	res = structured(t, srv, "grid_mesh_packets", `{"location":"murphys"}`)
	if n := len(res["packets"].([]interface{})); n != 1 {
		t.Errorf("murphys: %d packets, want 1", n)
	}
	if s, _ := res["scope"].(string); !strings.Contains(s, "10 km") {
		t.Errorf("scope = %q, want the radius said", s)
	}

	// Who each radio heard from directly: the same record, summed.
	res = structured(t, srv, "grid_mesh_packets", `{"view":"heard_from"}`)
	honest(t, res)
	hf := res["radios"].([]interface{})
	if len(hf) != 2 {
		t.Fatalf("heard_from radios = %v, want the two that recorded the channel message", hf)
	}
	said := map[string]string{}
	for _, v := range hf {
		r := v.(map[string]interface{})
		rows := r["heard_from"].([]interface{})
		if len(rows) != 1 || r["packets"] != float64(1) {
			t.Fatalf("%v: want one row and one packet (the direct message counts for nothing)", r)
		}
		said[r["gateway_radio"].(string)] = rows[0].(map[string]interface{})["from"].(string)
	}
	if got := said["Murphys Gateway"]; !strings.Contains(got, "prefix 8822") || !strings.Contains(got, "ambiguous: 2") || strings.Contains(got, "Twin") {
		t.Errorf("Murphys heard from %q, want the last hop's prefix, unnamed: two nodes share it", got)
	}
	if got := said["Arnold Gateway"]; !strings.Contains(got, "own senders") || !strings.Contains(got, "not one node") {
		t.Errorf("Arnold heard from %q, want the senders' row", got)
	}
	for _, say := range []string{"RECEIVED", "does not show the other direction", "was not heard as a last hop", "an inference", "senders", "a prefix, not a node", "do not count rows as nodes"} {
		if !strings.Contains(res["basis"].(string), say) {
			t.Errorf("heard_from basis must say %q: %v", say, res["basis"])
		}
	}
	whole, _ = json.Marshal(res)
	if strings.Contains(string(whole), dm) || strings.Contains(strings.ToLower(string(whole)), "sent by") {
		t.Errorf("heard_from names a direct message or a sender: %s", whole)
	}
	res = structured(t, srv, "grid_mesh_packets", `{"view":"heard_from","location":"murphys"}`)
	if n := len(res["radios"].([]interface{})); n != 1 {
		t.Errorf("murphys heard_from: %d radios, want its own", n)
	}
	if out := call(t, srv, "tools/call", `{"name":"grid_mesh_packets","arguments":{"view":"links"}}`); out["isError"] != true {
		t.Errorf("an unknown view must be a tool error: %v", out)
	}

	// One packet: who received it and through what, who did not, who is unknown.
	res = structured(t, srv, "grid_mesh_packets", `{"hash":"`+strings.ToUpper(text)+`","at":"`+p["first_heard_at"].(string)+`"}`)
	if res["found"] != true {
		t.Fatalf("detail = %v", res)
	}
	got := res["received_by"].([]interface{})
	if len(got) != 2 {
		t.Fatalf("received_by = %v", got)
	}
	first := got[0].(map[string]interface{})
	if first["radio"] != "Murphys Gateway" || first["hops"] != float64(2) || first["snr_db"] != 7.25 || first["rssi_dbm"] != float64(-91) {
		t.Errorf("first copy = %v", first)
	}
	through := first["came_through"].([]interface{})
	if len(through) != 2 || !strings.Contains(through[0].(string), "Ridge Repeater") || !strings.Contains(through[0].(string), "inferred") {
		t.Errorf("came_through = %v, want the named repeater first, said to be inferred", through)
	}
	if s := through[1].(string); !strings.Contains(s, "ambiguous: 2") || strings.Contains(s, "Twin") {
		t.Errorf("came_through[1] = %q: a prefix two repeaters carry names neither", s)
	}
	second := got[1].(map[string]interface{})
	if second["hops"] != float64(0) || !strings.Contains(second["how"].(string), "does not name") {
		t.Errorf("second copy = %v: no hops is straight from a sender nobody names", second)
	}
	if l := res["listening_and_did_not_hear"].([]interface{}); len(l) != 1 || l[0] != "Quiet Gateway" {
		t.Errorf("listening_and_did_not_hear = %v", l)
	}
	if u := res["unknown"].([]interface{}); len(u) != 1 || u[0] != "Away Gateway" {
		t.Errorf("unknown = %v", u)
	}
	if !strings.Contains(res["unknown_note"].(string), "do not count them as missed") {
		t.Errorf("unknown_note = %v", res["unknown_note"])
	}
	links := res["hops_seen"].([]interface{})
	if len(links) != 2 {
		t.Fatalf("hops_seen = %v, want repeater to prefix and prefix to radio", links)
	}
	for _, v := range links {
		if l := v.(map[string]interface{}); strings.Contains(l["from"].(string), "Gateway") {
			t.Errorf("a link starts at a gateway radio: %v", l)
		}
	}

	// The direct message, a hash nobody recorded and the text at another
	// time: one answer, which does not say which it was.
	var msg string
	for i, args := range []string{`{"hash":"0000000000000000"}`, `{"hash":"` + dm + `"}`} {
		res = structured(t, srv, "grid_mesh_packets", args)
		if res["found"] != false {
			t.Fatalf("%s: %v", args, res)
		}
		if i == 0 {
			msg = res["message"].(string)
		}
		if res["message"] != msg || !strings.Contains(msg, "not told apart") {
			t.Errorf("%s: message = %v", args, res["message"])
		}
	}
	if out := call(t, srv, "tools/call", `{"name":"grid_mesh_packets","arguments":{"hash":"`+text+`","at":"yesterday"}}`); out["isError"] != true {
		t.Errorf("a time that is not a time must be an error: %v", out)
	}
}
