package gridapi

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
)

const (
	dlvA = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11" // in calaveras
	dlvB = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22" // in calaveras
	dlvC = "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33" // no mesh event: never listed
	dlvR = "dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44" // retired
	dlvF = "ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55" // forgotten
)

func dlvNode(t *testing.T, s *Service, pk, name string) {
	t.Helper()
	dlvNodeAt(t, s, pk, name, pointGeom(38.1377, -120.4610)) // Murphys: inside calaveras only
}

// dlvNodeAt stores a mesh node event at a position; nil for a node that
// shares none.
func dlvNodeAt(t *testing.T, s *Service, pk, name string, geom *gridv1.Geometry) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.Store.SeedSources(ctx, []store.SourceSeed{{ID: "meshcore", Name: "MeshCore Mesh", PollInterval: time.Minute}}))
	require.NoError(t, s.Store.RecordAttempt(ctx, "meshcore", nil))
	_, err := s.Store.UpsertEvent(ctx, &gridv1.Event{
		Id: "meshcore:" + pk, Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO,
		Status: gridv1.EventStatus_ACTIVE, Headline: name + " (companion)",
		Geometry:   geom,
		ObservedAt: timestamppb.New(base.Add(-time.Hour)),
		Provenance: &gridv1.Provenance{SourceId: "meshcore", FetchedAt: timestamppb.New(base)},
		Detail:     &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{PublicKey: pk, NodeType: "companion", Name: name}},
	})
	require.NoError(t, err)
}

// dlvWin is a stretch of listening from `from` for `d`, hearing the given
// flood packets (channel text) a minute in.
func dlvWin(rx string, seq int64, from time.Time, d time.Duration, hashes ...string) store.MeshHeardWindow {
	w := store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: seq, From: from, To: from.Add(d), ReceivedAt: base}
	for i, h := range hashes {
		kind, route := 5, 1
		if h[0] == 'd' { // a direct text, direct-routed
			kind, route = 2, 2
		}
		w.Packets = append(w.Packets, store.MeshHeardPacket{Idx: i, HeardAt: from.Add(time.Minute + time.Duration(i)*time.Second),
			Hash: h + "00000000000000"[:16-len(h)], Kind: kind, Route: route, SNR: 5, RSSI: -90})
	}
	return w
}

// pk names n flood packets: prefix00, prefix01, ...
func pk(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%02d", prefix, i)
	}
	return out
}

// The fixture, hours counted back from base (12:00), rolled up at base:
//
//	h1 07:00  A full hour: 20 fp, 20 fq.   B full hour: 20 fp, 40 fr.
//	          A is compared with B: others 60, shared 20. B: others 40, shared 20.
//	h2 08:00  A ten minutes: f5.           C (no mesh event) full hour: f5 f6.
//	          Not counted for A (under the minimum).
//	h3 09:00  A full hour, alone: nothing to compare with.
//	h4 10:00  nobody listening
//	h5 11:00  A full hour: 20 fs, d1.      R (retired): 20 fs, 20 ft.   F (forgotten): 20 fs.
//	          A: others 40, shared 20, two other receivers.
func dlvFixture(t *testing.T) (*Service, *GridServer, [6]time.Time) {
	t.Helper()
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	s.Cfg.Grid.Meshcore.Retired = []config.MeshcoreRetiredNode{{Key: dlvR}}
	s.Cfg.Grid.Meshcore.HeardForget = []string{dlvF}
	dlvNode(t, s, dlvA, "Gateway A")
	dlvNode(t, s, dlvB, "Gateway B")
	dlvNode(t, s, dlvR, "Gateway R")
	var h [6]time.Time
	for i := 1; i <= 5; i++ {
		h[i] = base.Add(time.Duration(i-6) * time.Hour)
	}
	dlvRoll(t, s, base,
		dlvWin(dlvA, 1, h[1], time.Hour, append(pk("fp", 20), pk("fq", 20)...)...),
		dlvWin(dlvB, 1, h[1], time.Hour, append(pk("fp", 20), pk("fr", 40)...)...),
		dlvWin(dlvA, 2, h[2], 10*time.Minute, "f5"),
		dlvWin(dlvC, 1, h[2], time.Hour, "f5", "f6"),
		dlvWin(dlvA, 3, h[3], time.Hour),
		dlvWin(dlvA, 4, h[5], time.Hour, append(pk("fs", 20), "d1")...),
		dlvWin(dlvR, 1, h[5], time.Hour, append(pk("fs", 20), pk("ft", 20)...)...),
		dlvWin(dlvF, 1, h[5], time.Hour, pk("fs", 20)...),
	)
	return s, NewGridServer(s), h
}

// dlvRoll stores stretches of listening and rolls every hour up as of now.
func dlvRoll(t *testing.T, s *Service, now time.Time, w ...store.MeshHeardWindow) {
	t.Helper()
	ctx := context.Background()
	_, _, err := s.Store.InsertMeshHeard(ctx, w)
	require.NoError(t, err)
	_, err = s.Store.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
}

func dlvReceiver(t *testing.T, d *gridv1.MeshDelivery, pk string) *gridv1.MeshDeliveryReceiver {
	t.Helper()
	for _, r := range d.GetReceivers() {
		if r.GetId() == "meshcore:"+pk {
			return r
		}
	}
	t.Fatalf("receiver %s not listed", pk[:8])
	return nil
}

func dlvComms(t *testing.T, g *GridServer, place string) *gridv1.SummaryDomain {
	t.Helper()
	sum, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: place})
	require.NoError(t, err)
	for _, d := range sum.GetDomains() {
		if d.GetDomain() == "comms" {
			return d
		}
	}
	t.Fatal("no comms domain")
	return nil
}

const (
	bktHour   = gridv1.MeshDeliveryBucketSize_HOUR
	bktDay    = gridv1.MeshDeliveryBucketSize_DAY
	bktWindow = gridv1.MeshDeliveryBucketSize_WINDOW
)

// Unknown is never zero, hour by hour; and who is listed.
func TestGetMeshDeliveryByHour(t *testing.T) {
	_, g, h := dlvFixture(t)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	assert.Equal(t, bktHour, d.GetBucket())
	assert.Equal(t, base.Add(-24*time.Hour), d.GetFrom().AsTime())
	assert.Equal(t, base, d.GetTo().AsTime())
	assert.EqualValues(t, 1200, d.GetMinListeningSeconds())
	assert.EqualValues(t, 20, d.GetMinComparedPackets())
	assert.Equal(t, gridv1.MeshDeliveryScopeKind_ALL, d.GetScope().GetKind())
	assert.Nil(t, d.GetScope().GetRadiusKm())
	assert.Equal(t, base, d.GetStream().GetRolledUpThrough().AsTime())
	assert.False(t, d.GetTruncated())

	// Listed: the two radios the Grid holds a node for. Not the retired
	// one, not the forgotten one, and not C, whose key nothing else
	// publishes.
	require.Len(t, d.GetReceivers(), 2)
	a := dlvReceiver(t, d, dlvA)
	assert.Equal(t, "Gateway A", a.GetName())
	assert.Contains(t, a.GetPlaceIds(), "area:calaveras")
	assert.Equal(t, h[5], a.GetLastHeardHour().AsTime())
	assert.Equal(t, h[1], dlvReceiver(t, d, dlvB).GetLastHeardHour().AsTime())

	// A: four buckets, none for the hour nobody listened in.
	require.Len(t, a.GetBuckets(), 4)
	b1, b2, b3, b5 := a.GetBuckets()[0], a.GetBuckets()[1], a.GetBuckets()[2], a.GetBuckets()[3]
	assert.Equal(t, h[1], b1.GetStart().AsTime())
	assert.EqualValues(t, 40, b1.GetFloodPackets())
	assert.EqualValues(t, 60, b1.GetOtherPackets(), "what B heard while A listened")
	assert.EqualValues(t, 20, b1.GetSharedPackets())
	assert.EqualValues(t, 1, b1.GetOtherReceivers())
	assert.EqualValues(t, 1, b1.GetHoursCompared())
	require.NotNil(t, b1.GetShareHeard())
	assert.InDelta(t, 1.0/3.0, b1.GetShareHeard().GetValue(), 1e-9)

	// Ten minutes of listening: on record, not counted, share unknown.
	assert.Equal(t, h[2], b2.GetStart().AsTime())
	assert.EqualValues(t, 1, b2.GetHours())
	assert.EqualValues(t, 0, b2.GetHoursCounted())
	assert.EqualValues(t, 1, b2.GetPackets())
	assert.Nil(t, b2.GetShareHeard(), "under the minimum: unknown")
	assert.EqualValues(t, 0, b2.GetOtherPackets(), "an hour that is not counted adds nothing to the comparison")

	// A full hour alone: counted, and still unknown. Not 0, and not 1.
	assert.Equal(t, h[3], b3.GetStart().AsTime())
	assert.EqualValues(t, 1, b3.GetHoursCounted())
	assert.EqualValues(t, 0, b3.GetOtherReceivers())
	assert.EqualValues(t, 0, b3.GetHoursCompared())
	assert.Nil(t, b3.GetShareHeard(), "alone: nothing to compare with")

	// Compared with two radios that are not listed: their packets count.
	assert.Equal(t, h[5], b5.GetStart().AsTime())
	assert.EqualValues(t, 40, b5.GetOtherPackets(), "fs and ft, heard by the retired radio")
	assert.EqualValues(t, 2, b5.GetOtherReceivers())
	assert.InDelta(t, 0.5, b5.GetShareHeard().GetValue(), 1e-9)
	assert.EqualValues(t, 20, b5.GetFloodPackets(), "the direct text is not a flood")
	assert.EqualValues(t, 21, b5.GetDistinctPackets())

	// Activity is the network's, unlisted receivers included; the hour
	// nobody listened in is absent.
	require.Len(t, d.GetActivity(), 4)
	act := d.GetActivity()
	assert.EqualValues(t, 80, act[0].GetFloodPackets())
	assert.EqualValues(t, 2, act[0].GetReceivers())
	assert.EqualValues(t, 2, act[1].GetFloodPackets())
	assert.EqualValues(t, 1, act[1].GetReceivers(), "C met the minimum, A did not")
	assert.EqualValues(t, 1, act[1].GetReceiverHours())
	assert.EqualValues(t, 0, act[2].GetFloodPackets())
	assert.Equal(t, h[5], act[3].GetStart().AsTime())
	assert.EqualValues(t, 40, act[3].GetFloodPackets())
	assert.EqualValues(t, 3, act[3].GetReceivers(), "A, the retired radio and the forgotten one")
	assert.EqualValues(t, 1, act[3].GetDirectPackets())
	assert.EqualValues(t, 40, act[3].GetChannelPackets())

	// Nothing per radio says how long it listened or what kind of packet
	// it heard.
	raw, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(d)
	require.NoError(t, err)
	for _, gone := range []string{"listeningSeconds", "directMessages", "channelMessages", "networkMessages", "lastRollupAt", dlvC, dlvR, dlvF} {
		assert.NotContains(t, string(raw), gone)
	}
}

func TestGetMeshDeliveryWindowAndPlace(t *testing.T) {
	_, g, _ := dlvFixture(t)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow, Place: "calaveras"})
	require.NoError(t, err)
	assert.Equal(t, bktWindow, d.GetBucket())
	assert.Equal(t, gridv1.MeshDeliveryScopeKind_ATTACHED, d.GetScope().GetKind())
	require.Len(t, d.GetReceivers(), 2)

	a := dlvReceiver(t, d, dlvA)
	require.Len(t, a.GetBuckets(), 1)
	ab := a.GetBuckets()[0]
	assert.Equal(t, d.GetFrom().AsTime(), ab.GetStart().AsTime())
	assert.EqualValues(t, 4, ab.GetHours())
	assert.EqualValues(t, 3, ab.GetHoursCounted())
	assert.EqualValues(t, 2, ab.GetHoursCompared(), "the hour alone is counted and not compared")
	assert.EqualValues(t, 100, ab.GetOtherPackets())
	assert.EqualValues(t, 40, ab.GetSharedPackets())
	assert.EqualValues(t, 1, ab.GetOtherReceivers(), "the fewest it was compared with")
	assert.InDelta(t, 0.4, ab.GetShareHeard().GetValue(), 1e-9)
	assert.InDelta(t, 0.5, dlvReceiver(t, d, dlvB).GetBuckets()[0].GetShareHeard().GetValue(), 1e-9)

	// The place: a range, never one number.
	require.Len(t, d.GetPlaces(), 1)
	p := d.GetPlaces()[0]
	assert.Equal(t, "area:calaveras", p.GetPlaceId())
	require.Len(t, p.GetBuckets(), 1)
	pb := p.GetBuckets()[0]
	assert.EqualValues(t, 2, pb.GetReceivers())
	assert.EqualValues(t, 3, pb.GetHoursCounted())
	assert.EqualValues(t, 1, pb.GetHoursCompared(), "the fewest: B's share rests on one hour, A's on two")
	assert.InDelta(t, 0.5, pb.GetShareHeardBest().GetValue(), 1e-9)
	assert.InDelta(t, 0.4, pb.GetShareHeardWorst().GetValue(), 1e-9)
	assert.EqualValues(t, 1, pb.GetOtherReceivers())
	assert.EqualValues(t, 40, pb.GetPacketsCompared(), "B's share rests on 40 packets, A's on 100")

	// Activity stays network-wide under a place.
	require.Len(t, d.GetActivity(), 1)
	assert.EqualValues(t, 122, d.GetActivity()[0].GetFloodPackets())
	assert.EqualValues(t, 4, d.GetActivity()[0].GetHours())
	assert.EqualValues(t, 5, d.GetActivity()[0].GetReceivers(), "A, B, C, the retired and the forgotten")
	assert.EqualValues(t, 7, d.GetActivity()[0].GetReceiverHours())

	// A place nobody listens in is listed, with nothing: unknown.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Place: "high-country"})
	require.NoError(t, err)
	assert.Empty(t, d.GetReceivers())
	require.Len(t, d.GetPlaces(), 1)
	assert.Empty(t, d.GetPlaces()[0].GetBuckets())
	assert.NotEmpty(t, d.GetActivity())
}

// Reproduced in review: a receiver alone in the network read 1.0, and the
// summary said the place heard everything.
func TestMeshDeliveryLoneReceiverIsUnknownEverywhere(t *testing.T) {
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	dlvNode(t, s, dlvA, "Gateway A")
	dlvRoll(t, s, base, dlvWin(dlvA, 1, base.Add(-22*time.Hour), time.Hour, "f1"))
	g := NewGridServer(s)
	for _, place := range []string{"", "calaveras", "murphys"} {
		d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow, Place: place})
		require.NoError(t, err)
		b := dlvReceiver(t, d, dlvA).GetBuckets()[0]
		assert.EqualValues(t, 1, b.GetHoursCounted(), place)
		assert.EqualValues(t, 1, b.GetFloodPackets(), place)
		assert.Nil(t, b.GetShareHeard(), "place %q: alone is unknown, not 1", place)
		assert.EqualValues(t, 0, b.GetOtherReceivers(), place)
		for _, p := range d.GetPlaces() {
			require.Len(t, p.GetBuckets(), 1)
			assert.EqualValues(t, 0, p.GetBuckets()[0].GetReceivers(), place)
			assert.Nil(t, p.GetBuckets()[0].GetShareHeardBest(), place)
			assert.Nil(t, p.GetBuckets()[0].GetShareHeardWorst(), place)
			assert.EqualValues(t, 1, p.GetBuckets()[0].GetHoursCounted(), place)
		}
	}
	assert.Nil(t, dlvComms(t, g, "calaveras").GetMeshHeard())
	assert.Nil(t, dlvComms(t, g, "murphys").GetMeshHeard())
}

// Reproduced in review: a radio that listened 20 minutes and missed nothing
// read 0.33, measured against the others' whole hour.
func TestMeshDeliveryPartialHourIsMeasuredWhileListening(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	dlvNode(t, s, dlvB, "Gateway B")
	h := base.Add(-3 * time.Hour)
	c := dlvWin(dlvC, 1, h, time.Hour, append(pk("fa", 20), "f2", "f3")...)
	c.Packets[20].HeardAt = h.Add(40 * time.Minute) // after A stopped listening
	c.Packets[21].HeardAt = h.Add(50 * time.Minute)
	// B listens for 24 minutes in which nobody else hears anything.
	b := dlvWin(dlvB, 1, h.Add(15*time.Minute), 24*time.Minute)
	// The next hour A listens 20 minutes and misses half.
	c2 := dlvWin(dlvC, 2, h.Add(time.Hour), time.Hour, pk("fb", 20)...)
	dlvRoll(t, s, base, dlvWin(dlvA, 1, h, 20*time.Minute, pk("fa", 20)...), c, b, c2,
		dlvWin(dlvA, 2, h.Add(time.Hour), 20*time.Minute, pk("fb", 10)...))
	d, err := NewGridServer(s).GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)

	a := dlvReceiver(t, d, dlvA).GetBuckets()
	require.Len(t, a, 2)
	assert.EqualValues(t, 1, a[0].GetHoursCounted())
	assert.EqualValues(t, 20, a[0].GetOtherPackets(), "only the first twenty were heard while A listened")
	require.NotNil(t, a[0].GetShareHeard())
	assert.InDelta(t, 1.0, a[0].GetShareHeard().GetValue(), 1e-9, "it missed nothing while it listened")
	assert.InDelta(t, 0.5, a[1].GetShareHeard().GetValue(), 1e-9, "and a miss while listening still shows")

	// B listened while C did, and C heard nothing then: unknown, not 0.
	bb := dlvReceiver(t, d, dlvB).GetBuckets()
	require.Len(t, bb, 1)
	assert.EqualValues(t, 1, bb[0].GetHoursCounted())
	assert.EqualValues(t, 2, bb[0].GetOtherReceivers(), "A for five minutes, C throughout")
	assert.EqualValues(t, 0, bb[0].GetOtherPackets())
	assert.Nil(t, bb[0].GetShareHeard())
}

// Reproduced in review: with a good radio offline half the time and a poor
// one always on, the place read as one middling number.
func TestMeshDeliveryPlaceIsARange(t *testing.T) {
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	dlvNode(t, s, dlvA, "Good")
	dlvNode(t, s, dlvB, "Poor")
	var w []store.MeshHeardWindow
	for i := 0; i < 4; i++ {
		h := base.Add(time.Duration(-10+i) * time.Hour)
		all := pk(fmt.Sprintf("f%d", i), 20)
		w = append(w, dlvWin(dlvC, int64(i+1), h, time.Hour, all...))     // elsewhere, hears all
		w = append(w, dlvWin(dlvB, int64(i+1), h, time.Hour, all[:5]...)) // poor: 5 of 20
		if i < 2 {
			w = append(w, dlvWin(dlvA, int64(i+1), h, time.Hour, all...)) // good: all, then offline
		}
	}
	dlvRoll(t, s, base, w...)
	g := NewGridServer(s)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow, Place: "calaveras"})
	require.NoError(t, err)
	pb := d.GetPlaces()[0].GetBuckets()[0]
	assert.EqualValues(t, 2, pb.GetReceivers())
	assert.EqualValues(t, 4, pb.GetHoursCounted())
	assert.InDelta(t, 1.0, pb.GetShareHeardBest().GetValue(), 1e-9)
	assert.InDelta(t, 0.25, pb.GetShareHeardWorst().GetValue(), 1e-9)
	assert.EqualValues(t, 1, pb.GetOtherReceivers(), "the poor radio's last two hours had one other receiver")
	assert.EqualValues(t, 2, dlvReceiver(t, d, dlvA).GetBuckets()[0].GetHours(), "the good one's silence shows as two hours")
	assert.Equal(t, base.Add(-9*time.Hour), dlvReceiver(t, d, dlvA).GetLastHeardHour().AsTime())

	mh := dlvComms(t, g, "calaveras").GetMeshHeard()
	require.NotNil(t, mh)
	assert.InDelta(t, 1.0, mh.GetBest(), 1e-9)
	assert.InDelta(t, 0.25, mh.GetWorst(), 1e-9)
	assert.EqualValues(t, 2, mh.GetReceivers())
	assert.EqualValues(t, 4, mh.GetHoursCounted())
	assert.EqualValues(t, 1, mh.GetComparedWith())
	assert.EqualValues(t, 2, mh.GetHoursCompared(), "the fewest hours a share rests on, not the hours any radio was compared in")
	assert.EqualValues(t, 40, mh.GetPacketsCompared(), "the good radio's two hours")
	assert.Equal(t, base.Add(-6*time.Hour), mh.GetAsOf().AsTime(), "the end of the newest compared hour")
}

// Reproduced in review: a 72 hour window ending at half past came back in
// days; a 24 hour window carried 25 hours; a day bucket started before
// `from`; a window in the future was answered as if it could hold data.
func TestMeshDeliveryWindowOffTheHour(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	var w []store.MeshHeardWindow
	for i := 0; i < 26; i++ { // 11:00 the day before to 12:00, the hour in progress
		w = append(w, dlvWin(dlvA, int64(i+1), base.Add(time.Duration(-25+i)*time.Hour), time.Hour, fmt.Sprintf("f%02d", i)))
	}
	dlvRoll(t, s, base, w...)
	s.Now = func() time.Time { return base.Add(40 * time.Minute) }
	g := NewGridServer(s)
	to := base.Add(30 * time.Minute)

	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(to.Add(-72 * time.Hour)), To: timestamppb.New(to)})
	require.NoError(t, err)
	assert.Equal(t, bktHour, d.GetBucket(), "72 hours were asked for")
	assert.Equal(t, base.Add(-72*time.Hour), d.GetFrom().AsTime())
	assert.Equal(t, base, d.GetTo().AsTime(), "the hour in progress is not in the answer")

	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(to.Add(-73 * time.Hour)), To: timestamppb.New(to)})
	require.NoError(t, err)
	assert.Equal(t, bktDay, d.GetBucket())

	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(to.Add(-24 * time.Hour)), To: timestamppb.New(to), Bucket: bktWindow})
	require.NoError(t, err)
	assert.Equal(t, base.Add(-24*time.Hour), d.GetFrom().AsTime())
	assert.Equal(t, base, d.GetTo().AsTime())
	assert.EqualValues(t, 24, d.GetActivity()[0].GetHours())
	assert.EqualValues(t, 24, d.GetReceivers()[0].GetBuckets()[0].GetHours())

	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(to.Add(-24 * time.Hour)), To: timestamppb.New(to), Bucket: bktDay})
	require.NoError(t, err)
	days := d.GetReceivers()[0].GetBuckets()
	require.Len(t, days, 2)
	assert.Equal(t, d.GetFrom().AsTime(), days[0].GetStart().AsTime(), "no bucket starts before from")
	assert.EqualValues(t, 12, days[0].GetHours())
	assert.Equal(t, base.Truncate(24*time.Hour), days[1].GetStart().AsTime())
	assert.EqualValues(t, 12, days[1].GetHours())

	// A window that has not happened yet covers nothing.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{To: timestamppb.New(base.Add(1000 * time.Hour))})
	require.NoError(t, err)
	assert.Equal(t, d.GetFrom().AsTime(), d.GetTo().AsTime())
	assert.Empty(t, d.GetActivity())
	require.Len(t, d.GetReceivers(), 1)
	assert.Empty(t, d.GetReceivers()[0].GetBuckets())
	assert.Equal(t, base.Add(-time.Hour), d.GetReceivers()[0].GetLastHeardHour().AsTime(),
		"it has a row for the hour in progress, which is not named")
}

// Reproduced in review: the newest hours read low while the record was
// behind. Hours the rollup has not passed are absent instead.
func TestMeshDeliveryARollupThatIsBehindReadsAsAbsent(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	g := NewGridServer(s)

	// Never rolled up: nothing is covered.
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	assert.Nil(t, d.GetStream().GetRolledUpThrough())
	assert.Nil(t, d.GetStream().GetLastReceivedAt())
	assert.Equal(t, d.GetFrom().AsTime(), d.GetTo().AsTime())
	assert.Empty(t, d.GetReceivers())
	assert.Empty(t, d.GetActivity())

	var w []store.MeshHeardWindow
	for i := int64(1); i <= 3; i++ { // 09:00, 10:00, 11:00
		h := base.Add(time.Duration(i-4) * time.Hour)
		w = append(w, dlvWin(dlvA, i, h, time.Hour, fmt.Sprintf("f%d", i)), dlvWin(dlvC, i, h, time.Hour, fmt.Sprintf("f%d", i)))
	}
	// The last rollup ran at 10:05, and A's 11:00 hour has a row (an
	// incomplete one, for all a reader can tell).
	dlvRoll(t, s, base.Add(-2*time.Hour+5*time.Minute), w...)
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	assert.Equal(t, base.Add(-2*time.Hour), d.GetStream().GetRolledUpThrough().AsTime())
	assert.Equal(t, base.Add(-2*time.Hour), d.GetTo().AsTime())
	a := dlvReceiver(t, d, dlvA)
	require.Len(t, a.GetBuckets(), 1)
	assert.Equal(t, base.Add(-3*time.Hour), a.GetBuckets()[0].GetStart().AsTime())
	assert.Equal(t, base.Add(-3*time.Hour), a.GetLastHeardHour().AsTime(), "no hour past the rollup's mark is named")
	require.Len(t, d.GetActivity(), 1)

	dlvRoll(t, s, base)
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	assert.Equal(t, base, d.GetTo().AsTime())
	assert.Len(t, dlvReceiver(t, d, dlvA).GetBuckets(), 3)
}

// A town is a point: it takes the radios that say they are near it.
func TestMeshDeliveryTownTakesARadius(t *testing.T) {
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	dlvNode(t, s, dlvA, "At Murphys")
	dlvNodeAt(t, s, dlvB, "At Arnold", pointGeom(38.2552, -120.3512)) // about 16 km from Murphys
	dlvNodeAt(t, s, dlvR, "No position", nil)
	h := base.Add(-2 * time.Hour)
	dlvRoll(t, s, base,
		dlvWin(dlvA, 1, h, time.Hour, pk("fa", 10)...), dlvWin(dlvB, 1, h, time.Hour, pk("fa", 20)...),
		dlvWin(dlvR, 1, h, time.Hour, pk("fa", 20)...))
	g := NewGridServer(s)

	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Place: "murphys", Bucket: bktWindow})
	require.NoError(t, err)
	assert.Equal(t, gridv1.MeshDeliveryScopeKind_RADIUS, d.GetScope().GetKind())
	assert.InDelta(t, 10, d.GetScope().GetRadiusKm().GetValue(), 1e-9)
	require.Len(t, d.GetReceivers(), 1)
	assert.Equal(t, "meshcore:"+dlvA, d.GetReceivers()[0].GetId())
	require.Len(t, d.GetPlaces(), 1)
	assert.Equal(t, "murphys", d.GetPlaces()[0].GetPlace())
	pb := d.GetPlaces()[0].GetBuckets()[0]
	assert.EqualValues(t, 1, pb.GetReceivers())
	assert.InDelta(t, 0.5, pb.GetShareHeardBest().GetValue(), 1e-9)
	assert.InDelta(t, 0.5, pb.GetShareHeardWorst().GetValue(), 1e-9)
	assert.EqualValues(t, 2, pb.GetOtherReceivers())

	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Place: "murphys", RadiusKm: 20})
	require.NoError(t, err)
	assert.InDelta(t, 20, d.GetScope().GetRadiusKm().GetValue(), 1e-9)
	assert.Len(t, d.GetReceivers(), 2, "the radio with no position is in no place")

	// The summary of a town uses the same scope.
	mh := dlvComms(t, g, "murphys").GetMeshHeard()
	require.NotNil(t, mh)
	assert.EqualValues(t, 1, mh.GetReceivers())
	assert.InDelta(t, 0.5, mh.GetBest(), 1e-9)
	assert.Equal(t, base.Add(-time.Hour), mh.GetAsOf().AsTime())

	// An area keeps to attachment, whatever radius is sent; a radio with
	// no position attaches to nothing, and is listed without a place.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Place: "calaveras", RadiusKm: 1})
	require.NoError(t, err)
	assert.Equal(t, gridv1.MeshDeliveryScopeKind_ATTACHED, d.GetScope().GetKind())
	assert.Nil(t, d.GetScope().GetRadiusKm())
	assert.Len(t, d.GetReceivers(), 2)
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	require.Len(t, d.GetReceivers(), 3)
	assert.Empty(t, dlvReceiver(t, d, dlvR).GetPlaceIds())
}

// An answer that cannot carry the window stops on a whole hour and says
// where.
func TestMeshDeliveryTruncatesOnAnHour(t *testing.T) {
	s := newTestService(t)
	from := base.Add(-31 * 24 * time.Hour)
	var w []store.MeshHeardWindow
	for i := 0; i < 28; i++ { // 28 receivers through 744 hours: over 20,000 rows
		w = append(w, store.MeshHeardWindow{Receiver: fmt.Sprintf("%064x", i+1), Boot: "b", Seq: 1, From: from, To: base, ReceivedAt: base})
	}
	dlvRoll(t, s, base, w...)
	d, err := NewGridServer(s).GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(from), To: timestamppb.New(base)})
	require.NoError(t, err)
	assert.Equal(t, bktDay, d.GetBucket())
	assert.True(t, d.GetTruncated())
	assert.Equal(t, from.Add(714*time.Hour), d.GetTo().AsTime(), "20,000 rows are 714 whole hours of 28 receivers")
	hours, receiverHours := 0, 0
	for _, a := range d.GetActivity() {
		hours += int(a.GetHours())
		receiverHours += int(a.GetReceiverHours())
		assert.EqualValues(t, 28, a.GetReceivers())
	}
	assert.Equal(t, 714, hours)
	assert.Equal(t, 714*28, receiverHours, "no hour is carried with part of its receivers")
}

func TestGetMeshDeliveryArguments(t *testing.T) {
	_, g, _ := dlvFixture(t)
	code := func(req *gridv1.GetMeshDeliveryRequest) codes.Code {
		_, err := g.GetMeshDelivery(rpcBG(), req)
		return status.Code(err)
	}
	assert.Equal(t, codes.InvalidArgument, code(&gridv1.GetMeshDeliveryRequest{Bucket: 9}))
	assert.Equal(t, codes.NotFound, code(&gridv1.GetMeshDeliveryRequest{Place: "nowhere"}))
	assert.Equal(t, codes.InvalidArgument, code(&gridv1.GetMeshDeliveryRequest{
		From: timestamppb.New(base), To: timestamppb.New(base.Add(-time.Hour))}))
	assert.Equal(t, codes.InvalidArgument, code(&gridv1.GetMeshDeliveryRequest{RadiusKm: 50.5}))
	assert.Equal(t, codes.InvalidArgument, code(&gridv1.GetMeshDeliveryRequest{RadiusKm: -1}))
	assert.Equal(t, codes.OK, code(&gridv1.GetMeshDeliveryRequest{RadiusKm: 50, Place: "murphys"}))

	// Hours for at most 7 days; a longer window is answered in days, and
	// clamped to 31 of them.
	week := &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base.Add(-7 * 24 * time.Hour)), Bucket: bktHour}
	assert.Equal(t, codes.OK, code(week))
	assert.Equal(t, codes.InvalidArgument, code(&gridv1.GetMeshDeliveryRequest{
		From: timestamppb.New(base.Add(-7*24*time.Hour - time.Minute)), Bucket: bktHour}))
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base.Add(-90 * 24 * time.Hour))})
	require.NoError(t, err)
	assert.Equal(t, bktDay, d.GetBucket())
	assert.Equal(t, base.Add(-31*24*time.Hour), d.GetFrom().AsTime())
}

func TestSummaryCommsMeshHeard(t *testing.T) {
	s, g, h := dlvFixture(t)
	mh := dlvComms(t, g, "calaveras").GetMeshHeard()
	require.NotNil(t, mh)
	assert.InDelta(t, 0.5, mh.GetBest(), 1e-9)
	assert.InDelta(t, 0.4, mh.GetWorst(), 1e-9)
	assert.EqualValues(t, 2, mh.GetReceivers())
	assert.EqualValues(t, 3, mh.GetHoursCounted())
	assert.EqualValues(t, 1, mh.GetHoursCompared(), "the fewest, like packetsCompared")
	assert.EqualValues(t, 40, mh.GetPacketsCompared())
	assert.EqualValues(t, 1, mh.GetComparedWith())
	assert.Equal(t, h[5].Add(time.Hour), mh.GetAsOf().AsTime())

	sum, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: "calaveras"})
	require.NoError(t, err)
	for _, dom := range sum.GetDomains() {
		if dom.GetDomain() != "comms" {
			assert.Nil(t, dom.GetMeshHeard(), "comms only: %s", dom.GetDomain())
		}
	}
	// A place nobody listens in: null, not zeros.
	assert.Nil(t, dlvComms(t, g, "high-country").GetMeshHeard())

	// The figures are reused for a minute per place, by the Service's own
	// clock, then read again. (Reproduced in review as "data changes, the
	// summary does not": that is the cache, for a minute, by design.)
	_, _, err = s.Store.PurgeMeshHeardReceivers(context.Background(), []string{dlvA, dlvB, dlvC, dlvR, dlvF}, base)
	require.NoError(t, err)
	comms := dlvComms(t, g, "calaveras")
	assert.NotNil(t, comms.GetMeshHeard(), "within the minute")
	s.Now = func() time.Time { return base.Add(59 * time.Second) }
	assert.NotNil(t, dlvComms(t, g, "calaveras").GetMeshHeard())
	s.Now = func() time.Time { return base.Add(61 * time.Second) }
	bare, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: "calaveras"})
	require.NoError(t, err)
	var bareComms *gridv1.SummaryDomain
	for _, dom := range bare.GetDomains() {
		if dom.GetDomain() == "comms" {
			bareComms = dom
		}
	}
	require.NotNil(t, bareComms)
	assert.Nil(t, bareComms.GetMeshHeard(), "nothing on record: unknown")

	// With the heard rows gone the summary is the same but for the block.
	assert.Equal(t, bare.GetMode(), sum.GetMode())
	assert.Equal(t, bare.GetSummary().GetTotalActive(), sum.GetSummary().GetTotalActive())
	assert.Equal(t, bareComms.GetActiveCount(), comms.GetActiveCount())
	assert.Equal(t, bareComms.GetStatus(), comms.GetStatus())
}

// Through the gateway, as a client sends it: the enum by name, the radius
// in camelCase, and a bucket the API does not know refused.
func TestMeshDeliveryOverHTTP(t *testing.T) {
	_, g, _ := dlvFixture(t)
	url := serveGateway(t, g)
	var body struct {
		Bucket string `json:"bucket"`
		Scope  struct {
			Kind     string   `json:"kind"`
			RadiusKm *float64 `json:"radiusKm"`
		} `json:"scope"`
		Receivers []struct {
			ID            string `json:"id"`
			LastHeardHour string `json:"lastHeardHour"`
			Buckets       []struct {
				OtherPackets   int      `json:"otherPackets"`
				SharedPackets  int      `json:"sharedPackets"`
				OtherReceivers int      `json:"otherReceivers"`
				ShareHeard     *float64 `json:"shareHeard"`
			} `json:"buckets"`
		} `json:"receivers"`
		Stream struct {
			RolledUpThrough string `json:"rolledUpThrough"`
		} `json:"stream"`
	}
	require.Equal(t, 200, getJSON(t, url+"/api/v1/mesh/delivery?bucket=WINDOW&place=murphys&radiusKm=20", &body))
	assert.Equal(t, "WINDOW", body.Bucket)
	assert.Equal(t, "RADIUS", body.Scope.Kind)
	require.NotNil(t, body.Scope.RadiusKm)
	assert.InDelta(t, 20, *body.Scope.RadiusKm, 1e-9)
	require.Len(t, body.Receivers, 2)
	assert.Equal(t, "meshcore:"+dlvA, body.Receivers[0].ID)
	assert.Equal(t, "2026-07-01T11:00:00Z", body.Receivers[0].LastHeardHour)
	require.Len(t, body.Receivers[0].Buckets, 1)
	assert.Equal(t, 100, body.Receivers[0].Buckets[0].OtherPackets)
	assert.Equal(t, 40, body.Receivers[0].Buckets[0].SharedPackets)
	require.NotNil(t, body.Receivers[0].Buckets[0].ShareHeard)
	assert.InDelta(t, 0.4, *body.Receivers[0].Buckets[0].ShareHeard, 1e-9)
	assert.Equal(t, "2026-07-01T12:00:00Z", body.Stream.RolledUpThrough)

	// The bucket by its upper-case name or its number; lower case and
	// anything else are refused, as the description says.
	for q, want := range map[string]int{
		"bucket=HOUR": 200, "bucket=1": 200, "bucket=3": 200, "bucket=0": 200,
		"bucket=window": 400, "bucket=hour": 400, "bucket=fortnight": 400, "bucket=7": 400,
		"radiusKm=80": 400, "radiusKm=-1": 400, "radiusKm=NaN": 400, "place=murphys&radiusKm=0.001": 200,
		"from=garbage": 400, "from=2026-06-01T00:00:00Z&to=2026-06-20T00:00:00Z&bucket=HOUR": 400,
		"place=nowhere": 404,
	} {
		assert.Equal(t, want, getJSON(t, url+"/api/v1/mesh/delivery?"+q, nil), q)
	}
}

// Reproduced in review: one packet in common, twenty hours ago, read as a
// share of 1.0 for the day. Under twenty packets to compare with there is
// no share, and the answer says how little there was.
func TestMeshDeliveryThinEvidenceIsUnknown(t *testing.T) {
	for _, n := range []int{1, 19, 20} {
		s := newTestService(t)
		s.Cfg.Grid.Meshcore.Enabled = true
		dlvNode(t, s, dlvA, "Gateway A")
		var w []store.MeshHeardWindow
		for i := 0; i < 23; i++ {
			h := base.Add(time.Duration(-23+i) * time.Hour)
			if i == 2 {
				w = append(w, dlvWin(dlvA, int64(i+1), h, time.Hour, pk("fa", n)...), dlvWin(dlvC, 1, h, time.Hour, pk("fa", n)...))
			} else {
				w = append(w, dlvWin(dlvA, int64(i+1), h, time.Hour, fmt.Sprintf("g%02d", i)))
			}
		}
		dlvRoll(t, s, base, w...)
		g := NewGridServer(s)
		d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow, Place: "calaveras"})
		require.NoError(t, err)
		b := d.GetReceivers()[0].GetBuckets()[0]
		pb := d.GetPlaces()[0].GetBuckets()[0]
		assert.EqualValues(t, 23, b.GetHoursCounted(), n)
		assert.EqualValues(t, 1, b.GetHoursCompared(), "%d: one hour of the 23 had anyone to compare with", n)
		assert.EqualValues(t, n, b.GetOtherPackets(), n)
		assert.EqualValues(t, n, b.GetSharedPackets(), n)
		mh := dlvComms(t, g, "calaveras").GetMeshHeard()
		if n < 20 {
			assert.Nil(t, b.GetShareHeard(), "%d packets to compare with is too few", n)
			assert.EqualValues(t, 0, pb.GetReceivers(), n)
			assert.Nil(t, pb.GetShareHeardBest(), n)
			assert.EqualValues(t, 0, pb.GetHoursCompared(), n)
			assert.Nil(t, mh, n)
			continue
		}
		require.NotNil(t, b.GetShareHeard())
		assert.InDelta(t, 1.0, b.GetShareHeard().GetValue(), 1e-9)
		assert.EqualValues(t, 1, pb.GetReceivers())
		assert.EqualValues(t, 23, pb.GetHoursCounted())
		assert.EqualValues(t, 1, pb.GetHoursCompared())
		assert.EqualValues(t, 20, pb.GetPacketsCompared())
		require.NotNil(t, mh)
		assert.EqualValues(t, 1, mh.GetHoursCompared(), "the reader sees the share rests on one hour")
		assert.EqualValues(t, 20, mh.GetPacketsCompared())
		// Reproduced in review: asOf named the newest hour LISTENED, so a
		// comparison twenty hours old read as current.
		assert.Equal(t, base.Add(-20*time.Hour), mh.GetAsOf().AsTime(), "the end of the newest compared hour")
	}
}

// Reproduced in review: a share with otherReceivers 0. The other radio's
// packets came in a stretch of no length, so it had no listening time to
// overlap; whatever contributes a packet is one of the receivers compared
// with.
func TestMeshDeliveryAShareIsNeverComparedWithNobody(t *testing.T) {
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	dlvNode(t, s, dlvA, "Gateway A")
	h := base.Add(-3 * time.Hour)
	z := dlvWin(dlvC, 1, h.Add(10*time.Minute), 0, pk("fz", 20)...)
	for i := range z.Packets {
		z.Packets[i].HeardAt = h.Add(10 * time.Minute)
	}
	dlvRoll(t, s, base, dlvWin(dlvA, 1, h, time.Hour, "f1"), z)
	g := NewGridServer(s)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow, Place: "calaveras"})
	require.NoError(t, err)
	b := d.GetReceivers()[0].GetBuckets()[0]
	assert.EqualValues(t, 20, b.GetOtherPackets())
	require.NotNil(t, b.GetShareHeard())
	assert.InDelta(t, 0, b.GetShareHeard().GetValue(), 1e-9)
	assert.EqualValues(t, 1, b.GetOtherReceivers())
	mh := dlvComms(t, g, "calaveras").GetMeshHeard()
	require.NotNil(t, mh)
	assert.EqualValues(t, 1, mh.GetComparedWith())
}

// Reproduced in review: a packet another radio heard 1.5 s after this one
// stopped listening was held against it. Nothing within two seconds of a
// stretch's edge is compared, on either side.
func TestMeshDeliveryNothingAtTheEdgeOfListeningIsAMiss(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	h := base.Add(-3 * time.Hour)
	c := dlvWin(dlvC, 1, h, time.Hour, append(pk("fa", 20), "f2", "f3", "f4")...)
	c.Packets[20].HeardAt = h.Add(30*time.Minute + 1500*time.Millisecond) // 1.5 s after A stopped
	c.Packets[21].HeardAt = h.Add(30*time.Minute - 1500*time.Millisecond) // 1.5 s before
	c.Packets[22].HeardAt = h.Add(1500 * time.Millisecond)                // 1.5 s after A started
	dlvRoll(t, s, base, dlvWin(dlvA, 1, h, 30*time.Minute, pk("fa", 20)...), c)
	d, err := NewGridServer(s).GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow})
	require.NoError(t, err)
	b := d.GetReceivers()[0].GetBuckets()[0]
	assert.EqualValues(t, 20, b.GetOtherPackets())
	assert.InDelta(t, 1.0, b.GetShareHeard().GetValue(), 1e-9)
}

// Reproduced in review: copies of one flood eight seconds apart across an
// hour's edge read as a miss in the later hour.
func TestMeshDeliveryACopyAcrossTheHourIsHeard(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	h := base.Add(-3 * time.Hour)
	a := dlvWin(dlvA, 1, h.Add(-time.Hour), 2*time.Hour, pk("fa", 20)...)
	c := dlvWin(dlvC, 1, h.Add(-time.Hour), 2*time.Hour, pk("fa", 20)...)
	for i := range a.Packets {
		a.Packets[i].HeardAt = h.Add(-8 * time.Second) // A: just before the hour
		c.Packets[i].HeardAt = h.Add(time.Second)      // C: just after
	}
	dlvRoll(t, s, base, a, c)
	d, err := NewGridServer(s).GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktHour})
	require.NoError(t, err)
	bs := d.GetReceivers()[0].GetBuckets()
	require.Len(t, bs, 2)
	// C heard nothing in the first hour: nothing to compare there. In the
	// second, C's twenty are all ones A heard nine seconds earlier.
	assert.Nil(t, bs[0].GetShareHeard())
	assert.EqualValues(t, 20, bs[1].GetOtherPackets())
	assert.EqualValues(t, 20, bs[1].GetSharedPackets())
	assert.InDelta(t, 1.0, bs[1].GetShareHeard().GetValue(), 1e-9)
}

// Reproduced in review: two radios that each hear their own valley and one
// packet in common read as two poor radios. The figures cannot tell that
// from a fault; they say who the comparison was with, which is what the
// descriptions tell a reader to look at.
func TestMeshDeliveryTwoValleysSayWhoTheyWereComparedWith(t *testing.T) {
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	dlvNode(t, s, dlvA, "Valley A")
	dlvNode(t, s, dlvB, "Valley B")
	h := base.Add(-3 * time.Hour)
	dlvRoll(t, s, base, dlvWin(dlvA, 1, h, time.Hour, append(pk("fa", 19), "f0")...), dlvWin(dlvB, 1, h, time.Hour, append(pk("fb", 19), "f0")...))
	mh := dlvComms(t, NewGridServer(s), "calaveras").GetMeshHeard()
	require.NotNil(t, mh)
	assert.InDelta(t, 0.05, mh.GetBest(), 1e-9)
	assert.InDelta(t, 0.05, mh.GetWorst(), 1e-9)
	assert.EqualValues(t, 1, mh.GetComparedWith(), "each against the other alone")
	assert.EqualValues(t, 20, mh.GetPacketsCompared())
	assert.EqualValues(t, 1, mh.GetHoursCompared())
}

// The summary's cache holds what was asked for within its minute and
// nothing older, and a Service built by hand has none.
func TestSummaryMeshHeardCacheIsBounded(t *testing.T) {
	c := &heardSummaries{}
	v := &gridv1.SummaryMeshHeard{Receivers: 1}
	for i := 0; i < 500; i++ {
		c.put(fmt.Sprintf("town:p%d", i), base.Add(time.Duration(i)*time.Second), v)
	}
	assert.Len(t, c.m, 60, "an entry a minute old is dropped at the next write")
	got, ok := c.get("town:p499", base.Add(499*time.Second+59*time.Second))
	assert.True(t, ok)
	assert.Same(t, v, got)
	_, ok = c.get("town:p499", base.Add(499*time.Second+60*time.Second))
	assert.False(t, ok)
	_, ok = c.get("town:p499", base.Add(498*time.Second))
	assert.False(t, ok, "a clock set back does not serve from the future")

	var none *heardSummaries
	none.put("x", base, v)
	_, ok = none.get("x", base)
	assert.False(t, ok)
}

// The route's description says what the per-bucket minimum does to an hourly
// series on a quiet mesh, and how a client combines buckets.
func TestMeshDeliveryDescriptionExplainsTheMinimum(t *testing.T) {
	spec, err := os.ReadFile("../../api/grid/v1/openapi.json")
	require.NoError(t, err)
	for _, want := range []string{"hourly series can therefore be all `null`", "`sharedPackets` and their `otherPackets` and divide", "The smallest `hoursCompared` among those receivers"} {
		assert.Contains(t, string(spec), want)
	}
}

func dlvNamer() *store.MeshHeardOriginNamer {
	return &store.MeshHeardOriginNamer{
		PathIsHops: func(route, kind int) bool { return kind != 9 },
		FirstHop: func(hop string) store.MeshHeardOrigin {
			switch hop {
			case "51e2":
				return store.MeshOriginViaSierra
			case "07ab":
				return store.MeshOriginViaOther
			}
			return store.MeshOriginUnknown
		},
	}
}

func originSum(a *gridv1.MeshDeliveryActivity) int32 {
	n := a.GetOrigin().GetNotClassed()
	for _, c := range []*gridv1.MeshDeliveryOriginCounts{a.GetOrigin().GetChannel(), a.GetOrigin().GetDirect(), a.GetOrigin().GetOther()} {
		n += c.GetFirstHand() + c.GetViaSierra() + c.GetViaOther() + c.GetUnknown()
	}
	return n
}

// Activity carries the bucket's flood packets by where they came in, and
// the classes with notClassed add up to floodPackets in every bucket. A
// bucket none of whose hours is classed has a null origin, never zeros.
func TestMeshDelivery_ActivityByOrigin(t *testing.T) {
	s := newTestService(t)
	s.Now = func() time.Time { return base }
	dlvNode(t, s, dlvA, "Alpha")
	h1, h2, h3 := base.Add(-3*time.Hour), base.Add(-2*time.Hour), base.Add(-time.Hour)
	pkt := func(i int, at time.Time, kind, route, size int, path string) store.MeshHeardPacket {
		hops := 0
		if size > 0 {
			hops = len(path) / (2 * size)
		}
		return store.MeshHeardPacket{Idx: i, HeardAt: at.Add(time.Duration(i+1) * time.Minute), Hash: fmt.Sprintf("%016x", at.Unix()+int64(i)),
			Kind: kind, Route: route, Hops: hops, HashSize: size, Path: path, SNR: 5, RSSI: -90}
	}
	// The third hour is rolled up first, with no namer: counted, not classed.
	dlvRoll(t, s, base, store.MeshHeardWindow{Receiver: dlvA, Boot: "b", Seq: 3, From: h3, To: base, ReceivedAt: base.Add(-2 * time.Minute),
		Packets: []store.MeshHeardPacket{pkt(0, h3, 5, 1, 2, "51e2"), pkt(1, h3, 5, 1, 2, "07ab"), pkt(2, h3, 4, 1, 0, "")}})
	g := NewGridServer(s)
	req := &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base.Add(-4 * time.Hour)), To: timestamppb.New(base)}
	d, err := g.GetMeshDelivery(rpcBG(), req)
	require.NoError(t, err)
	require.Len(t, d.GetActivity(), 1)
	assert.EqualValues(t, 3, d.GetActivity()[0].GetFloodPackets())
	assert.Nil(t, d.GetActivity()[0].GetOrigin(), "not classed is null, not zeros")

	// Two more hours arrive and are rolled up with a namer; the third is
	// not touched (since = now) and stays without classes.
	s.Store.SetMeshHeardOrigin(dlvNamer())
	ctx := context.Background()
	_, _, err = s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		{Receiver: dlvA, Boot: "b", Seq: 1, From: h1, To: h2, ReceivedAt: base, Packets: []store.MeshHeardPacket{
			pkt(0, h1, 5, 1, 0, ""),     // channel text, first-hand
			pkt(1, h1, 5, 1, 2, "51e2"), // channel text through SIERRA's repeater
			pkt(2, h1, 5, 0, 2, "07ab"), // channel text through another's (a transport flood)
			pkt(3, h1, 5, 1, 1, "51"),   // channel text, 1-byte path
			pkt(4, h1, 2, 1, 2, "51e2"), // a flooded direct text
			pkt(5, h1, 2, 2, 2, "51e2"), // a routed direct text: no flood, no origin
			pkt(6, h1, 4, 1, 0, ""),     // an advert, first-hand
		}},
		{Receiver: dlvA, Boot: "b", Seq: 2, From: h2, To: h3, ReceivedAt: base, Packets: []store.MeshHeardPacket{
			pkt(0, h2, 5, 1, 2, "51e2"),
			pkt(1, h2, 4, 1, 3, "abcdef"),
		}}})
	require.NoError(t, err)
	s.Store.SetMeshHeardOrigin(nil)
	_, err = s.Store.RollupMeshHeard(ctx, base, time.Time{}, base)
	require.NoError(t, err)
	d, err = g.GetMeshDelivery(rpcBG(), req)
	require.NoError(t, err)
	require.Len(t, d.GetActivity(), 3)
	for _, a := range d.GetActivity() {
		assert.Nil(t, a.GetOrigin(), "rolled up with no namer: %s", a.GetStart().AsTime())
	}

	// The namer is back: the hours with no classes are computed, though
	// nothing new arrived for them.
	s.Store.SetMeshHeardOrigin(dlvNamer())
	_, err = s.Store.RollupMeshHeard(ctx, base, time.Time{}, base)
	require.NoError(t, err)
	d, err = g.GetMeshDelivery(rpcBG(), req)
	require.NoError(t, err)
	require.Len(t, d.GetActivity(), 3)
	first := d.GetActivity()[0]
	assert.EqualValues(t, 6, first.GetFloodPackets())
	assert.EqualValues(t, 2, first.GetDirectPackets(), "flooded or routed")
	o := first.GetOrigin()
	require.NotNil(t, o)
	assert.EqualValues(t, []int32{1, 1, 1, 1}, []int32{o.GetChannel().GetFirstHand(), o.GetChannel().GetViaSierra(), o.GetChannel().GetViaOther(), o.GetChannel().GetUnknown()})
	assert.EqualValues(t, 1, o.GetDirect().GetViaSierra(), "only the flooded one")
	assert.EqualValues(t, 1, o.GetOther().GetFirstHand())
	assert.EqualValues(t, 0, o.GetNotClassed())
	for _, a := range d.GetActivity() {
		require.NotNil(t, a.GetOrigin())
		assert.Equal(t, a.GetFloodPackets(), originSum(a), "bucket %s", a.GetStart().AsTime())
	}

	// One bucket for the window: the hours' classes summed.
	req.Bucket = gridv1.MeshDeliveryBucketSize_WINDOW
	d, err = g.GetMeshDelivery(rpcBG(), req)
	require.NoError(t, err)
	require.Len(t, d.GetActivity(), 1)
	w := d.GetActivity()[0]
	assert.EqualValues(t, 11, w.GetFloodPackets())
	assert.EqualValues(t, 3, w.GetOrigin().GetChannel().GetViaSierra())
	assert.EqualValues(t, 1, w.GetOrigin().GetOther().GetUnknown())
	assert.Equal(t, w.GetFloodPackets(), originSum(w))
}

// What deliveryActivity does with hours whose classes are missing or do
// not add up: their packets are notClassed, never moved into a class, and
// a bucket with no classed hour has no origin block.
func TestDeliveryActivity_HoursWithoutUsableClasses(t *testing.T) {
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	same := func(t time.Time) time.Time { return t }
	day := func(t time.Time) time.Time { return t.Truncate(24 * time.Hour) }
	row := func(at time.Time, flood int) store.MeshHeardHour {
		return store.MeshHeardHour{Receiver: "aa", Hour: at, NetworkMessages: flood}
	}
	classes := func(at time.Time, firstHand, viaSierra int) store.MeshHeardOriginHour {
		return store.MeshHeardOriginHour{Hour: at, Channel: store.MeshHeardOriginCounts{FirstHand: firstHand, ViaSierra: viaSierra}}
	}
	ctx := context.Background()

	// More classes than flood packets (rows from different rollups): the
	// hour is not classed.
	out := deliveryActivity(ctx, []store.MeshHeardHour{row(h, 2)}, []store.MeshHeardOriginHour{classes(h, 3, 2)}, same)
	require.Len(t, out, 1)
	assert.Nil(t, out[0].GetOrigin())
	assert.EqualValues(t, 2, out[0].GetFloodPackets())
	// Fewer: the same. Nothing is topped up with unknowns.
	out = deliveryActivity(ctx, []store.MeshHeardHour{row(h, 5)}, []store.MeshHeardOriginHour{classes(h, 1, 1)}, same)
	assert.Nil(t, out[0].GetOrigin())
	// No row at all for an hour with flood packets.
	out = deliveryActivity(ctx, []store.MeshHeardHour{row(h, 2)}, nil, same)
	assert.Nil(t, out[0].GetOrigin())
	// An hour somebody listened through and heard nothing has classes: none.
	out = deliveryActivity(ctx, []store.MeshHeardHour{row(h, 0)}, nil, same)
	require.NotNil(t, out[0].GetOrigin())
	assert.EqualValues(t, 0, originSum(out[0]))
	// In a bucket of several hours the classed ones are given and the rest
	// counted as notClassed.
	out = deliveryActivity(ctx,
		[]store.MeshHeardHour{row(h, 5), row(h.Add(time.Hour), 4), row(h.Add(2*time.Hour), 7)},
		[]store.MeshHeardOriginHour{classes(h, 2, 3), classes(h.Add(time.Hour), 9, 9)}, day)
	require.Len(t, out, 1)
	o := out[0].GetOrigin()
	require.NotNil(t, o)
	assert.EqualValues(t, 2, o.GetChannel().GetFirstHand())
	assert.EqualValues(t, 3, o.GetChannel().GetViaSierra())
	assert.EqualValues(t, 0, o.GetChannel().GetUnknown()+o.GetOther().GetUnknown(), "nothing is shifted into unknown")
	assert.EqualValues(t, 11, o.GetNotClassed())
	assert.Equal(t, out[0].GetFloodPackets(), originSum(out[0]))
}
