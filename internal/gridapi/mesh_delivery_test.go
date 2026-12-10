package gridapi

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
)

const (
	dlvA = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11" // in calaveras
	dlvB = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22" // in calaveras
	dlvC = "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33" // no mesh event
	dlvR = "dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44" // retired
	dlvF = "ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55" // forgotten
)

func dlvNode(t *testing.T, s *Service, pk, name string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.Store.SeedSources(ctx, []store.SourceSeed{{ID: "meshcore", Name: "MeshCore Mesh", PollInterval: time.Minute}}))
	require.NoError(t, s.Store.RecordAttempt(ctx, "meshcore", nil))
	_, err := s.Store.UpsertEvent(ctx, &gridv1.Event{
		Id: "meshcore:" + pk, Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO,
		Status: gridv1.EventStatus_ACTIVE, Headline: name + " (companion)",
		Geometry:   pointGeom(38.1377, -120.4610), // Murphys: inside calaveras only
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

// The fixture, hours counted back from base (12:00):
//
//	h1 07:00  A full hour: f1 f2.      B full hour: f1 f3 f4.   network 4
//	h2 08:00  A ten minutes: f5.       C full hour: f5 f6.      network 2
//	h3 09:00  A full hour: nothing.                             network 0
//	h4 10:00  nobody listening
//	h5 11:00  A full hour: f7, d1.     R (retired): f7 f8.      network 2
//	          F (forgotten) full hour: f7.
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
	ctx := context.Background()
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		dlvWin(dlvA, 1, h[1], time.Hour, "f1", "f2"),
		dlvWin(dlvB, 1, h[1], time.Hour, "f1", "f3", "f4"),
		dlvWin(dlvA, 2, h[2], 10*time.Minute, "f5"),
		dlvWin(dlvC, 1, h[2], time.Hour, "f5", "f6"),
		dlvWin(dlvA, 3, h[3], time.Hour),
		dlvWin(dlvA, 4, h[5], time.Hour, "f7", "d1"),
		dlvWin(dlvR, 1, h[5], time.Hour, "f7", "f8"),
		dlvWin(dlvF, 1, h[5], time.Hour, "f7"),
	})
	require.NoError(t, err)
	_, err = s.Store.RollupMeshHeard(ctx, time.Time{}, time.Time{}, base)
	require.NoError(t, err)
	return s, NewGridServer(s), h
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

// Unknown is never zero, hour by hour.
func TestGetMeshDeliveryByHour(t *testing.T) {
	_, g, h := dlvFixture(t)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	assert.Equal(t, "HOUR", d.GetBucket())
	assert.Equal(t, base.Add(-24*time.Hour), d.GetFrom().AsTime())
	assert.EqualValues(t, 1200, d.GetMinListeningSeconds())

	// The retired radio and the forgotten one are not listed.
	require.Len(t, d.GetReceivers(), 3)
	a := dlvReceiver(t, d, dlvA)
	assert.Equal(t, "Gateway A", a.GetName())
	assert.Contains(t, a.GetPlaceIds(), "area:calaveras")
	c := dlvReceiver(t, d, dlvC)
	assert.Empty(t, c.GetName(), "no mesh event: listed by id alone")
	assert.Empty(t, c.GetPlaceIds())

	// A: four buckets, none for the hour nobody listened in.
	require.Len(t, a.GetBuckets(), 4)
	starts := []time.Time{}
	for _, b := range a.GetBuckets() {
		starts = append(starts, b.GetStart().AsTime())
	}
	assert.Equal(t, []time.Time{h[1], h[2], h[3], h[5]}, starts)

	b1 := a.GetBuckets()[0]
	assert.EqualValues(t, 2, b1.GetFloodMessages())
	assert.EqualValues(t, 4, b1.GetNetworkMessages())
	require.NotNil(t, b1.GetShareHeard())
	assert.InDelta(t, 0.5, b1.GetShareHeard().GetValue(), 1e-9)
	assert.EqualValues(t, 3600, b1.GetListeningSeconds())

	// Listened ten minutes: counted in the bucket, not toward a share.
	b2 := a.GetBuckets()[1]
	assert.EqualValues(t, 1, b2.GetHours())
	assert.EqualValues(t, 0, b2.GetHoursCounted())
	assert.EqualValues(t, 1, b2.GetFloodMessages())
	assert.EqualValues(t, 600, b2.GetListeningSeconds())
	assert.Nil(t, b2.GetShareHeard(), "under the minimum: unknown")

	// Listened the whole hour and the network heard nothing: unknown, not 0.
	b3 := a.GetBuckets()[2]
	assert.EqualValues(t, 1, b3.GetHoursCounted())
	assert.EqualValues(t, 0, b3.GetNetworkMessages())
	assert.Nil(t, b3.GetShareHeard())

	// The retired radio's f8 is still in the network's count for the hour
	// (the rollup counted it); its row is not listed.
	b5 := a.GetBuckets()[3]
	assert.EqualValues(t, 1, b5.GetFloodMessages())
	assert.EqualValues(t, 1, b5.GetDirectMessages())
	assert.EqualValues(t, 2, b5.GetNetworkMessages())
	assert.InDelta(t, 0.5, b5.GetShareHeard().GetValue(), 1e-9)

	// Activity: an hour once, whatever the number of receivers; no bucket
	// for the hour nobody listened in.
	require.Len(t, d.GetActivity(), 4)
	act := d.GetActivity()
	assert.Equal(t, h[1], act[0].GetStart().AsTime())
	assert.EqualValues(t, 4, act[0].GetFloodMessages())
	assert.EqualValues(t, 4, act[0].GetChannelMessages())
	assert.EqualValues(t, 2, act[0].GetReceivers())
	assert.EqualValues(t, 0, act[2].GetFloodMessages(), "listened, heard nothing: a zero that is a zero")
	assert.Equal(t, h[5], act[3].GetStart().AsTime())
	assert.EqualValues(t, 1, act[3].GetDirectMessages())
	assert.EqualValues(t, 1, act[3].GetReceivers(), "the unlisted radios are not counted as listening")

	// The stream: something was stored, and rolled up.
	assert.Equal(t, base.Unix(), d.GetStream().GetLastReceivedAt().AsTime().Unix())
	assert.NotNil(t, d.GetStream().GetLastRollupAt())
}

// One bucket for the window, and the place read.
func TestGetMeshDeliveryWindowAndPlace(t *testing.T) {
	_, g, _ := dlvFixture(t)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: "window", Place: "calaveras"})
	require.NoError(t, err)
	assert.Equal(t, "WINDOW", d.GetBucket())

	// C attaches nowhere: not a receiver of the place.
	require.Len(t, d.GetReceivers(), 2)
	a := dlvReceiver(t, d, dlvA)
	require.Len(t, a.GetBuckets(), 1)
	w := a.GetBuckets()[0]
	assert.Equal(t, d.GetFrom().AsTime(), w.GetStart().AsTime())
	assert.EqualValues(t, 4, w.GetHours())
	assert.EqualValues(t, 3, w.GetHoursCounted())
	assert.EqualValues(t, 4, w.GetFloodMessages(), "every hour on record, the short one too")
	assert.EqualValues(t, 8, w.GetNetworkMessages())
	// Over the counted hours only: (2 + 0 + 1) of (4 + 0 + 2).
	assert.InDelta(t, 0.5, w.GetShareHeard().GetValue(), 1e-9)

	// The place: its best counted receiver each hour. h1 B's 3 of 4; h2 not
	// counted (A under the minimum, B not listening); h3 0 of 0; h5 1 of 2.
	require.Len(t, d.GetPlaces(), 1)
	p := d.GetPlaces()[0]
	assert.Equal(t, "area:calaveras", p.GetPlaceId())
	assert.Equal(t, "calaveras", p.GetPlace())
	require.Len(t, p.GetBuckets(), 1)
	pb := p.GetBuckets()[0]
	assert.EqualValues(t, 2, pb.GetReceivers())
	assert.EqualValues(t, 3, pb.GetHoursCounted())
	assert.EqualValues(t, 4, pb.GetFloodMessages())
	assert.EqualValues(t, 6, pb.GetNetworkMessages())
	assert.InDelta(t, 4.0/6.0, pb.GetShareHeard().GetValue(), 1e-9)

	// Activity stays the network's: C's hour is in it.
	require.Len(t, d.GetActivity(), 1)
	assert.EqualValues(t, 4, d.GetActivity()[0].GetHours())
	assert.EqualValues(t, 8, d.GetActivity()[0].GetFloodMessages())

	// A place nobody listens in: listed, with no bucket. Not a zero.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: "window", Place: "high-country"})
	require.NoError(t, err)
	assert.Empty(t, d.GetReceivers())
	require.Len(t, d.GetPlaces(), 1)
	assert.Empty(t, d.GetPlaces()[0].GetBuckets())

	// With no place asked for: every place a listed receiver attaches to.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: "window"})
	require.NoError(t, err)
	ids := []string{}
	for _, p := range d.GetPlaces() {
		ids = append(ids, p.GetPlaceId())
	}
	assert.Contains(t, ids, "area:calaveras")
	assert.NotContains(t, ids, "area:high-country")
}

// A place whose only receiver never met the minimum has a bucket (it was on
// record) and no share.
func TestGetMeshDeliveryPlaceWithNoCountedHour(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	ctx := context.Background()
	h := base.Add(-3 * time.Hour)
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		dlvWin(dlvA, 1, h, 5*time.Minute, "f1"),
		dlvWin(dlvC, 1, h, time.Hour, "f1", "f2"),
	})
	require.NoError(t, err)
	_, err = s.Store.RollupMeshHeard(ctx, time.Time{}, time.Time{}, base)
	require.NoError(t, err)
	d, err := NewGridServer(s).GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: "window", Place: "calaveras"})
	require.NoError(t, err)
	require.Len(t, d.GetPlaces(), 1)
	require.Len(t, d.GetPlaces()[0].GetBuckets(), 1)
	pb := d.GetPlaces()[0].GetBuckets()[0]
	assert.EqualValues(t, 1, pb.GetReceivers())
	assert.EqualValues(t, 0, pb.GetHoursCounted())
	assert.Nil(t, pb.GetShareHeard())
}

// Days are UTC days and sum their hours; the share is over the counted
// hours of the day.
func TestGetMeshDeliveryByDay(t *testing.T) {
	s := newTestService(t)
	dlvNode(t, s, dlvA, "Gateway A")
	ctx := context.Background()
	day1 := time.Date(2026, 6, 29, 0, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		// Day 1: one counted hour (1 of 2) and one short hour (1 of 1, not counted).
		dlvWin(dlvA, 1, day1.Add(22*time.Hour), time.Hour, "f1"),
		dlvWin(dlvC, 1, day1.Add(22*time.Hour), time.Hour, "f1", "f2"),
		dlvWin(dlvA, 2, day1.Add(23*time.Hour), 10*time.Minute, "f3"),
		// Day 2: only a short hour.
		dlvWin(dlvA, 3, day2.Add(time.Hour), 10*time.Minute, "f4"),
	})
	require.NoError(t, err)
	_, err = s.Store.RollupMeshHeard(ctx, time.Time{}, time.Time{}, base)
	require.NoError(t, err)
	g := NewGridServer(s)

	// Five days back: day buckets by default.
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base.Add(-5 * 24 * time.Hour))})
	require.NoError(t, err)
	assert.Equal(t, "DAY", d.GetBucket())
	a := dlvReceiver(t, d, dlvA)
	require.Len(t, a.GetBuckets(), 2, "no bucket for the days it was not listening")
	b1, b2 := a.GetBuckets()[0], a.GetBuckets()[1]
	assert.Equal(t, day1, b1.GetStart().AsTime())
	assert.EqualValues(t, 2, b1.GetHours())
	assert.EqualValues(t, 1, b1.GetHoursCounted())
	assert.EqualValues(t, 2, b1.GetFloodMessages())
	assert.EqualValues(t, 3, b1.GetNetworkMessages())
	assert.InDelta(t, 0.5, b1.GetShareHeard().GetValue(), 1e-9, "the short hour's 1 of 1 is not in it")
	assert.Equal(t, day2, b2.GetStart().AsTime())
	assert.EqualValues(t, 1, b2.GetFloodMessages())
	assert.Nil(t, b2.GetShareHeard(), "a day of short hours: unknown, though it heard something")

	// The same window asked for in hours.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base.Add(-5 * 24 * time.Hour)), Bucket: "HOUR"})
	require.NoError(t, err)
	assert.Len(t, dlvReceiver(t, d, dlvA).GetBuckets(), 3)
}

func TestGetMeshDeliveryArguments(t *testing.T) {
	s := newTestService(t)
	g := NewGridServer(s)

	// Nothing on record: empty lists, a null stream, never zeros.
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{})
	require.NoError(t, err)
	assert.Empty(t, d.GetReceivers())
	assert.Empty(t, d.GetPlaces())
	assert.Empty(t, d.GetActivity())
	require.NotNil(t, d.GetStream())
	assert.Nil(t, d.GetStream().GetLastReceivedAt())
	assert.Nil(t, d.GetStream().GetLastRollupAt())

	_, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: "week"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base), To: timestamppb.New(base.Add(-time.Hour))})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Place: "nowhere"})
	assert.Equal(t, codes.NotFound, status.Code(err))

	// A window longer than 31 days is clamped, and its start moved to the hour.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{From: timestamppb.New(base.Add(-90 * 24 * time.Hour)), To: timestamppb.New(base.Add(-30 * time.Minute))})
	require.NoError(t, err)
	assert.Equal(t, base.Add(-30*time.Minute-31*24*time.Hour).Truncate(time.Hour), d.GetFrom().AsTime())
	assert.Equal(t, "DAY", d.GetBucket())
}

// The comms domain carries the place's share, and null when it is unknown;
// nothing else in the summary moves.
func TestSummaryCommsShareHeard(t *testing.T) {
	s, g, _ := dlvFixture(t)
	domain := func(sum *gridv1.PlaceSummary, name string) *gridv1.SummaryDomain {
		for _, d := range sum.GetDomains() {
			if d.GetDomain() == name {
				return d
			}
		}
		t.Fatalf("no %s domain", name)
		return nil
	}
	sum, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: "calaveras"})
	require.NoError(t, err)
	comms := domain(sum, "comms")
	require.NotNil(t, comms.GetShareHeard())
	assert.InDelta(t, 4.0/6.0, comms.GetShareHeard().GetValue(), 1e-9)
	assert.Nil(t, domain(sum, "fire").GetShareHeard(), "comms only")

	// A place nobody listens in: null, not 0.
	other, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: "high-country"})
	require.NoError(t, err)
	assert.Nil(t, domain(other, "comms").GetShareHeard())

	// With the heard rows gone the summary is the same but for the share.
	_, _, err = s.Store.PurgeMeshHeardReceivers(context.Background(), []string{dlvA, dlvB, dlvC, dlvR, dlvF}, base)
	require.NoError(t, err)
	bare, err := g.GetPlaceSummary(rpcBG(), &gridv1.GetPlaceSummaryRequest{Place: "calaveras"})
	require.NoError(t, err)
	assert.Nil(t, domain(bare, "comms").GetShareHeard())
	assert.Equal(t, bare.GetMode(), sum.GetMode())
	assert.Equal(t, bare.GetSummary().GetTotalActive(), sum.GetSummary().GetTotalActive())
	assert.Equal(t, domain(bare, "comms").GetActiveCount(), comms.GetActiveCount())
	assert.Equal(t, domain(bare, "comms").GetStatus(), comms.GetStatus())
	assert.Equal(t, len(bare.GetSummary().GetTopEvents()), len(sum.GetSummary().GetTopEvents()))
}
