package gridapi

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	dlvE = "e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0" // listed, far outside calaveras
	dlvS = "5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e" // sends checks, has no heard record
)

func reachHash(n int) string { return "c" + string(rune('0'+n)) + "00000000000000" }

// reachFixture: checks in the 09:00 hour (base is 12:00).
//
//	A sends c1..c4 at 09:10, :20, :30, :40.
//	  B listened all hour: hears c1 (1 hop, 1 s), c2 (2 hops, 2 s), c3 (3 hops, 3 s); misses c4.
//	  E listened 09:00 to 09:15: hears c1; c2..c4 unknown.
//	S (no heard record of its own) sends c5, c6 at 09:45, 09:50.
//	  A listened all hour and has neither: missed 2. B hears both.
//	C (no mesh event), R (retired) and F (forgotten) each send one and listen all hour.
func reachFixture(t *testing.T) (*Service, *GridServer, time.Time) {
	t.Helper()
	s := newTestService(t)
	ctx := context.Background()
	s.Cfg.Grid.Meshcore.Enabled = true
	s.Cfg.Grid.Meshcore.Retired = []config.MeshcoreRetiredNode{{Key: dlvR}}
	s.Cfg.Grid.Meshcore.HeardForget = []string{dlvF}
	dlvNode(t, s, dlvA, "Gateway A")
	dlvNode(t, s, dlvB, "Gateway B")
	dlvNode(t, s, dlvR, "Gateway R")
	dlvNodeAt(t, s, dlvE, "Gateway E", pointGeom(41.5, -123.5))
	dlvNodeAt(t, s, dlvS, "Gateway S", pointGeom(41.5, -123.5))
	h := base.Add(-3 * time.Hour)
	at := func(min int) time.Time { return h.Add(time.Duration(min) * time.Minute) }
	win := func(rx string, d time.Duration, pk ...store.MeshHeardPacket) store.MeshHeardWindow {
		for i := range pk {
			pk[i].Idx = i
		}
		return store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: 1, From: h, To: h.Add(d), ReceivedAt: base, Packets: pk}
	}
	got := func(n int, sent time.Time, hops int) store.MeshHeardPacket {
		return store.MeshHeardPacket{HeardAt: sent.Add(time.Duration(hops) * time.Second), Hash: reachHash(n), Kind: 5, Route: 1, Hops: hops, SNR: 5, RSSI: -90}
	}
	dlvRoll(t, s, base,
		win(dlvA, time.Hour),
		win(dlvB, time.Hour, got(1, at(10), 1), got(2, at(20), 2), got(3, at(30), 3), got(5, at(45), 1), got(6, at(50), 1)),
		win(dlvE, 15*time.Minute, got(1, at(10), 4)),
		win(dlvC, time.Hour, got(1, at(10), 1)),
		win(dlvR, time.Hour, got(1, at(10), 1)),
		win(dlvF, time.Hour, got(1, at(10), 1)),
	)
	chk := func(id string, sender string, n int, sent time.Time) store.MeshCheck {
		return store.MeshCheck{ID: id, Sender: sender, SentAt: sent, Hash: reachHash(n), Channel: "#sierra-test", ReceivedAt: base}
	}
	_, err := s.Store.InsertMeshChecks(ctx, []store.MeshCheck{
		chk("000000a1", dlvA, 1, at(10)), chk("000000a2", dlvA, 2, at(20)), chk("000000a3", dlvA, 3, at(30)), chk("000000a4", dlvA, 4, at(40)),
		chk("000000b5", dlvS, 5, at(45)), chk("000000b6", dlvS, 6, at(50)),
		chk("000000c7", dlvC, 7, at(52)), chk("000000d8", dlvR, 8, at(54)), chk("000000e9", dlvF, 9, at(56)),
	})
	require.NoError(t, err)
	_, _, err = s.Store.ComputeMeshCheckResults(ctx, base)
	require.NoError(t, err)
	return s, NewGridServer(s), h
}

func reachPair(t *testing.T, d *gridv1.MeshDelivery, sender, receiver string) *gridv1.MeshDeliveryReach {
	t.Helper()
	for _, r := range d.GetReach() {
		if r.GetSender() == "meshcore:"+sender && r.GetReceiver() == "meshcore:"+receiver {
			return r
		}
	}
	t.Fatalf("no reach row %s > %s", sender[:4], receiver[:4])
	return nil
}

func TestMeshDeliveryReach(t *testing.T) {
	_, g, h := reachFixture(t)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow})
	require.NoError(t, err)
	assert.EqualValues(t, 3, d.GetMinReachChecks())
	// Ordered pairs of listed radios whose sender sent a check: A and S
	// send; A, B and E receive. No radio without a mesh event, retired or
	// forgotten, at either end, and nobody receives its own check.
	var pairs []string
	for _, r := range d.GetReach() {
		pairs = append(pairs, r.GetSenderName()+">"+r.GetReceiverName())
		assert.Len(t, r.GetSender(), len("meshcore:")+64)
		assert.True(t, r.GetSenderInScope() && r.GetReceiverInScope(), "no place: everything is in scope")
	}
	assert.Equal(t, []string{"Gateway S>Gateway A", "Gateway S>Gateway B", "Gateway S>Gateway E",
		"Gateway A>Gateway B", "Gateway A>Gateway E"}, pairs)

	ab := reachPair(t, d, dlvA, dlvB)
	assert.EqualValues(t, 4, ab.GetChecks())
	assert.EqualValues(t, 3, ab.GetHeard())
	assert.EqualValues(t, 1, ab.GetMissed())
	assert.EqualValues(t, 0, ab.GetUnknown())
	assert.InDelta(t, 0.75, ab.GetShareDelivered().GetValue(), 1e-9)
	assert.InDelta(t, 2, ab.GetMedianHops().GetValue(), 1e-9)
	assert.EqualValues(t, 2000, ab.GetMedianDelayMs().GetValue())
	assert.Equal(t, h.Add(40*time.Minute), ab.GetLastSentAt().AsTime())

	// E stopped listening after the first: three unknown, never missed,
	// and one known outcome is under the minimum for a share.
	ae := reachPair(t, d, dlvA, dlvE)
	assert.EqualValues(t, 1, ae.GetHeard())
	assert.EqualValues(t, 0, ae.GetMissed())
	assert.EqualValues(t, 3, ae.GetUnknown())
	assert.Nil(t, ae.ShareDelivered, "one known outcome: unknown, not 100%")
	assert.InDelta(t, 4, ae.GetMedianHops().GetValue(), 1e-9)

	// Two heard of two is still under the minimum of three.
	sb := reachPair(t, d, dlvS, dlvB)
	assert.EqualValues(t, 2, sb.GetHeard())
	assert.Nil(t, sb.ShareDelivered)
	// Two missed of two as well: null, not 0.
	sa := reachPair(t, d, dlvS, dlvA)
	assert.EqualValues(t, 2, sa.GetMissed())
	assert.Nil(t, sa.ShareDelivered)
	assert.Nil(t, sa.MedianHops)
	assert.Nil(t, sa.MedianDelayMs)
	// E was not listening for either: all unknown.
	se := reachPair(t, d, dlvS, dlvE)
	assert.EqualValues(t, 2, se.GetUnknown())
	assert.EqualValues(t, 0, se.GetMissed())

	// A place keeps the pairs with either end in it, and says which.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow, Place: "calaveras"})
	require.NoError(t, err)
	require.Len(t, d.GetReach(), 4, "S>E has neither end in calaveras")
	ae = reachPair(t, d, dlvA, dlvE)
	assert.True(t, ae.GetSenderInScope())
	assert.False(t, ae.GetReceiverInScope())
	sb = reachPair(t, d, dlvS, dlvB)
	assert.False(t, sb.GetSenderInScope())
	assert.True(t, sb.GetReceiverInScope())
	require.Len(t, d.GetReceivers(), 2, "the receivers list is still the place's own")

	// A window with no checks has no reach rows.
	d, err = g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow,
		From: timestamppb.New(h.Add(time.Hour)), To: timestamppb.New(base)})
	require.NoError(t, err)
	assert.Empty(t, d.GetReach())
	assert.NotNil(t, d.Reach)
}

// A sender none of whose checks any radio has ever recorded has no share on
// any of its rows, from its first check and however many "misses" it has,
// and the row says why. One record of one check by anyone makes the
// evidence current, and the misses count again. Thirty days on with nothing
// recorded since it is stale: the share stays, and the misses still count.
func TestMeshDeliveryReachSenderEvidence(t *testing.T) {
	s := newTestService(t)
	ctx := context.Background()
	s.Cfg.Grid.Meshcore.Enabled = true
	dlvNode(t, s, dlvA, "Gateway A")
	dlvNode(t, s, dlvB, "Gateway B")
	dlvNodeAt(t, s, dlvE, "Gateway E", pointGeom(41.5, -123.5))
	h := base.Add(-3 * time.Hour)
	hash := func(n int) string { return "e" + string(rune('0'+n)) + "00000000000000" }
	win := func(rx, boot string, pk ...store.MeshHeardPacket) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: boot, Seq: 1, From: h, To: h.Add(time.Hour), ReceivedAt: base, Packets: pk}
	}
	dlvRoll(t, s, base, win(dlvA, "b"), win(dlvB, "b"), win(dlvE, "b"))
	const never, stale, current = gridv1.MeshSenderEvidence_EVIDENCE_NEVER, gridv1.MeshSenderEvidence_EVIDENCE_STALE, gridv1.MeshSenderEvidence_EVIDENCE_CURRENT
	var checks []store.MeshCheck
	for n := 0; n < 8; n++ {
		checks = append(checks, store.MeshCheck{ID: "000000f" + string(rune('0'+n)), Sender: dlvA, SentAt: h.Add(time.Duration(5*n+5) * time.Minute),
			Hash: hash(n), Channel: "#sierra-test", ReceivedAt: base})
	}
	g := NewGridServer(s)
	// From the third check (the first at which a share could be given) to
	// the eighth: never a share.
	for _, upTo := range []int{3, 8} {
		_, err := s.Store.InsertMeshChecks(ctx, checks[:upTo])
		require.NoError(t, err)
		_, _, err = s.Store.ComputeMeshCheckResults(ctx, base)
		require.NoError(t, err)
		d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow})
		require.NoError(t, err)
		for _, rx := range []string{dlvB, dlvE} {
			r := reachPair(t, d, dlvA, rx)
			assert.Equal(t, never, r.GetSenderEvidence())
			assert.EqualValues(t, upTo, r.GetMissed(), "the counts stand")
			assert.Nil(t, r.ShareDelivered, "misses from a sender nobody has ever heard are not 0%% delivered (%d checks)", upTo)
		}
	}

	// E's record of one check arrives.
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(dlvE, "other",
		store.MeshHeardPacket{HeardAt: checks[3].SentAt.Add(time.Second), Hash: hash(3), Kind: 5, Route: 1, Hops: 2, SNR: 5, RSSI: -90})})
	require.NoError(t, err)
	_, _, err = s.Store.ComputeMeshCheckResults(ctx, base)
	require.NoError(t, err)
	d, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow})
	require.NoError(t, err)
	ab := reachPair(t, d, dlvA, dlvB)
	assert.Equal(t, current, ab.GetSenderEvidence())
	require.NotNil(t, ab.ShareDelivered, "its packets are the ones looked for: B's misses are misses")
	assert.Zero(t, ab.GetShareDelivered().GetValue())
	assert.InDelta(t, 0.125, reachPair(t, d, dlvA, dlvE).GetShareDelivered().GetValue(), 1e-9)

	// The evidence is read as of the window's end, not the server's clock.
	// A check A sent the day before, through which B listened and recorded
	// nothing: asked about that day, nothing of A's had been recorded yet.
	yh := h.Add(-24 * time.Hour)
	_, _, err = s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: dlvB, Boot: "before", Seq: 1, From: yh, To: yh.Add(time.Hour), ReceivedAt: base}})
	require.NoError(t, err)
	_, err = s.Store.InsertMeshChecks(ctx, []store.MeshCheck{{ID: "000000c0", Sender: dlvA, SentAt: yh.Add(5 * time.Minute),
		Hash: "c000000000000000", Channel: "#sierra-test", ReceivedAt: base}})
	require.NoError(t, err)
	_, _, err = s.Store.ComputeMeshCheckResults(ctx, base)
	require.NoError(t, err)
	early, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow,
		From: timestamppb.New(yh), To: timestamppb.New(yh.Add(time.Hour))})
	require.NoError(t, err)
	eb := reachPair(t, early, dlvA, dlvB)
	assert.Equal(t, never, eb.GetSenderEvidence())
	assert.EqualValues(t, 1, eb.GetMissed())
	assert.Nil(t, eb.ShareDelivered)

	// Forty days later A is still sending and nobody records it: the
	// outage case. The share is given, 0, and the row says the evidence is
	// old.
	later := base.Add(40 * 24 * time.Hour)
	lh := later.Add(-3 * time.Hour)
	s.Now = func() time.Time { return later }
	dlvRoll(t, s, later, store.MeshHeardWindow{Receiver: dlvB, Boot: "later", Seq: 1, From: lh, To: lh.Add(time.Hour), ReceivedAt: later})
	var late []store.MeshCheck
	for n := 0; n < 3; n++ {
		late = append(late, store.MeshCheck{ID: "000000a" + string(rune('0'+n)), Sender: dlvA, SentAt: lh.Add(time.Duration(5*n+5) * time.Minute),
			Hash: "a" + string(rune('0'+n)) + "00000000000000", Channel: "#sierra-test", ReceivedAt: later})
	}
	_, err = s.Store.InsertMeshChecks(ctx, late)
	require.NoError(t, err)
	_, _, err = s.Store.ComputeMeshCheckResults(ctx, later)
	require.NoError(t, err)
	out, err := g.GetMeshDelivery(rpcBG(), &gridv1.GetMeshDeliveryRequest{Bucket: bktWindow,
		From: timestamppb.New(lh), To: timestamppb.New(later)})
	require.NoError(t, err)
	ob := reachPair(t, out, dlvA, dlvB)
	assert.Equal(t, stale, ob.GetSenderEvidence())
	require.NotNil(t, ob.ShareDelivered, "a link that worked and stopped reads as missed, not hidden")
	assert.Zero(t, ob.GetShareDelivered().GetValue())
	assert.EqualValues(t, 3, ob.GetMissed())
}
