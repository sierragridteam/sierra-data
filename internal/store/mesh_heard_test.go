package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	heardRxA = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	heardRxB = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	// heardRetiredRx has no rows anywhere.
	heardRetiredRx = "dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44"
)

func heardPkt(idx int, at time.Time, hash string, route, kind int) MeshHeardPacket {
	return MeshHeardPacket{Idx: idx, HeardAt: at, Hash: hash, Route: route, Kind: kind,
		Hops: 1, HashSize: 1, Path: "ab", SNR: 7.5, RSSI: -91}
}

func heardWin(rx, boot string, seq int64, from, to, received time.Time, lost int, pk ...MeshHeardPacket) MeshHeardWindow {
	return MeshHeardWindow{Receiver: rx, Boot: boot, Seq: seq, From: from, To: to, Lost: lost, ReceivedAt: received, Packets: pk}
}

func heardHours(t *testing.T, s *Store, rx string, from, to time.Time) map[string]MeshHeardHour {
	t.Helper()
	rows, truncated, err := s.MeshHeardHourly(context.Background(), rx, from, to)
	require.NoError(t, err)
	require.False(t, truncated)
	out := map[string]MeshHeardHour{}
	for _, r := range rows {
		out[r.Receiver[:2]+"@"+r.Hour.Format("15")] = r
	}
	return out
}

// A message handed over twice, in one call or in two, is stored once, and
// what was stored first is not rewritten.
func TestMeshHeardInsertIsIdempotent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	w := heardWin(heardRxA, "boot1", 1, h, h.Add(10*time.Minute), h.Add(11*time.Minute), 2,
		heardPkt(0, h.Add(time.Minute), "1111111111111111", 1, 5),
		heardPkt(1, h.Add(2*time.Minute), "2222222222222222", 2, 2))

	nw, np, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{w, w})
	require.NoError(t, err)
	assert.EqualValues(t, 1, nw)
	assert.EqualValues(t, 2, np)

	again := w
	again.Lost = 99
	again.Packets = append([]MeshHeardPacket{}, w.Packets...)
	again.Packets[0].Hash = "ffffffffffffffff"
	// The same seq under another boot, and under another receiver, are
	// different messages.
	other := heardWin(heardRxA, "boot2", 1, h.Add(20*time.Minute), h.Add(30*time.Minute), h.Add(31*time.Minute), 0,
		heardPkt(0, h.Add(21*time.Minute), "3333333333333333", 1, 5))
	rxB := heardWin(heardRxB, "boot1", 1, h, h.Add(10*time.Minute), h.Add(11*time.Minute), 0,
		heardPkt(0, h.Add(time.Minute), "1111111111111111", 1, 5))
	nw, np, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{again, other, rxB,
		{Receiver: "", Boot: "x", Seq: 1, From: h, To: h}, // no receiver
		{Receiver: heardRxA, Boot: "x", Seq: 0, From: h, To: h},
		{Receiver: heardRxA, Boot: "x", Seq: 1, From: h, To: h.Add(-time.Second)}})
	require.NoError(t, err)
	assert.EqualValues(t, 2, nw)
	assert.EqualValues(t, 2, np)

	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(time.Hour))
	require.NoError(t, err)
	got := heardHours(t, s, heardRxA, h, h.Add(time.Hour))
	require.Len(t, got, 1)
	a := got["aa@12"]
	assert.Equal(t, 3, a.Packets)
	assert.Equal(t, 3, a.Messages)
	assert.Equal(t, 2, a.Lost, "the first copy's count stands")
	assert.Equal(t, 2, a.FloodMessages)
	assert.Equal(t, 2, a.ChannelMessages)
	assert.Equal(t, 1, a.DirectMessages)
	assert.Equal(t, 1200, a.ListeningSeconds)
	// 1111 (both receivers) and 3333; 2222 was direct and ffff never stored.
	assert.Equal(t, 2, a.NetworkMessages)
}

func TestMeshHeardRollup(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h12 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	h13, h14, h15 := h12.Add(time.Hour), h12.Add(2*time.Hour), h12.Add(3*time.Hour)
	rec := h15.Add(time.Minute)

	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		// A: two windows that overlap by ten minutes (12:00-12:30 and
		// 12:20-12:50), one copy of a flood heard twice (two paths).
		heardWin(heardRxA, "b", 1, h12, h12.Add(30*time.Minute), rec, 1,
			heardPkt(0, h12.Add(5*time.Minute), "1111111111111111", 1, 5),
			heardPkt(1, h12.Add(5*time.Minute+time.Second), "1111111111111111", 1, 5),
			heardPkt(2, h12.Add(6*time.Minute), "2222222222222222", 0, 2)),
		heardWin(heardRxA, "b", 2, h12.Add(20*time.Minute), h12.Add(50*time.Minute), rec, 3,
			heardPkt(0, h12.Add(40*time.Minute), "3333333333333333", 3, 2)),
		// A: a window across the hour (13:45-14:15), nothing heard.
		heardWin(heardRxA, "b", 3, h13.Add(45*time.Minute), h14.Add(15*time.Minute), rec, 4),
		// B: listened all of 12:00-13:00 and heard one flood A did not.
		heardWin(heardRxB, "b", 1, h12, h13, rec, 0,
			heardPkt(0, h12.Add(7*time.Minute), "4444444444444444", 1, 5)),
	})
	require.NoError(t, err)

	n, err := s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	assert.Equal(t, 3, n, "12, 13 and 14")

	got := heardHours(t, s, "", h12, h15)
	require.Len(t, got, 4)
	a12 := got["aa@12"]
	assert.Equal(t, 4, a12.Packets)
	assert.Equal(t, 3, a12.Messages)
	assert.Equal(t, 2, a12.FloodMessages)
	assert.Equal(t, 1, a12.ChannelMessages)
	assert.Equal(t, 2, a12.DirectMessages)
	assert.Equal(t, 50*60, a12.ListeningSeconds, "the shared ten minutes count once")
	assert.Equal(t, 4, a12.Lost)
	assert.Equal(t, 3, a12.NetworkMessages, "1111, 2222 and B's 4444")
	assert.Equal(t, rec.Unix(), a12.UpdatedAt.Unix())

	b12 := got["bb@12"]
	assert.Equal(t, 1, b12.FloodMessages)
	assert.Equal(t, 3, b12.NetworkMessages)
	assert.Equal(t, 3600, b12.ListeningSeconds)
	// The network's channel and direct text, on every row of the hour:
	// channel 1111 and B's 4444; direct 2222 and 3333, both A's alone.
	for _, r := range []MeshHeardHour{a12, b12} {
		assert.Equal(t, 2, r.NetworkChannelMessages)
		assert.Equal(t, 2, r.NetworkDirectMessages)
	}
	// Each against what the other heard while it listened: A missed B's
	// 4444, B missed A's two floods (the direct 3333 is no flood).
	assert.Equal(t, [3]int{1, 0, 1}, [3]int{a12.OthersPackets, a12.SharedPackets, a12.OtherReceivers})
	assert.Equal(t, [3]int{2, 0, 1}, [3]int{b12.OthersPackets, b12.SharedPackets, b12.OtherReceivers})
	lastReceived, through, err := s.MeshHeardStream(ctx)
	require.NoError(t, err)
	assert.Equal(t, rec.Unix(), lastReceived.Unix())
	assert.Equal(t, h15, through, "the hour the rollup ran in: every hour before it is computed")
	last, err := s.MeshHeardReceivers(ctx, h15)
	require.NoError(t, err)
	assert.Equal(t, map[string]time.Time{heardRxA: h14, heardRxB: h12}, last)
	last, err = s.MeshHeardReceivers(ctx, h14)
	require.NoError(t, err)
	assert.Equal(t, map[string]time.Time{heardRxA: h13, heardRxB: h12}, last, "an hour at or past the mark is not named")
	last, err = s.MeshHeardReceivers(ctx, h12)
	require.NoError(t, err)
	assert.Empty(t, last)
	// The mark never moves back: a rollup run with an earlier clock.
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h13)
	require.NoError(t, err)
	_, through, err = s.MeshHeardStream(ctx)
	require.NoError(t, err)
	assert.Equal(t, h15, through)

	// Listened and heard nothing: a row of zeros, not no row.
	a13, ok := got["aa@13"]
	require.True(t, ok)
	assert.Equal(t, MeshHeardHour{Receiver: heardRxA, Hour: h13, ListeningSeconds: 15 * 60, Lost: 4, UpdatedAt: a13.UpdatedAt}, a13)
	a14, ok := got["aa@14"]
	require.True(t, ok)
	assert.Equal(t, 15*60, a14.ListeningSeconds)
	assert.Zero(t, a14.Lost, "a window's lost count goes to the hour it starts in, once")
	assert.Zero(t, a14.Packets)
	// No window: no row. B was not listening at 13:00, which is not zero.
	_, ok = got["bb@13"]
	assert.False(t, ok)

	// Running it again changes nothing.
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	assert.Equal(t, got, heardHours(t, s, "", h12, h15))

	// A late record for 12:00 at B updates that hour, for A too (the
	// network's count), and only hours it touches are recomputed.
	late := rec.Add(30 * time.Minute)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxB, "b", 2, h12.Add(10*time.Minute), h12.Add(20*time.Minute), late, 0,
			heardPkt(0, h12.Add(15*time.Minute), "5555555555555555", 1, 5))})
	require.NoError(t, err)
	n, err = s.RollupMeshHeard(ctx, late.Add(-time.Minute), time.Time{}, late)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	got = heardHours(t, s, "", h12, h15)
	assert.Equal(t, 2, got["bb@12"].FloodMessages)
	assert.Equal(t, 3600, got["bb@12"].ListeningSeconds)
	assert.Equal(t, 4, got["aa@12"].NetworkMessages)
	assert.Equal(t, 2, got["aa@12"].FloodMessages)
	assert.Equal(t, 2, got["aa@12"].OthersPackets, "B's late packet arrived while A was listening")
	assert.Equal(t, rec.Unix(), got["aa@13"].UpdatedAt.Unix(), "13:00 was not touched")

	// One receiver's rows, in a half-open window.
	rows, _, err := s.MeshHeardHourly(ctx, heardRxA, h13, h14)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, h13, rows[0].Hour)
}

// The prune removes raw rows by the hour and never an hourly row, and the
// rollup leaves alone an hour whose raw rows may be gone.
func TestMeshHeardPruneKeepsTheHourlyRecord(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h12 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	h13, h14 := h12.Add(time.Hour), h12.Add(2*time.Hour)
	rec := h14.Add(time.Minute)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h12, h12.Add(30*time.Minute), rec, 0,
			heardPkt(0, h12.Add(5*time.Minute), "1111111111111111", 1, 5)),
		// Ends in the 13:00 hour: kept by a 13:00 cutoff.
		heardWin(heardRxA, "b", 2, h12.Add(50*time.Minute), h13.Add(10*time.Minute), rec, 0,
			heardPkt(0, h12.Add(55*time.Minute), "2222222222222222", 1, 5),
			heardPkt(1, h13.Add(5*time.Minute), "3333333333333333", 1, 5)),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	before := heardHours(t, s, "", h12, h14)
	require.Len(t, before, 2)
	assert.Equal(t, 2, before["aa@12"].Messages)

	// The cutoff is taken down to its hour.
	packets, windows, _, err := s.PruneMeshHeard(ctx, h13.Add(20*time.Minute))
	require.NoError(t, err)
	assert.EqualValues(t, 2, packets)
	assert.EqualValues(t, 1, windows)
	assert.Equal(t, before, heardHours(t, s, "", h12, h14))

	// A full rollup with the same floor recomputes neither 12:00, whose
	// rows are gone, nor 13:00, the hour at the floor (its neighbour's rows
	// are gone): both stay as they were.
	n, err := s.RollupMeshHeard(ctx, time.Time{}, h13.Add(20*time.Minute), rec.Add(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	after := heardHours(t, s, "", h12, h14)
	assert.Equal(t, before, after)
	assert.Equal(t, 1, after["aa@13"].Messages)
	assert.Equal(t, 600, after["aa@13"].ListeningSeconds)

	// A record that arrives for an hour below the floor is stored, not
	// rolled up, and goes with the next prune.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 3, h12.Add(31*time.Minute), h12.Add(40*time.Minute), rec.Add(2*time.Hour), 0,
			heardPkt(0, h12.Add(35*time.Minute), "4444444444444444", 1, 5))})
	require.NoError(t, err)
	n, err = s.RollupMeshHeard(ctx, rec.Add(time.Hour), h13, rec.Add(2*time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, before["aa@12"], heardHours(t, s, "", h12, h14)["aa@12"])
}

func TestCoveredSeconds(t *testing.T) {
	assert.Zero(t, coveredSeconds(nil))
	assert.Zero(t, coveredSeconds([][2]int64{{5000, 5000}}))
	assert.Equal(t, 30, coveredSeconds([][2]int64{{20000, 30000}, {0, 10000}, {5000, 25000}}))
	assert.Equal(t, 20, coveredSeconds([][2]int64{{0, 10000}, {10000, 20000}}), "end to end")
	assert.Equal(t, 15, coveredSeconds([][2]int64{{0, 10000}, {2000, 4000}, {60000, 65000}}), "one inside another")
}

// Raising grid.meshcore.heardRetention (or a clock set back) moves the
// rollup's floor back over hours the prune already emptied. The floor the
// prune last used is remembered, so such an hour keeps its counts.
func TestMeshHeardRollupNeverGoesBelowAPrune(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h12 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rec := h12.Add(2 * time.Hour)
	// A window 12:50-13:10 with a packet at 12:55 and one at 13:05.
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h12.Add(50*time.Minute), h12.Add(70*time.Minute), rec, 0,
		heardPkt(0, h12.Add(55*time.Minute), "1111111111111111", 1, 5), heardPkt(1, h12.Add(65*time.Minute), "2222222222222222", 1, 5))})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, rec.Add(-7*24*time.Hour), rec)
	require.NoError(t, err)
	before := heardHours(t, s, heardRxA, h12, h12.Add(3*time.Hour))
	require.Equal(t, 1, before["aa@12"].Packets)
	require.Equal(t, 1, before["aa@13"].Packets)

	// A week on: the 7-day cutoff is 13:01, so hour 12 is pruned.
	now := h12.Add(7*24*time.Hour + 61*time.Minute)
	packets, _, _, err := s.PruneMeshHeard(ctx, now.Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 1, packets)

	// A deploy with heardRetention: 14 days. The first tick of the new term
	// recomputes from its floor, a week further back.
	n, err := s.RollupMeshHeard(ctx, time.Time{}, now.Add(-14*24*time.Hour), now)
	require.NoError(t, err)
	assert.Equal(t, 0, n, "12:00 is below the prune's floor, and 13:00, the hour at it, is frozen too")
	after := heardHours(t, s, heardRxA, h12, h12.Add(3*time.Hour))
	assert.Equal(t, before["aa@12"], after["aa@12"])
	assert.Equal(t, before["aa@13"], after["aa@13"])

	// A later prune with an EARLIER cutoff (the longer retention) does not
	// lower the floor.
	_, _, _, err = s.PruneMeshHeard(ctx, now.Add(-14*24*time.Hour))
	require.NoError(t, err)
	n, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	assert.Equal(t, before["aa@12"], heardHours(t, s, heardRxA, h12, h12.Add(3*time.Hour))["aa@12"])
}

// A packet one receiver heard five seconds before the hour and another ten
// seconds after it is the same packet, heard by both. Once the earlier hour
// is pruned, the later one can no longer see the first receiver's copy:
// recomputed, it would call the packet missed. The hour at the floor is
// therefore left as it was computed while its neighbour was still raw.
func TestMeshHeardHourAtTheFloorIsNotRecomputed(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h9 := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	rec := h9.Add(3 * time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h9.Add(-time.Hour), h9.Add(time.Hour), rec, 0, heardPkt(0, h9.Add(-5*time.Second), "f1f1f1f1f1f1f1f1", 1, 5)),
		heardWin(heardRxB, "b", 1, h9.Add(-time.Hour), h9.Add(time.Hour), rec, 0, heardPkt(0, h9.Add(10*time.Second), "f1f1f1f1f1f1f1f1", 1, 5)),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	before := heardHours(t, s, heardRxA, h9, h9.Add(time.Hour))["aa@09"]
	require.Equal(t, 1, before.OthersPackets)
	require.Equal(t, 1, before.SharedPackets, "A heard it too, five seconds before the hour")

	_, _, _, err = s.PruneMeshHeard(ctx, h9)
	require.NoError(t, err)
	// A new writer term's first tick recomputes everything it may.
	n, err := s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	assert.Equal(t, before, heardHours(t, s, heardRxA, h9, h9.Add(time.Hour))["aa@09"], "09:00 must not be recomputed without 08:59's rows")
}

// One tick with the clock weeks ahead prunes everything and leaves the
// floor at the hour then in progress, whose row holds only its first
// minutes. That hour is not frozen with partial figures: it goes on being
// recomputed until a rollup that began after its end has written it, and
// only then is it left alone.
func TestMeshHeardFloorHourInProgressIsNotFrozen(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h10 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	h11 := h10.Add(time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h10, h10.Add(40*time.Minute), h10.Add(40*time.Minute), 0,
		heardPkt(0, h10.Add(5*time.Minute), "aaaaaaaaaaaaaaaa", 1, 4))})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h10.Add(41*time.Minute))
	require.NoError(t, err)
	// The wrong-clock tick: the floor is capped at the next hour, 11:00.
	_, _, used, err := s.PruneMeshHeard(ctx, h10.Add(30*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, h11, used.UTC())

	// 11:20, the clock right again: the hour's first twenty minutes.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 2, h11, h11.Add(20*time.Minute), h11.Add(20*time.Minute), 0,
		heardPkt(0, h11.Add(5*time.Minute), "bbbbbbbbbbbbbbbb", 1, 4))})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h11.Add(20*time.Minute))
	require.NoError(t, err)
	part := heardHours(t, s, heardRxA, h11, h11.Add(time.Hour))["aa@11"]
	require.Equal(t, 1200, part.ListeningSeconds)

	// The rest of the hour arrives; the 12:20 tick computes it whole.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 3, h11.Add(20*time.Minute), h11.Add(60*time.Minute), h11.Add(61*time.Minute), 0,
		heardPkt(0, h11.Add(30*time.Minute), "cccccccccccccccc", 1, 4), heardPkt(1, h11.Add(40*time.Minute), "dddddddddddddddd", 1, 4))})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h11.Add(80*time.Minute))
	require.NoError(t, err)
	whole := heardHours(t, s, heardRxA, h11, h11.Add(time.Hour))["aa@11"]
	assert.Equal(t, 3600, whole.ListeningSeconds, "the hour at the floor was frozen with its first minutes only")
	assert.Equal(t, 3, whole.Packets)

	// Now it is whole, and frozen: a later run recomputes nothing of it,
	// and running again changes nothing (the freeze's first purpose).
	n, err := s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h11.Add(3*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	assert.Equal(t, whole, heardHours(t, s, heardRxA, h11, h11.Add(time.Hour))["aa@11"])
}

// A bridge ends a stretch on its last packet. When that is on the hour the
// record must stay in the hour the window covers, not open the next one
// with a packet and no listening time.
func TestMeshHeardPacketAtTheWindowsEndOnTheHour(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h12 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	h13 := h12.Add(time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h12.Add(50*time.Minute), h13, h13, 0,
		heardPkt(0, h13, "1111111111111111", 1, 5))})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h13.Add(time.Minute))
	require.NoError(t, err)
	got := heardHours(t, s, heardRxA, h12, h12.Add(3*time.Hour))
	require.Len(t, got, 1)
	assert.Equal(t, 1, got["aa@12"].Packets)
	assert.Equal(t, 600, got["aa@12"].ListeningSeconds)
}

// A window of no length is not listening time: with no packet it makes no
// row; with one, the packet's hour has a row that counts it and says no
// time was listened in.
func TestMeshHeardZeroLengthWindows(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h12 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	rec := h12.Add(3 * time.Hour)
	at := h12.Add(10 * time.Minute)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, at, at, rec, 5),   // nothing heard, lost 5
		heardWin(heardRxA, "b", 2, h12, h12, rec, 0), // on the hour
		heardWin(heardRxB, "b", 1, at, at, rec, 2, heardPkt(0, at, "1111111111111111", 1, 5)),
		heardWin(heardRxB, "b", 2, at.Add(time.Hour), at.Add(time.Hour), rec, 7), // 13:10: nothing else there
	})
	require.NoError(t, err)
	n, err := s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "only the packet's hour")
	got := heardHours(t, s, "", h12.Add(-time.Hour), h12.Add(3*time.Hour))
	require.Len(t, got, 1, "the radio that only sent windows of no length has no row")
	b := got["bb@12"]
	assert.Equal(t, 1, b.Packets)
	assert.Zero(t, b.ListeningSeconds)
	assert.Equal(t, 2, b.Lost)

	// Once A has a real window in the hour, its zero-length window's lost
	// count joins that row.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 3, h12.Add(20*time.Minute), h12.Add(30*time.Minute), rec, 1)})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	a := heardHours(t, s, heardRxA, h12, h12.Add(time.Hour))["aa@12"]
	assert.Equal(t, 600, a.ListeningSeconds)
	assert.Equal(t, 6, a.Lost)
}

// A radio retired after its records arrived: its raw and hourly rows go,
// and the hours still raw stop counting what only it heard. Hours already
// pruned keep the network's count they had.
func TestMeshHeardPurgeReceivers(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h10 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	h12, h13 := h10.Add(2*time.Hour), h10.Add(3*time.Hour)
	rec := h13.Add(time.Hour)
	both := func(h time.Time) []MeshHeardWindow {
		return []MeshHeardWindow{
			heardWin(heardRxA, "b", h.Unix(), h, h.Add(30*time.Minute), rec, 0,
				heardPkt(0, h.Add(time.Minute), "1111111111111111", 1, 5)),
			heardWin(heardRxB, "b", h.Unix(), h, h.Add(30*time.Minute), rec, 0,
				heardPkt(0, h.Add(time.Minute), "1111111111111111", 1, 5),
				heardPkt(1, h.Add(2*time.Minute), "2222222222222222", 1, 5)),
		}
	}
	_, _, err := s.InsertMeshHeard(ctx, append(both(h10), both(h12)...))
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	_, _, _, err = s.PruneMeshHeard(ctx, h10.Add(time.Hour)) // 10:00 is no longer raw
	require.NoError(t, err)
	before := heardHours(t, s, "", h10, h13)
	require.Len(t, before, 4)
	require.Equal(t, 2, before["aa@12"].NetworkMessages)

	// Nothing of this radio: nothing happens.
	raw, hourly, err := s.PurgeMeshHeardReceivers(ctx, []string{heardRetiredRx}, rec)
	require.NoError(t, err)
	assert.Zero(t, raw+hourly)
	raw, hourly, err = s.PurgeMeshHeardReceivers(ctx, nil, rec)
	require.NoError(t, err)
	assert.Zero(t, raw+hourly)

	raw, hourly, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxB, heardRetiredRx}, rec.Add(time.Minute))
	require.NoError(t, err)
	assert.EqualValues(t, 3, raw, "12:00's window and two packets; 10:00's were pruned")
	assert.EqualValues(t, 2, hourly)
	after := heardHours(t, s, "", h10, h13)
	require.Len(t, after, 2)
	assert.Equal(t, 1, after["aa@12"].NetworkMessages, "what only the purged radio heard no longer counts")
	assert.Equal(t, 1, after["aa@12"].FloodMessages)
	assert.Equal(t, before["aa@10"], after["aa@10"], "a pruned hour keeps the count it had")
	// The comparison too: gone from the hour that is still raw, kept in
	// the one that is frozen.
	assert.Equal(t, [3]int{2, 1, 1}, [3]int{before["aa@12"].OthersPackets, before["aa@12"].SharedPackets, before["aa@12"].OtherReceivers})
	assert.Equal(t, [3]int{0, 0, 0}, [3]int{after["aa@12"].OthersPackets, after["aa@12"].SharedPackets, after["aa@12"].OtherReceivers})
	assert.Equal(t, 2, after["aa@10"].OthersPackets)

	// A full rollup afterwards does not bring anything back, and a second
	// purge finds nothing.
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec.Add(2*time.Minute))
	require.NoError(t, err)
	assert.Len(t, heardHours(t, s, "", h10, h13), 2)
	raw, hourly, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxB}, rec)
	require.NoError(t, err)
	assert.Zero(t, raw+hourly)
}

// A receiver is compared with what the others heard while it was listening,
// not with their whole hour, and nothing within two seconds of a stretch's
// edge is held against it.
func TestMeshHeardCompareIsWhileListening(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h12 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	h13 := h12.Add(time.Hour)
	rec := h13.Add(2 * time.Hour)
	rxC := "cc" + heardRxA[2:]
	rxD := "dd" + heardRxA[2:]
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		// A listens 12:10-12:30 in two stretches that touch (one stretch
		// of listening: the join is no edge), and 12:59:00-13:30.
		heardWin(heardRxA, "b", 1, h12.Add(10*time.Minute), h12.Add(20*time.Minute), rec, 0,
			heardPkt(0, h12.Add(15*time.Minute), "1111111111111111", 1, 5)),
		heardWin(heardRxA, "b", 2, h12.Add(20*time.Minute), h12.Add(30*time.Minute), rec, 0),
		heardWin(heardRxA, "b", 3, h12.Add(59*time.Minute), h13.Add(30*time.Minute), rec, 0,
			heardPkt(0, h12.Add(59*time.Minute+52*time.Second), "6666666666666666", 1, 5),
			heardPkt(1, h12.Add(59*time.Minute+10*time.Second), "8888888888888888", 1, 5)),
		// B listens both hours.
		heardWin(heardRxB, "b", 1, h12, h13.Add(time.Hour), rec, 0,
			heardPkt(0, h12.Add(5*time.Minute), "0000000000000000", 1, 5),              // before A listened
			heardPkt(1, h12.Add(15*time.Minute+time.Second), "1111111111111111", 1, 5), // both
			heardPkt(2, h12.Add(20*time.Minute), "2222222222222222", 1, 5),             // at the join of A's stretches: A missed it
			heardPkt(3, h12.Add(30*time.Minute-time.Second), "3333333333333333", 1, 5), // a second before A's end: not held against A
			heardPkt(4, h12.Add(30*time.Minute+time.Second), "4444444444444444", 1, 5), // a second after: A was not listening
			heardPkt(5, h12.Add(21*time.Minute), "5555555555555555", 3, 2),             // direct: never compared
			heardPkt(6, h13.Add(time.Second), "6666666666666666", 1, 5),                // A's copy fell 9 s earlier, in the hour before
			heardPkt(7, h13.Add(45*time.Minute), "7777777777777777", 1, 5),             // after A stopped
			heardPkt(8, h13.Add(10*time.Minute), "8888888888888888", 1, 5)),            // A's copy was 11 minutes earlier: another hearing
		// C listens 12:40-12:50, while A does not: no overlap with A.
		heardWin(rxC, "b", 1, h12.Add(40*time.Minute), h12.Add(50*time.Minute), rec, 0),
		// D has no listening time at all, only a packet in a stretch of no
		// length, inside A's listening.
		heardWin(rxD, "b", 1, h12.Add(12*time.Minute), h12.Add(12*time.Minute), rec, 0,
			heardPkt(0, h12.Add(12*time.Minute), "9999999999999999", 1, 5)),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)
	got := heardHours(t, s, "", h12, h13.Add(time.Hour))

	a12 := got["aa@12"]
	assert.Equal(t, 3, a12.OthersPackets, "1111, 2222 and D's 9999: not 0000, 3333, 4444 or the direct one")
	assert.Equal(t, 1, a12.SharedPackets)
	assert.Equal(t, 2, a12.OtherReceivers, "B, and D by its packet; C listened only while A did not")
	a13 := got["aa@13"]
	assert.Equal(t, 2, a13.OthersPackets, "6666 and 8888, not 7777")
	assert.Equal(t, 1, a13.SharedPackets, "6666, heard 9 s before in the hour before; 8888 eleven minutes before is another hearing")
	b12 := got["bb@12"]
	assert.Equal(t, 4, b12.OthersPackets, "A's 1111, 6666 and 8888, D's 9999")
	assert.Equal(t, 2, b12.SharedPackets, "1111, and 6666 a second into the next hour; 8888 was heard again far later")
	assert.Equal(t, 3, b12.OtherReceivers)
	c12 := got["cc@12"]
	assert.Equal(t, [3]int{0, 0, 1}, [3]int{c12.OthersPackets, c12.SharedPackets, c12.OtherReceivers}, "B listened meanwhile and heard nothing")
	// Whatever counts a packet counts its receiver: never others with
	// nobody to have heard them.
	for k, r := range got {
		if r.OthersPackets > 0 {
			assert.Positive(t, r.OtherReceivers, k)
		}
	}
}

func TestMergeSpans(t *testing.T) {
	assert.Equal(t, [][2]int64{{0, 30}, {40, 50}}, mergeSpans([][2]int64{{20, 30}, {40, 50}, {0, 10}, {10, 20}, {5, 8}}))
	m := [][2]int64{{10000, 20000}, {30000, 31000}}
	assert.True(t, spansHold(m, 12000, 2000))
	assert.False(t, spansHold(m, 11999, 2000))
	assert.False(t, spansHold(m, 18000, 2000), "the end is exclusive")
	assert.True(t, spansHold(m, 17999, 2000))
	assert.False(t, spansHold(m, 30500, 2000), "a stretch shorter than the grace holds nothing")
	assert.True(t, spansOverlap(m, [][2]int64{{0, 5}, {19999, 20001}}))
	assert.False(t, spansOverlap(m, [][2]int64{{0, 10000}, {20000, 30000}}))
}

// An answer over the row limit stops at the end of an hour, never with
// some of an hour's receivers.
func TestMeshHeardHourlyTruncatesOnAnHour(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h0 := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	// 3 receivers through 6,667 hours: 20,001 rows.
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO mesh_heard_hourly (receiver, hour, listening_seconds, updated_at)
		SELECT r, $1 + h * 3600, 3600, 0 FROM unnest(ARRAY['a','b','c']) AS r, generate_series(0, 6666) AS h`, h0.Unix())
	require.NoError(t, err)
	rows, truncated, err := s.MeshHeardHourly(ctx, "", h0, h0.Add(7000*time.Hour))
	require.NoError(t, err)
	assert.True(t, truncated)
	require.Len(t, rows, 19998, "6,666 whole hours")
	assert.Equal(t, h0.Add(6665*time.Hour), rows[len(rows)-1].Hour)
	assert.Equal(t, "c", rows[len(rows)-1].Receiver)
}

// A prune whose cutoff is past all the data (one tick with the clock far
// ahead) deletes the data, which is accepted, but may not carry the floor
// with it: the floor stops an hour past the newest raw row, and what is
// heard afterwards is counted. Uncapped, the floor stayed 33 days ahead and
// three days of listening left no hourly row.
func TestMeshHeardPruneDoesNotCarryTheFloorPastTheData(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	bad := now.Add(40 * 24 * time.Hour).Add(-7 * 24 * time.Hour)
	listen := func(t *testing.T, s *Store, from int) int {
		t.Helper()
		for d := from; d < from+3; d++ {
			at := now.Add(time.Duration(d) * 24 * time.Hour)
			_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", int64(d+10), at, at.Add(10*time.Minute), at.Add(11*time.Minute), 0,
				heardPkt(0, at.Add(time.Minute), "1111111111111111", 1, 5))})
			require.NoError(t, err)
			tick := at.Add(30 * time.Minute)
			_, err = s.RollupMeshHeard(ctx, time.Time{}, tick.Add(-7*24*time.Hour), tick)
			require.NoError(t, err)
		}
		rows, _, err := s.MeshHeardHourly(ctx, heardRxA, now.Add(time.Hour), now.Add(10*24*time.Hour))
		require.NoError(t, err)
		return len(rows)
	}

	t.Run("nothing held", func(t *testing.T) {
		s := newTestStore(t)
		packets, windows, used, err := s.PruneMeshHeard(ctx, bad)
		require.NoError(t, err)
		assert.Zero(t, packets+windows)
		assert.True(t, used.IsZero(), "nothing to delete: the prune did nothing")
		floor, err := s.MeshHeardFloor(ctx)
		require.NoError(t, err)
		assert.True(t, floor.IsZero(), "and the floor did not move")
		assert.Equal(t, 3, listen(t, s, 1))
	})

	t.Run("rows held", func(t *testing.T) {
		s := newTestStore(t)
		_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, now, now.Add(10*time.Minute), now.Add(11*time.Minute), 0,
			heardPkt(0, now.Add(time.Minute), "1111111111111111", 1, 5))})
		require.NoError(t, err)
		packets, windows, used, err := s.PruneMeshHeard(ctx, bad)
		require.NoError(t, err)
		assert.EqualValues(t, 1, packets, "the rows that tick deleted are gone")
		assert.EqualValues(t, 1, windows)
		want := time.Date(2026, 12, 10, 13, 0, 0, 0, time.UTC)
		assert.Equal(t, want, used, "capped an hour past the newest row's hour")
		floor, err := s.MeshHeardFloor(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, floor)
		assert.Equal(t, 3, listen(t, s, 1), "what is heard after the cap is counted")
	})

	// The cap changes nothing for a cutoff inside the data.
	t.Run("an ordinary cutoff", func(t *testing.T) {
		s := newTestStore(t)
		old := now.Add(-8 * 24 * time.Hour)
		_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
			heardWin(heardRxA, "b", 1, old, old.Add(10*time.Minute), old.Add(11*time.Minute), 0),
			heardWin(heardRxA, "b", 2, now, now.Add(10*time.Minute), now.Add(11*time.Minute), 0)})
		require.NoError(t, err)
		cutoff := now.Add(-7 * 24 * time.Hour)
		_, windows, used, err := s.PruneMeshHeard(ctx, cutoff)
		require.NoError(t, err)
		assert.EqualValues(t, 1, windows)
		assert.Equal(t, cutoff.Truncate(time.Hour), used)
	})
}
