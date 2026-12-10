package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMeshHeardFrom(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	pk := func(idx int, sec int, hash string, kind, route, hops, size int, path string, snr float64, rssi int) MeshHeardPacket {
		return MeshHeardPacket{Idx: idx, HeardAt: h.Add(time.Duration(sec) * time.Second), Hash: hash, Kind: kind, Route: route,
			Hops: hops, HashSize: size, Path: path, SNR: snr, RSSI: rssi}
	}
	a := []MeshHeardPacket{
		// p1: first by e11a, then by cb0c, then e11a again.
		pk(0, 10, "0000000000000001", 5, 1, 2, 2, "aaaaE11A", 12, -70),
		pk(1, 12, "0000000000000001", 5, 1, 3, 2, "aaaae11acb0c", 4, -95),
		pk(2, 14, "0000000000000001", 5, 1, 4, 2, "aaaae11acb0ce11a", 10, -72),
		// p2: by cb0c only.
		pk(3, 20, "0000000000000002", 4, 0, 1, 2, "cb0c", 2, -99),
		// p3: first from its sender, then by e11a.
		pk(4, 30, "0000000000000003", 5, 1, 0, 0, "", -3, -110),
		pk(5, 31, "0000000000000003", 5, 1, 1, 2, "e11a", 14, -68),
		// p4: a zero-hop advert, routed direct: from its sender.
		pk(6, 40, "0000000000000004", 4, 2, 0, 0, "", -5, -112),
		// p5: a 1-byte hop; p6: a 3-byte one.
		pk(7, 50, "0000000000000005", 6, 1, 2, 1, "11e1", 1, -100),
		pk(8, 51, "0000000000000006", 5, 1, 1, 3, "a2d6ff", 0, -101),
		// Not counted: a direct text; a direct-routed copy with a path left
		// to travel; a path shorter than its hops say; outside the window.
		pk(9, 60, "0000000000000007", 2, 1, 1, 2, "e11a", 9, -80),
		pk(10, 61, "0000000000000008", 5, 2, 1, 2, "e11a", 9, -80),
		pk(11, 62, "0000000000000009", 5, 1, 3, 2, "e11a", 9, -80),
		pk(12, 7200, "000000000000000a", 5, 1, 1, 2, "e11a", 9, -80),
	}
	b := []MeshHeardPacket{pk(0, 11, "0000000000000001", 5, 1, 1, 2, "cb0c", 6, -88)}
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(3*time.Hour), h.Add(3*time.Hour), 0, a...),
		heardWin(heardRxB, "b", 1, h, h.Add(3*time.Hour), h.Add(3*time.Hour), 0, b...),
	})
	require.NoError(t, err)

	got, err := s.MeshHeardFrom(ctx, []string{heardRxA, heardRxB, "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"}, h, h.Add(time.Hour), 50)
	require.NoError(t, err)
	require.Len(t, got, 2, "a radio with nothing counted is absent")
	ra := got[0]
	require.Equal(t, heardRxA, ra.Receiver)
	assert.Equal(t, 6, ra.Packets)
	assert.Equal(t, 9, ra.Copies)
	assert.Equal(t, 5, ra.Transmitters)
	type row struct {
		prefix          string
		packets, copies int
		snr, rssi       float64
	}
	var rows []row
	sum := 0
	for _, x := range ra.Hops {
		rows = append(rows, row{x.Prefix, x.Packets, x.Copies, x.SNRMedian, x.RSSIMedian})
		sum += x.Packets
	}
	assert.Equal(t, []row{
		{"", 2, 2, -4, -111},      // p3 and p4 first came from their senders
		{"e11a", 1, 3, 12, -70},   // p1 first; its repeat and p3's later copy are copies only
		{"cb0c", 1, 2, 3, -97},    // p2 first; one more copy of p1
		{"a2d6ff", 1, 1, 0, -101}, // the LAST hop, of its own size; ties by prefix
		{"e1", 1, 1, 1, -100},
	}, rows)
	assert.Equal(t, ra.Packets, sum, "each packet under the transmitter of its first copy, once")
	assert.True(t, ra.Hops[1].LastHeardAt.Equal(h.Add(31*time.Second)))
	assert.Equal(t, 1, got[1].Packets)
	assert.Equal(t, "cb0c", got[1].Hops[0].Prefix)

	// The top rows only; the totals still count everything.
	got, err = s.MeshHeardFrom(ctx, []string{heardRxA}, h, h.Add(time.Hour), 2)
	require.NoError(t, err)
	require.Len(t, got[0].Hops, 2)
	assert.Equal(t, 5, got[0].Transmitters)
	assert.Equal(t, 6, got[0].Packets)
	assert.Equal(t, 9, got[0].Copies)

	// The window is [from, to).
	got, err = s.MeshHeardFrom(ctx, []string{heardRxA}, h.Add(20*time.Second), h.Add(31*time.Second), 50)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, 2, got[0].Packets)
	assert.Equal(t, 2, got[0].Copies)
	got, err = s.MeshHeardFrom(ctx, nil, h, h.Add(time.Hour), 50)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// A window with more rows than one call reads is cut at a whole hour, from
// the old end, by the hourly counts; the newest hour is always read.
func TestMeshHeardFromWindow(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	var wins []MeshHeardWindow
	for hour := 0; hour < 5; hour++ {
		var ps []MeshHeardPacket
		for i := 0; i < 10; i++ {
			ps = append(ps, originPkt(i, h.Add(time.Duration(hour)*time.Hour+time.Duration(i)*time.Minute), fmt.Sprintf("%08x%08x", hour, i), meshKindChannelText, 0, ""))
		}
		wins = append(wins, heardWin(heardRxA, "b", int64(hour+1), h.Add(time.Duration(hour)*time.Hour), h.Add(time.Duration(hour+1)*time.Hour), h.Add(6*time.Hour), 0, ps...))
	}
	_, _, err := s.InsertMeshHeard(ctx, wins)
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(6*time.Hour))
	require.NoError(t, err)
	old := MeshHeardFromRowBudget
	t.Cleanup(func() { MeshHeardFromRowBudget = old })
	rx := []string{heardRxA}
	from, to := h.Add(30*time.Minute), h.Add(5*time.Hour)
	for _, c := range []struct {
		budget int
		want   time.Time
		short  bool
	}{{1000, from, false}, {50, from, false}, {49, h.Add(time.Hour), true}, {25, h.Add(3 * time.Hour), true}, {10, h.Add(4 * time.Hour), true}, {1, h.Add(4 * time.Hour), true}} {
		MeshHeardFromRowBudget = c.budget
		got, short, err := s.MeshHeardFromWindow(ctx, rx, from, to)
		require.NoError(t, err)
		assert.True(t, got.Equal(c.want), "budget %d: %s", c.budget, got)
		assert.Equal(t, c.short, short, "budget %d", c.budget)
	}
	MeshHeardFromRowBudget = 1
	got, short, err := s.MeshHeardFromWindow(ctx, []string{heardRxB}, from, to)
	require.NoError(t, err)
	assert.True(t, got.Equal(from) && !short, "another radio's rows do not count")
}
