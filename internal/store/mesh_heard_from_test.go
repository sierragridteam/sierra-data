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
		// Not counted: this radio's record of a check it sent itself.
		pk(13, 70, "00000000000000cc", 5, 1, 1, 2, "e11a", 9, -80),
		// p7: two copies in one millisecond. The first is the one with
		// the fewest hops, whatever order they were stored in.
		pk(14, 80, "000000000000000b", 5, 1, 2, 2, "aaaa1111", 3, -90),
		pk(15, 80, "000000000000000b", 5, 1, 1, 2, "2222", 3, -90),
	}
	b := []MeshHeardPacket{pk(0, 11, "0000000000000001", 5, 1, 1, 2, "cb0c", 6, -88),
		pk(1, 71, "00000000000000cc", 5, 1, 1, 2, "e11a", 6, -88)} // A's check, as B received it: counted
	_, err := s.InsertMeshChecks(ctx, []MeshCheck{{ID: "c1", Sender: heardRxA, SentAt: h.Add(69 * time.Second), Hash: "00000000000000cc", Channel: "#t", ReceivedAt: h}})
	require.NoError(t, err)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(3*time.Hour), h.Add(3*time.Hour), 0, a...),
		heardWin(heardRxB, "b", 1, h, h.Add(3*time.Hour), h.Add(3*time.Hour), 0, b...),
	})
	require.NoError(t, err)

	got, err := s.meshHeardFromRows(ctx, []string{heardRxA, heardRxB, "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"}, h, h.Add(time.Hour), 50)
	require.NoError(t, err)
	require.Len(t, got, 2, "a radio with nothing counted is absent")
	ra := got[0]
	require.Equal(t, heardRxA, ra.Receiver)
	assert.Equal(t, 7, ra.Packets)
	assert.Equal(t, 11, ra.Copies)
	assert.Equal(t, 7, ra.Rows)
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
		{"2222", 1, 1, 3, -90},    // p7's first copy: the one with fewer hops
		{"a2d6ff", 1, 1, 0, -101}, // the LAST hop, of its own size; ties by prefix, as bytes
		{"e1", 1, 1, 1, -100},
		{"1111", 0, 1, 3, -90}, // p7's other copy: a copy, no packet
	}, rows)
	assert.Equal(t, ra.Packets, sum, "each packet under the transmitter of its first copy, once")
	assert.True(t, ra.Hops[1].LastHeardAt.Equal(h.Add(31*time.Second)))
	assert.Equal(t, 2, got[1].Packets, "p1, and A's check")
	assert.Equal(t, []string{"cb0c", "e11a"}, []string{got[1].Hops[0].Prefix, got[1].Hops[1].Prefix})

	// The top rows only; the totals still count everything.
	got, err = s.meshHeardFromRows(ctx, []string{heardRxA}, h, h.Add(time.Hour), 2)
	require.NoError(t, err)
	require.Len(t, got[0].Hops, 2)
	assert.Equal(t, 7, got[0].Rows)
	assert.Equal(t, 7, got[0].Packets)
	assert.Equal(t, 11, got[0].Copies)

	// The window is [from, to).
	got, err = s.meshHeardFromRows(ctx, []string{heardRxA}, h.Add(20*time.Second), h.Add(31*time.Second), 50)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, 2, got[0].Packets)
	assert.Equal(t, 2, got[0].Copies)
	got, err = s.meshHeardFromRows(ctx, nil, h, h.Add(time.Hour), 50)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// A window with more rows than one call reads is cut at a whole hour, from
// the old end; the newest hour is always read. Hours the rollup has passed
// are counted by the hourly figures; the rest from the raw rows, also when
// there is no hourly figure at all (found in review: a rollup that was
// behind let the whole seven days through).
func TestMeshHeardFromWindow(t *testing.T) {
	h := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	old := MeshHeardFromRowBudget
	t.Cleanup(func() { MeshHeardFromRowBudget = old })
	rx := []string{heardRxA}
	from, to := h, h.Add(5*time.Hour)
	type want struct {
		budget int
		from   time.Time
	}
	for name, c := range map[string]struct {
		rolled time.Time // zero: never rolled up
		wants  []want
	}{
		"every hour rolled up": {h.Add(6 * time.Hour), []want{{1000, from}, {50, from}, {49, h.Add(time.Hour)}, {25, h.Add(3 * time.Hour)}, {10, h.Add(4 * time.Hour)}, {1, h.Add(4 * time.Hour)}, {0, h.Add(4 * time.Hour)}}},
		// Counted from the raw rows: the newest hour, then twice as far
		// back each time, so a cut is coarser than by the hour.
		"no hourly row at all": {time.Time{}, []want{{1000, from}, {50, from}, {49, h.Add(time.Hour)}, {39, h.Add(3 * time.Hour)}, {25, h.Add(3 * time.Hour)}, {19, h.Add(4 * time.Hour)}, {1, h.Add(4 * time.Hour)}}},
		// The last two hours from the raw rows (20), the three before by
		// the hourly figures.
		"rolled up to two hours ago": {h.Add(3*time.Hour + 5*time.Minute), []want{{1000, from}, {50, from}, {49, h.Add(time.Hour)}, {35, h.Add(2 * time.Hour)}, {20, h.Add(3 * time.Hour)}, {19, h.Add(4 * time.Hour)}}},
	} {
		s := newTestStore(t)
		ctx := context.Background()
		var wins []MeshHeardWindow
		for hour := 0; hour < 5; hour++ {
			var ps []MeshHeardPacket
			for i := 0; i < 10; i++ {
				ps = append(ps, originPkt(i, h.Add(time.Duration(hour)*time.Hour+time.Duration(i)*time.Minute), fmt.Sprintf("%08x%08x", hour, i), meshKindChannelText, 0, ""))
			}
			wins = append(wins, heardWin(heardRxA, "b", int64(hour+1), h.Add(time.Duration(hour)*time.Hour), h.Add(time.Duration(hour+1)*time.Hour), h.Add(time.Hour), 0, ps...))
		}
		_, _, err := s.InsertMeshHeard(ctx, wins)
		require.NoError(t, err)
		if !c.rolled.IsZero() {
			_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, c.rolled)
			require.NoError(t, err)
		}
		for _, w := range c.wants {
			MeshHeardFromRowBudget = w.budget
			got, short, err := s.meshHeardFromWindow(ctx, rx, from, to)
			require.NoError(t, err)
			assert.True(t, got.Equal(w.from), "%s, budget %d: from %s", name, w.budget, got)
			assert.Equal(t, !w.from.Equal(from), short, "%s, budget %d", name, w.budget)
			// And through the one entry there is.
			res, err := s.MeshHeardFrom(ctx, rx, from, to, 50)
			require.NoError(t, err)
			assert.True(t, res.From.Equal(w.from) && res.Shortened == short, "%s, budget %d", name, w.budget)
			require.Len(t, res.Radios, 1)
			assert.Equal(t, int(to.Sub(w.from).Hours())*10, res.Radios[0].Copies, "%s, budget %d: the rows of the hours kept", name, w.budget)
		}
		MeshHeardFromRowBudget = 1
		got, short, err := s.meshHeardFromWindow(ctx, []string{heardRxB}, from, to)
		require.NoError(t, err)
		assert.True(t, got.Equal(from) && !short, "%s: another radio's rows do not count", name)
	}
}

// At most MeshHeardFromSlots summaries run at once; one that gets no slot
// within the wait is refused without touching the database, and a freed
// slot is taken again.
func TestMeshHeardFromSlots(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0,
		originPkt(0, h.Add(time.Minute), "0000000000000001", meshKindChannelText, 0, ""))})
	require.NoError(t, err)
	oldSlots, oldWait := MeshHeardFromSlots, MeshHeardFromSlotWait
	MeshHeardFromSlots, MeshHeardFromSlotWait = 2, 50*time.Millisecond
	t.Cleanup(func() { MeshHeardFromSlots, MeshHeardFromSlotWait = oldSlots, oldWait })
	one, err := meshHeardFromSlot(ctx)
	require.NoError(t, err)
	two, err := meshHeardFromSlot(ctx)
	require.NoError(t, err)
	t0 := time.Now()
	_, err = s.MeshHeardFrom(ctx, []string{heardRxA}, h, h.Add(time.Hour), 50)
	assert.ErrorIs(t, err, ErrMeshHeardFromBusy)
	assert.Less(t, time.Since(t0), 2*time.Second)
	one()
	res, err := s.MeshHeardFrom(ctx, []string{heardRxA}, h, h.Add(time.Hour), 50)
	require.NoError(t, err)
	assert.Len(t, res.Radios, 1)
	// A caller that gives up while waiting gets its own error.
	three, err := meshHeardFromSlot(ctx)
	require.NoError(t, err)
	cctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	MeshHeardFromSlotWait = time.Minute
	_, err = s.MeshHeardFrom(cctx, []string{heardRxA}, h, h.Add(time.Hour), 50)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	two()
	three()
	assert.Zero(t, len(meshHeardFromSem))
}
