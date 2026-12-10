package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// originPkt is a flood copy with the given path (hex) of hashSize bytes a
// hop; an empty path is a copy with no hops.
func originPkt(idx int, at time.Time, hash string, kind, hashSize int, path string) MeshHeardPacket {
	hops := 0
	if hashSize > 0 {
		hops = len(path) / (2 * hashSize)
	}
	return MeshHeardPacket{Idx: idx, HeardAt: at, Hash: hash, Route: meshRouteFlood, Kind: kind,
		Hops: hops, HashSize: hashSize, Path: path, SNR: 5, RSSI: -90}
}

// originNamer classes hops the way the scheduler's does, from two lists; a
// kind 9 packet's path is not hops (a TRACE), as relay credit has it.
func originNamer(sierra, other []string) *MeshHeardOriginNamer {
	return &MeshHeardOriginNamer{
		PathIsHops: func(route, kind int) bool { return kind != 9 },
		FirstHop: func(hop string) MeshHeardOrigin {
			for _, h := range sierra {
				if h == hop {
					return MeshOriginViaSierra
				}
			}
			for _, h := range other {
				if h == hop {
					return MeshOriginViaOther
				}
			}
			return MeshOriginUnknown
		},
	}
}

func originHour(t *testing.T, s *Store, hour time.Time) (MeshHeardOriginHour, bool) {
	t.Helper()
	rows, err := s.MeshHeardOrigins(context.Background(), hour, hour.Add(time.Hour))
	require.NoError(t, err)
	if len(rows) == 0 {
		return MeshHeardOriginHour{}, false
	}
	require.Len(t, rows, 1)
	return rows[0], true
}

// Each class, by kind, and the counts adding up to the hour's flood
// packets.
func TestMeshHeardOriginClasses(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, []string{"07ab"}))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	m := func(n int) time.Time { return h.Add(time.Duration(n) * time.Minute) }
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), m(61), 0,
			originPkt(0, m(1), "0000000000000001", meshKindChannelText, 0, ""),         // no hops: first-hand
			originPkt(1, m(2), "0000000000000002", meshKindChannelText, 2, "51e2aaaa"), // first repeater is SIERRA's
			originPkt(2, m(3), "0000000000000003", meshKindChannelText, 2, "07ab51e2"), // first repeater is another's, a SIERRA one later
			originPkt(3, m(4), "0000000000000004", meshKindChannelText, 1, "51"),       // a 1-byte hop is never named
			originPkt(4, m(5), "0000000000000005", meshKindChannelText, 2, "9999"),     // nobody known, or several
			originPkt(5, m(6), "0000000000000006", meshKindDirectText, 2, "51e2"),      // a flooded direct text
			originPkt(6, m(7), "0000000000000007", 4, 2, "07ab"),                       // an advert
			// A direct-routed packet is no flood: not counted here at all.
			MeshHeardPacket{Idx: 7, HeardAt: m(8), Hash: "0000000000000008", Route: 2, Kind: meshKindDirectText,
				Hops: 1, HashSize: 2, Path: "51e2"}),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)

	got, ok := originHour(t, s, h)
	require.True(t, ok)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 1, ViaOther: 1, Unknown: 2}, got.Channel)
	assert.Equal(t, MeshHeardOriginCounts{ViaSierra: 1}, got.Direct)
	assert.Equal(t, MeshHeardOriginCounts{ViaOther: 1}, got.Other)
	hours := heardHours(t, s, heardRxA, h, h.Add(time.Hour))
	assert.Equal(t, hours["aa@12"].NetworkMessages, got.Channel.Total()+got.Direct.Total()+got.Other.Total(),
		"the classes add up to the hour's flood packets")

	// The same raw rows, the same row.
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(3*time.Hour))
	require.NoError(t, err)
	again, _ := originHour(t, s, h)
	again.UpdatedAt = got.UpdatedAt
	assert.Equal(t, got, again)
}

// Among several receivers' copies: no hops anywhere wins; otherwise the
// earliest copy whose first repeater can be named; and a late record that
// is earlier changes the class while the hour is still recomputed. The
// class comes from the copies' times, not from the order they were stored
// or are read in: the same records stored in either order, and with each
// receiver's records in either order, give the same row.
func TestMeshHeardOriginEarliestNamedCopy(t *testing.T) {
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return h.Add(time.Duration(n) * time.Second) }
	late := "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"
	// p1: A's copy came through another's repeater at :10, B's through
	// SIERRA's at :15. The earlier one names it.
	// p2: A's earliest copy cannot be named; B's later one can.
	// p3: A heard it through a repeater first, B straight from the sender
	// later: first-hand wins whenever any copy has no hops.
	a := []MeshHeardPacket{
		originPkt(0, sec(10), "00000000000000a1", meshKindChannelText, 2, "07ab"),
		originPkt(1, sec(20), "00000000000000a2", meshKindChannelText, 1, "07"),
		originPkt(2, sec(30), "00000000000000a3", meshKindChannelText, 2, "07ab"),
	}
	b := []MeshHeardPacket{
		originPkt(0, sec(15), "00000000000000a1", meshKindChannelText, 2, "51e2"),
		originPkt(1, sec(25), "00000000000000a2", meshKindChannelText, 2, "51e2"),
		originPkt(2, sec(33), "00000000000000a3", meshKindChannelText, 0, ""),
	}
	// A third receiver's record, which arrives late: it heard p1 at :05
	// through SIERRA's repeater, well before either of the others.
	c := []MeshHeardPacket{originPkt(0, sec(5), "00000000000000a1", meshKindChannelText, 2, "51e2")}
	reversed := func(p []MeshHeardPacket) []MeshHeardPacket {
		out := make([]MeshHeardPacket, len(p))
		for i := range p {
			out[i] = p[len(p)-1-i]
			out[i].Idx = i
		}
		return out
	}
	win := func(rx string, received time.Time, p []MeshHeardPacket) MeshHeardWindow {
		return heardWin(rx, "b", 1, h, h.Add(time.Hour), received, 0, p...)
	}
	for name, order := range map[string][][]MeshHeardWindow{
		"A stored before B": {{win(heardRxA, sec(3700), a)}, {win(heardRxB, sec(3700), b)}},
		"B stored before A": {{win(heardRxB, sec(3700), b)}, {win(heardRxA, sec(3700), a)}},
		"in one insert, each receiver's records backwards": {{win(heardRxB, sec(3700), reversed(b)), win(heardRxA, sec(3700), reversed(a))}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newTestStore(t)
			ctx := context.Background()
			s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, []string{"07ab"}))
			for _, batch := range order {
				_, _, err := s.InsertMeshHeard(ctx, batch)
				require.NoError(t, err)
			}
			_, err := s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
			require.NoError(t, err)
			got, _ := originHour(t, s, h)
			assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 1, ViaOther: 1}, got.Channel)

			_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{win(late, h.Add(3*time.Hour), c)})
			require.NoError(t, err)
			_, err = s.RollupMeshHeard(ctx, h.Add(150*time.Minute), time.Time{}, h.Add(4*time.Hour))
			require.NoError(t, err)
			got, _ = originHour(t, s, h)
			assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 2}, got.Channel)
		})
	}
}

// Copies stamped the same millisecond: nothing orders them, so nothing may
// depend on which is read first. Naming repeaters of different classes
// they are unknown; naming two repeaters of one class they are that class;
// beside a copy with no hops they are first-hand; and one that cannot be
// named leaves the other's class alone. Stored in either order.
func TestMeshHeardOriginCopiesAtTheSameMillisecond(t *testing.T) {
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	at := func(n int) time.Time { return h.Add(time.Duration(n) * time.Minute) }
	a := heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
		originPkt(0, at(1), "00000000000000b1", meshKindChannelText, 2, "51e2"), // SIERRA's
		originPkt(1, at(2), "00000000000000b2", meshKindChannelText, 2, "51e2"), // SIERRA's
		originPkt(2, at(3), "00000000000000b3", meshKindChannelText, 2, "07ab"), // another's
		originPkt(3, at(4), "00000000000000b4", meshKindChannelText, 2, "51e2"), // SIERRA's
		originPkt(4, at(5), "00000000000000b5", meshKindChannelText, 2, "07ab")) // another's
	b := heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
		originPkt(0, at(1), "00000000000000b1", meshKindChannelText, 2, "07ab"), // another's: disagree
		originPkt(1, at(2), "00000000000000b2", meshKindChannelText, 2, "51e3"), // a second SIERRA repeater: agree
		originPkt(2, at(3), "00000000000000b3", meshKindChannelText, 0, ""),     // no hops
		originPkt(3, at(4), "00000000000000b4", meshKindChannelText, 1, "07"),   // cannot be named
		originPkt(4, at(5), "00000000000000b5", meshKindChannelText, 2, "07ac")) // a second repeater of another's: agree
	for name, order := range map[string][]MeshHeardWindow{"A first": {a, b}, "B first": {b, a}} {
		t.Run(name, func(t *testing.T) {
			s := newTestStore(t)
			ctx := context.Background()
			s.SetMeshHeardOrigin(originNamer([]string{"51e2", "51e3"}, []string{"07ab", "07ac"}))
			for _, w := range order {
				_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{w})
				require.NoError(t, err)
			}
			_, err := s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
			require.NoError(t, err)
			got, _ := originHour(t, s, h)
			assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 2, ViaOther: 1, Unknown: 1}, got.Channel)
		})
	}
}

// With no namer set the classes are not computed: the hour has its counts
// and no origin row, never a row of unknowns. The next rollup that has a
// namer computes it, though nothing new arrived for the hour; and a rollup
// that loses the namer again takes the row away with the hour's recount.
func TestMeshHeardOriginWithoutANamerIsUnwritten(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000b1", meshKindChannelText, 0, ""),
			originPkt(1, h.Add(2*time.Minute), "00000000000000b2", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	now := h.Add(2 * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	_, ok := originHour(t, s, h)
	require.False(t, ok, "not classed is no row")
	assert.Equal(t, 2, heardHours(t, s, heardRxA, h, h.Add(time.Hour))["aa@12"].NetworkMessages, "the counts do not wait for it")

	// A tick later the nodes can be read. Nothing arrived since.
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	n, err := s.RollupMeshHeard(ctx, now, time.Time{}, now.Add(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 1, n, "the hour with no origin is redone")
	got, ok := originHour(t, s, h)
	require.True(t, ok)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 1}, got.Channel)
	n, err = s.RollupMeshHeard(ctx, now.Add(time.Hour), time.Time{}, now.Add(2*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 0, n, "and then left alone")

	// The namer is lost and a late record recounts the hour: the row is
	// left as it was, and no longer adds up to the hour's count, which is
	// how a reader knows not to use it.
	s.SetMeshHeardOrigin(nil)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), now.Add(2*time.Hour), 0,
			originPkt(0, h.Add(3*time.Minute), "00000000000000b3", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, now.Add(2*time.Hour), time.Time{}, now.Add(3*time.Hour))
	require.NoError(t, err)
	stale, ok := originHour(t, s, h)
	require.True(t, ok)
	assert.Equal(t, 2, stale.Channel.Total())
	assert.Equal(t, 3, heardHours(t, s, heardRxA, h, h.Add(time.Hour))["aa@12"].NetworkMessages)

	// With a namer again the stale hour is found and redone, though
	// nothing new arrived for it.
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	n, err = s.RollupMeshHeard(ctx, now.Add(3*time.Hour), time.Time{}, now.Add(4*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	got, _ = originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 2}, got.Channel)
}

// A forget purge that runs with no namer set (the nodes could not be read
// that tick) must not cost the hour at the prune floor its classes for
// good: that hour's counts are frozen, so a rollup never recomputes it
// whole. The purge leaves the row, and the next rollup with a namer redoes
// the classes of the floor hour alone, from the raw rows it still has.
func TestMeshHeardOriginPurgeWithoutANamerAtTheFloor(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	f := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC) // will be the floor hour
	var wins []MeshHeardWindow
	for i, rx := range []string{heardRxA, heardRxB} {
		for d := -1; d <= 3; d++ {
			hh := f.Add(time.Duration(d) * time.Hour)
			wins = append(wins, heardWin(rx, "b", int64(d+10), hh, hh.Add(time.Hour), hh.Add(61*time.Minute), 0,
				// One packet both heard, and one each heard alone.
				originPkt(0, hh.Add(time.Duration(i+1)*time.Minute), fmt.Sprintf("00000000000000a%d", d+1), meshKindChannelText, 2, "51e2"),
				originPkt(1, hh.Add(10*time.Minute), fmt.Sprintf("0000000000000%db%d", i, d+1), meshKindChannelText, 0, "")))
		}
	}
	_, _, err := s.InsertMeshHeard(ctx, wins)
	require.NoError(t, err)
	now := f.Add(6 * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	_, _, _, err = s.PruneMeshHeard(ctx, f)
	require.NoError(t, err)
	before, ok := originHour(t, s, f)
	require.True(t, ok)
	require.Equal(t, MeshHeardOriginCounts{FirstHand: 2, ViaSierra: 1}, before.Channel)

	s.SetMeshHeardOrigin(nil)
	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxB}, now.Add(time.Hour))
	require.NoError(t, err)
	for d := 0; d <= 3; d++ {
		hh := f.Add(time.Duration(d) * time.Hour)
		left, ok := originHour(t, s, hh)
		require.True(t, ok, "the purge removes no origin row it cannot rewrite: %s", hh)
		assert.Equal(t, 3, left.Channel.Total(), "as it was")
		assert.Equal(t, 2, heardHours(t, s, heardRxA, hh, hh.Add(time.Hour))["aa@"+hh.Format("15")].NetworkMessages, "the count is redone: %s", hh)
	}

	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	_, err = s.RollupMeshHeard(ctx, now.Add(time.Hour), time.Time{}, now.Add(2*time.Hour))
	require.NoError(t, err)
	for d := 0; d <= 3; d++ {
		hh := f.Add(time.Duration(d) * time.Hour)
		got, ok := originHour(t, s, hh)
		require.True(t, ok, "hour %s", hh)
		assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 1}, got.Channel, "without the forgotten radio's own packet: %s", hh)
	}
	below, ok := originHour(t, s, f.Add(-time.Hour))
	require.True(t, ok)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 2, ViaSierra: 1}, below.Channel, "below the floor nothing is redone")
}

// What a purge that failed midway leaves is found and put right by the
// next rollup: an origin row whose hour has no hourly row any more is
// recomputed from the raw rows, or removed when none are left; and with
// the namer set the purge itself rewrites the floor hour with the delete.
func TestMeshHeardOriginOrphanRowsAreRepaired(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000a0", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	now := h.Add(3 * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	// The state a purge leaves when its delete committed and its recompute
	// did not: the only receiver's rows gone, the hour's origin row there.
	for _, q := range []string{`DELETE FROM mesh_heard`, `DELETE FROM mesh_heard_windows`, `DELETE FROM mesh_heard_hourly`} {
		_, err = s.db.ExecContext(ctx, q)
		require.NoError(t, err)
	}
	_, ok := originHour(t, s, h)
	require.True(t, ok)
	_, err = s.RollupMeshHeard(ctx, now, time.Time{}, now.Add(time.Hour))
	require.NoError(t, err)
	_, ok = originHour(t, s, h)
	assert.False(t, ok, "an origin row for an hour nobody has a row in is removed")
}

// Two receivers' copies that name repeaters of different classes within
// the clocks' tolerance (2 s) cannot be put in order: unknown. Copies that
// agree, or a later one outside the tolerance, do not unsettle the class.
func TestMeshHeardOriginDisagreeingCopiesAreUnknown(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2", "51e3"}, []string{"07ab"}))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	ms := func(n int) time.Time { return h.Add(time.Duration(n) * time.Millisecond) }
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, ms(10000), "00000000000000c1", meshKindChannelText, 2, "51e2"), // SIERRA's at 10.0 s
			originPkt(1, ms(20000), "00000000000000c2", meshKindChannelText, 2, "51e2"), // SIERRA's at 20.0 s
			originPkt(2, ms(30000), "00000000000000c3", meshKindChannelText, 2, "51e2"), // SIERRA's at 30.0 s
			originPkt(3, ms(40000), "00000000000000c4", meshKindChannelText, 2, "51e2")),
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, ms(12000), "00000000000000c1", meshKindChannelText, 2, "07ab"), // another's 2.0 s later: disagree
			originPkt(1, ms(22001), "00000000000000c2", meshKindChannelText, 2, "07ab"), // another's 2.001 s later: too late to matter
			originPkt(2, ms(31000), "00000000000000c3", meshKindChannelText, 2, "51e3"), // a second SIERRA repeater: agree
			originPkt(3, ms(41000), "00000000000000c4", meshKindChannelText, 1, "07")),  // cannot be named: says nothing
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)
	got, _ := originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{ViaSierra: 3, Unknown: 1}, got.Channel)
}

// A packet heard on both sides of an hour's edge is one packet: counted in
// both hours, as network_messages counts it, with the same class in each.
// A resend of the hash more than a minute later is another packet, and an
// hour counts a hash once, by the first packet it has of it.
func TestMeshHeardOriginAcrossAnHourEdge(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer(nil, []string{"07ab"}))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	next := h.Add(time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(2*time.Hour), h.Add(121*time.Minute), 0,
			// e1: first-hand a tenth of a second before the hour, repeated a tenth after.
			originPkt(0, next.Add(-100*time.Millisecond), "00000000000000e1", meshKindChannelText, 0, ""),
			originPkt(1, next.Add(100*time.Millisecond), "00000000000000e1", meshKindChannelText, 2, "07ab"),
			// e2: first-hand at 12:10, the same hash again through a repeater at 12:20 and 13:20.
			originPkt(2, h.Add(10*time.Minute), "00000000000000e2", meshKindChannelText, 0, ""),
			originPkt(3, h.Add(20*time.Minute), "00000000000000e2", meshKindChannelText, 2, "07ab"),
			originPkt(4, next.Add(20*time.Minute), "00000000000000e2", meshKindChannelText, 2, "07ab")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(3*time.Hour))
	require.NoError(t, err)
	a, _ := originHour(t, s, h)
	b, _ := originHour(t, s, next)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 2}, a.Channel, "e1 and the first e2")
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaOther: 1}, b.Channel, "e1 as in the hour before; the 13:20 e2 is its own packet")
	hours := heardHours(t, s, heardRxA, h, h.Add(2*time.Hour))
	assert.Equal(t, 2, hours["aa@12"].NetworkMessages)
	assert.Equal(t, 2, hours["aa@13"].NetworkMessages, "the count has e1 in both hours too")
}

// A TRACE's path holds SNR samples, not repeaters: it is counted and never
// classed by them, with or without samples.
func TestMeshHeardOriginTraceIsNeverClassed(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000f1", 9, 2, "51e2"),
			originPkt(1, h.Add(2*time.Minute), "00000000000000f2", 9, 0, ""),
			originPkt(2, h.Add(3*time.Minute), "00000000000000f3", 4, 2, "51e2")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)
	got, _ := originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{ViaSierra: 1, Unknown: 2}, got.Other)
}

// SIERRA's radio checks are left out of the network's counts and of the
// classes, alike; a receiver's own counts keep them.
func TestMeshHeardNetworkCountsLeaveOutRadioChecks(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	const check = "00000000000000c9"
	_, err := s.InsertMeshChecks(ctx, []MeshCheck{{ID: "0000000000000001", Sender: heardRxB, Hash: check,
		SentAt: h.Add(5 * time.Minute), Channel: "#sierra-test", ReceivedAt: h.Add(6 * time.Minute)}})
	require.NoError(t, err)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(5*time.Minute+time.Second), check, meshKindChannelText, 2, "51e2"),
			originPkt(1, h.Add(10*time.Minute), "00000000000000a0", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)
	row := heardHours(t, s, heardRxA, h, h.Add(time.Hour))["aa@12"]
	assert.Equal(t, 1, row.NetworkMessages)
	assert.Equal(t, 1, row.NetworkChannelMessages)
	assert.Equal(t, 2, row.FloodMessages, "the radio did hear both")
	got, _ := originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{ViaSierra: 1}, got.Channel)
	assert.Equal(t, row.NetworkMessages, got.Channel.Total()+got.Direct.Total()+got.Other.Total())
}

// A forgotten radio's copies leave the classes while the hour is raw: what
// only it heard is gone, and a class only its copy gave falls back to what
// the others' copies say. An hour left with no flood packet keeps no row.
func TestMeshHeardOriginForgetsARadio(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, []string{"07ab"}))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	next := h.Add(time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, next, next.Add(time.Minute), 0,
			originPkt(0, h.Add(2*time.Minute), "00000000000000c1", meshKindChannelText, 2, "07ab")),
		heardWin(heardRxB, "b", 1, h, next.Add(time.Hour), next.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000c1", meshKindChannelText, 0, ""), // B alone heard it first-hand
			originPkt(1, h.Add(3*time.Minute), "00000000000000c2", meshKindChannelText, 2, "51e2"),
			originPkt(2, next.Add(time.Minute), "00000000000000c3", meshKindChannelText, 2, "51e2")), // the next hour: B only
	})
	require.NoError(t, err)
	now := h.Add(3 * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	got, _ := originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 1}, got.Channel)
	_, ok := originHour(t, s, next)
	require.True(t, ok)

	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxB}, now)
	require.NoError(t, err)
	got, _ = originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{ViaOther: 1}, got.Channel)
	_, ok = originHour(t, s, next)
	assert.False(t, ok, "nothing is left of the hour only the forgotten radio heard")
}

// Forgetting a radio below the prune floor removes what names it (its
// hourly row) and leaves the hour's origin row: network-wide counts that
// name nobody, which nothing left on record could take its part out of.
// The same goes for network_messages on the other receivers' rows.
func TestMeshHeardOriginForgetBelowTheFloorKeepsNetworkCounts(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000d1", meshKindDirectText, 0, "")),
		heardWin(heardRxA, "b", 2, h.Add(48*time.Hour), h.Add(49*time.Hour), h.Add(49*time.Hour), 0,
			originPkt(0, h.Add(48*time.Hour+time.Minute), "00000000000000d2", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	now := h.Add(50 * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	_, _, _, err = s.PruneMeshHeard(ctx, h.Add(24*time.Hour))
	require.NoError(t, err)
	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxB}, now)
	require.NoError(t, err)
	assert.Empty(t, heardHours(t, s, "", h, h.Add(time.Hour)), "no row names the radio")
	got, ok := originHour(t, s, h)
	require.True(t, ok, "the frozen hour's network-wide classes stay")
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1}, got.Direct)
}

// A purge over more hours than one transaction recomputes (a radio with
// days of rows) redoes every one of them.
func TestMeshHeardPurgeRecomputesInChunks(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	const hours = 2*heardRollupChunk + 5
	var w []MeshHeardWindow
	for i := 0; i < hours; i++ {
		at := h.Add(time.Duration(i) * time.Hour)
		w = append(w,
			heardWin(heardRxA, "b", int64(i+1), at, at.Add(time.Hour), at.Add(time.Hour), 0,
				originPkt(0, at.Add(time.Minute), fmt.Sprintf("a%015x", i), meshKindChannelText, 2, "51e2")),
			heardWin(heardRxB, "b", int64(i+1), at, at.Add(time.Hour), at.Add(time.Hour), 0,
				originPkt(0, at.Add(2*time.Minute), fmt.Sprintf("b%015x", i), meshKindChannelText, 0, "")))
	}
	_, _, err := s.InsertMeshHeard(ctx, w)
	require.NoError(t, err)
	now := h.Add((hours + 1) * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxB}, now)
	require.NoError(t, err)
	rows, _, err := s.MeshHeardHourly(ctx, "", h, now)
	require.NoError(t, err)
	require.Len(t, rows, hours)
	for _, r := range rows {
		assert.Equal(t, 1, r.NetworkMessages, "hour %s", r.Hour)
	}
	origins, err := s.MeshHeardOrigins(ctx, h, now)
	require.NoError(t, err)
	require.Len(t, origins, hours)
	for _, o := range origins {
		assert.Equal(t, MeshHeardOriginCounts{ViaSierra: 1}, o.Channel, "hour %s", o.Hour)
	}
}

// The hours and their classes come from one snapshot.
func TestMeshHeardHourlyWithOrigins(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	held, err := s.MeshHeardHasRaw(ctx)
	require.NoError(t, err)
	assert.False(t, held)
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000a0", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	held, err = s.MeshHeardHasRaw(ctx)
	require.NoError(t, err)
	assert.True(t, held)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)
	rows, origins, truncated, err := s.MeshHeardHourlyWithOrigins(ctx, "", h, h.Add(time.Hour))
	require.NoError(t, err)
	require.False(t, truncated)
	require.Len(t, rows, 1)
	require.Len(t, origins, 1)
	assert.Equal(t, rows[0].NetworkMessages, origins[0].Channel.Total())
}

// An hour the prune has reached keeps the classes it had: they are not
// recomputed from raw rows that are gone, nor with a namer that has since
// learned or lost a node.
func TestMeshHeardOriginIsFrozenBelowTheFloor(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, nil))
	h := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000d1", meshKindChannelText, 2, "51e2")),
		heardWin(heardRxA, "b", 2, h.Add(48*time.Hour), h.Add(49*time.Hour), h.Add(49*time.Hour), 0,
			originPkt(0, h.Add(48*time.Hour+time.Minute), "00000000000000d2", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	now := h.Add(50 * time.Hour)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	_, _, _, err = s.PruneMeshHeard(ctx, h.Add(24*time.Hour))
	require.NoError(t, err)

	s.SetMeshHeardOrigin(originNamer(nil, []string{"51e2"})) // the node is no longer SIERRA's
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now.Add(time.Hour))
	require.NoError(t, err)
	old, ok := originHour(t, s, h)
	require.True(t, ok, "the prune deletes no origin row")
	assert.Equal(t, MeshHeardOriginCounts{ViaSierra: 1}, old.Channel, "as it was computed")
	fresh, _ := originHour(t, s, h.Add(48*time.Hour))
	assert.Equal(t, MeshHeardOriginCounts{ViaOther: 1}, fresh.Channel, "an hour still raw follows the namer")
}

func TestHeardFirstHop(t *testing.T) {
	for _, c := range []struct {
		hops, size int
		path, want string
	}{
		{2, 2, "51E2aaaa", "51e2"},
		{1, 1, "ab", "ab"},
		{1, 3, "a1b2c3", "a1b2c3"},
		{0, 0, "", ""},
		{1, 2, "51", ""},   // shorter than it says
		{1, 0, "51e2", ""}, // no hash size
		{1, 4, "51e2aaaa", ""},
	} {
		assert.Equal(t, c.want, heardFirstHop(c.hops, c.size, c.path), "%+v", c)
	}
}
