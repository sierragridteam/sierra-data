package store

import (
	"context"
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

// originNamer classes hops the way the scheduler's does, from two lists.
func originNamer(sierra, other []string) MeshHeardOriginFunc {
	return func(hop string) MeshHeardOrigin {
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
// earliest copy whose first repeater can be named, whatever order the rows
// are in; and a late record that is earlier changes the class while the
// hour is still recomputed.
func TestMeshHeardOriginEarliestNamedCopy(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	s.SetMeshHeardOrigin(originNamer([]string{"51e2"}, []string{"07ab"}))
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return h.Add(time.Duration(n) * time.Second) }
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), sec(3700), 0,
			// p1: A's copy came through another's repeater at :10, B's
			// through SIERRA's at :12. The earlier one names it.
			originPkt(0, sec(10), "00000000000000a1", meshKindChannelText, 2, "07ab"),
			// p2: A's earliest copy cannot be named; B's later one can.
			originPkt(1, sec(20), "00000000000000a2", meshKindChannelText, 1, "07"),
			// p3: A heard it through a repeater first, B straight from the
			// sender later: first-hand wins whenever any copy has no hops.
			originPkt(2, sec(30), "00000000000000a3", meshKindChannelText, 2, "07ab")),
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), sec(3700), 0,
			originPkt(0, sec(12), "00000000000000a1", meshKindChannelText, 2, "51e2"),
			originPkt(1, sec(25), "00000000000000a2", meshKindChannelText, 2, "51e2"),
			originPkt(2, sec(33), "00000000000000a3", meshKindChannelText, 0, "")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)
	got, _ := originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 1, ViaOther: 1}, got.Channel)

	// A third receiver's record arrives late: it heard p1 at :08 through
	// SIERRA's repeater, before either of the others.
	late := "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(late, "b", 1, h, h.Add(time.Hour), h.Add(3*time.Hour), 0,
			originPkt(0, sec(8), "00000000000000a1", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, h.Add(150*time.Minute), time.Time{}, h.Add(4*time.Hour))
	require.NoError(t, err)
	got, _ = originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 2}, got.Channel)
}

// With no namer set (a store nothing has told about the mesh's nodes) only
// first-hand can be said; everything else is unknown, never a guess.
func TestMeshHeardOriginWithoutANamer(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(61*time.Minute), 0,
			originPkt(0, h.Add(time.Minute), "00000000000000b1", meshKindChannelText, 0, ""),
			originPkt(1, h.Add(2*time.Minute), "00000000000000b2", meshKindChannelText, 2, "51e2")),
	})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, h.Add(2*time.Hour))
	require.NoError(t, err)
	got, _ := originHour(t, s, h)
	assert.Equal(t, MeshHeardOriginCounts{FirstHand: 1, Unknown: 1}, got.Channel)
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
