package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pktPages reads a whole list page by page and returns the packets as
// "hash@firstMs xCopies", with how many pages it took.
func pktPages(t *testing.T, s *Store, q MeshPacketQuery) (all []string, pages int) {
	t.Helper()
	for {
		page, err := s.MeshPackets(context.Background(), q)
		require.NoError(t, err)
		pages++
		for _, p := range page.Packets {
			all = append(all, fmt.Sprintf("%s@%d x%d", p.Hash, p.FirstHeardAt().UnixMilli(), len(p.Copies)))
		}
		if !page.More {
			return all, pages
		}
		require.NotZero(t, page.NextMs)
		require.Less(t, pages, 500, "the list does not end")
		q.BeforeMs, q.BeforeHash = page.NextMs, page.NextHash
	}
}

func pktSet(t *testing.T, chunk, scan int) {
	t.Helper()
	oldChunk, oldScan := meshPacketChunk, MeshPacketScanLimit
	meshPacketChunk, MeshPacketScanLimit = chunk, scan
	t.Cleanup(func() { meshPacketChunk, MeshPacketScanLimit = oldChunk, oldScan })
}

// However the walk is cut (small chunks, a small page, the scan limit),
// following nextBefore gives every packet once, in order, whole: copies on
// both sides of a chunk's edge, records sharing a millisecond at an edge,
// and packets first heard in the same millisecond at a page's edge.
func TestMeshPacketsPagingIsLossless(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var a, b []MeshHeardPacket
	for i := 0; i < 40; i++ {
		// Pairs of packets first heard in the same millisecond.
		at := h.Add(time.Duration(i/2) * 40 * time.Second)
		hash := fmt.Sprintf("%016x", 0xa000+i)
		a = append(a, originPkt(i, at, hash, meshKindChannelText, 2, "51e2"))
		b = append(b, originPkt(i, at.Add(30*time.Second), hash, meshKindChannelText, 2, "51e2"))
	}
	// A direct text in the middle is never part of any page.
	a = append(a, originPkt(99, h.Add(5*time.Minute), "00000000000000dd", meshKindDirectText, 2, "51e2"))
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, a...),
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, b...),
	})
	require.NoError(t, err)
	both := []string{heardRxA, heardRxB}
	q := MeshPacketQuery{From: h, To: h.Add(time.Hour), Receivers: both, Limit: 500}
	whole, pages := pktPages(t, s, q)
	require.Len(t, whole, 40)
	assert.Equal(t, 1, pages)
	for i, p := range whole {
		assert.Contains(t, p, " x2", "both copies")
		if i > 0 {
			assert.NotEqual(t, whole[i-1], p)
		}
	}
	assert.Less(t, whole[0][:16], whole[1][:16], "the same millisecond: by hash")
	for _, c := range []struct{ chunk, scan, limit int }{{3, 60000, 500}, {7, 60000, 1}, {16, 60000, 3}, {500, 60000, 7}, {5, 30, 500}, {3, 1, 2}} {
		pktSet(t, c.chunk, c.scan)
		q.Limit = c.limit
		got, pages := pktPages(t, s, q)
		assert.Equal(t, whole, got, "%+v", c)
		if c.limit < 40 || c.scan < 1000 {
			assert.Greater(t, pages, 1, "%+v", c)
		}
	}
	pktSet(t, 5, 30)
	q.Limit = 500
	page, err := s.MeshPackets(ctx, q)
	require.NoError(t, err)
	assert.True(t, page.ScanLimited, "a page cut by the scan limit says so")
	assert.True(t, page.More)

	pktSet(t, 500, 60000)
	// A window that ends between a packet's copies still has both; one
	// that starts between them does not list the packet.
	mid, _ := pktPages(t, s, MeshPacketQuery{From: h.Add(10 * time.Second), To: h.Add(50 * time.Second), Receivers: both, Limit: 500})
	assert.Equal(t, []string{whole[36], whole[37]}, mid)
	// A direct kind asked for by number reads nothing, and its hash is
	// not found.
	only, err := s.MeshPackets(ctx, MeshPacketQuery{From: h, To: h.Add(time.Hour), Kinds: []int{meshKindDirectText}, Receivers: both, Limit: 10})
	require.NoError(t, err)
	assert.Empty(t, only.Packets)
	_, err = s.MeshPacketByHash(ctx, "00000000000000dd", time.Time{}, both)
	assert.ErrorIs(t, err, ErrNotFound)
	// A radio not asked for is not read.
	one, _ := pktPages(t, s, MeshPacketQuery{From: h, To: h.Add(time.Hour), Receivers: []string{heardRxB}, Limit: 500})
	require.Len(t, one, 40)
	assert.Contains(t, one[0], " x1")
}

// A place's radios are walked one by one: a radio that recorded nothing
// costs nothing, and a packet is kept when one of them has a copy, with
// every radio's copies.
func TestMeshPacketsByScope(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	const quiet = "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"
	var a, b []MeshHeardPacket
	for i := 0; i < 30; i++ {
		at := h.Add(time.Duration(i) * time.Minute)
		a = append(a, originPkt(i, at, fmt.Sprintf("%016x", 0xa000+i), meshKindChannelText, 0, ""))
		if i%10 == 0 {
			b = append(b, originPkt(i, at.Add(time.Second), fmt.Sprintf("%016x", 0xa000+i), meshKindChannelText, 0, ""))
		}
	}
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, a...),
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, b...),
	})
	require.NoError(t, err)
	all := []string{heardRxA, heardRxB, quiet}
	q := MeshPacketQuery{From: h, To: h.Add(time.Hour), Receivers: all, Limit: 500}
	pktSet(t, 4, 60000)
	q.Scope = []string{quiet}
	got, pages := pktPages(t, s, q)
	assert.Empty(t, got)
	assert.Equal(t, 1, pages)
	q.Scope = []string{heardRxB, quiet}
	got, _ = pktPages(t, s, q)
	require.Len(t, got, 3)
	for _, p := range got {
		assert.Contains(t, p, " x2", "A's copy is on the packet though A is not in scope")
	}
	q.Scope = []string{}
	page, err := s.MeshPackets(ctx, q)
	require.NoError(t, err)
	assert.Empty(t, page.Packets, "a scope with no radio is nothing, not everything")
}

// What a packet is: a copy up to ten minutes after the first belongs to
// it; a check is one packet, by reach's bounds, without its sender's echo.
func TestGroupPackets(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cp := func(rx string, d time.Duration) MeshPacketCopy {
		return MeshPacketCopy{Receiver: rx, HeardAt: t0.Add(d), Kind: meshKindChannelText, Route: meshRouteFlood}
	}
	shape := func(ps []MeshPacket) (out []string) {
		for _, p := range ps {
			s := fmt.Sprintf("%s", p.FirstHeardAt().Sub(t0))
			for _, c := range p.Copies {
				s += " " + c.Receiver
			}
			if p.Check != nil {
				s += " check:" + p.Check.ID
			}
			out = append(out, s)
		}
		return out
	}
	// Storage order does not matter; 61 s and exactly 10 min are late
	// copies, a millisecond more is another packet.
	got := groupPackets("h", []MeshPacketCopy{cp("c", 10*time.Minute), cp("b", 61*time.Second), cp("a", 0), cp("d", 10*time.Minute+time.Millisecond)}, nil)
	assert.Equal(t, []string{"0s a b c", "10m0.001s d"}, shape(got))

	// A check sent at 0: a copy 1 s early and one 9 min 59 s late are it;
	// the sender's echo is in no packet; a copy 3 s early and one past ten
	// minutes are ordinary packets of the same hash.
	check := []MeshCheck{{ID: "c1", Sender: "s", SentAt: t0}}
	got = groupPackets("h", []MeshPacketCopy{cp("s", 500*time.Millisecond), cp("a", -time.Second), cp("b", 91*time.Second),
		cp("c", 10*time.Minute-time.Second), cp("d", -3*time.Second), cp("e", 10*time.Minute+time.Second)}, check)
	assert.Equal(t, []string{"-3s d", "-1s a b c check:c1", "10m1s e"}, shape(got))
	// Only its sender recorded it: no packet.
	assert.Empty(t, groupPackets("h", []MeshPacketCopy{cp("s", time.Second)}, check))
}

func TestMeshPacketListening(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		// Two stretches that join cover the minute between them.
		heardWin(heardRxA, "b", 1, h, h.Add(10*time.Minute+30*time.Second), h.Add(time.Hour), 0),
		heardWin(heardRxA, "b", 2, h.Add(10*time.Minute+30*time.Second), h.Add(20*time.Minute), h.Add(time.Hour), 0),
		// A gap of a second in the middle of it.
		heardWin(heardRxB, "b", 1, h, h.Add(10*time.Minute+30*time.Second), h.Add(time.Hour), 0),
		heardWin(heardRxB, "b", 2, h.Add(10*time.Minute+31*time.Second), h.Add(20*time.Minute), h.Add(time.Hour), 0),
	})
	require.NoError(t, err)
	got, err := s.MeshPacketListening(ctx, h.Add(10*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{heardRxA: true, heardRxB: false}, got)
	got, err = s.MeshPacketListening(ctx, h.Add(30*time.Minute))
	require.NoError(t, err)
	assert.Empty(t, got, "nobody listening: absent, which a reader takes as unknown")
}

// Reproduced in review: the read that reaches the scan limit can also be
// the one that finishes the last stream. Everything is then settled: the
// page must not say it was cut, nor give a cursor (it gave one made of
// the smallest int64, which the route refused).
func TestMeshPacketsScanLimitOnTheLastRead(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var a []MeshHeardPacket
	for i := 0; i < 6; i++ {
		a = append(a, originPkt(i, h.Add(time.Duration(i)*time.Second), fmt.Sprintf("%016x", 0xa000+i), meshKindChannelText, 0, ""))
	}
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, a...)})
	require.NoError(t, err)
	_, err = s.InsertMeshChecks(ctx, []MeshCheck{{ID: "7f3a9c21", Sender: heardRxB, SentAt: h.Add(-time.Second), Hash: fmt.Sprintf("%016x", 0xa000), Channel: "#t", ReceivedAt: h}})
	require.NoError(t, err)
	for _, scan := range []int{1, 5, 6, 12} {
		for _, q := range []MeshPacketQuery{
			{From: h.Add(-time.Minute), To: h.Add(time.Minute), Receivers: []string{heardRxA}, Limit: 100},
			{From: h.Add(-time.Minute), To: h.Add(time.Minute), Receivers: []string{heardRxA}, Scope: []string{heardRxA}, Limit: 100},
			{From: h.Add(-time.Minute), To: h.Add(time.Hour), Receivers: []string{heardRxA}, Kinds: []int{meshKindChannelText}, ChecksOnly: true, Limit: 100},
		} {
			pktSet(t, 500, scan)
			page, err := s.MeshPackets(ctx, q)
			require.NoError(t, err)
			assert.False(t, page.ScanLimited, "scan %d %+v", scan, q)
			assert.False(t, page.More)
			assert.Zero(t, page.NextMs)
			if q.ChecksOnly {
				assert.Len(t, page.Packets, 1)
			} else {
				assert.Len(t, page.Packets, 6)
			}
		}
	}
}

// Reproduced in review: one hash with very many records was loaded whole
// by every page that met it and by its detail. A hash with more than
// MeshPacketHashCap records is read in ten-minute pieces of at most that
// many records, each marked; the pieces are the same from anywhere in the
// list, so paging ends, repeats and skips none, and every entry opens.
func TestMeshPacketsCapAHashWithManyRecords(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	const loud = "00000000000000ff"
	var a []MeshHeardPacket
	// One hash recorded every 5 s for 5 hours (3,600 records: 120 in each
	// ten minutes, never a gap), among 30 ordinary packets.
	for i := 0; i < 3600; i++ {
		a = append(a, originPkt(i, h.Add(time.Duration(i)*5*time.Second), loud, meshKindChannelText, 0, ""))
	}
	for i := 0; i < 30; i++ {
		a = append(a, originPkt(5000+i, h.Add(time.Duration(i)*10*time.Minute+7*time.Second), fmt.Sprintf("%016x", 0xb000+i), meshKindChannelText, 0, ""))
	}
	var wins []MeshHeardWindow
	for i := 0; i < len(a); i += 60 {
		wins = append(wins, heardWin(heardRxA, "b", int64(i+1), h, h.Add(6*time.Hour), h.Add(6*time.Hour), 0, a[i:min(i+60, len(a))]...))
	}
	_, _, err := s.InsertMeshHeard(ctx, wins)
	require.NoError(t, err)
	oldCap := MeshPacketHashCap
	MeshPacketHashCap = 50
	t.Cleanup(func() { MeshPacketHashCap = oldCap })
	rx := []string{heardRxA}
	var first []string
	for n, c := range []struct{ chunk, scan, limit int }{{500, 60000, 500}, {7, 60000, 3}, {20, 100, 500}, {500, 60000, 1}} {
		pktSet(t, c.chunk, c.scan)
		q := MeshPacketQuery{From: h, To: h.Add(6 * time.Hour), Receivers: rx, Limit: c.limit}
		var got []string
		ordinary, pieces, pages := 0, 0, 0
		for {
			page, err := s.MeshPackets(ctx, q)
			require.NoError(t, err)
			pages++
			require.Less(t, pages, 2000, "the list does not end: %+v", c)
			for _, p := range page.Packets {
				got = append(got, fmt.Sprintf("%s@%d x%d", p.Hash, p.FirstHeardAt().UnixMilli(), len(p.Copies)))
				if p.Hash != loud {
					ordinary++
					assert.False(t, p.Capped)
					continue
				}
				pieces++
				assert.True(t, p.Capped)
				assert.Len(t, p.Copies, 50, "the first 50 records of its ten minutes, of 120")
				assert.Zero(t, p.FirstHeardAt().UnixMilli()%pieceMs, "from the start of the piece")
				// Its time, or any time in the piece, opens that piece.
				for _, at := range []time.Time{p.FirstHeardAt(), p.FirstHeardAt().Add(9 * time.Minute)} {
					one, err := s.MeshPacketByHash(ctx, loud, at, rx)
					require.NoError(t, err)
					assert.True(t, one.Capped)
					assert.True(t, one.FirstHeardAt().Equal(p.FirstHeardAt()))
					assert.Len(t, one.Copies, 50)
				}
			}
			if !page.More {
				break
			}
			q.BeforeMs, q.BeforeHash = page.NextMs, page.NextHash
		}
		assert.Equal(t, 30, ordinary, "%+v", c)
		assert.Equal(t, 30, pieces, "5 hours in ten-minute pieces: %+v", c)
		if n == 0 {
			first = got
		}
		assert.Equal(t, first, got, "the same list however it is cut: %+v", c)
	}
	newest, err := s.MeshPacketByHash(ctx, loud, time.Time{}, rx)
	require.NoError(t, err)
	assert.True(t, newest.Capped)
	assert.True(t, newest.FirstHeardAt().Equal(h.Add(4*time.Hour+50*time.Minute)), "the newest piece")
	_, err = s.MeshPacketByHash(ctx, loud, h.Add(5*time.Hour+30*time.Minute), rx)
	assert.ErrorIs(t, err, ErrNotFound, "a piece with nothing in it")
}
