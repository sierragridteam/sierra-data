package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A page read in several chunks is the page read in one: copies of a packet
// on both sides of a chunk's edge, records sharing a millisecond at the
// edge, and a limit that stops the walk early.
func TestMeshPacketsReadInChunksIsTheSamePage(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var a, b []MeshHeardPacket
	for i := 0; i < 40; i++ {
		at := h.Add(time.Duration(i) * 20 * time.Second)
		hash := fmt.Sprintf("%016x", 0xa000+i)
		a = append(a, originPkt(i, at, hash, meshKindChannelText, 1, "51e2"))
		// B hears it 30 s later (inside the window), and every fourth one
		// at the same millisecond as A's next packet.
		late := at.Add(30 * time.Second)
		if i%4 == 0 {
			late = at.Add(20 * time.Second)
		}
		b = append(b, originPkt(i, late, hash, meshKindChannelText, 2, "51e2"))
	}
	// A direct text in the middle is never part of any page.
	a = append(a, originPkt(99, h.Add(5*time.Minute), "00000000000000dd", meshKindDirectText, 1, "51e2"))
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, a...),
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, b...),
	})
	require.NoError(t, err)
	both := []string{heardRxA, heardRxB}
	read := func(chunk, limit int, from, to time.Time) ([]string, bool) {
		old := meshPacketChunk
		meshPacketChunk = chunk
		defer func() { meshPacketChunk = old }()
		got, truncated, err := s.MeshPackets(ctx, from, to, nil, both, nil, limit)
		require.NoError(t, err)
		var out []string
		for _, p := range got {
			out = append(out, fmt.Sprintf("%s@%d x%d", p.Hash, p.FirstHeardAt().UnixMilli(), len(p.Copies)))
		}
		return out, truncated
	}
	whole, truncated := read(5000, 500, h, h.Add(time.Hour))
	require.Len(t, whole, 40)
	assert.False(t, truncated)
	for _, p := range whole {
		assert.Contains(t, p, " x2", "both copies, whichever chunk each was in")
		assert.NotContains(t, p, "00000000000000dd")
	}
	for _, chunk := range []int{3, 7, 16} {
		got, truncated := read(chunk, 500, h, h.Add(time.Hour))
		assert.Equal(t, whole, got, "chunk %d", chunk)
		assert.False(t, truncated)
		page, truncated := read(chunk, 10, h, h.Add(time.Hour))
		assert.Equal(t, whole[:10], page, "chunk %d", chunk)
		assert.True(t, truncated)
		// A window that ends between a packet's copies still has both;
		// one that starts between them does not list the packet.
		mid, _ := read(chunk, 500, h.Add(10*time.Second), h.Add(70*time.Second))
		assert.Equal(t, []string{whole[36], whole[37], whole[38]}, mid, "chunk %d", chunk)
	}
	only, _, err := s.MeshPackets(ctx, h, h.Add(time.Hour), []int{meshKindDirectText}, both, nil, 10)
	require.NoError(t, err)
	assert.Empty(t, only, "asking for a direct kind by number reads nothing")
	one, _, err := s.MeshPackets(ctx, h, h.Add(time.Hour), nil, []string{heardRxB}, nil, 500)
	require.NoError(t, err)
	require.Len(t, one, 40)
	assert.Len(t, one[0].Copies, 1, "a radio not asked for is not read")
	_, err = s.MeshPacketByHash(ctx, "00000000000000dd", time.Time{}, both)
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestMeshHeardListening(t *testing.T) {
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
	got, err := s.MeshHeardListening(ctx, h.Add(10*time.Minute), h.Add(11*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{heardRxA: true, heardRxB: false}, got)
	got, err = s.MeshHeardListening(ctx, h.Add(30*time.Minute), h.Add(31*time.Minute))
	require.NoError(t, err)
	assert.Empty(t, got, "nobody listening: absent, which a reader takes as unknown")
}
