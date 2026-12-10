package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// msgRow reads a stored message, or says there is none.
func msgRow(t *testing.T, s *Store, hash string) (m MeshHeardMessage, firstMs int64, ok bool) {
	t.Helper()
	var sent int64
	err := s.db.QueryRowContext(context.Background(), `
		SELECT channel, sender, body, sent_at, first_heard_at FROM mesh_heard_messages WHERE hash = $1`, hash).
		Scan(&m.Channel, &m.Sender, &m.Text, &sent, &firstMs)
	if err != nil {
		return m, 0, false
	}
	m.SentAt = time.Unix(sent, 0).UTC()
	return m, firstMs, true
}

func advRow(t *testing.T, s *Store, hash string) (key string, firstMs int64, ok bool) {
	t.Helper()
	err := s.db.QueryRowContext(context.Background(), `SELECT sender, first_heard_at FROM mesh_heard_adverts WHERE hash = $1`, hash).Scan(&key, &firstMs)
	return key, firstMs, err == nil
}

func said(p MeshHeardPacket, channel, sender, text string) MeshHeardPacket {
	p.Message = &MeshHeardMessage{Channel: channel, Sender: sender, Text: text, SentAt: p.HeardAt.Truncate(time.Second)}
	return p
}

func sentBy(p MeshHeardPacket, key string) MeshHeardPacket {
	p.Sender = key
	return p
}

const (
	msgHash = "e100000000000000"
	advHash = "ad00000000000000"
	advKey  = "51e2111111111111111111111111111111111111111111111111111111111111"
)

// One row a hash, however many radios report it, the first text standing;
// first_heard_at follows the earliest record of the hash, whether or not
// that record carried the text (a bridge that shares none, an older one),
// in whichever order the reports arrive.
func TestMeshHeardFactsAreStoredOnceAndDatedFromTheFirstRecord(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	at := h.Add(10 * time.Minute)
	win := func(rx string, seq int64, p ...MeshHeardPacket) MeshHeardWindow {
		return heardWin(rx, "b", seq, h, h.Add(time.Hour), h.Add(2*time.Hour), 0, p...)
	}
	// B's record arrives first and says nothing of the payload.
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{win(heardRxB, 1,
		originPkt(0, at, msgHash, 5, 0, ""), originPkt(1, at.Add(time.Second), advHash, 4, 0, ""))})
	require.NoError(t, err)
	_, _, ok := msgRow(t, s, msgHash)
	assert.False(t, ok)
	_, _, ok = advRow(t, s, advHash)
	assert.False(t, ok)

	// A's, three seconds later, carries both, twice in one report.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{win(heardRxA, 1,
		said(originPkt(0, at.Add(3*time.Second), msgHash, 5, 0, ""), "#fire", "Ridge 2", "smoke"),
		said(originPkt(1, at.Add(4*time.Second), msgHash, 5, 0, ""), "#fire", "Someone else", "another text"),
		sentBy(originPkt(2, at.Add(5*time.Second), advHash, 4, 0, ""), advKey),
		// Neither on a kind it does not belong to.
		said(originPkt(3, at, "d100000000000000", 2, 0, ""), "#fire", "x", "a direct message"),
		sentBy(originPkt(4, at, "d200000000000000", 5, 0, ""), advKey))})
	require.NoError(t, err)
	m, first, ok := msgRow(t, s, msgHash)
	require.True(t, ok)
	assert.Equal(t, MeshHeardMessage{Channel: "#fire", Sender: "Ridge 2", Text: "smoke", SentAt: at.Add(3 * time.Second)}, m)
	assert.Equal(t, at.UnixMilli(), first, "dated from B's record, which was held already")
	key, first, ok := advRow(t, s, advHash)
	require.True(t, ok)
	assert.Equal(t, advKey, key)
	assert.Equal(t, at.Add(time.Second).UnixMilli(), first)
	var n int
	require.NoError(t, s.db.QueryRow(`SELECT (SELECT count(*) FROM mesh_heard_messages) + (SELECT count(*) FROM mesh_heard_adverts)`).Scan(&n))
	assert.Equal(t, 2, n, "nothing for the direct message or the text with a sender key")

	// A third radio's record arrives late, is earlier, and carries nothing:
	// the date moves back. Another text for the hash changes nothing.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		win("cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33", 1,
			originPkt(0, at.Add(-2*time.Second), msgHash, 5, 0, ""), originPkt(1, at.Add(-time.Second), advHash, 4, 0, "")),
		win(heardRxA, 2, said(originPkt(0, at.Add(time.Minute), msgHash, 5, 0, ""), "Public", "Late", "a later claim"))})
	require.NoError(t, err)
	m, first, _ = msgRow(t, s, msgHash)
	assert.Equal(t, "smoke", m.Text)
	assert.Equal(t, "#fire", m.Channel)
	assert.Equal(t, at.Add(-2*time.Second).UnixMilli(), first)
	_, first, _ = advRow(t, s, advHash)
	assert.Equal(t, at.Add(-time.Second).UnixMilli(), first)

	// The same report again: nothing new, nothing moved.
	_, newPackets, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{win(heardRxA, 1,
		said(originPkt(0, at.Add(3*time.Second), msgHash, 5, 0, ""), "#fire", "Ridge 2", "smoke"))})
	require.NoError(t, err)
	assert.Zero(t, newPackets)

	msgs, senders, err := s.MeshPacketFacts(ctx, []string{msgHash, advHash, "d100000000000000"}, []string{"#fire"})
	require.NoError(t, err)
	assert.Equal(t, "smoke", msgs[msgHash].Text)
	assert.Equal(t, map[string]string{advHash: advKey}, senders)
	msgs, _, err = s.MeshPacketFacts(ctx, []string{msgHash}, []string{"Public"})
	require.NoError(t, err)
	assert.Empty(t, msgs, "not a channel the caller publishes")
	msgs, _, err = s.MeshPacketFacts(ctx, []string{msgHash}, nil)
	require.NoError(t, err)
	assert.Empty(t, msgs)
}

// A message is kept as long as a record of its packet is, and goes with
// the last of them: the raw retention is the message's.
func TestMeshHeardFactsArePrunedWithTheirLastRecord(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h10 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	h12 := h10.Add(2 * time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h10, h10.Add(time.Hour), h12.Add(time.Hour), 0,
			said(originPkt(0, h10.Add(time.Minute), "e100000000000000", 5, 0, ""), "#fire", "Old", "pruned with its record"),
			said(originPkt(1, h10.Add(2*time.Minute), "e200000000000000", 5, 0, ""), "#fire", "Old", "heard again later"),
			sentBy(originPkt(2, h10.Add(3*time.Minute), "ad10000000000000", 4, 0, ""), advKey)),
		heardWin(heardRxA, "b", 2, h12, h12.Add(time.Hour), h12.Add(time.Hour), 0,
			originPkt(0, h12.Add(time.Minute), "e200000000000000", 5, 0, ""),
			said(originPkt(1, h12.Add(2*time.Minute), "e300000000000000", 5, 0, ""), "#fire", "New", "still raw"),
			sentBy(originPkt(2, h12.Add(3*time.Minute), "ad20000000000000", 4, 0, ""), advKey))})
	require.NoError(t, err)
	_, _, _, err = s.PruneMeshHeard(ctx, h10.Add(time.Hour))
	require.NoError(t, err)
	_, _, ok := msgRow(t, s, "e100000000000000")
	assert.False(t, ok, "its only record was pruned")
	_, _, ok = msgRow(t, s, "e200000000000000")
	assert.True(t, ok, "a record of it is still held")
	_, _, ok = msgRow(t, s, "e300000000000000")
	assert.True(t, ok)
	_, _, ok = advRow(t, s, "ad10000000000000")
	assert.False(t, ok)
	_, _, ok = advRow(t, s, "ad20000000000000")
	assert.True(t, ok)

	_, _, _, err = s.PruneMeshHeard(ctx, h12.Add(time.Hour))
	require.NoError(t, err)
	var n int
	require.NoError(t, s.db.QueryRow(`SELECT (SELECT count(*) FROM mesh_heard_messages) + (SELECT count(*) FROM mesh_heard_adverts)`).Scan(&n))
	assert.Zero(t, n)
}

// Forgetting a radio: a message another radio heard too stays, dated from
// that radio's record; one only the forgotten radio heard goes.
func TestMeshHeardFactsAndAForgottenRadio(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	rec := h.Add(2 * time.Hour)
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), rec, 0,
			said(originPkt(0, h.Add(time.Minute), "e100000000000000", 5, 0, ""), "#fire", "Both", "two radios heard this"),
			said(originPkt(1, h.Add(2*time.Minute), "e200000000000000", 5, 0, ""), "#fire", "Alone", "only the forgotten radio heard this"),
			sentBy(originPkt(2, h.Add(3*time.Minute), "ad10000000000000", 4, 0, ""), advKey),
			sentBy(originPkt(3, h.Add(4*time.Minute), "ad20000000000000", 4, 0, ""), advKey)),
		heardWin(heardRxB, "b", 1, h, h.Add(time.Hour), rec, 0,
			originPkt(0, h.Add(time.Minute+5*time.Second), "e100000000000000", 5, 0, ""),
			originPkt(1, h.Add(3*time.Minute+7*time.Second), "ad10000000000000", 4, 0, ""))})
	require.NoError(t, err)
	_, err = s.RollupMeshHeard(ctx, time.Time{}, time.Time{}, rec)
	require.NoError(t, err)

	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxA}, rec)
	require.NoError(t, err)
	m, first, ok := msgRow(t, s, "e100000000000000")
	require.True(t, ok, "radio B heard it too")
	assert.Equal(t, "two radios heard this", m.Text)
	assert.Equal(t, h.Add(time.Minute+5*time.Second).UnixMilli(), first, "no date from the forgotten radio's record is left")
	_, _, ok = msgRow(t, s, "e200000000000000")
	assert.False(t, ok, "nothing is left that says anyone heard it")
	_, first, ok = advRow(t, s, "ad10000000000000")
	require.True(t, ok)
	assert.Equal(t, h.Add(3*time.Minute+7*time.Second).UnixMilli(), first)
	_, _, ok = advRow(t, s, "ad20000000000000")
	assert.False(t, ok)
}

func TestPurgeMeshMessages(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	seed := func() {
		_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0,
			said(originPkt(0, h.Add(time.Minute), "e100000000000000", 5, 0, ""), "#fire", "Ridge 2", "one"),
			said(originPkt(1, h.Add(2*time.Minute), "e200000000000000", 5, 0, ""), "Public", "Ridge 2", "two"),
			said(originPkt(2, h.Add(3*time.Minute), "e300000000000000", 5, 0, ""), "#fire", "Takedown Tom", "three"),
			said(originPkt(3, h.Add(4*time.Minute), "e400000000000000", 5, 0, ""), "#sierras", "ridge 2", "four"))})
		require.NoError(t, err)
	}
	left := func() []string {
		rows, err := s.db.Query(`SELECT hash FROM mesh_heard_messages ORDER BY hash`)
		require.NoError(t, err)
		defer rows.Close()
		out := []string{}
		for rows.Next() {
			var h string
			require.NoError(t, rows.Scan(&h))
			out = append(out, h[:2])
		}
		return out
	}
	all := []string{"#fire", "Public", "#sierras"}
	seed()
	n, err := s.PurgeMeshMessages(ctx, all, nil, nil)
	require.NoError(t, err)
	assert.Zero(t, n, "every channel is kept, nothing is taken down")
	assert.Equal(t, []string{"e1", "e2", "e3", "e4"}, left())

	// A channel taken off the list.
	n, err = s.PurgeMeshMessages(ctx, []string{"#fire", "#sierras"}, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, []string{"e1", "e3", "e4"}, left())
	// A takedown by sender name, exactly as written, on every channel.
	n, err = s.PurgeMeshMessages(ctx, all, nil, []string{"Ridge 2"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, []string{"e3", "e4"}, left(), `"ridge 2" is another name`)
	// By hash.
	n, err = s.PurgeMeshMessages(ctx, all, []string{"e300000000000000"}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, []string{"e4"}, left())
	// The packets' records are not touched.
	var raw int
	require.NoError(t, s.db.QueryRow(`SELECT count(*) FROM mesh_heard`).Scan(&raw))
	assert.Equal(t, 4, raw)
	// No channel listed: no message is kept.
	n, err = s.PurgeMeshMessages(ctx, nil, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Empty(t, left())
	// The same record again does not bring a row back... unless it is
	// reported again: the ingest is what refuses it (pushingest).
}

// The message filter of the packet list: each message once, at its first
// hearing, newest first, through small chunks and pages.
func TestMeshPacketsMessageFilter(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	pktSet(t, 3, 1_000_000)
	h := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	var pk []MeshHeardPacket
	var want []string
	for i := 0; i < 20; i++ {
		hash := "e" + string(rune('a'+i)) + "00000000000000"
		at := h.Add(time.Duration(i) * time.Minute)
		p := originPkt(len(pk), at, hash, 5, 0, "")
		if i%2 == 0 {
			channel := "#fire"
			if i%4 == 0 {
				channel = "Public"
			}
			p = said(p, channel, "n", "t")
			want = append([]string{hash}, want...)
		}
		pk = append(pk, p, originPkt(len(pk)+1, at.Add(time.Second), "ad"+hash[2:], 4, 0, ""))
	}
	// The first message's hash again 30 minutes on: another packet, which
	// the filter does not list.
	pk = append(pk, originPkt(len(pk), h.Add(30*time.Minute), "ea00000000000000", 5, 0, ""))
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxA, "b", 1, h, h.Add(time.Hour), h.Add(time.Hour), 0, pk...)})
	require.NoError(t, err)

	walk := func(q MeshPacketQuery) []string {
		var got []string
		for i := 0; i < 50; i++ {
			page, err := s.MeshPackets(ctx, q)
			require.NoError(t, err)
			for _, p := range page.Packets {
				got = append(got, p.Hash)
			}
			if !page.More {
				return got
			}
			q.BeforeMs, q.BeforeHash = page.NextMs, page.NextHash
		}
		t.Fatal("the list does not end")
		return nil
	}
	q := MeshPacketQuery{From: h, To: h.Add(time.Hour), Receivers: []string{heardRxA}, Limit: 3,
		Messages: true, MessageChannels: []string{"#fire", "Public"}}
	assert.Equal(t, want, walk(q))
	q.MessageChannels = []string{"Public"}
	var public []string
	for i, hash := range want {
		if (len(want)-1-i)%2 == 0 {
			public = append(public, hash)
		}
	}
	assert.Equal(t, public, walk(q))
	q.MessageChannels = nil
	assert.Empty(t, walk(q), "no channel published, no message listed")
	q.MessageChannels, q.Kinds = []string{"#fire", "Public"}, []int{4}
	assert.Empty(t, walk(q))
	q.Kinds, q.Receivers = nil, []string{heardRxB}
	assert.Empty(t, walk(q), "a radio that recorded none of them")
	// A window that starts after the first hearing does not list the
	// re-heard hash as a message.
	q.Receivers, q.From = []string{heardRxA}, h.Add(25*time.Minute)
	assert.Empty(t, walk(q))
}
