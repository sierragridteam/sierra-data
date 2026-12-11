package store

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/meshheard"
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
	// A takedown by sender name is by the name's key, on every channel:
	// "ridge 2" is the same name as "Ridge 2". A name as typed is not a
	// key and matches nothing.
	n, err = s.PurgeMeshMessages(ctx, all, nil, []string{"Ridge 2"})
	require.NoError(t, err)
	assert.Zero(t, n)
	n, err = s.PurgeMeshMessages(ctx, all, nil, []string{meshheard.SenderKey("RIDGE  2.")})
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)
	assert.Equal(t, []string{"e3"}, left())
	// By hash.
	n, err = s.PurgeMeshMessages(ctx, all, []string{"e300000000000000"}, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Empty(t, left())
	// A report handed over again brings its messages back: the store
	// keeps what it is given, and it is the ingest that refuses a takedown
	// or an unlisted channel (pushingest), every time.
	seed()
	assert.Equal(t, []string{"e1", "e2", "e3", "e4"}, left())
	// The packets' records are not touched.
	var raw int
	require.NoError(t, s.db.QueryRow(`SELECT count(*) FROM mesh_heard`).Scan(&raw))
	assert.Equal(t, 4, raw)
	// No channel listed: no message is kept.
	n, err = s.PurgeMeshMessages(ctx, nil, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(4), n)
	assert.Empty(t, left())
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

type reachAd struct {
	rx, hash, sender string
	at               int64
	route, hops      int
}

// MeshReach and MeshReachOf against a brute-force count of random adverts,
// and against each other: one rule says which records count (a listed
// radio's record, of an advert whose sender is known, by its own time being
// in the window), so the two routes never give a node two advert counts.
// Windows that start mid-record matter: an advert first heard before the
// window has copies inside it, and reach-of used to leave those out.
func TestMeshReachAndReachOfCountTheSameAdverts(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	rng := rand.New(rand.NewSource(5))
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	rxs := []string{fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2), fmt.Sprintf("%064x", 3), fmt.Sprintf("%064x", 4)}
	var nodes []string
	for n := 0; n < 12; n++ {
		nodes = append(nodes, fmt.Sprintf("%064x", 0xa00+n))
	}
	var all []reachAd
	for h := 0; h < 400; h++ {
		hash := fmt.Sprintf("%016x", h+1)
		sender := nodes[rng.Intn(len(nodes))]
		at := base.Add(time.Duration(rng.Intn(6*3600)) * time.Second)
		var ws []MeshHeardWindow
		for i, rx := range rxs {
			var pk []MeshHeardPacket
			for c, m := 0, rng.Intn(4); c < m; c++ {
				d := time.Duration(rng.Intn(30)) * time.Second
				if rng.Intn(8) == 0 {
					d = time.Duration(rng.Intn(3600)) * time.Second // the same advert much later
				}
				a := reachAd{rx: rx, hash: hash, sender: sender, at: at.Add(d).UnixMilli(), route: rng.Intn(4), hops: rng.Intn(4)}
				p := MeshHeardPacket{Idx: c, HeardAt: time.UnixMilli(a.at).UTC(), Hash: hash, Kind: 4, Route: a.route, Hops: a.hops, SNR: 1, RSSI: -80}
				if a.hops > 0 {
					p.HashSize, p.Path = 1, "aabbcc"[:2*a.hops]
				}
				if rng.Intn(3) > 0 {
					p.Sender = sender // some bridges do not say
				}
				pk = append(pk, p)
				all = append(all, a)
			}
			if len(pk) > 0 {
				ws = append(ws, MeshHeardWindow{Receiver: rx, Boot: "b", Seq: int64(h*10 + i + 1), From: base.Add(-time.Hour), To: base.Add(8 * time.Hour), ReceivedAt: base, Packets: pk})
			}
		}
		if _, _, err := s.InsertMeshHeard(ctx, ws); err != nil {
			t.Fatal(err)
		}
	}
	// which hashes got a sender stored at all
	known := map[string]string{}
	rows, _ := s.db.QueryContext(ctx, `SELECT hash, sender FROM mesh_heard_adverts`)
	for rows.Next() {
		var h, k string
		rows.Scan(&h, &k)
		known[h] = k
	}
	rows.Close()
	listed := rxs[:3]
	isListed := map[string]bool{rxs[0]: true, rxs[1]: true, rxs[2]: true}
	cases, badNet, badOf, disagree := 0, 0, 0, 0
	for _, w := range [][2]time.Duration{{0, 8 * time.Hour}, {time.Hour, 3 * time.Hour}, {2 * time.Hour, 2*time.Hour + 30*time.Minute}} {
		from, to := base.Add(w[0]), base.Add(w[1])
		type nagg struct {
			radios, hashes map[string]bool
			hops           int
			last           int64
		}
		want := map[string]*nagg{}
		type key struct{ node, rx, hash string }
		per := map[key]*struct {
			copies, hops int
			first, last  int64
		}{}
		for _, a := range all {
			k, ok := known[a.hash]
			if !ok || !isListed[a.rx] || a.at < from.UnixMilli() || a.at >= to.UnixMilli() {
				continue
			}
			n := want[k]
			if n == nil {
				n = &nagg{radios: map[string]bool{}, hashes: map[string]bool{}, hops: -1}
				want[k] = n
			}
			n.radios[a.rx], n.hashes[a.hash] = true, true
			n.last = max(n.last, a.at)
			q := a.hops == 0 || a.route <= 1
			if q && (n.hops < 0 || a.hops < n.hops) {
				n.hops = a.hops
			}
			p := per[key{k, a.rx, a.hash}]
			if p == nil {
				p = &struct {
					copies, hops int
					first, last  int64
				}{hops: -1, first: a.at}
				per[key{k, a.rx, a.hash}] = p
			}
			p.copies++
			p.first, p.last = min(p.first, a.at), max(p.last, a.at)
			if q && (p.hops < 0 || a.hops < p.hops) {
				p.hops = a.hops
			}
		}
		got, err := s.MeshReach(ctx, listed, nil, from, to, 500)
		if err != nil {
			t.Fatal(err)
		}
		cases++
		ok := got.Total == len(want) && len(got.Nodes) == len(want)
		for _, n := range got.Nodes {
			e := want[n.Node]
			if e == nil || n.Radios != len(e.radios) || n.Adverts != len(e.hashes) || n.HasHops != (e.hops >= 0) || (n.HasHops && n.HopsMin != e.hops) || n.LastHeardAt.UnixMilli() != e.last {
				ok = false
				t.Logf("network row differs: %+v want %+v", n, e)
			}
		}
		if !ok {
			badNet++
		}
		for _, node := range nodes {
			of, err := s.MeshReachOf(ctx, node, listed, from, to)
			if err != nil {
				t.Fatal(err)
			}
			type ragg struct {
				adverts, copies int
				hops            []float64
				first, last     int64
			}
			wr := map[string]*ragg{}
			hashes := map[string]bool{}
			for k, p := range per {
				if k.node != node {
					continue
				}
				hashes[k.hash] = true
				r := wr[k.rx]
				if r == nil {
					r = &ragg{first: p.first}
					wr[k.rx] = r
				}
				r.adverts++
				r.copies += p.copies
				r.first, r.last = min(r.first, p.first), max(r.last, p.last)
				if p.hops >= 0 {
					r.hops = append(r.hops, float64(p.hops))
				}
			}
			okOf := of.Adverts == len(hashes) && len(of.Radios) == len(wr)
			for _, r := range of.Radios {
				e := wr[r.Receiver]
				if e == nil {
					okOf = false
					continue
				}
				sort.Float64s(e.hops)
				med := 0.0
				if n := len(e.hops); n > 0 {
					med = e.hops[n/2]
					if n%2 == 0 {
						med = (e.hops[n/2-1] + e.hops[n/2]) / 2
					}
				}
				if r.Adverts != e.adverts || r.Copies != e.copies || r.HopAdverts != len(e.hops) || r.HopsMedian != med || r.FirstHeardAt.UnixMilli() != e.first || r.LastAt.UnixMilli() != e.last {
					okOf = false
				}
			}
			if !okOf {
				badOf++
				if badOf <= 3 {
					t.Logf("reach-of differs, window %v..%v: adverts got %d want %d, radios got %d want %d", w[0], w[1], of.Adverts, len(hashes), len(of.Radios), len(wr))
				}
			}
			if e := want[node]; (e == nil) != (of.Adverts == 0) || (e != nil && len(e.hashes) != of.Adverts) {
				disagree++
			}
		}
	}
	if badNet != 0 || badOf != 0 || disagree != 0 {
		t.Errorf("%d windows: the network list differs from brute force in %d; reach-of differs for %d node-windows of %d; the two give different advert counts for %d",
			cases, badNet, badOf, cases*len(nodes), disagree)
	}
}

// One node's reach has its own bounds: it counts the newest
// MeshReachAdvertCap adverts with a record in the window and looks at no
// more than meshReachScan of the node's adverts for them; past either it
// says so (Capped), and it never waits for a heard-from slot.
func TestMeshReachOfIsBounded(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	rx, node := fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 0xa00)
	var pk []MeshHeardPacket
	for i := 0; i < 6; i++ {
		pk = append(pk, MeshHeardPacket{Idx: i, HeardAt: base.Add(time.Duration(i) * time.Minute), Hash: fmt.Sprintf("%016x", i+1), Kind: 4, Route: 1, SNR: 1, RSSI: -80, Sender: node})
	}
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: base.Add(-time.Hour), To: base.Add(time.Hour), ReceivedAt: base, Packets: pk}})
	require.NoError(t, err)
	oldCap, oldScan, oldSlots, oldOf, oldWait := MeshReachAdvertCap, meshReachScan, MeshHeardFromSlots, MeshReachOfSlots, MeshHeardFromSlotWait
	t.Cleanup(func() {
		MeshReachAdvertCap, meshReachScan, MeshHeardFromSlots, MeshReachOfSlots, MeshHeardFromSlotWait = oldCap, oldScan, oldSlots, oldOf, oldWait
	})
	MeshHeardFromSlots, MeshHeardFromSlotWait = 0, 20*time.Millisecond // the heavy summaries are all busy
	from, to := base.Add(-time.Hour), base.Add(time.Hour)

	got, err := s.MeshReachOf(ctx, node, []string{rx}, from, to)
	require.NoError(t, err)
	assert.Equal(t, 6, got.Adverts)
	assert.False(t, got.Capped)
	assert.False(t, got.Shortened)

	MeshReachAdvertCap = 4
	got, err = s.MeshReachOf(ctx, node, []string{rx}, from, to)
	require.NoError(t, err)
	assert.Equal(t, 4, got.Adverts)
	assert.True(t, got.Capped)
	assert.Equal(t, base.Add(2*time.Minute), got.Radios[0].FirstHeardAt, "the newest four")
	// A window that holds exactly the cap is not capped, whatever came after it.
	got, err = s.MeshReachOf(ctx, node, []string{rx}, from, base.Add(4*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 4, got.Adverts)
	assert.False(t, got.Capped)

	MeshReachAdvertCap, meshReachScan = oldCap, 3
	got, err = s.MeshReachOf(ctx, node, []string{rx}, from, to)
	require.NoError(t, err)
	assert.Equal(t, 3, got.Adverts)
	assert.True(t, got.Capped, "not every advert of the node was looked at")

	// The node has more adverts than are looked at, and everything in the
	// window was read: the scan left the window, so nothing is missing.
	meshReachScan = 4
	got, err = s.MeshReachOf(ctx, node, []string{rx}, base.Add(3*time.Minute), to)
	require.NoError(t, err)
	assert.Equal(t, 3, got.Adverts)
	assert.False(t, got.Capped, "the three in the window were all read")
	meshReachScan = 6
	got, err = s.MeshReachOf(ctx, node, []string{rx}, from, to)
	require.NoError(t, err)
	assert.False(t, got.Capped, "exactly as many adverts as are looked at is all of them")

	MeshReachOfSlots = 0
	_, err = s.MeshReachOf(ctx, node, []string{rx}, from, to)
	assert.ErrorIs(t, err, ErrMeshHeardFromBusy)
}

// An answer of no adverts says so when it is not the whole truth: the
// listed radio recorded only the node's oldest advert, and the scan stopped
// at newer ones only an unlisted radio recorded. And an advert with more
// records than are read of one hash is flagged too.
func TestMeshReachOfSaysWhenItCutShort(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	listed, unlisted, node := fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2), fmt.Sprintf("%064x", 0xa00)
	adv := func(i int, hash int) MeshHeardPacket {
		return MeshHeardPacket{Idx: i, HeardAt: base.Add(time.Duration(i) * time.Minute), Hash: fmt.Sprintf("%016x", hash), Kind: 4, Route: 1, SNR: 1, RSSI: -80, Sender: node}
	}
	var b []MeshHeardPacket
	for i := 1; i <= 5; i++ {
		b = append(b, adv(i, i+1))
	}
	_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{
		{Receiver: listed, Boot: "b", Seq: 1, From: base.Add(-time.Hour), To: base.Add(time.Hour), ReceivedAt: base, Packets: []MeshHeardPacket{adv(0, 1)}},
		{Receiver: unlisted, Boot: "b", Seq: 1, From: base.Add(-time.Hour), To: base.Add(time.Hour), ReceivedAt: base, Packets: b}})
	require.NoError(t, err)
	oldScan, oldCap := meshReachScan, MeshPacketHashCap
	t.Cleanup(func() { meshReachScan, MeshPacketHashCap = oldScan, oldCap })
	from, to := base.Add(-time.Hour), base.Add(time.Hour)

	got, err := s.MeshReachOf(ctx, node, []string{listed}, from, to)
	require.NoError(t, err)
	assert.Equal(t, 1, got.Adverts)
	assert.False(t, got.Capped)

	meshReachScan = 5
	got, err = s.MeshReachOf(ctx, node, []string{listed}, from, to)
	require.NoError(t, err)
	assert.Zero(t, got.Adverts)
	assert.Empty(t, got.Radios)
	assert.True(t, got.Capped, "nothing found, and not everything was looked at")

	// One advert the listed radio recorded three times, read two at most.
	meshReachScan = oldScan
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{{Receiver: listed, Boot: "b", Seq: 2, From: base.Add(-time.Hour), To: base.Add(time.Hour), ReceivedAt: base,
		Packets: []MeshHeardPacket{adv(10, 1), adv(11, 1)}}})
	require.NoError(t, err)
	got, err = s.MeshReachOf(ctx, node, []string{listed}, from, to)
	require.NoError(t, err)
	assert.False(t, got.Capped)
	assert.Equal(t, 3, got.Radios[0].Copies)
	MeshPacketHashCap = 1
	got, err = s.MeshReachOf(ctx, node, []string{listed}, from, to)
	require.NoError(t, err)
	assert.True(t, got.Capped, "the per-advert read was cut")
}

// A heard table with no planner statistics gets them from the maintenance
// tick, once; and a read by hash is planned by the hash index alone with
// or without them (the receiver test is no index condition).
func TestAnalyzeMeshHeardAndPerHashPlans(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for _, tb := range []string{"mesh_heard", "mesh_heard_messages", "mesh_heard_adverts"} {
		_, err := s.db.ExecContext(ctx, `ALTER TABLE `+tb+` SET (autovacuum_enabled = false)`)
		require.NoError(t, err)
	}
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var rxs []string
	var ws []MeshHeardWindow
	for r := 1; r <= 4; r++ {
		rx := fmt.Sprintf("%064x", r)
		rxs = append(rxs, rx)
		w := MeshHeardWindow{Receiver: rx, Boot: "b", Seq: 1, From: base, To: base.Add(time.Hour), ReceivedAt: base}
		for k := 0; k < 60; k++ {
			w.Packets = append(w.Packets, MeshHeardPacket{Idx: k, HeardAt: base.Add(time.Duration(k) * time.Second), Hash: fmt.Sprintf("%016x", k+1), Kind: 4, Route: 1, SNR: 5, RSSI: -90})
		}
		ws = append(ws, w)
	}
	_, _, err := s.InsertMeshHeard(ctx, ws)
	require.NoError(t, err)
	plan := func() string {
		t.Helper()
		rows, err := s.db.QueryContext(ctx, `EXPLAIN (COSTS OFF) SELECT h.hash, r.heard_at FROM unnest($1::text[]) AS h(hash), LATERAL (
			SELECT heard_at, receiver FROM mesh_heard m
			WHERE m.hash = h.hash AND (m.kind + 0) = ANY($2) AND `+perHashReceivers("m.receiver", "$3")+`
			ORDER BY m.hash DESC, m.heard_at DESC LIMIT $4) r`, []string{fmt.Sprintf("%016x", 3)}, meshBroadcastKinds, rxs, 1001)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var l string
			require.NoError(t, rows.Scan(&l))
			out = append(out, l)
		}
		return strings.Join(out, "\n")
	}
	check := func(when string) {
		t.Helper()
		p := plan()
		assert.Contains(t, p, "mesh_heard_hash", when)
		assert.NotContains(t, p, "BitmapAnd", when)
		assert.Equal(t, 1, strings.Count(p, "Index Cond"), "one index, by the hash alone: %s", when)
		assert.Contains(t, p, "Index Cond: (hash = h.hash)", when)
		assert.NotContains(t, p, "receiver_kind", when)
		assert.NotContains(t, p, "Seq Scan on mesh_heard", when)
	}
	check("with no statistics")

	oldFirst := meshHeardAnalyzeFirst
	t.Cleanup(func() { meshHeardAnalyzeFirst = oldFirst })
	meshHeardAnalyzeFirst = 100
	_, err = s.db.ExecContext(ctx, `SELECT pg_stat_force_next_flush()`)
	require.NoError(t, err)
	done, err := s.AnalyzeMeshHeard(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"mesh_heard"}, done, "240 rows and never analysed; the two fact tables hold nothing")
	_, err = s.db.ExecContext(ctx, `SELECT pg_stat_force_next_flush()`)
	require.NoError(t, err)
	done, err = s.AnalyzeMeshHeard(ctx)
	require.NoError(t, err)
	assert.Empty(t, done, "it has statistics now")
	check("with statistics")
}

// A packet hash is 8 bytes, so two different contents can be made to
// verify for one hash. The store keeps the proof of what it holds; a
// second, different proof for the hash (in a later report or in the same
// one) marks the fact disputed, and a disputed fact is read by nobody:
// not the facts of a page, not the message list, not reach. Nothing
// settles it afterwards, the first content coming again included.
func TestMeshHeardFactsWithDifferentProofsAreDisputed(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	h := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	at := h.Add(10 * time.Minute)
	seq := int64(0)
	put := func(rx string, p ...MeshHeardPacket) {
		t.Helper()
		seq++
		_, _, err := s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(rx, "b", seq, h, h.Add(time.Hour), h.Add(2*time.Hour), 0, p...)})
		require.NoError(t, err)
	}
	msg := func(idx int, hash, text, proof string) MeshHeardPacket {
		p := said(originPkt(idx, at, hash, 5, 0, ""), "#fire", "Ridge 2", text)
		p.Message.Proof = proof
		return p
	}
	adv := func(idx int, hash, key, proof string) MeshHeardPacket {
		p := sentBy(originPkt(idx, at, hash, 4, 0, ""), key)
		p.SenderProof = proof
		return p
	}
	const rxC = "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"
	const good, later, same, advGood, advBad = "e100000000000000", "e200000000000000", "e300000000000000", "ad00000000000000", "ad10000000000000"
	otherKey := strings.Repeat("7", 64)
	facts := func() (map[string]MeshHeardMessage, map[string]string) {
		t.Helper()
		m, a, err := s.MeshPacketFacts(ctx, []string{good, later, same, advGood, advBad}, []string{"#fire"})
		require.NoError(t, err)
		return m, a
	}
	listed := func() []string {
		t.Helper()
		page, err := s.MeshPackets(ctx, MeshPacketQuery{Receivers: []string{heardRxA, heardRxB, rxC}, From: h, To: h.Add(time.Hour),
			Messages: true, MessageChannels: []string{"#fire"}, Limit: 50})
		require.NoError(t, err)
		var out []string
		for _, p := range page.Packets {
			out = append(out, p.Hash)
		}
		sort.Strings(out)
		return out
	}

	// Three radios, one content: proved by each whose record carried it,
	// once, whatever the order and however often.
	put(heardRxA, msg(0, good, "smoke", "p1"), adv(1, advGood, advKey, "a1"), msg(2, later, "first said", "p1"))
	put(heardRxB, msg(0, good, "smoke", "p1"), adv(1, advGood, advKey, "a1"), originPkt(2, at, later, 5, 0, ""))
	put(heardRxA, msg(0, good, "smoke", "p1"))
	put(rxC, originPkt(0, at, good, 5, 0, "")) // heard it, and its host shares no messages
	m, a := facts()
	assert.Equal(t, []string{heardRxA, heardRxB}, m[good].ProvedBy)
	assert.Equal(t, []string{heardRxA}, m[later].ProvedBy)
	assert.Equal(t, advKey, a[advGood])
	assert.Equal(t, []string{good, later}, listed())
	dm, da, err := s.MeshHeardDisputed(ctx)
	require.NoError(t, err)
	assert.Zero(t, dm+da)

	// Another content verified for a hash held; and two contents for a new
	// hash in ONE report; and another payload for an advert.
	put(rxC, msg(0, later, "something else entirely", "p2"),
		msg(1, same, "one", "p3"), msg(2, same, "two", "p4"),
		adv(3, advBad, advKey, "a2"))
	put(heardRxB, adv(0, advBad, otherKey, "a3"))
	m, a = facts()
	assert.NotContains(t, m, later)
	assert.NotContains(t, m, same)
	assert.NotContains(t, a, advBad)
	assert.Equal(t, "smoke", m[good].Text, "the others are untouched")
	assert.Equal(t, advKey, a[advGood])
	assert.Equal(t, []string{good}, listed(), "a disputed message is in no list")
	dm, da, err = s.MeshHeardDisputed(ctx)
	require.NoError(t, err)
	assert.Equal(t, [2]int64{2, 1}, [2]int64{dm, da})

	// Nothing settles a dispute: not the first content again, not a
	// third. And the record of the packet is where it was.
	put(heardRxA, msg(0, later, "first said", "p1"), adv(1, advBad, advKey, "a2"))
	m, a = facts()
	assert.NotContains(t, m, later)
	assert.NotContains(t, a, advBad)
	one, err := s.MeshPacketByHash(ctx, later, time.Time{}, []string{heardRxA, heardRxB, rxC})
	require.NoError(t, err)
	assert.Len(t, one.Copies, 4, "the packet's records are all there")

	// Reach does not count a disputed advert, by either route.
	of, err := s.MeshReachOf(ctx, advKey, []string{heardRxA, heardRxB, rxC}, h, h.Add(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 1, of.Adverts)
	net, err := s.MeshReach(ctx, []string{heardRxA, heardRxB, rxC}, nil, h, h.Add(time.Hour), 10)
	require.NoError(t, err)
	require.Len(t, net.Nodes, 1)
	assert.Equal(t, [2]int{1, 2}, [2]int{net.Nodes[0].Adverts, net.Nodes[0].Radios})

	// A forgotten radio is no longer one that proved a message; the
	// message stays while another radio's record holds it.
	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxA}, h.Add(3*time.Hour))
	require.NoError(t, err)
	m, _ = facts()
	assert.Equal(t, []string{heardRxB}, m[good].ProvedBy)
}
