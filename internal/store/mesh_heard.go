package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/sierragridteam/sierra-data/internal/meshheard"
)

// What gateway radios heard (the mesh.heard ingest stream; migration 0010).
//
// Three tables. mesh_heard_windows says when a receiver was listening and
// mesh_heard what it received then; both are raw, kept a few days.
// mesh_heard_hourly is what stays: a row per receiver and hour it listened
// in. The distinction the tables exist to keep: an hour with a row and no
// packets is "listened, heard nothing"; an hour with no row is "wasn't
// listening", which is unknown, never zero.
//
// A fourth, mesh_heard_origin_hourly (mesh_heard_origin.go, migration 0014),
// is kept too: an hour's flood packets by where they came in.
//
// Nothing here holds a packet's payload, and a receiver is its radio's
// public key, never a gateway's name.

// MeshCore header values the rollup counts by (meshproto's Route* and
// Payload* constants; repeated here so the store imports no relay code).
const (
	meshRouteTransportFlood = 0
	meshRouteFlood          = 1
	meshKindDirectText      = 2
	meshKindChannelText     = 5
)

const hourMs = int64(time.Hour / time.Millisecond)

// MeshHeardPacket is one packet a receiver's radio got.
type MeshHeardPacket struct {
	// Idx is the record's place in the bridge's message: with the window's
	// (Receiver, Boot, Seq) it names the record for good.
	Idx     int
	HeardAt time.Time // millisecond precision
	// Hash is the firmware's packet hash (16 hex): the same for every copy
	// of a packet, at every receiver.
	Hash     string
	Kind     int
	Route    int
	Hops     int
	HashSize int
	Path     string
	SNR      float64
	RSSI     int
	Scoped   bool
	Channel  string
	// Sender is, for an advert (kind 4), the public key it announces (64
	// hex); "" otherwise. Stored once a hash, in mesh_heard_adverts.
	Sender string
	// SenderProof is the SHA-256 (hex) of the advert payload the caller
	// verified Sender from: as MeshHeardMessage.Proof.
	SenderProof string
	// Message is, for a channel text packet (kind 5) of a public channel
	// the Grid publishes, what it says; nil otherwise. Stored once a hash,
	// in mesh_heard_messages. The caller has validated both.
	Message *MeshHeardMessage
}

// MeshHeardMessage is a public channel text message. Sender and Text are
// what a stranger typed into a radio: never logged, never trusted.
type MeshHeardMessage struct {
	Channel string // the channel's name
	Sender  string
	Text    string
	SentAt  time.Time // by the sender's clock
	// Proof names the content the caller verified against the packet's
	// hash: the SHA-256 (hex) of the plaintext. Two records of one hash
	// with different proofs make the stored message disputed. Not read
	// back.
	Proof string
	// ProvedBy is, on a read, the receivers whose own record carried the
	// stored content. Not written from here: the record's receiver is.
	ProvedBy []string
}

// MeshHeardWindow is one stretch of listening a bridge reported, with what
// was received in it. An empty Packets is a stretch in which nothing was.
type MeshHeardWindow struct {
	Receiver string
	Boot     string
	Seq      int64
	From, To time.Time
	// Lost counts packets received in the stretch that are not in Packets.
	Lost       int
	ReceivedAt time.Time // our clock
	Packets    []MeshHeardPacket
}

// MeshHeardHour is one receiver's hour.
type MeshHeardHour struct {
	Receiver string
	Hour     time.Time // the hour's start
	// Packets counts every copy received; Messages the distinct packets.
	Packets         int
	Messages        int
	FloodMessages   int
	ChannelMessages int
	DirectMessages  int
	// ListeningSeconds is how much of the hour the receiver's windows
	// cover, a stretch two windows share counted once.
	ListeningSeconds int
	Lost             int
	// NetworkMessages is the distinct flood packets ANY receiver heard that
	// hour: what this receiver's FloodMessages is a share of.
	NetworkMessages int
	// NetworkChannelMessages and NetworkDirectMessages are the distinct
	// channel-text and direct-text packets ANY receiver heard that hour, by
	// whatever route: the same on every receiver's row of the hour.
	NetworkChannelMessages int
	NetworkDirectMessages  int
	// OthersPackets is the distinct flood packets another receiver heard
	// while this one was listening (inside its windows, two seconds'
	// grace), SharedPackets those of them this one heard too, and
	// OtherReceivers how many other receivers were listening at some
	// moment this one was. Shared over Others is the share heard; with
	// Others 0 there is nothing to compare with.
	OthersPackets  int
	SharedPackets  int
	OtherReceivers int
	UpdatedAt      time.Time
}

// heardChunk bounds one INSERT of packets (16 parameters a row).
const heardChunk = 1000

// InsertMeshHeard stores windows and their packets, skipping any already
// stored: the relay can hand a bridge's message over twice. It returns how
// many windows and packets were new.
//
// A window is [From, To). A bridge ends a stretch on its last packet, so a
// record stamped exactly at To (or later) is filed a millisecond before it:
// otherwise a window that ends on the hour would put its last packet in an
// hour it does not cover, and that hour would read as packets heard in no
// listening time. A window of no length keeps its records where they are.
func (s *Store) InsertMeshHeard(ctx context.Context, windows []MeshHeardWindow) (newWindows, newPackets int64, err error) {
	valid := make([]MeshHeardWindow, 0, len(windows))
	for _, w := range windows {
		if w.Receiver != "" && w.Boot != "" && w.Seq > 0 && !w.From.IsZero() && !w.To.Before(w.From) {
			valid = append(valid, w)
		}
	}
	if len(valid) == 0 {
		return 0, 0, nil
	}
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		newWindows, newPackets = 0, 0
		for start := 0; start < len(valid); start += heardChunk {
			chunk := valid[start:min(start+heardChunk, len(valid))]
			args := make([]any, 0, len(chunk)*7)
			var values strings.Builder
			for i, w := range chunk {
				if i > 0 {
					values.WriteString(", ")
				}
				values.WriteString("(" + params(i*7+1, 7) + ")")
				args = append(args, w.Receiver, w.Boot, w.Seq, w.From.UnixMilli(), w.To.UnixMilli(), w.Lost, w.ReceivedAt.Unix())
			}
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_heard_windows (receiver, boot, seq, from_at, to_at, lost, received_at)
				VALUES `+values.String()+` ON CONFLICT (receiver, boot, seq) DO NOTHING`, args...)
			if err != nil {
				return fmt.Errorf("store: inserting %d mesh heard windows: %w", len(chunk), err)
			}
			n, _ := res.RowsAffected()
			newWindows += n
		}
		type row struct {
			w *MeshHeardWindow
			p *MeshHeardPacket
		}
		var rows []row
		for i := range valid {
			w := &valid[i]
			for j := range w.Packets {
				if p := &w.Packets[j]; p.Hash != "" && !p.HeardAt.IsZero() {
					rows = append(rows, row{w, p})
				}
			}
		}
		for start := 0; start < len(rows); start += heardChunk {
			chunk := rows[start:min(start+heardChunk, len(rows))]
			args := make([]any, 0, len(chunk)*16)
			var values strings.Builder
			for i, r := range chunk {
				if i > 0 {
					values.WriteString(", ")
				}
				values.WriteString("(" + params(i*16+1, 16) + ")")
				at := r.p.HeardAt.UnixMilli()
				if from, to := r.w.From.UnixMilli(), r.w.To.UnixMilli(); to > from && at >= to {
					at = to - 1
				}
				args = append(args, r.w.Receiver, r.w.Boot, r.w.Seq, r.p.Idx, at, r.p.Hash,
					r.p.Kind, r.p.Route, r.p.Hops, r.p.HashSize, r.p.Path, r.p.SNR, r.p.RSSI, r.p.Scoped, r.p.Channel,
					r.w.ReceivedAt.Unix())
			}
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_heard (receiver, boot, seq, idx, heard_at, hash, kind, route, hops, hash_size,
				                        path, snr, rssi, scoped, channel, received_at)
				VALUES `+values.String()+` ON CONFLICT (receiver, boot, seq, idx) DO NOTHING`, args...)
			if err != nil {
				return fmt.Errorf("store: inserting %d mesh heard packets: %w", len(chunk), err)
			}
			n, _ := res.RowsAffected()
			newPackets += n
		}
		// What the packets say, once a hash.
		return insertHeardFacts(ctx, tx, len(rows), func(i int) (*MeshHeardPacket, string, int64) {
			r := rows[i]
			at := r.p.HeardAt.UnixMilli()
			if from, to := r.w.From.UnixMilli(), r.w.To.UnixMilli(); to > from && at >= to {
				at = to - 1
			}
			return r.p, r.w.Receiver, at
		})
	})
	return newWindows, newPackets, err
}

// insertHeardFacts stores what the n records just inserted say: a public
// channel message (mesh_heard_messages) or an advert's sender
// (mesh_heard_adverts), one row a hash. The first one given stands; a
// record that gives ANOTHER content for the hash (a different Proof) marks
// the row disputed, which every reader skips: the caller verified both
// against one 8-byte hash, so one was made to collide and nothing says
// which. A message row also keeps who proved it (proved_by).
//
// first_heard_at is kept at the earliest record of the hash in mesh_heard,
// whoever reported it and whether or not that record carried the fact (a
// bridge whose host does not share messages, or that predates advert
// senders, reports the same packet without it): a row new here is dated
// from the records already held, and every record of this call moves an
// older row's date back when it is earlier. A copy of a hash already held
// costs an index probe or two and writes nothing.
func insertHeardFacts(ctx context.Context, tx *sql.Tx, n int, rec func(i int) (p *MeshHeardPacket, receiver string, at int64)) error {
	// fact is what the records of this call say of one hash: the first
	// content given, every distinct proof, and who gave each.
	type fact struct {
		msg    *MeshHeardMessage
		key    string
		proof  string
		proofs map[string]map[string]bool // proof -> receivers
	}
	tables := []struct {
		kind        int
		table, cols string
		width       int
		provedBy    bool
		facts       map[string]*fact
		first       map[string]int64 // every record of the kind: hash -> earliest
		row         func(hash string, f *fact, at int64) []any
		what        string
	}{
		{kind: meshKindChannelText, table: "mesh_heard_messages", cols: "hash, first_heard_at, channel, sender, sender_key, body, sent_at, proof", width: 8, provedBy: true,
			row: func(h string, f *fact, at int64) []any {
				return []any{h, at, f.msg.Channel, f.msg.Sender, meshheard.SenderKey(f.msg.Sender), f.msg.Text, f.msg.SentAt.Unix(), f.proof}
			}, what: "messages"},
		{kind: meshKindAdvert, table: "mesh_heard_adverts", cols: "hash, first_heard_at, sender, proof", width: 4,
			row: func(h string, f *fact, at int64) []any { return []any{h, at, f.key, f.proof} }, what: "advert senders"},
	}
	for t := range tables {
		tables[t].facts, tables[t].first = map[string]*fact{}, map[string]int64{}
	}
	for i := 0; i < n; i++ {
		p, receiver, at := rec(i)
		for t := range tables {
			tb := &tables[t]
			if p.Kind != tb.kind {
				continue
			}
			if old, ok := tb.first[p.Hash]; !ok || at < old {
				tb.first[p.Hash] = at
			}
			var said fact
			switch {
			case tb.kind == meshKindChannelText && p.Message != nil:
				said = fact{msg: p.Message, proof: p.Message.Proof}
			case tb.kind == meshKindAdvert && p.Sender != "":
				said = fact{key: p.Sender, proof: p.SenderProof}
			default:
				continue
			}
			f := tb.facts[p.Hash]
			if f == nil {
				said.proofs = map[string]map[string]bool{}
				f = &said
				tb.facts[p.Hash] = f
			}
			if f.proofs[said.proof] == nil {
				f.proofs[said.proof] = map[string]bool{}
			}
			f.proofs[said.proof][receiver] = true
		}
	}
	for _, tb := range tables {
		// Sorted: one lock order for every writer.
		hashes := make([]string, 0, len(tb.facts))
		for h := range tb.facts {
			hashes = append(hashes, h)
		}
		sort.Strings(hashes)
		var fresh []string
		for start := 0; start < len(hashes); start += heardChunk {
			chunk := hashes[start:min(start+heardChunk, len(hashes))]
			args := make([]any, 0, len(chunk)*tb.width)
			var values strings.Builder
			for i, h := range chunk {
				if i > 0 {
					values.WriteString(", ")
				}
				values.WriteString("(" + params(i*tb.width+1, tb.width) + ")")
				args = append(args, tb.row(h, tb.facts[h], tb.first[h])...)
			}
			// The error carries neither the statement nor its arguments.
			rows, err := tx.QueryContext(ctx, `INSERT INTO `+tb.table+` (`+tb.cols+`) VALUES `+values.String()+`
				ON CONFLICT (hash) DO NOTHING RETURNING hash`, args...)
			if err != nil {
				return fmt.Errorf("store: inserting %d mesh heard %s: %w", len(chunk), tb.what, err)
			}
			for rows.Next() {
				var h string
				if err := rows.Scan(&h); err != nil {
					rows.Close()
					return fmt.Errorf("store: inserting mesh heard %s: %w", tb.what, err)
				}
				fresh = append(fresh, h)
			}
			if err := rows.Close(); err != nil {
				return fmt.Errorf("store: inserting mesh heard %s: %w", tb.what, err)
			}
			if err := rows.Err(); err != nil {
				return fmt.Errorf("store: inserting mesh heard %s: %w", tb.what, err)
			}
		}
		// A new row: records of its hash may be held already, from a
		// report that did not carry the fact.
		if len(fresh) > 0 {
			if _, err := tx.ExecContext(ctx, `
				UPDATE `+tb.table+` f SET first_heard_at = x.at
				FROM (SELECT u.hash, (SELECT min(h.heard_at) FROM mesh_heard h WHERE h.hash = u.hash) AS at
				      FROM unnest($1::text[]) AS u(hash)) x
				WHERE f.hash = x.hash AND x.at < f.first_heard_at`, fresh); err != nil {
				return fmt.Errorf("store: dating mesh heard %s: %w", tb.what, err)
			}
		}
		// A row held: one of these records may be earlier than its date.
		old := make([]string, 0, len(tb.first))
		for h := range tb.first {
			old = append(old, h)
		}
		sort.Strings(old)
		ats := make([]int64, len(old))
		for i, h := range old {
			ats[i] = tb.first[h]
		}
		if len(old) > 0 {
			if _, err := tx.ExecContext(ctx, `
				UPDATE `+tb.table+` f SET first_heard_at = u.at
				FROM unnest($1::text[], $2::bigint[]) AS u(hash, at)
				WHERE f.hash = u.hash AND u.at < f.first_heard_at`, old, ats); err != nil {
				return fmt.Errorf("store: dating mesh heard %s: %w", tb.what, err)
			}
		}
		// Every content the records gave, against what is held. Another
		// content for a hash (held, or in this same call) is a dispute:
		// both verified against one 8-byte hash, so one was made to
		// collide, and nothing says which. The row stays, disputed, so
		// that no later record can settle it either way; readers skip it.
		var dh, dp, dr []string
		for _, h := range hashes {
			proofs := make([]string, 0, len(tb.facts[h].proofs))
			for p := range tb.facts[h].proofs {
				proofs = append(proofs, p)
			}
			sort.Strings(proofs)
			for _, p := range proofs {
				by := make([]string, 0, len(tb.facts[h].proofs[p]))
				for r := range tb.facts[h].proofs[p] {
					by = append(by, r)
				}
				sort.Strings(by)
				for _, r := range by {
					dh, dp, dr = append(dh, h), append(dp, p), append(dr, r)
				}
			}
		}
		if len(dh) > 0 {
			if _, err := tx.ExecContext(ctx, `
				UPDATE `+tb.table+` f SET disputed = true
				WHERE NOT f.disputed AND f.hash = ANY($1) AND EXISTS (
				  SELECT 1 FROM unnest($1::text[], $2::text[]) AS u(hash, proof)
				  WHERE u.hash = f.hash AND u.proof <> f.proof)`, dh, dp); err != nil {
				return fmt.Errorf("store: marking disputed mesh heard %s: %w", tb.what, err)
			}
			if tb.provedBy {
				if _, err := tx.ExecContext(ctx, `
					UPDATE mesh_heard_messages f
					SET proved_by = (SELECT array_agg(DISTINCT x ORDER BY x) FROM unnest(f.proved_by || u.by) AS x)
					FROM (SELECT hash, proof, array_agg(receiver) AS by
					      FROM unnest($1::text[], $2::text[], $3::text[]) AS t(hash, proof, receiver)
					      GROUP BY hash, proof) u
					WHERE f.hash = u.hash AND f.proof = u.proof AND NOT f.proved_by @> u.by`, dh, dp, dr); err != nil {
					return fmt.Errorf("store: recording who proved mesh heard messages: %w", err)
				}
			}
		}
	}
	return nil
}

type heardKey struct {
	receiver string
	hour     int64 // hours since the epoch
}

type heardAgg struct {
	packets, messages, flood, channel, direct int
	spans                                     [][2]int64 // ms, clipped to the hour
	whole                                     [][2]int64 // the same windows, not clipped
	lost                                      int
	others, shared, otherReceivers            int
}

const (
	// heardEdgeGrace narrows a receiver's listening when asking whether
	// another's packet arrived while it listened: clocks are aligned to
	// about a second, so a packet stamped within two seconds of a
	// stretch's start or end may have arrived outside it. Leaving those
	// out can only drop a packet from the comparison; counting them would
	// call a miss what the radio was never listening for.
	heardEdgeGrace = int64(2000)
	// heardCopyWindow is how far a receiver's own copy of a packet may be
	// from another's and still be the same hearing: copies of one flood
	// arrive seconds apart, whichever side of an hour's edge each falls.
	heardCopyWindow = int64(60000)
)

// heardCopy is one flood packet at one receiver, small enough to hold a
// first run's hours of them.
type heardCopy struct {
	receiver int32
	hash     uint32 // an index into the span's distinct hashes
	at       int64
}

// heardCompareHours is how many hours compareHeard holds in memory at once:
// a first run covers days, and every flood packet of the span is held.
const heardCompareHours = 6

// mergeSpans sorts spans and joins those that touch or overlap, in place.
func mergeSpans(spans [][2]int64) [][2]int64 {
	if len(spans) < 2 {
		return spans
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i][0] < spans[j][0] })
	out := spans[:1]
	for _, sp := range spans[1:] {
		if last := &out[len(out)-1]; sp[0] <= last[1] {
			last[1] = max(last[1], sp[1])
			continue
		}
		out = append(out, sp)
	}
	return out
}

// spansHold reports whether at is inside one of the merged spans, each
// narrowed by grace at both ends.
func spansHold(spans [][2]int64, at, grace int64) bool {
	i := sort.Search(len(spans), func(i int) bool { return spans[i][1]-grace > at })
	return i < len(spans) && at >= spans[i][0]+grace
}

// spansOverlap reports whether two merged span lists share any time.
func spansOverlap(a, b [][2]int64) bool {
	for i, j := 0, 0; i < len(a) && j < len(b); {
		if a[i][0] < b[j][1] && b[j][0] < a[i][1] {
			return true
		}
		if a[i][1] < b[j][1] {
			i++
		} else {
			j++
		}
	}
	return false
}

// compareHeard fills others, shared and otherReceivers for every receiver
// with listening time in the hours firstHour..lastHour: what the OTHER
// receivers heard while it was listening, and how much of that it heard
// too. The rules, for a receiver R in an hour:
//
//   - others: the distinct flood hashes another receiver heard in the hour
//     at a moment inside R's listening (its windows, joined where they
//     touch, narrowed by heardEdgeGrace at each end).
//   - shared: those of them R has a copy of, in the same hour or within
//     heardCopyWindow of the other's copy (so a flood heard on either side
//     of the hour's edge is not a miss).
//   - otherReceivers: the other receivers that contributed a packet to
//     others, or had a window overlapping R's listening in the hour. One
//     set for both numbers: others > 0 implies otherReceivers > 0.
//
// It reads the floods by heard_at (mesh_heard_heard_at), the same range the
// counts above read, a few hours at a time.
func compareHeard(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64, aggs map[heardKey]*heardAgg) error {
	for _, a := range aggs {
		a.spans = mergeSpans(a.spans)
		a.whole = mergeSpans(a.whole)
	}
	for h := firstHour; h <= lastHour; h += heardCompareHours {
		if err := compareHeardSpan(ctx, tx, h, min(h+heardCompareHours-1, lastHour), aggs); err != nil {
			return err
		}
	}
	return nil
}

func compareHeardSpan(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64, aggs map[heardKey]*heardAgg) error {
	lo, hi := firstHour*hourMs, (lastHour+1)*hourMs
	rows, err := tx.QueryContext(ctx, `
		SELECT receiver, hash, heard_at FROM mesh_heard
		WHERE heard_at >= $1 AND heard_at < $2 AND route IN ($3, $4)`,
		lo-heardCopyWindow, hi+heardCopyWindow, meshRouteTransportFlood, meshRouteFlood)
	if err != nil {
		return fmt.Errorf("store: reading heard floods to compare: %w", err)
	}
	ids := map[string]int32{}
	byHour := map[int64][]heardCopy{} // copies heard in the hour
	// own is when each receiver heard each hash, in the span and a
	// heardCopyWindow either side of it.
	own := map[uint64][]int64{}
	hashes := map[string]uint32{}
	for rows.Next() {
		var receiver, hex string
		var at int64
		if err := rows.Scan(&receiver, &hex, &at); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning a heard flood: %w", err)
		}
		hash, ok := hashes[hex]
		if !ok {
			hash = uint32(len(hashes))
			hashes[hex] = hash
		}
		id, ok := ids[receiver]
		if !ok {
			id = int32(len(ids))
			ids[receiver] = id
		}
		if at >= lo && at < hi {
			h := at / hourMs
			byHour[h] = append(byHour[h], heardCopy{id, hash, at})
		}
		k := uint64(id)<<32 | uint64(hash)
		own[k] = append(own[k], at)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: reading heard floods to compare: %w", err)
	}
	listening := map[int64][]heardKey{}
	for k, a := range aggs {
		if k.hour >= firstHour && k.hour <= lastHour && len(a.spans) > 0 {
			listening[k.hour] = append(listening[k.hour], k)
		}
	}
	// Per receiver-hour marks, by hash and by receiver, stamped with a
	// generation so nothing is cleared between receivers.
	const (
		isOther  = 1
		isShared = 2
	)
	gen := int32(0)
	hashGen := make([]int32, len(hashes))
	hashMark := make([]uint8, len(hashes))
	rxGen := make([]int32, len(ids))
	for hour, keys := range listening {
		for _, k := range keys {
			a := aggs[k]
			gen++
			me, known := ids[k.receiver]
			if !known {
				me = -1
			}
			for _, c := range byHour[hour] {
				if c.receiver == me || !spansHold(a.whole, c.at, heardEdgeGrace) {
					continue
				}
				if rxGen[c.receiver] != gen {
					rxGen[c.receiver] = gen
					a.otherReceivers++
				}
				if hashGen[c.hash] != gen {
					hashGen[c.hash] = gen
					hashMark[c.hash] = isOther
					a.others++
				}
				if hashMark[c.hash]&isShared != 0 || me < 0 {
					continue
				}
				for _, at := range own[uint64(me)<<32|uint64(c.hash)] {
					if at/hourMs == hour || (at >= c.at-heardCopyWindow && at <= c.at+heardCopyWindow) {
						hashMark[c.hash] |= isShared
						a.shared++
						break
					}
				}
			}
			// A receiver that was listening meanwhile and heard nothing
			// is one it was compared with too.
			for _, o := range keys {
				if o.receiver == k.receiver {
					continue
				}
				if id, ok := ids[o.receiver]; ok && rxGen[id] == gen {
					continue
				}
				if spansOverlap(a.spans, aggs[o].spans) {
					a.otherReceivers++
				}
			}
		}
	}
	return nil
}

// RollupMeshHeard recomputes mesh_heard_hourly for every hour touched by a
// raw row stored at or after since, from all the raw rows of those hours. It
// is safe to run again and to run with an earlier since: an hour comes out
// the same. A record that arrives late therefore updates its hour, as long
// as the hour starts at or after floor.
//
// floor (truncated to the hour) should be the cutoff PruneMeshHeard is
// about to run with. An hour below it is not recomputed, and neither is an
// hour below any cutoff the prune has EVER run with (mesh_heard_state), nor
// the first hour above that cutoff (heardFrozenBelow): raw rows such an hour
// needs may be gone, and recomputing it would shrink a row that was right. So a retention that is raised later, or a clock set back,
// leaves the hours already pruned as they were. Pass the zero time to since
// for everything from the floor on. It returns the hours recomputed.
func (s *Store) RollupMeshHeard(ctx context.Context, since, floor, now time.Time) (int, error) {
	floorHour := int64(0)
	if !floor.IsZero() {
		floorHour = floor.Truncate(time.Hour).UnixMilli() / hourMs
	}
	sinceSec := int64(0)
	if !since.IsZero() {
		sinceSec = since.Unix()
	}
	var touched []int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		pruned, err := heardPrunedBefore(ctx, tx)
		if err != nil {
			return err
		}
		frozen, err := heardFrozenBelow(ctx, tx, pruned)
		if err != nil {
			return err
		}
		touched, err = heardTouchedHours(ctx, tx, sinceSec, max(floorHour, frozen))
		if err != nil || s.heardOrigin.Load() == nil {
			return err
		}
		// Hours whose classes were not computed, or not since their
		// last recount (no namer then): now there is one. From the hour
		// the prune floor stands at, which still has its raw rows: when
		// that hour is frozen its counts stay and only its classes are
		// redone.
		missing, err := heardOriginMissing(ctx, tx, max(floorHour, pruned/3600))
		if err != nil {
			return err
		}
		var above []int64
		for _, h := range missing {
			if h >= frozen {
				above = append(above, h)
				continue
			}
			checks, err := heardCheckHashes(ctx, tx, h, h)
			if err != nil {
				return err
			}
			if err := s.rollupHeardOrigins(ctx, tx, h, h, checks, now); err != nil {
				return err
			}
		}
		touched = mergeHours(touched, above)
		return nil
	})
	if err != nil {
		return 0, err
	}
	// A day of hours to a transaction: the first tick of a term redoes
	// every hour still held raw (a week), which in one transaction held
	// the store's write lock for seconds. Each hour is recomputed whole
	// from the raw rows, so the chunks need not be one unit; the mark
	// moves only with the last.
	recomputed := 0
	for start := 0; start == 0 || start < len(touched); start += heardRollupChunk {
		chunk := touched[min(start, len(touched)):min(start+heardRollupChunk, len(touched))]
		last := start+heardRollupChunk >= len(touched)
		err := s.inTx(ctx, func(tx *sql.Tx) error {
			// The floor again: a prune may have run since the hours were
			// listed.
			pruned, err := heardPrunedBefore(ctx, tx)
			if err != nil {
				return err
			}
			frozen, err := heardFrozenBelow(ctx, tx, pruned)
			if err != nil {
				return err
			}
			for len(chunk) > 0 && chunk[0] < frozen {
				chunk = chunk[1:]
			}
			if err := s.rollupHeardHours(ctx, tx, chunk, now); err != nil {
				return err
			}
			if !last {
				return nil
			}
			// Every hour before the one this ran in is now computed from
			// what had arrived: readers leave out the hours from here on.
			// It never moves back, whatever the clock does.
			if _, err := tx.ExecContext(ctx, `UPDATE mesh_heard_state SET rolled_up_through = GREATEST(rolled_up_through, $1) WHERE id = 1`,
				now.UTC().Truncate(time.Hour).Unix()); err != nil {
				return fmt.Errorf("store: recording how far the heard rollup has run: %w", err)
			}
			return nil
		})
		if err != nil {
			return recomputed, err
		}
		recomputed += len(chunk)
	}
	return recomputed, nil
}

// mergeHours is the union of two ascending lists of hours, ascending.
func mergeHours(a, b []int64) []int64 {
	if len(b) == 0 {
		return a
	}
	set := make(map[int64]bool, len(a)+len(b))
	out := make([]int64, 0, len(a)+len(b))
	for _, l := range [][]int64{a, b} {
		for _, h := range l {
			if !set[h] {
				set[h] = true
				out = append(out, h)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// heardFrozenBelow is the first hour the rollup may recompute, given the
// prune floor (unix seconds; 0 before any prune). It is the hour AFTER the
// one the floor stands at, once that hour has been computed whole. The hour
// at the floor still has its own raw rows, but not its neighbour's: a
// receiver's copy of a packet from the last minute of the pruned hour is
// gone, so recomputing would turn a packet it heard into one it missed. It
// is left as it was computed while the hour before it was still raw, which
// every hour is on the tick before the prune reaches it.
//
// "Computed whole" means a row written by a rollup that began after the
// hour ended (updated_at is that rollup's clock). A row written while the
// hour was still in progress holds part of it, and no row at all holds
// nothing; both happen when a prune runs ahead of the rollup (a wrong
// clock leaves the floor at the hour in progress). Such an hour goes on
// being recomputed from what is left until a rollup after its end has
// written it: partial figures frozen for good would be worse than a
// neighbour's last minute missing.
func heardFrozenBelow(ctx context.Context, tx *sql.Tx, prunedBefore int64) (int64, error) {
	if prunedBefore <= 0 {
		return 0, nil
	}
	hour := prunedBefore / 3600
	var whole bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mesh_heard_hourly WHERE hour = $1 AND updated_at >= $2)`,
		hour*3600, (hour+1)*3600).Scan(&whole); err != nil {
		return 0, fmt.Errorf("store: reading the hour at the heard prune floor: %w", err)
	}
	if whole {
		return hour + 1, nil
	}
	return hour, nil
}

// heardRollupChunk is how many hours RollupMeshHeard recomputes in one
// transaction.
const heardRollupChunk = 24

// heardPrunedBefore is the greatest cutoff the prune has run with (unix
// seconds, an hour's start); 0 before the first prune.
func heardPrunedBefore(ctx context.Context, tx *sql.Tx) (int64, error) {
	var v int64
	err := tx.QueryRowContext(ctx, `SELECT pruned_before FROM mesh_heard_state WHERE id = 1`).Scan(&v)
	if err != nil && err != sql.ErrNoRows {
		return 0, fmt.Errorf("store: reading the heard prune floor: %w", err)
	}
	return v, nil
}

// rollupHeardHours recomputes the given hours (ascending). Consecutive
// hours are read together: one range scan for the usual case (the last hour
// or two) and for a first run over days.
func (s *Store) rollupHeardHours(ctx context.Context, tx *sql.Tx, hours []int64, now time.Time) error {
	for start := 0; start < len(hours); {
		end := start
		for end+1 < len(hours) && hours[end+1] == hours[end]+1 {
			end++
		}
		// Radio checks are left out of the network's counts and of the
		// origin classes: one list for both, so they agree.
		checks, err := heardCheckHashes(ctx, tx, hours[start], hours[end])
		if err != nil {
			return err
		}
		if err := rollupHeardRun(ctx, tx, hours[start], hours[end], checks, now); err != nil {
			return err
		}
		// The same hours' flood packets by where they came in
		// (mesh_heard_origin_hourly), from the same raw rows.
		if err := s.rollupHeardOrigins(ctx, tx, hours[start], hours[end], checks, now); err != nil {
			return err
		}
		start = end + 1
	}
	return nil
}

// heardTouchedHours lists, ascending, the hours at or after floorHour that
// a raw row stored at or after sinceSec falls in.
func heardTouchedHours(ctx context.Context, tx *sql.Tx, sinceSec, floorHour int64) ([]int64, error) {
	set := map[int64]bool{}
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT heard_at / $3 FROM mesh_heard WHERE received_at >= $1 AND heard_at >= $2`,
		sinceSec, floorHour*hourMs, hourMs)
	if err != nil {
		return nil, fmt.Errorf("store: finding heard hours: %w", err)
	}
	for rows.Next() {
		var h int64
		if err := rows.Scan(&h); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: scanning a heard hour: %w", err)
		}
		set[h] = true
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("store: finding heard hours: %w", err)
	}
	rows, err = tx.QueryContext(ctx, `
		SELECT from_at, to_at FROM mesh_heard_windows WHERE received_at >= $1 AND to_at >= $2`,
		sinceSec, floorHour*hourMs)
	if err != nil {
		return nil, fmt.Errorf("store: finding heard window hours: %w", err)
	}
	for rows.Next() {
		var from, to int64
		if err := rows.Scan(&from, &to); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: scanning a heard window: %w", err)
		}
		if to <= from {
			// No length: it covers no time. Its packets, if any, mark
			// their hour above.
			continue
		}
		first, last := windowHours(from, to)
		for h := max(first, floorHour); h <= last; h++ {
			set[h] = true
		}
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("store: finding heard window hours: %w", err)
	}
	out := make([]int64, 0, len(set))
	for h := range set {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// windowHours is the first and last hour a window [from, to) reaches. A
// window that ends exactly on an hour does not reach into it. One of no
// length is not asked about: it covers no time (see rollupHeardRun).
func windowHours(fromMs, toMs int64) (first, last int64) {
	first = fromMs / hourMs
	last = first
	if toMs > fromMs {
		last = (toMs - 1) / hourMs
	}
	return first, last
}

// rollupHeardRun recomputes every receiver's row for the hours
// firstHour..lastHour.
//
// A receiver has a row for an hour when a window of some length reaches
// into it, or when it has a packet row there. A window of no length is not
// listening time, so by itself it makes no row: a bridge that reports
// "from = to, nothing heard" has said nothing. If such a window carries a
// packet (a stretch that is its one packet), the packet's hour gets a row
// that counts it, with whatever listening time the receiver's other windows
// give that hour, possibly none. Its lost count is added only to a row that
// exists for another reason. A receiver whose row no longer has either
// reason (its rows were purged) keeps no row for the hour.
func rollupHeardRun(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64, checks []string, now time.Time) error {
	lo, hi := firstHour*hourMs, (lastHour+1)*hourMs
	aggs := map[heardKey]*heardAgg{}
	at := func(receiver string, hour int64) *heardAgg {
		k := heardKey{receiver, hour}
		if aggs[k] == nil {
			aggs[k] = &heardAgg{}
		}
		return aggs[k]
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT receiver, heard_at / $3, count(*), count(DISTINCT hash),
		       count(DISTINCT hash) FILTER (WHERE route IN ($4, $5)),
		       count(DISTINCT hash) FILTER (WHERE kind = $6),
		       count(DISTINCT hash) FILTER (WHERE kind = $7)
		FROM mesh_heard WHERE heard_at >= $1 AND heard_at < $2
		GROUP BY 1, 2`, lo, hi, hourMs,
		meshRouteTransportFlood, meshRouteFlood, meshKindChannelText, meshKindDirectText)
	if err != nil {
		return fmt.Errorf("store: counting heard packets: %w", err)
	}
	for rows.Next() {
		var receiver string
		var hour int64
		var a heardAgg
		if err := rows.Scan(&receiver, &hour, &a.packets, &a.messages, &a.flood, &a.channel, &a.direct); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning heard counts: %w", err)
		}
		*at(receiver, hour) = a
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: counting heard packets: %w", err)
	}

	// Without the radio checks (checks): SIERRA's own test messages are not
	// use of the mesh. A receiver's own counts above keep them.
	network := map[int64][3]int{} // flood, channel text, direct text
	rows, err = tx.QueryContext(ctx, `
		SELECT heard_at / $3,
		       count(DISTINCT hash) FILTER (WHERE route IN ($4, $5)),
		       count(DISTINCT hash) FILTER (WHERE kind = $6),
		       count(DISTINCT hash) FILTER (WHERE kind = $7)
		FROM mesh_heard WHERE heard_at >= $1 AND heard_at < $2 AND hash <> ALL($8)
		GROUP BY 1`, lo, hi, hourMs, meshRouteTransportFlood, meshRouteFlood,
		meshKindChannelText, meshKindDirectText, checks)
	if err != nil {
		return fmt.Errorf("store: counting the network's heard messages: %w", err)
	}
	for rows.Next() {
		var hour int64
		var n [3]int
		if err := rows.Scan(&hour, &n[0], &n[1], &n[2]); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning the network's heard messages: %w", err)
		}
		network[hour] = n
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: counting the network's heard messages: %w", err)
	}

	type pending struct {
		key  heardKey
		lost int
	}
	var zeroLength []pending
	rows, err = tx.QueryContext(ctx, `
		SELECT receiver, from_at, to_at, lost FROM mesh_heard_windows
		WHERE to_at >= $1 AND from_at < $2`, lo, hi)
	if err != nil {
		return fmt.Errorf("store: reading heard windows: %w", err)
	}
	for rows.Next() {
		var receiver string
		var from, to int64
		var lost int
		if err := rows.Scan(&receiver, &from, &to, &lost); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning a heard window: %w", err)
		}
		if to <= from {
			if h := from / hourMs; lost > 0 && h >= firstHour && h <= lastHour {
				zeroLength = append(zeroLength, pending{heardKey{receiver, h}, lost})
			}
			continue
		}
		first, last := windowHours(from, to)
		for h := max(first, firstHour); h <= min(last, lastHour); h++ {
			a := at(receiver, h)
			a.spans = append(a.spans, [2]int64{max(from, h*hourMs), min(to, (h+1)*hourMs)})
			a.whole = append(a.whole, [2]int64{from, to})
			if h == first {
				// A window's lost packets go to the hour it starts in:
				// nothing says when in the stretch they were.
				a.lost += lost
			}
		}
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: reading heard windows: %w", err)
	}
	for _, z := range zeroLength {
		if a := aggs[z.key]; a != nil {
			a.lost += z.lost
		}
	}
	if err := compareHeard(ctx, tx, firstHour, lastHour, aggs); err != nil {
		return err
	}
	// Rows of these hours that nothing accounts for any more go: only a
	// purge leaves such a row (the prune never reaches an hour the rollup
	// still recomputes), and a purged receiver must not keep one.
	// (Compared in Go with the keys just computed: asking the raw tables
	// per hourly row would scan a receiver's rows once per hour.)
	rows, err = tx.QueryContext(ctx, `SELECT receiver, hour FROM mesh_heard_hourly WHERE hour >= $1 AND hour < $2`,
		firstHour*3600, (lastHour+1)*3600)
	if err != nil {
		return fmt.Errorf("store: reading stored heard hours: %w", err)
	}
	var orphans []heardKey
	for rows.Next() {
		var k heardKey
		if err := rows.Scan(&k.receiver, &k.hour); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning a stored heard hour: %w", err)
		}
		k.hour /= 3600
		if aggs[k] == nil {
			orphans = append(orphans, k)
		}
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: reading stored heard hours: %w", err)
	}
	for _, k := range orphans {
		if _, err := tx.ExecContext(ctx, `DELETE FROM mesh_heard_hourly WHERE receiver = $1 AND hour = $2`,
			k.receiver, k.hour*3600); err != nil {
			return fmt.Errorf("store: clearing a heard hour nothing accounts for: %w", err)
		}
	}

	keys := make([]heardKey, 0, len(aggs))
	for k := range aggs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].hour != keys[j].hour {
			return keys[i].hour < keys[j].hour
		}
		return keys[i].receiver < keys[j].receiver
	})
	const cols = 16
	for start := 0; start < len(keys); start += heardChunk {
		chunk := keys[start:min(start+heardChunk, len(keys))]
		args := make([]any, 0, len(chunk)*cols)
		var values strings.Builder
		for i, k := range chunk {
			a := aggs[k]
			if i > 0 {
				values.WriteString(", ")
			}
			values.WriteString("(" + params(i*cols+1, cols) + ")")
			args = append(args, k.receiver, k.hour*3600, a.packets, a.messages, a.flood, a.channel, a.direct,
				coveredSeconds(a.spans), a.lost, network[k.hour][0], network[k.hour][1], network[k.hour][2],
				a.others, a.shared, a.otherReceivers, now.Unix())
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO mesh_heard_hourly (receiver, hour, packets, messages, flood_messages, channel_messages,
			                               direct_messages, listening_seconds, lost, network_messages,
			                               network_channel_messages, network_direct_messages,
			                               others_packets, shared_packets, other_receivers, updated_at)
			VALUES `+values.String()+`
			ON CONFLICT (receiver, hour) DO UPDATE SET
			  packets = excluded.packets, messages = excluded.messages,
			  flood_messages = excluded.flood_messages, channel_messages = excluded.channel_messages,
			  direct_messages = excluded.direct_messages, listening_seconds = excluded.listening_seconds,
			  lost = excluded.lost, network_messages = excluded.network_messages,
			  network_channel_messages = excluded.network_channel_messages,
			  network_direct_messages = excluded.network_direct_messages,
			  others_packets = excluded.others_packets, shared_packets = excluded.shared_packets,
			  other_receivers = excluded.other_receivers,
			  updated_at = excluded.updated_at`, args...); err != nil {
			return fmt.Errorf("store: writing %d heard hours: %w", len(chunk), err)
		}
	}
	return nil
}

// coveredSeconds is the length of the union of spans (milliseconds), in
// whole seconds: a stretch two windows share counts once.
func coveredSeconds(spans [][2]int64) int {
	if len(spans) == 0 {
		return 0
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i][0] < spans[j][0] })
	var total int64
	curFrom, curTo := spans[0][0], spans[0][1]
	for _, sp := range spans[1:] {
		if sp[0] > curTo {
			total += curTo - curFrom
			curFrom, curTo = sp[0], sp[1]
			continue
		}
		curTo = max(curTo, sp[1])
	}
	total += curTo - curFrom
	return int(min((total+500)/1000, 3600))
}

// maxHeardHourlyRows bounds one MeshHeardHourly answer.
const maxHeardHourlyRows = 20000

// MeshHeardHourly returns the hours in [from, to) a receiver listened in,
// oldest first; every receiver's when receiver is "". An hour that is
// missing is one the receiver was not listening in (or not known to be):
// unknown, not zero. The second result says more rows matched than one
// answer carries (the newest are the ones left out).
func (s *Store) MeshHeardHourly(ctx context.Context, receiver string, from, to time.Time) ([]MeshHeardHour, bool, error) {
	return meshHeardHourly(ctx, s.db, receiver, from, to)
}

// MeshHeardHourlyWithOrigins is MeshHeardHourly with the same hours'
// origin rows, both read in one snapshot: a rollup that commits between
// two separate reads would leave an hour's classes and its count from
// different runs.
func (s *Store) MeshHeardHourlyWithOrigins(ctx context.Context, receiver string, from, to time.Time) ([]MeshHeardHour, []MeshHeardOriginHour, bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, nil, false, fmt.Errorf("store: reading heard hours: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	rows, truncated, err := meshHeardHourly(ctx, tx, receiver, from, to)
	if err != nil {
		return nil, nil, false, err
	}
	origins, err := meshHeardOrigins(ctx, tx, from, to)
	if err != nil {
		return nil, nil, false, err
	}
	return rows, origins, truncated, nil
}

// heardQuerier is the store's pool or a transaction on it.
type heardQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func meshHeardHourly(ctx context.Context, db heardQuerier, receiver string, from, to time.Time) ([]MeshHeardHour, bool, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT receiver, hour, packets, messages, flood_messages, channel_messages, direct_messages,
		       listening_seconds, lost, network_messages, network_channel_messages, network_direct_messages,
		       others_packets, shared_packets, other_receivers, updated_at
		FROM mesh_heard_hourly
		WHERE ($1 = '' OR receiver = $1) AND hour >= $2 AND hour < $3
		ORDER BY hour ASC, receiver ASC
		LIMIT $4`, receiver, from.Unix(), to.Unix(), maxHeardHourlyRows+1)
	if err != nil {
		return nil, false, fmt.Errorf("store: querying heard hours: %w", err)
	}
	defer rows.Close()
	var out []MeshHeardHour
	for rows.Next() {
		var h MeshHeardHour
		var hour, updated int64
		if err := rows.Scan(&h.Receiver, &hour, &h.Packets, &h.Messages, &h.FloodMessages, &h.ChannelMessages,
			&h.DirectMessages, &h.ListeningSeconds, &h.Lost, &h.NetworkMessages,
			&h.NetworkChannelMessages, &h.NetworkDirectMessages,
			&h.OthersPackets, &h.SharedPackets, &h.OtherReceivers, &updated); err != nil {
			return nil, false, fmt.Errorf("store: scanning a heard hour: %w", err)
		}
		h.Hour, h.UpdatedAt = time.Unix(hour, 0).UTC(), time.Unix(updated, 0).UTC()
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("store: iterating heard hours: %w", err)
	}
	if len(out) > maxHeardHourlyRows {
		// Cut on an hour's edge: half an hour's receivers would read as
		// the others not listening.
		cut := maxHeardHourlyRows
		for cut > 0 && out[cut-1].Hour.Equal(out[maxHeardHourlyRows].Hour) {
			cut--
		}
		return out[:cut], true, nil
	}
	return out, false, nil
}

// PruneMeshHeard deletes the raw rows of hours before cutoff's hour:
// packets heard before it and windows that ended before it. It never
// touches mesh_heard_hourly, which is the record that stays. Run
// RollupMeshHeard first, with the same time as its floor. The cutoff is
// remembered (mesh_heard_state, the greatest ever used), in the same
// transaction as the delete, and no later rollup recomputes an hour before
// it.
//
// The cutoff is capped at an hour past the newest raw row held (its hour's
// start): a cutoff beyond all the data deletes all of it either way, and
// uncapped it would also carry the floor to wherever a wrong clock pointed,
// where it would stay, the rollup counting nothing until real time caught
// up. Capped, the floor can be at most an hour past data that really
// arrived. With no raw rows there is nothing to delete and the floor does
// not move. It returns the cutoff it used (the zero time when it did
// nothing).
func (s *Store) PruneMeshHeard(ctx context.Context, cutoff time.Time) (packets, windows int64, used time.Time, err error) {
	ms := cutoff.Truncate(time.Hour).UnixMilli()
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		packets, windows, used = 0, 0, time.Time{}
		var newest sql.NullInt64
		if err := tx.QueryRowContext(ctx, `
			SELECT GREATEST((SELECT max(heard_at) FROM mesh_heard), (SELECT max(to_at) FROM mesh_heard_windows))`).Scan(&newest); err != nil {
			return fmt.Errorf("store: reading the newest heard row: %w", err)
		}
		if !newest.Valid {
			return nil
		}
		ms := min(ms, (newest.Int64/hourMs+1)*hourMs)
		used = time.UnixMilli(ms).UTC()
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO mesh_heard_state (id, pruned_before) VALUES (1, $1)
			ON CONFLICT (id) DO UPDATE SET pruned_before = GREATEST(mesh_heard_state.pruned_before, excluded.pruned_before)`,
			ms/1000); err != nil {
			return fmt.Errorf("store: recording the heard prune floor: %w", err)
		}
		res, err := tx.ExecContext(ctx, `DELETE FROM mesh_heard WHERE heard_at < $1`, ms)
		if err != nil {
			return fmt.Errorf("store: pruning heard packets: %w", err)
		}
		packets, _ = res.RowsAffected()
		res, err = tx.ExecContext(ctx, `DELETE FROM mesh_heard_windows WHERE to_at < $1`, ms)
		if err != nil {
			return fmt.Errorf("store: pruning heard windows: %w", err)
		}
		windows, _ = res.RowsAffected()
		// What the pruned packets said goes with their last record.
		return dropHeardOrphans(ctx, tx, ms)
	})
	return packets, windows, used, err
}

// dropHeardOrphans deletes the message and the advert sender of every
// hash that has no record left in mesh_heard, among those first heard
// before `before` (unix ms; 0 for all of them). A row costs one probe of
// mesh_heard_hash_heard_at.
func dropHeardOrphans(ctx context.Context, tx *sql.Tx, before int64) error {
	for _, table := range []string{"mesh_heard_messages", "mesh_heard_adverts"} {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM `+table+` f WHERE ($1::bigint = 0 OR f.first_heard_at < $1::bigint)
			  AND NOT EXISTS (SELECT 1 FROM mesh_heard h WHERE h.hash = f.hash)`, before); err != nil {
			return fmt.Errorf("store: pruning %s: %w", table, err)
		}
	}
	return nil
}

// MeshHeardFloor is the hour below which the rollup recomputes nothing: the
// greatest cutoff a prune has used. The zero time before the first prune.
// A floor ahead of the clock means nothing arriving now is being counted;
// the maintenance tick says so. To lower one that is wrong, set
// mesh_heard_state.pruned_before by hand (unix seconds, an hour's start):
// hours between the new and the old floor whose raw rows are gone will then
// be recomputed from what is left, which is the reason nothing lowers it
// automatically.
func (s *Store) MeshHeardFloor(ctx context.Context) (time.Time, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, `SELECT pruned_before FROM mesh_heard_state WHERE id = 1`).Scan(&v)
	if err != nil && err != sql.ErrNoRows {
		return time.Time{}, fmt.Errorf("store: reading the heard prune floor: %w", err)
	}
	if v == 0 {
		return time.Time{}, nil
	}
	return time.Unix(v, 0).UTC(), nil
}

// PurgeMeshHeardReceivers removes everything held about the given radios
// (full public keys): their raw rows and their hourly rows. It is for a
// radio whose host asked for its record to be removed
// (grid.meshcore.heardForget); the ingest drops such a radio's new records.
// A RETIRED radio is not purged: a retired node keeps its history.
//
// The radios' checks go with them (mesh_checks they sent and every result
// of those, and their own results as receivers; counted with the hourly
// rows).
//
// The other receivers' network_messages is recomputed for the hours the
// purged radios had raw rows in and that are still raw (at or after the
// prune floor), so a packet only a purged radio heard no longer counts
// there, and so are those hours' origin classes (mesh_heard_origin_hourly).
// Hours below the floor keep the network_messages AND the origin counts
// they had: both are network-wide, name no radio, and the rows that could
// say what the purged radio contributed are gone. So an hour only the
// purged radio heard, once below the floor, loses its hourly row and keeps
// its origin row. Not everything the radio ever contributed to is removed;
// everything that names it is.
//
// The rows are deleted in one transaction, which also recomputes the hour
// at the prune floor when the rollup no longer does; the other hours are
// recomputed after it, a day to a transaction. An origin row is replaced
// only in the transaction that rewrites it, and with no namer set it is
// left as it is (a stale row no longer adds up to the hour's count, and
// the next rollup with a namer redoes it). If a later transaction fails,
// run RollupMeshHeard from the start: it recomputes every hour above the
// floor, and removes the origin row of an hour left with no hourly row.
// It returns the raw and hourly rows deleted (also when the recompute
// then fails); with nothing to purge it writes nothing.
func (s *Store) PurgeMeshHeardReceivers(ctx context.Context, receivers []string, now time.Time) (raw, hourly int64, err error) {
	if len(receivers) == 0 {
		return 0, 0, nil
	}
	// Outside the write transaction, so an hourly tick with nothing to do
	// takes no write lock. Safe under the single writer: nothing else
	// deletes these rows, and a row arriving after the check is purged by
	// the next tick.
	var any bool
	if err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM mesh_heard WHERE receiver = ANY($1))
		    OR EXISTS (SELECT 1 FROM mesh_heard_windows WHERE receiver = ANY($1))
		    OR EXISTS (SELECT 1 FROM mesh_heard_hourly WHERE receiver = ANY($1))
		    OR EXISTS (SELECT 1 FROM mesh_checks WHERE sender = ANY($1))
		    OR EXISTS (SELECT 1 FROM mesh_check_results WHERE receiver = ANY($1))`, receivers).Scan(&any); err != nil {
		return 0, 0, fmt.Errorf("store: looking for purged receivers' heard rows: %w", err)
	}
	if !any {
		return 0, 0, nil
	}
	var hours []int64
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		raw, hourly, hours = 0, 0, nil
		pruned, err := heardPrunedBefore(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT DISTINCT heard_at / $3 FROM mesh_heard WHERE receiver = ANY($1) AND heard_at >= $2
			ORDER BY 1`, receivers, pruned*1000, hourMs)
		if err != nil {
			return fmt.Errorf("store: finding purged receivers' heard hours: %w", err)
		}
		for rows.Next() {
			var h int64
			if err := rows.Scan(&h); err != nil {
				rows.Close()
				return fmt.Errorf("store: scanning a purged heard hour: %w", err)
			}
			hours = append(hours, h)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("store: finding purged receivers' heard hours: %w", err)
		}
		// What the radio's packets said stays when another radio heard
		// them too, dated from that radio's first record; a message or an
		// advert sender only this radio heard goes with its rows (the
		// orphans, below).
		for _, f := range []struct {
			table string
			kind  int64
		}{{"mesh_heard_messages", meshKindChannelText}, {"mesh_heard_adverts", meshKindAdvert}} {
			if _, err := tx.ExecContext(ctx, `
				UPDATE `+f.table+` f SET first_heard_at = x.at
				FROM (SELECT h.hash, min(h.heard_at) AS at FROM mesh_heard h
				      WHERE h.hash IN (SELECT hash FROM mesh_heard WHERE receiver = ANY($1) AND kind = $2)
				        AND NOT h.receiver = ANY($1)
				      GROUP BY h.hash) x
				WHERE f.hash = x.hash AND f.first_heard_at <> x.at`, receivers, f.kind); err != nil {
				return fmt.Errorf("store: redating %s of purged receivers: %w", f.table, err)
			}
		}
		// And the radio is no longer one whose record proves a message.
		if _, err := tx.ExecContext(ctx, `
			UPDATE mesh_heard_messages f
			SET proved_by = ARRAY(SELECT x FROM unnest(f.proved_by) AS x WHERE NOT x = ANY($1) ORDER BY x)
			WHERE f.proved_by && $1::text[]`, receivers); err != nil {
			return fmt.Errorf("store: forgetting purged receivers' message proofs: %w", err)
		}
		for _, q := range []struct {
			sql string
			n   *int64
		}{
			{`DELETE FROM mesh_heard WHERE receiver = ANY($1)`, &raw},
			{`DELETE FROM mesh_heard_windows WHERE receiver = ANY($1)`, &raw},
			{`DELETE FROM mesh_heard_hourly WHERE receiver = ANY($1)`, &hourly},
		} {
			res, err := tx.ExecContext(ctx, q.sql, receivers)
			if err != nil {
				return fmt.Errorf("store: purging heard rows: %w", err)
			}
			n, _ := res.RowsAffected()
			*q.n += n
		}
		// Its radio checks too: the ones it sent, with every receiver's
		// result of them, and its own results as a receiver.
		n, err := purgeMeshChecks(ctx, tx, receivers)
		if err != nil {
			return err
		}
		if err := dropHeardOrphans(ctx, tx, 0); err != nil {
			return err
		}
		hourly += n
		// An hour the rollup no longer recomputes (the one the floor
		// stands at, once frozen) is redone here, with the delete: a
		// failure further on is made good by a rollup from the start,
		// and that rollup would never reach this hour.
		frozen, err := heardFrozenBelow(ctx, tx, pruned)
		if err != nil {
			return err
		}
		var below []int64
		for len(hours) > 0 && hours[0] < frozen {
			below, hours = append(below, hours[0]), hours[1:]
		}
		return s.rollupHeardHours(ctx, tx, below, now)
	})
	if err != nil {
		return 0, 0, err
	}
	// The other receivers' hours, a day to a transaction like the rollup
	// (a radio with a week of rows touches every hour of it). The rows are
	// gone already; if this fails, the hours not reached still hold what
	// the radio contributed until a rollup redoes them, so the caller must
	// run one from the start (the scheduler does).
	for start := 0; start < len(hours); start += heardRollupChunk {
		chunk := hours[start:min(start+heardRollupChunk, len(hours))]
		err := s.inTx(ctx, func(tx *sql.Tx) error {
			// The floor again: a prune may have run since the delete.
			pruned, err := heardPrunedBefore(ctx, tx)
			if err != nil {
				return err
			}
			for len(chunk) > 0 && chunk[0] < pruned/3600 {
				chunk = chunk[1:]
			}
			return s.rollupHeardHours(ctx, tx, chunk, now)
		})
		if err != nil {
			return raw, hourly, fmt.Errorf("store: recomputing the hours of purged receivers: %w", err)
		}
	}
	return raw, hourly, nil
}

// MeshHeardHasRaw says whether any raw heard row is held: a stretch of
// listening or a packet. False on a Grid nothing reports to, and once
// everything has aged out.
func (s *Store) MeshHeardHasRaw(ctx context.Context) (bool, error) {
	var any bool
	if err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM mesh_heard_windows) OR EXISTS (SELECT 1 FROM mesh_heard)`).Scan(&any); err != nil {
		return false, fmt.Errorf("store: looking for raw heard rows: %w", err)
	}
	return any, nil
}

// MeshHeardStream says how current the heard record is: when the Grid last
// stored a stretch of listening from any receiver (the zero time when it
// holds none; raw stretches are pruned after the retention, so a stream
// quiet for longer reads the same as one that never reported), and the
// start of the hour the last rollup ran in (the zero time before the first):
// mesh_heard_hourly is complete, as far as records had arrived, for every
// hour before it and says nothing reliable about the hours from it on.
func (s *Store) MeshHeardStream(ctx context.Context) (lastReceived, rolledUpThrough time.Time, err error) {
	var recv sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT max(received_at) FROM mesh_heard_windows`).Scan(&recv); err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("store: reading the newest heard stretch: %w", err)
	}
	var through int64
	if err := s.db.QueryRowContext(ctx, `SELECT rolled_up_through FROM mesh_heard_state WHERE id = 1`).Scan(&through); err != nil && err != sql.ErrNoRows {
		return time.Time{}, time.Time{}, fmt.Errorf("store: reading how far the heard rollup has run: %w", err)
	}
	if recv.Valid {
		lastReceived = time.Unix(recv.Int64, 0).UTC()
	}
	if through > 0 {
		rolledUpThrough = time.Unix(through, 0).UTC()
	}
	return lastReceived, rolledUpThrough, nil
}

// MeshHeardReceivers returns every receiver with an hour on record that
// starts before the given time, and the newest such hour's start, however
// long ago. A reader passes the end of what it may publish (the rollup's
// mark), so an hour still being filled is never named. It walks the primary
// key one receiver at a time, so it costs by the number of receivers, not
// of rows.
func (s *Store) MeshHeardReceivers(ctx context.Context, before time.Time) (map[string]time.Time, error) {
	rows, err := s.db.QueryContext(ctx, `
		WITH RECURSIVE r AS (
		  (SELECT receiver FROM mesh_heard_hourly ORDER BY receiver LIMIT 1)
		  UNION ALL
		  SELECT (SELECT receiver FROM mesh_heard_hourly WHERE receiver > r.receiver ORDER BY receiver LIMIT 1)
		  FROM r WHERE r.receiver IS NOT NULL
		)
		SELECT r.receiver, (SELECT max(hour) FROM mesh_heard_hourly h WHERE h.receiver = r.receiver AND h.hour < $1)
		FROM r WHERE r.receiver IS NOT NULL`, before.Unix())
	if err != nil {
		return nil, fmt.Errorf("store: listing heard receivers: %w", err)
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var receiver string
		var hour sql.NullInt64
		if err := rows.Scan(&receiver, &hour); err != nil {
			return nil, fmt.Errorf("store: scanning a heard receiver: %w", err)
		}
		if hour.Valid {
			out[receiver] = time.Unix(hour.Int64, 0).UTC()
		}
	}
	return out, rows.Err()
}
