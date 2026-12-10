package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"
)

// Single packets out of the raw heard record (mesh_heard, mesh_heard_windows):
// which packets the gateway radios recorded and, for one of them, each
// radio's copy. Unlike everything else read from the heard record this is
// the raw rows, not the hourly figures, so it covers only what the prune
// has left (grid.meshcore.heardRetention) and includes records of the hour
// in progress as they arrive.
//
// A packet is the copies of one hash within heardCopyWindow of the first:
// the grouping the origin split uses (mesh_heard_origin.go). The same hash
// heard again later is another packet.
//
// ONLY BROADCAST KINDS ARE EVER RETURNED (MeshKindIsBroadcast). A packet
// addressed to one node (a direct text, a request or its response, an ack,
// a returned path, a trace) is counted in the hourly figures and never
// listed, by hash or otherwise: its header is all the Grid holds, and a
// list of when two radios exchanged packets is a record of who talks to
// whom. The filter is in the SQL of both reads, so no caller can forget it.

// MeshCore payload types that are broadcasts: an advert, and a channel's
// text or data. Every other type, including any this code does not know,
// is treated as addressed to one node.
const (
	meshKindAdvert      = 4
	meshKindChannelData = 6
)

// meshBroadcastKinds is MeshKindIsBroadcast as a list, for SQL.
var meshBroadcastKinds = []int64{meshKindAdvert, meshKindChannelText, meshKindChannelData}

// MeshKindIsBroadcast says whether packets of a MeshCore payload type may
// be listed one by one: an allowlist, so a type added to the protocol is
// private until someone decides otherwise. The origin split's "direct"
// class (direct text) is one of the kinds this leaves out.
func MeshKindIsBroadcast(kind int) bool {
	for _, k := range meshBroadcastKinds {
		if int64(kind) == k {
			return true
		}
	}
	return false
}

// MeshPacketCopy is one record of a packet at one receiver.
type MeshPacketCopy struct {
	Receiver string
	HeardAt  time.Time
	Kind     int
	Route    int
	Hops     int
	// HashSize is the bytes per hop of Path (hex, Hops*HashSize bytes).
	// Both are empty on a copy read for a list.
	HashSize int
	Path     string
	SNR      float64
	RSSI     int
}

// MeshPacket is a packet and its records, oldest first.
type MeshPacket struct {
	Hash   string
	Copies []MeshPacketCopy
}

// FirstHeardAt is when the first copy was recorded.
func (p MeshPacket) FirstHeardAt() time.Time { return p.Copies[0].HeardAt }

// Kind and Route are the first copy's.
func (p MeshPacket) Kind() int  { return p.Copies[0].Kind }
func (p MeshPacket) Route() int { return p.Copies[0].Route }

// meshPacketChunk is how many raw rows one read of the list takes (a
// variable so a test can make a page span several reads).
var meshPacketChunk = 5000

// clusterPackets groups copies (any order) into packets, newest first.
func clusterPackets(copies map[string][]MeshPacketCopy) []MeshPacket {
	var out []MeshPacket
	for hash, cs := range copies {
		sort.SliceStable(cs, func(i, j int) bool { return cs[i].HeardAt.Before(cs[j].HeardAt) })
		for start := 0; start < len(cs); {
			end := start + 1
			for end < len(cs) && cs[end].HeardAt.Sub(cs[start].HeardAt).Milliseconds() <= heardCopyWindow {
				end++
			}
			out = append(out, MeshPacket{Hash: hash, Copies: cs[start:end]})
			start = end
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if a, b := out[i].FirstHeardAt(), out[j].FirstHeardAt(); !a.Equal(b) {
			return a.After(b)
		}
		return out[i].Hash < out[j].Hash
	})
	return out
}

// MeshPackets returns the broadcast packets first recorded in [from, to)
// by any of the given receivers, newest first, at most limit of them; the
// second result says there were more. kinds narrows the payload types (nil:
// every broadcast kind; a kind that is not a broadcast is ignored). keep,
// when set, chooses among the packets (a place's receivers): it is given
// each packet with every copy the given receivers recorded.
//
// It walks the record backwards from to in chunks and stops once limit
// packets are settled, so a page of a busy day reads a few thousand rows;
// a filter that matches little reads the whole window. One snapshot.
//
// The grouping is made over what was read. A hash recorded again and again
// less than a window apart for longer than a window (nothing a flood does)
// could be cut into packets differently by a read that starts elsewhere.
func (s *Store) MeshPackets(ctx context.Context, from, to time.Time, kinds []int, receivers []string, keep func(MeshPacket) bool, limit int) ([]MeshPacket, bool, error) {
	var ks []int64
	for _, k := range meshBroadcastKinds {
		if len(kinds) == 0 {
			ks = append(ks, k)
		}
		for _, want := range kinds {
			if int64(want) == k {
				ks = append(ks, k)
				break
			}
		}
	}
	if len(ks) == 0 || len(receivers) == 0 || limit <= 0 || !from.Before(to) {
		return nil, false, nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, false, fmt.Errorf("store: reading heard packets: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// One kind is an equality, which walks mesh_heard_kind_heard_at (0015)
	// in time order; several walk mesh_heard_heard_at and pass over the
	// rest.
	kindIs, kindArg := "kind = ANY($3)", any(ks)
	if len(ks) == 1 {
		kindIs, kindArg = "kind = $3", any(ks[0])
	}
	fromMs, toMs := from.UnixMilli(), to.UnixMilli()
	// A copy up to the window after `to` belongs to a packet first heard
	// before it; one up to the window before `from` says a packet heard
	// just after `from` did not start there.
	stop := fromMs - heardCopyWindow
	cursor := toMs + heardCopyWindow // rows at or before it are still to read
	copies := map[string][]MeshPacketCopy{}
	read, next := 0, 1
	// settled returns the packets that cannot change by reading further
	// back: first heard more than a window after the oldest row read.
	settled := func(readTo int64) []MeshPacket {
		var out []MeshPacket
		for _, p := range clusterPackets(copies) {
			first := p.FirstHeardAt().UnixMilli()
			if first < fromMs || first >= toMs || first <= readTo+heardCopyWindow {
				continue
			}
			if keep == nil || keep(p) {
				out = append(out, p)
			}
		}
		return out
	}
	for {
		rows, err := tx.QueryContext(ctx, `
			SELECT hash, heard_at, kind, route, hops, receiver FROM mesh_heard
			WHERE heard_at <= $1 AND heard_at >= $2 AND `+kindIs+` AND receiver = ANY($4)
			ORDER BY heard_at DESC LIMIT $5`, cursor, stop, kindArg, receivers, meshPacketChunk)
		if err != nil {
			return nil, false, fmt.Errorf("store: reading heard packets: %w", err)
		}
		type row struct {
			hash string
			at   int64
			c    MeshPacketCopy
		}
		var chunk []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.hash, &r.at, &r.c.Kind, &r.c.Route, &r.c.Hops, &r.c.Receiver); err != nil {
				rows.Close()
				return nil, false, fmt.Errorf("store: scanning a heard packet: %w", err)
			}
			r.c.HeardAt = time.UnixMilli(r.at).UTC()
			chunk = append(chunk, r)
		}
		if err := rows.Close(); err != nil {
			return nil, false, fmt.Errorf("store: reading heard packets: %w", err)
		}
		full := len(chunk) == meshPacketChunk
		readTo := stop - heardCopyWindow - 1 // everything down to stop is read
		if full {
			// The chunk may end inside a millisecond: leave that one for
			// the next read, which takes it whole.
			last := chunk[len(chunk)-1].at
			n := len(chunk)
			for n > 0 && chunk[n-1].at == last {
				n--
			}
			if n == 0 {
				// A whole chunk stamped the same millisecond: read that
				// millisecond without a limit rather than loop on it.
				return nil, false, fmt.Errorf("store: reading heard packets: more than %d records at one millisecond", meshPacketChunk)
			}
			chunk = chunk[:n]
			cursor = last
			readTo = last + 1
		}
		for _, r := range chunk {
			copies[r.hash] = append(copies[r.hash], r.c)
		}
		if !full {
			out := settled(readTo)
			if len(out) > limit {
				return out[:limit], true, nil
			}
			return out, false, nil
		}
		// Grouping everything read so far costs by its size: do it each
		// time the rows read have doubled, not after every chunk, so a
		// filter that keeps little does not make the walk quadratic.
		read += len(chunk)
		if read < next {
			continue
		}
		next = read * 2
		if out := settled(readTo); len(out) > limit {
			return out[:limit], true, nil
		}
	}
}

// MeshPacketByHash returns one broadcast packet by its hash with every
// field of every copy the given receivers recorded: the newest packet of
// that hash, or with at set the one whose copies span it (from its first
// copy to heardCopyWindow after). ErrNotFound when there is none, which is
// also the answer for a hash that exists and is not a broadcast: the two
// must not be told apart.
func (s *Store) MeshPacketByHash(ctx context.Context, hash string, at time.Time, receivers []string) (MeshPacket, error) {
	if len(receivers) == 0 {
		return MeshPacket{}, ErrNotFound
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT heard_at, kind, route, hops, hash_size, path, snr, rssi, receiver FROM mesh_heard
		WHERE hash = $1 AND kind = ANY($2) AND receiver = ANY($3)`, hash, meshBroadcastKinds, receivers)
	if err != nil {
		return MeshPacket{}, fmt.Errorf("store: reading a heard packet: %w", err)
	}
	defer rows.Close()
	copies := map[string][]MeshPacketCopy{}
	for rows.Next() {
		var c MeshPacketCopy
		var ms int64
		if err := rows.Scan(&ms, &c.Kind, &c.Route, &c.Hops, &c.HashSize, &c.Path, &c.SNR, &c.RSSI, &c.Receiver); err != nil {
			return MeshPacket{}, fmt.Errorf("store: scanning a heard packet: %w", err)
		}
		c.HeardAt = time.UnixMilli(ms).UTC()
		copies[hash] = append(copies[hash], c)
	}
	if err := rows.Err(); err != nil {
		return MeshPacket{}, fmt.Errorf("store: reading a heard packet: %w", err)
	}
	for _, p := range clusterPackets(copies) { // newest first
		if at.IsZero() {
			return p, nil
		}
		if d := at.Sub(p.FirstHeardAt()).Milliseconds(); d >= 0 && d <= heardCopyWindow {
			return p, nil
		}
	}
	return MeshPacket{}, ErrNotFound
}

// MeshHeardListening says, for each receiver with a stretch of listening
// that touches [from, to], whether its record of that time is whole: one
// stretch (or several that join) covers all of it and none that touches it
// lost a record. A receiver that is absent, or false, was not listening
// through it or cannot say what it missed: unknown, never "did not hear".
// It is the radio checks' rule for a miss (ComputeMeshCheckResults).
func (s *Store) MeshHeardListening(ctx context.Context, from, to time.Time) (map[string]bool, error) {
	lo, hi := from.UnixMilli(), to.UnixMilli()
	rows, err := s.db.QueryContext(ctx, `
		SELECT receiver, from_at, to_at, lost FROM mesh_heard_windows WHERE to_at >= $1 AND from_at <= $2`, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("store: reading heard windows: %w", err)
	}
	defer rows.Close()
	spans, lossy := map[string][][2]int64{}, map[string]bool{}
	for rows.Next() {
		var rx string
		var f, t int64
		var lost int
		if err := rows.Scan(&rx, &f, &t, &lost); err != nil {
			return nil, fmt.Errorf("store: scanning a heard window: %w", err)
		}
		if t > f {
			spans[rx] = append(spans[rx], [2]int64{f, t})
		}
		if lost > 0 {
			lossy[rx] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: reading heard windows: %w", err)
	}
	out := make(map[string]bool, len(spans))
	for rx, sp := range spans {
		out[rx] = !lossy[rx] && spanCovers(mergeSpans(sp), lo, hi)
	}
	return out, nil
}
