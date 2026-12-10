package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Where flooded packets came into what gateway radios hear (migration
// 0014, mesh_heard_origin_hourly).
//
// A flood packet's path lists the repeaters that forwarded it, first
// repeater first. So a copy with no hops was heard straight from its
// sender, and a copy with hops names the first repeater to pass it on.
// That is all the record can say about where a packet came from, and it is
// what the four classes are: never the sender, which nothing here names.
//
// Per distinct flood packet of an hour, from that hour's copies at every
// receiver:
//   - first-hand, when any receiver has a copy with no hops;
//   - otherwise the class of the EARLIEST copy whose first hop can be
//     named (via SIERRA, or via another known node): a flood leaves its
//     sender through every repeater in range, so copies can differ in
//     their first hop, and the earliest is the one nearest the start;
//   - unknown when no copy's first hop can be named.
// Naming a hop is the caller's (MeshHeardOriginFunc): the store holds no
// resolver, and the scheduler builds one from the stored mesh nodes by the
// rule relay credit uses (a 2+ byte prefix that exactly one relay-capable
// node carries; never a 1-byte hop).
//
// The classes are fixed when the hour is computed: a node learned later
// does not reclassify an hour that is not recomputed, and an hour below
// the prune floor is never recomputed.

// MeshHeardOrigin is where a flood packet was first repeated or heard.
type MeshHeardOrigin int

const (
	// MeshOriginUnknown: the first repeater could not be named.
	MeshOriginUnknown MeshHeardOrigin = iota
	// MeshOriginFirstHand: a receiver heard it with no hops.
	MeshOriginFirstHand
	// MeshOriginViaSierra: the first repeater is a SIERRA node.
	MeshOriginViaSierra
	// MeshOriginViaOther: the first repeater is another known node.
	MeshOriginViaOther
)

// MeshHeardOriginFunc classes a flood path's first hop (lowercase hex, 1 to
// 3 bytes): MeshOriginViaSierra, MeshOriginViaOther, or MeshOriginUnknown
// when it cannot name the node. It must be pure for the length of a
// rollup: the same hop, the same answer.
type MeshHeardOriginFunc func(firstHop string) MeshHeardOrigin

// SetMeshHeardOrigin sets how the rollup names a flood path's first hop.
// The scheduler sets it before each maintenance tick, from the mesh nodes
// then stored. With none set, a packet no receiver heard first-hand is
// unknown.
func (s *Store) SetMeshHeardOrigin(f MeshHeardOriginFunc) {
	if f == nil {
		s.heardOrigin.Store(nil)
		return
	}
	s.heardOrigin.Store(&f)
}

// MeshHeardOriginCounts is one kind's distinct flood packets by class.
type MeshHeardOriginCounts struct {
	FirstHand, ViaSierra, ViaOther, Unknown int
}

func (c *MeshHeardOriginCounts) add(o MeshHeardOrigin) {
	switch o {
	case MeshOriginFirstHand:
		c.FirstHand++
	case MeshOriginViaSierra:
		c.ViaSierra++
	case MeshOriginViaOther:
		c.ViaOther++
	default:
		c.Unknown++
	}
}

// Total is the kind's distinct flood packets.
func (c MeshHeardOriginCounts) Total() int {
	return c.FirstHand + c.ViaSierra + c.ViaOther + c.Unknown
}

// MeshHeardOriginHour is one hour's flood packets by kind and class. The
// three totals add up to the hour's distinct flood packets.
type MeshHeardOriginHour struct {
	Hour                   time.Time
	Channel, Direct, Other MeshHeardOriginCounts
	UpdatedAt              time.Time
}

// heardFirstHop is a flood copy's first hop, or "" when the row has none
// or its path is not what its hop count and hash size say.
func heardFirstHop(hops, hashSize int, path string) string {
	if hops <= 0 || hashSize < 1 || hashSize > 3 || len(path) < hashSize*2 {
		return ""
	}
	return strings.ToLower(path[:hashSize*2])
}

// rollupHeardOrigins recomputes mesh_heard_origin_hourly for the hours
// firstHour..lastHour (hours since the epoch) from the raw rows: an hour
// with flood packets gets its row, an hour without loses any it had (only
// a purge empties an hour the rollup still recomputes).
func (s *Store) rollupHeardOrigins(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64, now time.Time) error {
	classify := MeshHeardOriginFunc(func(string) MeshHeardOrigin { return MeshOriginUnknown })
	if f := s.heardOrigin.Load(); f != nil {
		classify = *f
	}
	type packet struct {
		kind      int
		firstHand bool
		at        int64 // of the copy the class is from
		hop       string
		class     MeshHeardOrigin
	}
	type key struct {
		hour int64
		hash string
	}
	packets := map[key]*packet{}
	classes := map[string]MeshHeardOrigin{} // a hop is classed once a run
	rows, err := tx.QueryContext(ctx, `
		SELECT heard_at / $3, hash, kind, hops, hash_size, path, heard_at
		FROM mesh_heard
		WHERE heard_at >= $1 AND heard_at < $2 AND route IN ($4, $5)`,
		firstHour*hourMs, (lastHour+1)*hourMs, hourMs, meshRouteTransportFlood, meshRouteFlood)
	if err != nil {
		return fmt.Errorf("store: reading flood packets for their origin: %w", err)
	}
	for rows.Next() {
		var k key
		var kind, hops, hashSize int
		var path string
		var at int64
		if err := rows.Scan(&k.hour, &k.hash, &kind, &hops, &hashSize, &path, &at); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning a flood packet for its origin: %w", err)
		}
		p := packets[k]
		if p == nil {
			p = &packet{kind: kind}
			packets[k] = p
		}
		if hops == 0 {
			p.firstHand = true
			continue
		}
		hop := heardFirstHop(hops, hashSize, path)
		if hop == "" {
			continue
		}
		class, ok := classes[hop]
		if !ok {
			class = classify(hop)
			classes[hop] = class
		}
		if class != MeshOriginViaSierra && class != MeshOriginViaOther {
			continue
		}
		// The earliest copy that names its first repeater; rows come in no
		// order, so a tie is settled by the hop itself, the same way on
		// every run.
		if p.class == MeshOriginUnknown || at < p.at || (at == p.at && hop < p.hop) {
			p.at, p.hop, p.class = at, hop, class
		}
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: reading flood packets for their origin: %w", err)
	}

	hours := map[int64]*MeshHeardOriginHour{}
	for k, p := range packets {
		h := hours[k.hour]
		if h == nil {
			h = &MeshHeardOriginHour{}
			hours[k.hour] = h
		}
		class := p.class
		if p.firstHand {
			class = MeshOriginFirstHand
		}
		switch p.kind {
		case meshKindChannelText:
			h.Channel.add(class)
		case meshKindDirectText:
			h.Direct.add(class)
		default:
			h.Other.add(class)
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM mesh_heard_origin_hourly WHERE hour >= $1 AND hour < $2`,
		firstHour*3600, (lastHour+1)*3600); err != nil {
		return fmt.Errorf("store: clearing heard origin hours: %w", err)
	}
	order := make([]int64, 0, len(hours))
	for h := range hours {
		order = append(order, h)
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	const cols = 14
	for start := 0; start < len(order); start += heardChunk {
		chunk := order[start:min(start+heardChunk, len(order))]
		args := make([]any, 0, len(chunk)*cols)
		var values strings.Builder
		for i, hour := range chunk {
			h := hours[hour]
			if i > 0 {
				values.WriteString(", ")
			}
			values.WriteString("(" + params(i*cols+1, cols) + ")")
			args = append(args, hour*3600,
				h.Channel.FirstHand, h.Channel.ViaSierra, h.Channel.ViaOther, h.Channel.Unknown,
				h.Direct.FirstHand, h.Direct.ViaSierra, h.Direct.ViaOther, h.Direct.Unknown,
				h.Other.FirstHand, h.Other.ViaSierra, h.Other.ViaOther, h.Other.Unknown, now.Unix())
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO mesh_heard_origin_hourly (hour,
			  channel_first_hand, channel_via_sierra, channel_via_other, channel_unknown,
			  direct_first_hand, direct_via_sierra, direct_via_other, direct_unknown,
			  other_first_hand, other_via_sierra, other_via_other, other_unknown, updated_at)
			VALUES `+values.String(), args...); err != nil {
			return fmt.Errorf("store: writing %d heard origin hours: %w", len(chunk), err)
		}
	}
	return nil
}

// MeshHeardOrigins returns the hours in [from, to) that have flood packets,
// oldest first. An hour with no row had none heard, or nobody listening:
// mesh_heard_hourly says which.
func (s *Store) MeshHeardOrigins(ctx context.Context, from, to time.Time) ([]MeshHeardOriginHour, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT hour,
		       channel_first_hand, channel_via_sierra, channel_via_other, channel_unknown,
		       direct_first_hand, direct_via_sierra, direct_via_other, direct_unknown,
		       other_first_hand, other_via_sierra, other_via_other, other_unknown, updated_at
		FROM mesh_heard_origin_hourly WHERE hour >= $1 AND hour < $2 ORDER BY hour`,
		from.Unix(), to.Unix())
	if err != nil {
		return nil, fmt.Errorf("store: reading heard origin hours: %w", err)
	}
	defer rows.Close()
	var out []MeshHeardOriginHour
	for rows.Next() {
		var h MeshHeardOriginHour
		var hour, updated int64
		if err := rows.Scan(&hour,
			&h.Channel.FirstHand, &h.Channel.ViaSierra, &h.Channel.ViaOther, &h.Channel.Unknown,
			&h.Direct.FirstHand, &h.Direct.ViaSierra, &h.Direct.ViaOther, &h.Direct.Unknown,
			&h.Other.FirstHand, &h.Other.ViaSierra, &h.Other.ViaOther, &h.Other.Unknown, &updated); err != nil {
			return nil, fmt.Errorf("store: scanning a heard origin hour: %w", err)
		}
		h.Hour, h.UpdatedAt = time.Unix(hour, 0).UTC(), time.Unix(updated, 0).UTC()
		out = append(out, h)
	}
	return out, rows.Err()
}
