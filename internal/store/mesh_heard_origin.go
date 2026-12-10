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
// It is an inference and can be wrong either way (the namer's rules, in
// internal/ingest/heard_origin.go, say how).
//
// A PACKET is the copies of one hash that receivers recorded within
// heardCopyWindow (60 s) of the first of them, the comparison's own rule,
// whichever hours they fall in. Its class, from all of its copies:
//   - first-hand, when any receiver has a copy with no hops;
//   - otherwise the class of the EARLIEST copy whose first hop can be
//     named (via SIERRA, or via another known node), provided every copy
//     that names its first hop within heardOriginTolerance (2 s, the
//     receivers' clocks) of that one agrees; when they disagree the packet
//     is unknown, because which came first cannot be told;
//   - unknown when no copy's first hop can be named.
// A packet is counted in every hour it has a copy in, as network_messages
// counts it (so one heard at 12:59:59 and again at 13:00:00 is in both
// hours' counts), with the SAME class in each when the hours are computed
// together. They are unless a late record arrives for one of them only.
//
// Two things are left out, the same way, of these counts and of the
// network counts on mesh_heard_hourly:
//   - radio checks (a hash in mesh_checks sent around the hours): they are
//     SIERRA's own test messages, not use of the mesh;
//   - nothing else. Adverts and SIERRA's monitoring requests are traffic
//     like any other and are in "other".
// A kind whose path is not a list of repeaters (TRACE: SNR samples) is
// counted and always unknown; the caller says which kinds (PathIsHops, the
// predicate relay credit uses).
//
// Naming a hop is the caller's (MeshHeardOriginNamer): the store holds no
// resolver, and the scheduler builds one from the stored mesh nodes by the
// rule relay credit uses. With NO namer set the classes are not computed
// and no row is touched: an hour first counted then has no origin row, and
// one recounted then keeps a row that no longer adds up to its count. Both
// read as "not classed", and the next rollup that has a namer recomputes
// them while the raw rows exist (heardOriginMissing), the hour at the
// prune floor included: its count is frozen, its classes are redone alone.
//
// The classes are as of the last time the hour was computed: they can
// change while the hour is raw (a late record, a node learned), and are
// fixed once it is below the prune floor. Forgetting a radio
// (PurgeMeshHeardReceivers) recomputes the hours still raw; an hour below
// the floor keeps the counts the radio contributed to, which are
// network-wide and name nobody, exactly as network_messages does.

// heardOriginTolerance is how far apart two receivers' clocks may put the
// same moment, in milliseconds.
const heardOriginTolerance = int64(2000)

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

// MeshHeardOriginNamer is how the rollup reads a flood copy's path. Both
// functions must be pure for the length of a rollup.
type MeshHeardOriginNamer struct {
	// PathIsHops says whether a packet of this route and kind lists, in
	// its path, the repeaters that forwarded it.
	PathIsHops func(route, kind int) bool
	// FirstHop classes a path's first hop (lowercase hex, 1 to 3 bytes):
	// MeshOriginViaSierra, MeshOriginViaOther, or MeshOriginUnknown when
	// it cannot name the node.
	FirstHop func(hop string) MeshHeardOrigin
}

// SetMeshHeardOrigin sets how the rollup names a flood path's first hop.
// The scheduler sets it before each rollup, from the mesh nodes then
// stored. With nil the classes are not computed (see above).
func (s *Store) SetMeshHeardOrigin(n *MeshHeardOriginNamer) {
	s.heardOrigin.Store(n)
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

// heardCheckHashes lists the hashes of the radio checks sent around the
// hours firstHour..lastHour: packets the network counts and the origin
// classes leave out. Both read this one list.
func heardCheckHashes(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT hash FROM mesh_checks WHERE sent_at >= $1 AND sent_at < $2`,
		firstHour*hourMs-meshCheckLate.Milliseconds()-heardCopyWindow, (lastHour+1)*hourMs+meshCheckEarly.Milliseconds()+heardCopyWindow)
	if err != nil {
		return nil, fmt.Errorf("store: reading the radio checks' hashes: %w", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, fmt.Errorf("store: scanning a radio check's hash: %w", err)
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// heardOriginMissing lists, ascending, the hours at or after floorHour
// whose origin row is not what a rollup with a namer would have left:
//   - flood packets counted, raw rows still held, and no origin row or one
//     that does not add up to the count (computed with no namer set, or
//     recounted since without one);
//   - an origin row and no hourly row at all (a purge that removed the
//     only receiver's rows and did not get to recompute the hour).
//
// The caller recomputes them; an hour of the second kind with no raw rows
// left loses its origin row.
func heardOriginMissing(ctx context.Context, tx *sql.Tx, floorHour int64) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT h.hour / 3600
		FROM (SELECT hour, max(network_messages) AS n FROM mesh_heard_hourly WHERE hour >= $1 GROUP BY hour) h
		LEFT JOIN mesh_heard_origin_hourly o ON o.hour = h.hour
		WHERE h.n > 0
		  AND (o.hour IS NULL OR h.n <> o.channel_first_hand + o.channel_via_sierra + o.channel_via_other + o.channel_unknown
		       + o.direct_first_hand + o.direct_via_sierra + o.direct_via_other + o.direct_unknown
		       + o.other_first_hand + o.other_via_sierra + o.other_via_other + o.other_unknown)
		  AND EXISTS (SELECT 1 FROM mesh_heard r WHERE r.heard_at >= h.hour * 1000 AND r.heard_at < (h.hour + 3600) * 1000)
		UNION
		SELECT o.hour / 3600 FROM mesh_heard_origin_hourly o
		WHERE o.hour >= $1 AND NOT EXISTS (SELECT 1 FROM mesh_heard_hourly h WHERE h.hour = o.hour)
		ORDER BY 1`, floorHour*3600)
	if err != nil {
		return nil, fmt.Errorf("store: finding heard hours with no origin: %w", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var h int64
		if err := rows.Scan(&h); err != nil {
			return nil, fmt.Errorf("store: scanning a heard hour with no origin: %w", err)
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// What a flood copy says about where its packet came in.
const (
	originCopySilent    = iota // nothing: a path that is not hops, or a hop nobody can name
	originCopyFirstHand        // no hops
	originCopySierra
	originCopyOther
)

type originCopy struct {
	at   int64
	kind int16
	says uint8
}

// originClass is the class of one packet from its copies, oldest first.
func originClass(copies []originCopy) MeshHeardOrigin {
	named := -1
	for i, c := range copies {
		switch c.says {
		case originCopyFirstHand:
			return MeshOriginFirstHand
		case originCopySierra, originCopyOther:
			if named < 0 {
				named = i
			}
		}
	}
	if named < 0 {
		return MeshOriginUnknown
	}
	first := copies[named]
	for _, c := range copies[named+1:] {
		if c.at-first.at > heardOriginTolerance {
			break
		}
		if (c.says == originCopySierra || c.says == originCopyOther) && c.says != first.says {
			return MeshOriginUnknown
		}
	}
	if first.says == originCopySierra {
		return MeshOriginViaSierra
	}
	return MeshOriginViaOther
}

// rollupHeardOrigins recomputes mesh_heard_origin_hourly for the hours
// firstHour..lastHour (hours since the epoch) from the raw rows: an hour
// with flood packets gets its row, an hour without loses any it had. With
// no namer set it does nothing.
func (s *Store) rollupHeardOrigins(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64, checks []string, now time.Time) error {
	namer := s.heardOrigin.Load()
	if namer == nil {
		// Nothing is written and nothing removed: a row from an earlier
		// run stays until a run with a namer replaces it. If the hour's
		// count has moved since, the row no longer adds up to it, which
		// is how both the reader and heardOriginMissing know it is stale.
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM mesh_heard_origin_hourly WHERE hour >= $1 AND hour < $2`,
		firstHour*3600, (lastHour+1)*3600); err != nil {
		return fmt.Errorf("store: clearing heard origin hours: %w", err)
	}
	isCheck := make(map[string]bool, len(checks))
	for _, h := range checks {
		isCheck[h] = true
	}
	lo, hi := firstHour*hourMs, (lastHour+1)*hourMs
	copies := map[string][]originCopy{}
	hops := map[string]uint8{} // a hop is classed once a run
	pathIsHops := map[[2]int]bool{}
	rows, err := tx.QueryContext(ctx, `
		SELECT hash, kind, route, hops, hash_size, path, heard_at
		FROM mesh_heard
		WHERE heard_at >= $1 AND heard_at < $2 AND route IN ($3, $4)`,
		lo-heardCopyWindow, hi+heardCopyWindow, meshRouteTransportFlood, meshRouteFlood)
	if err != nil {
		return fmt.Errorf("store: reading flood packets for their origin: %w", err)
	}
	for rows.Next() {
		var hash, path string
		var kind, route, nHops, hashSize int
		var at int64
		if err := rows.Scan(&hash, &kind, &route, &nHops, &hashSize, &path, &at); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning a flood packet for its origin: %w", err)
		}
		if isCheck[hash] {
			continue
		}
		c := originCopy{at: at, kind: int16(kind)}
		rk := [2]int{route, kind}
		isHops, ok := pathIsHops[rk]
		if !ok {
			isHops = namer.PathIsHops(route, kind)
			pathIsHops[rk] = isHops
		}
		switch {
		case !isHops:
		case nHops == 0:
			c.says = originCopyFirstHand
		default:
			if hop := heardFirstHop(nHops, hashSize, path); hop != "" {
				says, ok := hops[hop]
				if !ok {
					switch namer.FirstHop(hop) {
					case MeshOriginViaSierra:
						says = originCopySierra
					case MeshOriginViaOther:
						says = originCopyOther
					}
					hops[hop] = says
				}
				c.says = says
			}
		}
		copies[hash] = append(copies[hash], c)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: reading flood packets for their origin: %w", err)
	}

	hours := map[int64]*MeshHeardOriginHour{}
	seen := map[int64]bool{}
	for _, cs := range copies {
		sort.Slice(cs, func(i, j int) bool {
			if cs[i].at != cs[j].at {
				return cs[i].at < cs[j].at
			}
			return cs[i].says < cs[j].says
		})
		clear(seen)
		for start := 0; start < len(cs); {
			end := start + 1
			for end < len(cs) && cs[end].at-cs[start].at <= heardCopyWindow {
				end++
			}
			packet := cs[start:end]
			class := originClass(packet)
			for _, c := range packet {
				if c.at < lo || c.at >= hi {
					continue
				}
				hour := c.at / hourMs
				if seen[hour] {
					// Counted once an hour, as count(DISTINCT hash) does:
					// by its earliest packet there.
					continue
				}
				seen[hour] = true
				h := hours[hour]
				if h == nil {
					h = &MeshHeardOriginHour{}
					hours[hour] = h
				}
				switch int(packet[0].kind) {
				case meshKindChannelText:
					h.Channel.add(class)
				case meshKindDirectText:
					h.Direct.add(class)
				default:
					h.Other.add(class)
				}
			}
			start = end
		}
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
// oldest first. An hour with no row had none heard, or nobody listening,
// or was computed with no namer set: mesh_heard_hourly says which (its
// network_messages is above zero only in the last case).
func (s *Store) MeshHeardOrigins(ctx context.Context, from, to time.Time) ([]MeshHeardOriginHour, error) {
	return meshHeardOrigins(ctx, s.db, from, to)
}

func meshHeardOrigins(ctx context.Context, db heardQuerier, from, to time.Time) ([]MeshHeardOriginHour, error) {
	rows, err := db.QueryContext(ctx, `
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
