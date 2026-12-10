package store

import (
	"context"
	"fmt"
	"time"
)

// Heard from: for each gateway radio, which transmitters its copies came
// from. The last hop of a flooded copy's path is the repeater whose
// transmission the radio received; a copy with no hops was received from
// the packet's sender itself, which is never known (prefix "").
//
// One SQL aggregate over the radio's rows in the window, by
// mesh_heard_receiver_kind_heard_at (0015): the rows never leave the
// database, and what comes back is at most Top rows a radio.

// MeshHeardFromHop is one transmitter a radio received copies from.
type MeshHeardFromHop struct {
	// Prefix is the last hop's key prefix, lowercase hex (2, 4 or 6
	// characters), or "" for copies with no hops: the sender itself.
	Prefix string
	// Packets is the distinct packets whose FIRST copy at this radio came
	// from this transmitter; Copies is every copy that did.
	Packets, Copies int
	// The medians over Copies.
	SNRMedian, RSSIMedian float64
	LastHeardAt           time.Time
}

// MeshHeardFromRadio is one radio's summary. Packets and Copies are over
// every transmitter, the ones past Top included, so Hops' shares can be
// worked out; Transmitters is how many there were.
type MeshHeardFromRadio struct {
	Receiver             string
	Packets, Copies      int
	Transmitters         int
	Hops                 []MeshHeardFromHop // most packets first
	FirstHeardAt, LastAt time.Time
}

// MeshHeardFrom summarises, for each of the receivers, the copies of
// broadcast packets it recorded in [from, to) by the transmitter each came
// from: at most top per receiver, most packets first. A receiver with no
// such copy is not in the answer.
//
// What is counted:
//
//   - broadcast kinds only (meshBroadcastKinds), the rows
//     GET /api/v1/mesh/packets lists: every figure here can be checked
//     against that route, and one rule covers both;
//   - copies whose path says who transmitted them: a flood's (its last hop
//     is the repeater just heard) and any copy with no hops at all (heard
//     from its sender, flood or not: a zero-hop advert is routed direct).
//     A direct-routed copy WITH a path is left out: that path is the route
//     still to travel, not where it came from;
//   - a packet is a hash, once per radio in the window: its first copy
//     decides its transmitter. A hash sent again later in the window is
//     not a second packet here, unlike the packets list.
func (s *Store) MeshHeardFrom(ctx context.Context, receivers []string, from, to time.Time, top int) ([]MeshHeardFromRadio, error) {
	if len(receivers) == 0 || !from.Before(to) || top <= 0 {
		return nil, nil
	}
	// firsts: a packet's first copy, without a sort: the smallest
	// "time, then hop" string of its copies (the time is padded, so text
	// order is time order).
	rows, err := s.db.QueryContext(ctx, `
		WITH c AS NOT MATERIALIZED (
		  SELECT receiver, hash, heard_at, snr, rssi,
		         CASE WHEN hops = 0 THEN '' ELSE lower(substr(path, (hops - 1) * 2 * hash_size + 1, 2 * hash_size)) END AS hop
		  FROM mesh_heard
		  WHERE receiver = ANY($1) AND kind = ANY($2) AND heard_at >= $3 AND heard_at < $4
		    AND (hops = 0 OR (route IN (0, 1) AND hash_size BETWEEN 1 AND 3 AND length(path) >= hops * 2 * hash_size))
		), firsts AS (
		  SELECT receiver, substr(min(lpad(heard_at::text, 16, '0') || hop), 17) AS hop
		  FROM c GROUP BY receiver, hash
		), p AS (
		  SELECT receiver, hop, count(*) AS packets FROM firsts GROUP BY receiver, hop
		), k AS (
		  SELECT receiver, hop, count(*) AS copies, max(heard_at) AS last, min(heard_at) AS first,
		         percentile_cont(0.5) WITHIN GROUP (ORDER BY snr) AS snr,
		         percentile_cont(0.5) WITHIN GROUP (ORDER BY rssi) AS rssi
		  FROM c GROUP BY receiver, hop
		), j AS (
		  SELECT k.receiver, k.hop, k.copies, k.last, k.snr, k.rssi, coalesce(p.packets, 0) AS packets,
		         row_number() OVER w AS rn,
		         sum(coalesce(p.packets, 0)) OVER r AS all_packets, sum(k.copies) OVER r AS all_copies,
		         count(*) OVER r AS transmitters, min(k.first) OVER r AS first_at, max(k.last) OVER r AS last_at
		  FROM k LEFT JOIN p ON p.receiver = k.receiver AND p.hop = k.hop
		  WINDOW r AS (PARTITION BY k.receiver),
		         w AS (PARTITION BY k.receiver ORDER BY coalesce(p.packets, 0) DESC, k.copies DESC, k.hop)
		)
		SELECT receiver, hop, copies, last, snr, rssi, packets, all_packets, all_copies, transmitters, first_at, last_at
		FROM j WHERE rn <= $5 ORDER BY receiver, rn`,
		receivers, meshBroadcastKinds, from.UnixMilli(), to.UnixMilli(), top)
	if err != nil {
		return nil, fmt.Errorf("store: summarising who radios heard from: %w", err)
	}
	defer rows.Close()
	var out []MeshHeardFromRadio
	for rows.Next() {
		var rx string
		var h MeshHeardFromHop
		var last, firstAt, lastAt int64
		var packets, copies, transmitters int
		if err := rows.Scan(&rx, &h.Prefix, &h.Copies, &last, &h.SNRMedian, &h.RSSIMedian, &h.Packets, &packets, &copies, &transmitters, &firstAt, &lastAt); err != nil {
			return nil, fmt.Errorf("store: scanning who a radio heard from: %w", err)
		}
		h.LastHeardAt = time.UnixMilli(last).UTC()
		if len(out) == 0 || out[len(out)-1].Receiver != rx {
			out = append(out, MeshHeardFromRadio{Receiver: rx, Packets: packets, Copies: copies, Transmitters: transmitters,
				FirstHeardAt: time.UnixMilli(firstAt).UTC(), LastAt: time.UnixMilli(lastAt).UTC()})
		}
		r := &out[len(out)-1]
		r.Hops = append(r.Hops, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: summarising who radios heard from: %w", err)
	}
	return out, nil
}

// MeshHeardFromRowBudget is about how many raw rows one MeshHeardFrom
// call may read: the aggregate costs about 1.2 microseconds a row
// (measured, 4.5M rows), so this is some two seconds. A variable for the
// tests.
var MeshHeardFromRowBudget = 1_500_000

// MeshHeardFromWindow moves from later, by whole hours, until the rows the
// receivers recorded in [from, to) fit MeshHeardFromRowBudget, counting
// by the hourly figures (mesh_heard_hourly.packets: every copy of every
// kind, so an overestimate of what MeshHeardFrom reads; an hour not yet
// rolled up counts nothing, which is at most the last two). The newest
// hour is always kept. shortened says from was moved.
func (s *Store) MeshHeardFromWindow(ctx context.Context, receivers []string, from, to time.Time) (time.Time, bool, error) {
	if len(receivers) == 0 || !from.Before(to) {
		return from, false, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT hour, sum(packets) FROM mesh_heard_hourly
		WHERE receiver = ANY($1) AND hour >= $2 AND hour < $3
		GROUP BY hour ORDER BY hour DESC`, receivers, from.Truncate(time.Hour).Unix(), to.Unix())
	if err != nil {
		return from, false, fmt.Errorf("store: sizing a heard-from window: %w", err)
	}
	defer rows.Close()
	total, first := int64(0), true
	for rows.Next() {
		var hour, n int64
		if err := rows.Scan(&hour, &n); err != nil {
			return from, false, fmt.Errorf("store: sizing a heard-from window: %w", err)
		}
		total += n
		if total > int64(MeshHeardFromRowBudget) && !first {
			if cut := time.Unix(hour, 0).Add(time.Hour).UTC(); cut.After(from) {
				return cut, true, nil
			}
			return from, false, nil
		}
		first = false
	}
	return from, false, rows.Err()
}
