package store

import (
	"context"
	"database/sql"
	"errors"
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
// every row, the ones past top included, so Hops' shares can be worked
// out; Rows is how many rows there were (distinct prefixes, plus one for
// the senders' row: not a count of nodes).
type MeshHeardFromRadio struct {
	Receiver             string
	Packets, Copies      int
	Rows                 int
	Hops                 []MeshHeardFromHop // most packets first
	FirstHeardAt, LastAt time.Time
}

// MeshHeardFromResult is one summary: the window it covers (From moved
// later when Shortened) and the radios with anything counted.
type MeshHeardFromResult struct {
	From      time.Time
	Shortened bool
	Radios    []MeshHeardFromRadio
}

// The aggregate reads every row of its window and uses the database's
// parallel workers, so a handful at once take every pooled connection and
// the server's CPU: 16 concurrent 7-day requests stopped ingest (44k to 40
// records a second) and made a one-row read take 5 s (measured in review).
// At most MeshHeardFromSlots run at a time in this process; a call that
// gets no slot within MeshHeardFromSlotWait returns ErrMeshHeardFromBusy
// without having touched the database. Variables for the tests.
var (
	MeshHeardFromSlots    = 2
	MeshHeardFromSlotWait = 500 * time.Millisecond
	// ErrMeshHeardFromBusy: every slot was taken for the whole wait.
	ErrMeshHeardFromBusy = errors.New("store: too many heard-from summaries are running")

	meshHeardFromSem = make(chan struct{}, 64)
)

// meshHeardFromSlot takes a slot, or fails after the wait. The channel is
// wider than any setting; MeshHeardFromSlots is how much of it is used.
func meshHeardFromSlot(ctx context.Context) (release func(), err error) {
	return takeSlot(ctx, meshHeardFromSem, &MeshHeardFromSlots)
}

// takeSlot takes one of the first *slots places of sem, or fails with
// ErrMeshHeardFromBusy after MeshHeardFromSlotWait.
func takeSlot(ctx context.Context, sem chan struct{}, slots *int) (release func(), err error) {
	deadline := time.NewTimer(MeshHeardFromSlotWait)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if len(sem) < *slots {
			select {
			case sem <- struct{}{}:
				if len(sem) <= *slots {
					return func() { <-sem }, nil
				}
				<-sem // lost a race for the last slot
			default:
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline.C:
			return nil, ErrMeshHeardFromBusy
		case <-tick.C:
		}
	}
}

// MeshHeardFrom is the summary for [from, to): it takes a slot, moves from
// later until the window fits the row budget (meshHeardFromWindow), and
// runs the aggregate (meshHeardFromRows). Nothing else may run the
// aggregate: the slot and the budget are what keep it from starving the
// process.
func (s *Store) MeshHeardFrom(ctx context.Context, receivers []string, from, to time.Time, top int) (MeshHeardFromResult, error) {
	out := MeshHeardFromResult{From: from}
	if len(receivers) == 0 || !from.Before(to) || top <= 0 {
		return out, nil
	}
	release, err := meshHeardFromSlot(ctx)
	if err != nil {
		return out, err
	}
	defer release()
	if out.From, out.Shortened, err = s.meshHeardFromWindow(ctx, receivers, from, to); err != nil {
		return out, err
	}
	out.Radios, err = s.meshHeardFromRows(ctx, receivers, out.From, to, top)
	return out, err
}

// meshHeardFromRows summarises, for each of the receivers, the copies of
// broadcast packets it recorded in [from, to) by the transmitter each came
// from: at most top rows per receiver, most packets first. A receiver with
// no such copy is not in the answer.
//
// What is counted:
//
//   - broadcast kinds only (meshBroadcastKinds), the kinds
//     GET /api/v1/mesh/packets lists: one privacy rule for both;
//   - copies whose path says who transmitted them: a flood's (its last hop
//     is the repeater just heard) and any copy with no hops at all (heard
//     from its sender, flood or not: a zero-hop advert is routed direct).
//     A direct-routed copy WITH a path is left out: that path is the route
//     still to travel, not where it came from;
//   - not a radio's record of a radio check it sent itself (mesh_checks):
//     its own echo, which the packets route leaves out too;
//   - a packet is a hash, once per radio in the window. Its first copy
//     decides its row: the earliest, then the fewest hops, then the
//     prefix, compared as bytes (COLLATE "C") so no database locale can
//     reorder a tie.
//
// Where it differs from the packets route, which a caller comparing the
// two must know: a hash sent again later in the window is a second packet
// there and the same packet here; a hash with more than MeshPacketHashCap
// records is shown there in ten-minute pieces of at most that many
// records, and counted whole here; and the echo above is left out there
// only around the check's send time, here whenever the radio recorded it.
func (s *Store) meshHeardFromRows(ctx context.Context, receivers []string, from, to time.Time, top int) ([]MeshHeardFromRadio, error) {
	if len(receivers) == 0 || !from.Before(to) || top <= 0 {
		return nil, nil
	}
	// firsts: a packet's first copy, without a sort: the smallest
	// "time, hops, hop" string of its copies (time and hops are padded, so
	// byte order is their order).
	rows, err := s.db.QueryContext(ctx, `
		WITH c AS NOT MATERIALIZED (
		  SELECT receiver, hash, heard_at, hops, snr, rssi,
		         CASE WHEN hops = 0 THEN '' ELSE lower(substr(path, (hops - 1) * 2 * hash_size + 1, 2 * hash_size)) END AS hop
		  FROM mesh_heard m
		  WHERE receiver = ANY($1) AND kind = ANY($2) AND heard_at >= $3 AND heard_at < $4
		    AND (hops = 0 OR (route IN (0, 1) AND hash_size BETWEEN 1 AND 3 AND length(path) >= hops * 2 * hash_size))
		    AND NOT EXISTS (SELECT 1 FROM mesh_checks k WHERE k.hash = m.hash AND k.sender = m.receiver)
		), firsts AS (
		  SELECT receiver, substr(min((lpad(heard_at::text, 16, '0') || lpad(hops::text, 3, '0') || hop) COLLATE "C"), 20) AS hop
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
		         count(*) OVER r AS all_rows, min(k.first) OVER r AS first_at, max(k.last) OVER r AS last_at
		  FROM k LEFT JOIN p ON p.receiver = k.receiver AND p.hop = k.hop
		  WINDOW r AS (PARTITION BY k.receiver),
		         w AS (PARTITION BY k.receiver ORDER BY coalesce(p.packets, 0) DESC, k.copies DESC, k.hop COLLATE "C")
		)
		SELECT receiver, hop, copies, last, snr, rssi, packets, all_packets, all_copies, all_rows, first_at, last_at
		FROM j WHERE rn <= $5 ORDER BY receiver COLLATE "C", rn`,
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
		var packets, copies, all int
		if err := rows.Scan(&rx, &h.Prefix, &h.Copies, &last, &h.SNRMedian, &h.RSSIMedian, &h.Packets, &packets, &copies, &all, &firstAt, &lastAt); err != nil {
			return nil, fmt.Errorf("store: scanning who a radio heard from: %w", err)
		}
		h.LastHeardAt = time.UnixMilli(last).UTC()
		if len(out) == 0 || out[len(out)-1].Receiver != rx {
			out = append(out, MeshHeardFromRadio{Receiver: rx, Packets: packets, Copies: copies, Rows: all,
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

// MeshHeardFromRowBudget is about how many raw rows one summary may read:
// the aggregate costs about 1.2 microseconds a row (measured, 4.5M rows),
// so this is some two seconds. A variable for the tests.
var MeshHeardFromRowBudget = 1_500_000

// meshHeardFromWindow moves from later, by whole hours, until the rows the
// receivers recorded in [from, to) fit MeshHeardFromRowBudget. from and to
// are whole hours. The newest hour is always kept. shortened says from was
// moved.
//
// The rows are counted two ways, because the hourly figures are only
// there for hours the rollup has passed (mesh_heard_state
// .rolled_up_through), and trusting them alone read the whole seven days
// when the rollup was behind (5.4 s, found in review):
//
//   - the stretch the rollup has not passed, normally the last hour or
//     two, is counted from the raw index itself, never past the budget
//     (a count with a LIMIT, index-only): first its newest hour, then
//     twice as far back each time, until it is all counted or a count
//     goes over. At most eight counts, each bounded;
//   - the hours before it by mesh_heard_hourly.packets (every copy of
//     every kind: an overestimate of what the aggregate reads).
func (s *Store) meshHeardFromWindow(ctx context.Context, receivers []string, from, to time.Time) (time.Time, bool, error) {
	if len(receivers) == 0 || !from.Before(to) {
		return from, false, nil
	}
	budget := int64(MeshHeardFromRowBudget)
	var through int64
	if err := s.db.QueryRowContext(ctx, `SELECT rolled_up_through FROM mesh_heard_state WHERE id = 1`).Scan(&through); err != nil && err != sql.ErrNoRows {
		return from, false, fmt.Errorf("store: sizing a heard-from window: %w", err)
	}
	tail := time.Unix(through, 0).UTC() // from here on no hourly row is to be trusted
	if tail.Before(from) {
		tail = from
	}
	newest := to.Add(-time.Hour) // always read
	if newest.Before(from) {
		newest = from
	}
	cut := func(at time.Time) (time.Time, bool, error) {
		if at.After(newest) {
			at = newest
		}
		return at, at.After(from), nil
	}
	total, kept := int64(0), to
	if tail.Before(to) {
		for span := time.Hour; ; span *= 2 {
			start := to.Add(-span)
			if !start.After(tail) {
				start = tail
			}
			var n int64
			err := s.db.QueryRowContext(ctx, `
				SELECT count(*) FROM (SELECT 1 FROM mesh_heard
				  WHERE receiver = ANY($1) AND kind = ANY($2) AND heard_at >= $3 AND heard_at < $4 LIMIT $5) x`,
				receivers, meshBroadcastKinds, start.UnixMilli(), to.UnixMilli(), budget+1).Scan(&n)
			if err != nil {
				return from, false, fmt.Errorf("store: sizing a heard-from window: %w", err)
			}
			if n > budget {
				return cut(kept)
			}
			total, kept = n, start
			if start.Equal(tail) {
				break
			}
		}
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT hour, sum(packets) FROM mesh_heard_hourly
		WHERE receiver = ANY($1) AND hour >= $2 AND hour < $3
		GROUP BY hour ORDER BY hour DESC`, receivers, from.Unix(), tail.Unix())
	if err != nil {
		return from, false, fmt.Errorf("store: sizing a heard-from window: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var hour, n int64
		if err := rows.Scan(&hour, &n); err != nil {
			return from, false, fmt.Errorf("store: sizing a heard-from window: %w", err)
		}
		if total += n; total > budget {
			return cut(time.Unix(hour, 0).Add(time.Hour).UTC())
		}
	}
	return from, false, rows.Err()
}
