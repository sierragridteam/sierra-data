package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"
)

// Radio checks (the mesh.check ingest stream; migration 0011). The relay
// has a gateway's radio send a short test message on a hashtag channel and
// reports the packet's hash; the maintenance tick then looks the hash up in
// what every other gateway radio recorded (mesh_heard) and writes one
// result per check and receiver. A result is only HEARD or MISSED when the
// receiver was listening through the check; otherwise it is UNKNOWN, which
// is never "not delivered".

// MeshCheckOutcome is what a receiver's record says of one check. The
// values are the stored ones and are ordered: an outcome only moves up.
type MeshCheckOutcome int

const (
	// MeshCheckUnknown: the receiver was not listening through the check,
	// or its record of that time is incomplete (it reported losing
	// records). Not a miss.
	MeshCheckUnknown MeshCheckOutcome = 0
	// MeshCheckMissed: the receiver was listening from the send until
	// meshCheckListen after it, lost no record, and has none of the packet.
	MeshCheckMissed MeshCheckOutcome = 1
	// MeshCheckHeard: the receiver recorded the packet.
	MeshCheckHeard MeshCheckOutcome = 2
)

const (
	// meshCheckListen is how long after the send a receiver must have gone
	// on listening for a missing record to count as a miss. A flooded
	// packet crosses the mesh in seconds; a receiver whose stretch ended
	// inside this could have stopped before the packet reached it.
	meshCheckListen = 60 * time.Second
	// meshCheckLate is how long after the send a record of the packet
	// still counts as the check being heard.
	meshCheckLate = 10 * time.Minute
	// meshCheckEarly allows a record stamped just before the send: the send
	// time is cut to the second, and both are the relay's clock.
	meshCheckEarly = 2 * time.Second
)

// MeshCheck is one check a gateway radio sent. The message's text is never
// held: the hash is what receivers' records are matched on.
type MeshCheck struct {
	ID         string // the relay's check id, lowercase hex
	Sender     string // the sending radio's full public key
	SentAt     time.Time
	Hash       string // the packet's hash, 16 hex
	Channel    string // the hashtag channel's name
	ReceivedAt time.Time
}

// MeshCheckResult is one receiver's outcome for one check.
type MeshCheckResult struct {
	CheckID  string
	Sender   string
	Receiver string
	SentAt   time.Time
	Outcome  MeshCheckOutcome
	// Hops, SNR, RSSI and DelayMs describe the first copy received; set
	// only when Outcome is MeshCheckHeard.
	Hops    int
	SNR     float64
	RSSI    int
	DelayMs int64
}

// InsertMeshChecks stores checks, idempotent on the check id: one already
// held is left as it is. It returns how many were new.
func (s *Store) InsertMeshChecks(ctx context.Context, checks []MeshCheck) (added int64, err error) {
	if len(checks) == 0 {
		return 0, nil
	}
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		added = 0
		for _, c := range checks {
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_checks (id, sender, sent_at, hash, channel, received_at)
				VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO NOTHING`,
				c.ID, c.Sender, c.SentAt.UnixMilli(), c.Hash, c.Channel, c.ReceivedAt.Unix())
			if err != nil {
				return fmt.Errorf("store: storing a mesh check: %w", err)
			}
			n, _ := res.RowsAffected()
			added += n
		}
		return nil
	})
	return added, err
}

// ComputeMeshCheckResults writes each receiver's outcome for every check
// whose raw record is still whole: one sent at least a minute after the
// heard-packet prune floor. It must run BEFORE the prune of a tick, like
// the rollup. Receivers are the radios with a stretch of listening still
// held raw, without the check's sender: a radio does not receive its own
// transmission, and a repeat of it coming back says nothing of the path.
//
// It is idempotent, and an outcome only moves up (unknown, missed, heard):
// a stretch that arrives late turns unknown into missed or heard, a late
// record missed into heard, and a result is never turned back, so results
// stay as they were once the raw rows are pruned. It returns the checks
// looked at and the result rows written or raised.
func (s *Store) ComputeMeshCheckResults(ctx context.Context, now time.Time) (checks int, written int64, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		checks, written = 0, 0
		pruned, err := heardPrunedBefore(ctx, tx)
		if err != nil {
			return err
		}
		floorMs := int64(0)
		if pruned > 0 {
			floorMs = pruned*1000 + time.Minute.Milliseconds()
		}
		rows, err := tx.QueryContext(ctx, `SELECT id, sender, sent_at, hash FROM mesh_checks WHERE sent_at >= $1 ORDER BY sent_at, id`, floorMs)
		if err != nil {
			return fmt.Errorf("store: reading mesh checks: %w", err)
		}
		type check struct {
			id, sender, hash string
			sent             int64
		}
		var list []check
		for rows.Next() {
			var c check
			if err := rows.Scan(&c.id, &c.sender, &c.sent, &c.hash); err != nil {
				rows.Close()
				return fmt.Errorf("store: scanning a mesh check: %w", err)
			}
			list = append(list, c)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("store: reading mesh checks: %w", err)
		}
		if len(list) == 0 {
			return nil
		}
		checks = len(list)

		// Every stretch of listening still held raw, per receiver: the
		// receivers a result is written for, and when each was listening.
		// lossy are the stretches that say records were lost.
		spans, lossy := map[string][][2]int64{}, map[string][][2]int64{}
		rows, err = tx.QueryContext(ctx, `SELECT receiver, from_at, to_at, lost FROM mesh_heard_windows WHERE to_at >= $1`, list[0].sent)
		if err != nil {
			return fmt.Errorf("store: reading heard windows for mesh checks: %w", err)
		}
		for rows.Next() {
			var rx string
			var from, to int64
			var lost int
			if err := rows.Scan(&rx, &from, &to, &lost); err != nil {
				rows.Close()
				return fmt.Errorf("store: scanning a heard window: %w", err)
			}
			if _, ok := spans[rx]; !ok {
				spans[rx] = nil
			}
			if to > from {
				spans[rx] = append(spans[rx], [2]int64{from, to})
			}
			if lost > 0 {
				lossy[rx] = append(lossy[rx], [2]int64{from, to})
			}
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("store: reading heard windows for mesh checks: %w", err)
		}
		receivers := make([]string, 0, len(spans))
		for rx := range spans {
			spans[rx] = mergeSpans(spans[rx])
			receivers = append(receivers, rx)
		}
		sort.Strings(receivers)

		type copyOf struct {
			at        int64
			hops, rss int
			snr       float64
		}
		for _, c := range list {
			// The first copy each receiver recorded.
			first := map[string]copyOf{}
			rows, err := tx.QueryContext(ctx, `
				SELECT receiver, heard_at, hops, snr, rssi FROM mesh_heard
				WHERE heard_at >= $1 AND heard_at <= $2 AND hash = $3 ORDER BY heard_at`,
				c.sent-meshCheckEarly.Milliseconds(), c.sent+meshCheckLate.Milliseconds(), c.hash)
			if err != nil {
				return fmt.Errorf("store: looking for a mesh check's packet: %w", err)
			}
			for rows.Next() {
				var rx string
				var cp copyOf
				if err := rows.Scan(&rx, &cp.at, &cp.hops, &cp.snr, &cp.rss); err != nil {
					rows.Close()
					return fmt.Errorf("store: scanning a heard copy of a mesh check: %w", err)
				}
				if _, ok := first[rx]; !ok {
					first[rx] = cp
				}
			}
			if err := rows.Close(); err != nil {
				return fmt.Errorf("store: looking for a mesh check's packet: %w", err)
			}
			rxs := receivers
			for rx := range first {
				if _, ok := spans[rx]; !ok {
					rxs = append(append([]string(nil), rxs...), rx)
				}
			}
			end := c.sent + meshCheckListen.Milliseconds()
			for _, rx := range rxs {
				if rx == c.sender {
					continue
				}
				outcome := MeshCheckUnknown
				var hops, rssi sql.NullInt64
				var snr sql.NullFloat64
				var delay sql.NullInt64
				if cp, ok := first[rx]; ok {
					outcome = MeshCheckHeard
					hops, rssi = sql.NullInt64{Int64: int64(cp.hops), Valid: true}, sql.NullInt64{Int64: int64(cp.rss), Valid: true}
					snr = sql.NullFloat64{Float64: cp.snr, Valid: true}
					delay = sql.NullInt64{Int64: max(cp.at-c.sent, 0), Valid: true}
				} else if spanCovers(spans[rx], c.sent, end) && !spansOverlap(lossy[rx], [][2]int64{{c.sent, end}}) {
					outcome = MeshCheckMissed
				}
				res, err := tx.ExecContext(ctx, `
					INSERT INTO mesh_check_results (check_id, receiver, outcome, hops, snr, rssi, delay_ms, computed_at)
					VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
					ON CONFLICT (check_id, receiver) DO UPDATE SET outcome = excluded.outcome, hops = excluded.hops,
						snr = excluded.snr, rssi = excluded.rssi, delay_ms = excluded.delay_ms, computed_at = excluded.computed_at
					WHERE excluded.outcome > mesh_check_results.outcome`,
					c.id, rx, int(outcome), hops, snr, rssi, delay, now.Unix())
				if err != nil {
					return fmt.Errorf("store: writing a mesh check result: %w", err)
				}
				n, _ := res.RowsAffected()
				written += n
			}
		}
		return nil
	})
	return checks, written, err
}

// spanCovers reports whether one of the merged spans holds all of
// [from, to].
func spanCovers(spans [][2]int64, from, to int64) bool {
	i := sort.Search(len(spans), func(i int) bool { return spans[i][1] >= to })
	return i < len(spans) && spans[i][0] <= from
}

// MeshChecksBetween returns the checks sent in [from, to), oldest first.
func (s *Store) MeshChecksBetween(ctx context.Context, from, to time.Time) ([]MeshCheck, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, sender, sent_at, hash, channel, received_at FROM mesh_checks
		WHERE sent_at >= $1 AND sent_at < $2 ORDER BY sent_at, id`, from.UnixMilli(), to.UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("store: reading mesh checks: %w", err)
	}
	defer rows.Close()
	var out []MeshCheck
	for rows.Next() {
		var c MeshCheck
		var sent, received int64
		if err := rows.Scan(&c.ID, &c.Sender, &sent, &c.Hash, &c.Channel, &received); err != nil {
			return nil, fmt.Errorf("store: scanning a mesh check: %w", err)
		}
		c.SentAt, c.ReceivedAt = time.UnixMilli(sent).UTC(), time.Unix(received, 0).UTC()
		out = append(out, c)
	}
	return out, rows.Err()
}

// MeshCheckResultsBetween returns every result of the checks sent in
// [from, to), ordered by send time, check and receiver.
func (s *Store) MeshCheckResultsBetween(ctx context.Context, from, to time.Time) ([]MeshCheckResult, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT r.check_id, c.sender, r.receiver, c.sent_at, r.outcome, r.hops, r.snr, r.rssi, r.delay_ms
		FROM mesh_check_results r JOIN mesh_checks c ON c.id = r.check_id
		WHERE c.sent_at >= $1 AND c.sent_at < $2 ORDER BY c.sent_at, r.check_id, r.receiver`, from.UnixMilli(), to.UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("store: reading mesh check results: %w", err)
	}
	defer rows.Close()
	var out []MeshCheckResult
	for rows.Next() {
		var r MeshCheckResult
		var sent int64
		var outcome int
		var hops, rssi, delay sql.NullInt64
		var snr sql.NullFloat64
		if err := rows.Scan(&r.CheckID, &r.Sender, &r.Receiver, &sent, &outcome, &hops, &snr, &rssi, &delay); err != nil {
			return nil, fmt.Errorf("store: scanning a mesh check result: %w", err)
		}
		r.SentAt, r.Outcome = time.UnixMilli(sent).UTC(), MeshCheckOutcome(outcome)
		r.Hops, r.RSSI, r.SNR, r.DelayMs = int(hops.Int64), int(rssi.Int64), snr.Float64, delay.Int64
		out = append(out, r)
	}
	return out, rows.Err()
}

// purgeMeshChecks removes the checks the given radios sent, with every
// result of them, and the results the radios have as receivers. Part of
// PurgeMeshHeardReceivers.
func purgeMeshChecks(ctx context.Context, tx *sql.Tx, radios []string) (int64, error) {
	var total int64
	for _, q := range []string{
		`DELETE FROM mesh_check_results WHERE receiver = ANY($1)`,
		`DELETE FROM mesh_check_results WHERE check_id IN (SELECT id FROM mesh_checks WHERE sender = ANY($1))`,
		`DELETE FROM mesh_checks WHERE sender = ANY($1)`,
	} {
		res, err := tx.ExecContext(ctx, q, radios)
		if err != nil {
			return total, fmt.Errorf("store: purging mesh checks: %w", err)
		}
		n, _ := res.RowsAffected()
		total += n
	}
	return total, nil
}
