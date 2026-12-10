package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"
)

// Radio checks (the mesh.check ingest stream; migrations 0011 to 0013). The relay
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
	// meshCheckSettleAfter is how long a check goes on being recomputed
	// while its raw record exists. Bridges hand their records over late
	// (a host offline for hours), so a check is not closed on what the
	// first receivers said; past this it is, and a record that arrives
	// later still is not counted for it.
	meshCheckSettleAfter = 24 * time.Hour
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
	// Echoed, HeardAny and Settled are set by ComputeMeshCheckResults,
	// never by a report. Echoed: the sender's own radio recorded a repeat
	// of the packet (evidence the hash is right; not reach). HeardAny:
	// another radio recorded it. Settled: it is no longer recomputed.
	Echoed   bool
	HeardAny bool
	Settled  bool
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

// MeshCheckInsert counts what InsertMeshChecks did with a report's checks.
type MeshCheckInsert struct {
	// Added were new.
	Added int64
	// Same were already held under their id, for the same sender and hash:
	// a report sent again.
	Same int64
	// IDConflicts gave an id already held for another sender or hash. Not
	// stored: the check held is left as it is.
	IDConflicts int64
	// Replays gave a packet (sender, hash, send time) already held under
	// another id. Not stored: a packet is counted once.
	Replays int64
}

// InsertMeshChecks stores checks. A check is held once per id and once per
// packet (sender, hash, send time); what is already held is never changed.
func (s *Store) InsertMeshChecks(ctx context.Context, checks []MeshCheck) (out MeshCheckInsert, err error) {
	if len(checks) == 0 {
		return out, nil
	}
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		out = MeshCheckInsert{}
		for _, c := range checks {
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_checks (id, sender, sent_at, hash, channel, received_at)
				VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
				c.ID, c.Sender, c.SentAt.UnixMilli(), c.Hash, c.Channel, c.ReceivedAt.Unix())
			if err != nil {
				return fmt.Errorf("store: storing a mesh check: %w", err)
			}
			if n, _ := res.RowsAffected(); n > 0 {
				out.Added += n
				continue
			}
			var sender, hash string
			switch err := tx.QueryRowContext(ctx, `SELECT sender, hash FROM mesh_checks WHERE id = $1`, c.ID).Scan(&sender, &hash); {
			case err == sql.ErrNoRows:
				out.Replays++
			case err != nil:
				return fmt.Errorf("store: reading a mesh check: %w", err)
			case sender == c.Sender && hash == c.Hash:
				out.Same++
			default:
				out.IDConflicts++
			}
		}
		return nil
	})
	return out, err
}

// ComputeMeshCheckResults writes each receiver's outcome for every check
// not yet settled. It must run BEFORE the prune of a tick, like the rollup.
// Receivers are the radios with a stretch of listening still held raw,
// without the check's sender: a radio does not receive its own
// transmission, and a repeat of it coming back says nothing of the path.
// (That repeat is kept apart, as mesh_checks.echoed: evidence that the
// packet with this hash went out.)
//
// A check is settled, and skipped from then on, when it was sent less than
// a minute after the heard-packet prune floor (its raw record is no longer
// whole) or more than meshCheckSettleAfter ago. It is NOT settled because
// every receiver known so far heard it: a receiver whose record arrives a
// tick later would then never get an outcome. A check above the floor is
// computed at least once before it is settled, however old it is when
// first seen. The unsettled list is a day of checks: perDay x radios.
//
// It is idempotent, and an outcome only moves up (unknown, missed, heard):
// a stretch that arrives late turns unknown into missed or heard, a late
// record missed into heard, and a result is never turned back, so results
// stay as they were once the raw rows are pruned. The work is a fixed
// number of statements a tick, whatever the number of checks, and only
// results that are new or raised are written. It returns the checks looked
// at and the result rows written or raised.
func (s *Store) ComputeMeshCheckResults(ctx context.Context, now time.Time) (checks int, written int64, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		checks, written = 0, 0
		pruned, err := heardPrunedBefore(ctx, tx)
		if err != nil {
			return err
		}
		if pruned > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE mesh_checks SET settled = true WHERE NOT settled AND sent_at < $1`,
				pruned*1000+time.Minute.Milliseconds()); err != nil {
				return fmt.Errorf("store: settling mesh checks below the prune floor: %w", err)
			}
		}
		rows, err := tx.QueryContext(ctx, `SELECT id, sender, sent_at, echoed, heard_any FROM mesh_checks WHERE NOT settled ORDER BY sent_at, id`)
		if err != nil {
			return fmt.Errorf("store: reading mesh checks: %w", err)
		}
		type check struct {
			id, sender string
			sent       int64
			echoed     bool
			heardAny   bool
		}
		var list []check
		for rows.Next() {
			var c check
			if err := rows.Scan(&c.id, &c.sender, &c.sent, &c.echoed, &c.heardAny); err != nil {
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

		// The first copy each receiver recorded of each check, in one read.
		type copyOf struct {
			at        int64
			hops, rss int
			snr       float64
		}
		first := map[string]map[string]copyOf{}
		rows, err = tx.QueryContext(ctx, `
			SELECT c.id, h.receiver, h.heard_at, h.hops, h.snr, h.rssi
			FROM mesh_checks c JOIN mesh_heard h
			  ON h.hash = c.hash AND h.heard_at >= c.sent_at - $1 AND h.heard_at <= c.sent_at + $2
			WHERE NOT c.settled ORDER BY h.heard_at`,
			meshCheckEarly.Milliseconds(), meshCheckLate.Milliseconds())
		if err != nil {
			return fmt.Errorf("store: looking for the mesh checks' packets: %w", err)
		}
		for rows.Next() {
			var id, rx string
			var cp copyOf
			if err := rows.Scan(&id, &rx, &cp.at, &cp.hops, &cp.snr, &cp.rss); err != nil {
				rows.Close()
				return fmt.Errorf("store: scanning a heard copy of a mesh check: %w", err)
			}
			if first[id] == nil {
				first[id] = map[string]copyOf{}
			}
			if _, ok := first[id][rx]; !ok {
				first[id][rx] = cp
			}
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("store: looking for the mesh checks' packets: %w", err)
		}

		// What is already written, so that only a new or raised outcome is.
		have := map[string]map[string]MeshCheckOutcome{}
		rows, err = tx.QueryContext(ctx, `
			SELECT r.check_id, r.receiver, r.outcome FROM mesh_check_results r
			JOIN mesh_checks c ON c.id = r.check_id WHERE NOT c.settled`)
		if err != nil {
			return fmt.Errorf("store: reading mesh check results: %w", err)
		}
		for rows.Next() {
			var id, rx string
			var o int
			if err := rows.Scan(&id, &rx, &o); err != nil {
				rows.Close()
				return fmt.Errorf("store: scanning a mesh check result: %w", err)
			}
			if have[id] == nil {
				have[id] = map[string]MeshCheckOutcome{}
			}
			have[id][rx] = MeshCheckOutcome(o)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("store: reading mesh check results: %w", err)
		}

		var (
			plainID, plainRx     []string // unknown or missed: no figures
			plainOutcome         []int64
			heardID, heardRx     []string
			heardHops, heardRSSI []int64
			heardSNR             []float64
			heardDelay           []int64
			echoed, settled      []string
			heardAny             []string
			nowMs                = now.UnixMilli()
		)
		for _, c := range list {
			copies := first[c.id]
			if _, ok := copies[c.sender]; ok && !c.echoed {
				echoed = append(echoed, c.id)
			}
			rxs := receivers
			for rx := range copies {
				if _, ok := spans[rx]; !ok {
					rxs = append(append([]string(nil), rxs...), rx)
				}
			}
			end := c.sent + meshCheckListen.Milliseconds()
			anyHeard := false
			for _, rx := range rxs {
				if rx == c.sender {
					continue
				}
				outcome := MeshCheckUnknown
				cp, heard := copies[rx]
				if heard {
					outcome = MeshCheckHeard
				} else if spanCovers(spans[rx], c.sent, end) && !spansOverlap(lossy[rx], [][2]int64{{c.sent, end}}) {
					outcome = MeshCheckMissed
				}
				old, exists := have[c.id][rx]
				anyHeard = anyHeard || max(outcome, old) == MeshCheckHeard
				if exists && outcome <= old {
					continue
				}
				if heard {
					heardID, heardRx = append(heardID, c.id), append(heardRx, rx)
					heardHops, heardRSSI = append(heardHops, int64(cp.hops)), append(heardRSSI, int64(cp.rss))
					heardSNR, heardDelay = append(heardSNR, cp.snr), append(heardDelay, max(cp.at-c.sent, 0))
				} else {
					plainID, plainRx, plainOutcome = append(plainID, c.id), append(plainRx, rx), append(plainOutcome, int64(outcome))
				}
			}
			if anyHeard && !c.heardAny {
				heardAny = append(heardAny, c.id)
			}
			// Computed just now, so closing it loses nothing it had.
			if nowMs-c.sent > meshCheckSettleAfter.Milliseconds() {
				settled = append(settled, c.id)
			}
		}

		const raise = ` ON CONFLICT (check_id, receiver) DO UPDATE SET outcome = excluded.outcome, hops = excluded.hops,
			snr = excluded.snr, rssi = excluded.rssi, delay_ms = excluded.delay_ms, computed_at = excluded.computed_at
			WHERE excluded.outcome > mesh_check_results.outcome`
		if len(plainID) > 0 {
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_check_results (check_id, receiver, outcome, computed_at)
				SELECT v.id, v.rx, v.outcome, $4 FROM unnest($1::text[], $2::text[], $3::smallint[]) AS v(id, rx, outcome)`+raise,
				plainID, plainRx, plainOutcome, now.Unix())
			if err != nil {
				return fmt.Errorf("store: writing mesh check results: %w", err)
			}
			n, _ := res.RowsAffected()
			written += n
		}
		if len(heardID) > 0 {
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_check_results (check_id, receiver, outcome, hops, snr, rssi, delay_ms, computed_at)
				SELECT v.id, v.rx, $7, v.hops, v.snr, v.rssi, v.delay, $8
				FROM unnest($1::text[], $2::text[], $3::smallint[], $4::double precision[], $5::integer[], $6::bigint[])
				     AS v(id, rx, hops, snr, rssi, delay)`+raise,
				heardID, heardRx, heardHops, heardSNR, heardRSSI, heardDelay, int(MeshCheckHeard), now.Unix())
			if err != nil {
				return fmt.Errorf("store: writing heard mesh check results: %w", err)
			}
			n, _ := res.RowsAffected()
			written += n
		}
		if len(echoed) > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE mesh_checks SET echoed = true WHERE id = ANY($1)`, echoed); err != nil {
				return fmt.Errorf("store: marking echoed mesh checks: %w", err)
			}
		}
		if len(heardAny) > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE mesh_checks SET heard_any = true WHERE id = ANY($1)`, heardAny); err != nil {
				return fmt.Errorf("store: marking heard mesh checks: %w", err)
			}
		}
		if len(settled) > 0 {
			if _, err := tx.ExecContext(ctx, `UPDATE mesh_checks SET settled = true WHERE id = ANY($1)`, settled); err != nil {
				return fmt.Errorf("store: settling mesh checks: %w", err)
			}
		}
		return nil
	})
	return checks, written, err
}

// MeshCheckEvidence says whether any radio has recorded a check a sender
// sent: the only sign that the hash the relay reports for its checks is the
// hash of the packets that went out. The relay works the hash out from what
// the firmware should build; a firmware that builds the packet differently
// reads as every receiver missing every check, exactly like a radio nobody
// can hear.
type MeshCheckEvidence int

const (
	// MeshCheckEvidenceNever: no check of the sender was ever recorded by
	// any radio, its own included. Its misses are not a measurement.
	MeshCheckEvidenceNever MeshCheckEvidence = iota
	// MeshCheckEvidenceStale: recorded before, but none sent in the last
	// meshCheckEvidenceWindow. The hash was right then, so misses count: a
	// link that worked and stopped must read as missed, not be hidden.
	MeshCheckEvidenceStale
	// MeshCheckEvidenceCurrent: a check sent in the window was recorded.
	MeshCheckEvidenceCurrent
)

// meshCheckEvidenceWindow is how recent a recorded check must be for a
// sender's evidence to be current.
const meshCheckEvidenceWindow = 30 * 24 * time.Hour

// MeshCheckSenderEvidence returns, for every sender with a recorded check
// (heard by another radio, mesh_checks.heard_any, or repeated back to its
// own, mesh_checks.echoed) sent before asOf, whether one was sent in the 30
// days before asOf. A sender not in the map has none: Never. asOf is the
// end of the window being answered for, not the server's clock, so the
// later history of a radio does not turn up in an answer about an earlier
// time. (The marks themselves are set by the maintenance tick, so a check
// sent before asOf and heard counts whenever its record came in.)
func (s *Store) MeshCheckSenderEvidence(ctx context.Context, asOf time.Time) (map[string]MeshCheckEvidence, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT sender, bool_or(sent_at >= $2) FROM mesh_checks
		WHERE sent_at < $1 AND (echoed OR heard_any) GROUP BY sender`,
		asOf.UnixMilli(), asOf.Add(-meshCheckEvidenceWindow).UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("store: reading the mesh checks' evidence: %w", err)
	}
	defer rows.Close()
	out := map[string]MeshCheckEvidence{}
	for rows.Next() {
		var sender string
		var recent bool
		if err := rows.Scan(&sender, &recent); err != nil {
			return nil, fmt.Errorf("store: scanning a mesh check sender: %w", err)
		}
		out[sender] = MeshCheckEvidenceStale
		if recent {
			out[sender] = MeshCheckEvidenceCurrent
		}
	}
	return out, rows.Err()
}

// MeshCheckSenderMinChecks is how many of a sender's checks at least one
// receiver must have been listening through, with none recorded by anyone,
// before the maintenance tick warns about it.
const MeshCheckSenderMinChecks = 8

// MeshCheckUnheardSenders returns the sending radios an operator should
// look at: over the 30 days before now, at least MeshCheckSenderMinChecks
// of its checks had a receiver listening through them, and not one check
// was recorded by any radio, its own included. Either nobody hears the
// radio or its checks are not the packets looked for. The value is the
// number of its checks a receiver was listening through. (The API does not
// wait for eight: see MeshCheckSenderEvidence.)
func (s *Store) MeshCheckUnheardSenders(ctx context.Context, now time.Time) (map[string]int, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.sender,
		       COUNT(*) FILTER (WHERE EXISTS (SELECT 1 FROM mesh_check_results r WHERE r.check_id = c.id AND r.outcome >= 1)),
		       bool_or(c.echoed OR c.heard_any)
		FROM mesh_checks c WHERE c.sent_at >= $1 GROUP BY c.sender`, now.Add(-meshCheckEvidenceWindow).UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("store: reading the mesh checks' senders: %w", err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var sender string
		var listened int
		var heard bool
		if err := rows.Scan(&sender, &listened, &heard); err != nil {
			return nil, fmt.Errorf("store: scanning a mesh check sender: %w", err)
		}
		if !heard && listened >= MeshCheckSenderMinChecks {
			out[sender] = listened
		}
	}
	return out, rows.Err()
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
		SELECT id, sender, sent_at, hash, channel, received_at, echoed, heard_any, settled FROM mesh_checks
		WHERE sent_at >= $1 AND sent_at < $2 ORDER BY sent_at, id`, from.UnixMilli(), to.UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("store: reading mesh checks: %w", err)
	}
	defer rows.Close()
	var out []MeshCheck
	for rows.Next() {
		var c MeshCheck
		var sent, received int64
		if err := rows.Scan(&c.ID, &c.Sender, &sent, &c.Hash, &c.Channel, &received, &c.Echoed, &c.HeardAny, &c.Settled); err != nil {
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
