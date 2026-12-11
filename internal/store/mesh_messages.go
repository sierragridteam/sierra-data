package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// What a heard packet says, in the two cases that are published: a public
// channel message (mesh_heard_messages) and the node an advert announces
// (mesh_heard_adverts). One row a hash; InsertMeshHeard writes them,
// PruneMeshHeard and PurgeMeshHeardReceivers drop a row with the last
// record of its hash, and PurgeMeshMessages takes messages down by
// channel, hash or sender name.
//
// Nothing here is ever logged, and no error carries a text or a name.

// MeshPacketFacts returns, for the hashes, the stored message of each that
// has one on one of channels (the channels the caller publishes: a row of
// any other channel is waiting for the purge and must not be read), and
// the announced key of each advert. A disputed fact (two different
// verified contents for one hash, insertHeardFacts) is not returned, here
// or by any other read: nothing says which content was on the air. Two reads by primary key.
func (s *Store) MeshPacketFacts(ctx context.Context, hashes, channels []string) (messages map[string]MeshHeardMessage, senders map[string]string, err error) {
	messages, senders = map[string]MeshHeardMessage{}, map[string]string{}
	if len(hashes) == 0 {
		return messages, senders, nil
	}
	if len(channels) > 0 {
		rows, err := s.db.QueryContext(ctx, `
			SELECT hash, channel, sender, body, sent_at, array_to_string(proved_by, ',') FROM mesh_heard_messages
			WHERE hash = ANY($1) AND channel = ANY($2) AND NOT disputed`, hashes, channels)
		if err != nil {
			return nil, nil, fmt.Errorf("store: reading heard messages: %w", err)
		}
		for rows.Next() {
			var hash string
			var m MeshHeardMessage
			var sent int64
			var by string
			if err := rows.Scan(&hash, &m.Channel, &m.Sender, &m.Text, &sent, &by); err != nil {
				rows.Close()
				return nil, nil, fmt.Errorf("store: scanning a heard message: %w", err)
			}
			m.SentAt = time.Unix(sent, 0).UTC()
			if by != "" {
				m.ProvedBy = strings.Split(by, ",")
			}
			messages[hash] = m
		}
		if err := rows.Close(); err != nil {
			return nil, nil, fmt.Errorf("store: reading heard messages: %w", err)
		}
		if err := rows.Err(); err != nil {
			return nil, nil, fmt.Errorf("store: reading heard messages: %w", err)
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT hash, sender FROM mesh_heard_adverts WHERE hash = ANY($1) AND NOT disputed`, hashes)
	if err != nil {
		return nil, nil, fmt.Errorf("store: reading advert senders: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var hash, key string
		if err := rows.Scan(&hash, &key); err != nil {
			return nil, nil, fmt.Errorf("store: scanning an advert sender: %w", err)
		}
		senders[hash] = key
	}
	return messages, senders, rows.Err()
}

// PurgeMeshMessages deletes the stored messages that are not to be kept:
// every message of a channel that is not in keep (so an empty keep deletes
// them all), and every message whose hash is in hashes or whose sender
// name's key (meshheard.SenderKey, the sender_key column) is in senders,
// whatever its channel. The heard records of the
// packets are not touched. It returns how many were deleted; with nothing
// to delete it writes nothing.
func (s *Store) PurgeMeshMessages(ctx context.Context, keep, hashes, senders []string) (int64, error) {
	// Never nil: `channel = ANY(NULL)` is NULL, which would keep every row.
	if keep == nil {
		keep = []string{}
	}
	if hashes == nil {
		hashes = []string{}
	}
	if senders == nil {
		senders = []string{}
	}
	const where = `NOT channel = ANY($1) OR hash = ANY($2) OR sender_key = ANY($3)`
	// Outside the write transaction, so a tick with nothing to do takes no
	// write lock (as PurgeMeshHeardReceivers does).
	var any bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mesh_heard_messages WHERE `+where+`)`,
		keep, hashes, senders).Scan(&any); err != nil {
		return 0, fmt.Errorf("store: looking for heard messages to purge: %w", err)
	}
	if !any {
		return 0, nil
	}
	var n int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM mesh_heard_messages WHERE `+where, keep, hashes, senders)
		if err != nil {
			return fmt.Errorf("store: purging heard messages: %w", err)
		}
		n, _ = res.RowsAffected()
		return nil
	})
	return n, err
}

// Reach: which gateway radios hear a node's adverts. An advert is the one
// packet whose sender is known for certain (it carries the node's key and
// signature, which the gateway's bridge checked), so unlike a path prefix
// this names a node and not a set of candidates.

// MeshReachRadio is one radio's record of a node's adverts in a window.
type MeshReachRadio struct {
	Receiver string
	// Adverts is the node's distinct adverts the radio recorded and Copies
	// every record of them.
	Adverts, Copies int
	// Hops figures are over the adverts whose copies say how far they
	// came (a flood's hop count, or no hops at all), each advert by the
	// fewest hops any copy of it took to this radio. HopAdverts is how
	// many adverts that is; the three figures mean nothing when it is 0.
	HopAdverts           int
	HopsMedian           float64
	HopsMin, HopsMax     int
	FirstHeardAt, LastAt time.Time
}

// MeshReachOf is one node's reach.
type MeshReachOf struct {
	From      time.Time
	Shortened bool
	// Adverts is the node's distinct adverts any of the receivers recorded
	// in the window. Capped says the answer may be short of the truth: more
	// than MeshReachAdvertCap adverts had a record in the window, or the
	// node has more adverts than were looked at and the oldest one looked
	// at was still in the window, or one advert had more records than are
	// read of a hash. It is worked out from what was scanned, so an answer
	// of no adverts can be capped too.
	Adverts int
	Capped  bool
	Radios  []MeshReachRadio // most adverts first
}

// MeshReachAdvertCap is the most adverts of one node a reach counts, its
// newest with a record in the window: a node that floods adverts cannot
// make the route read the table. Of each it reads at most
// MeshPacketHashCap+1 records.
var MeshReachAdvertCap = 2000

// MeshReachOfSlots is how many MeshReachOf run at once in the process. Its
// own, not heard-from's two: one node's reach is a few index probes (about
// 10 ms), and behind the heavy aggregates' slots it was refused whenever
// two of those were running (reproduced in review). Still bounded, so that
// no number of requests holds every pooled connection.
// A variable for the tests.
var MeshReachOfSlots = 4

// meshReachScan is how many of a node's adverts, newest first, MeshReachOf
// looks at for a record in the window: one index probe each. A variable for
// the tests.
var meshReachScan = 5000

var meshReachOfSem = make(chan struct{}, 64)

// MeshReachOf says which of the receivers recorded adverts of the node
// (its full key) in [from, to). What it counts is MeshReach's rule, and the
// two must agree (TestMeshReachAndReachOfCountTheSameAdverts): a record of
// a listed radio, of an advert whose sender is known, counts by its own
// heard_at being in the window, whenever the advert was first heard.
// It is cheap and has its own bound (MeshReachOfSlots, the caps): the
// node's adverts by mesh_heard_adverts_sender, each advert's records by
// its hash (mesh_heard_hash_heard_at). The window is not shortened: the
// row budget is for aggregates that read every row of it.
func (s *Store) MeshReachOf(ctx context.Context, node string, receivers []string, from, to time.Time) (MeshReachOf, error) {
	out := MeshReachOf{From: from}
	if node == "" || len(receivers) == 0 || !from.Before(to) {
		return out, nil
	}
	release, err := takeSlot(ctx, meshReachOfSem, &MeshReachOfSlots)
	if err != nil {
		return out, err
	}
	defer release()
	// The adverts are those of the node first heard before the window ends
	// that have a record in it, with no lower bound on when they were
	// first heard: a copy counts by its own time, and an advert first
	// heard before the window can have copies inside it (the same packet
	// coming round again). first_heard_at is never after a copy, so none
	// that has a copy in the window is left out, short of the caps: the
	// newest meshReachScan adverts are looked at, and the newest
	// MeshReachAdvertCap of those with a record in the window are counted.
	rows, err := s.db.QueryContext(ctx, `
		WITH s0 AS (
		  SELECT hash, first_heard_at FROM mesh_heard_adverts
		  WHERE sender = $1 AND first_heard_at < $4 AND NOT disputed
		  ORDER BY first_heard_at DESC LIMIT $8 + 1
		), s AS (
		  SELECT hash, first_heard_at FROM s0 ORDER BY first_heard_at DESC LIMIT $8
		), g AS (
		  SELECT r.receiver, s.hash, s.first_heard_at, count(*) AS copies, min(r.heard_at) AS first, max(r.heard_at) AS last,
		         min(r.hops) FILTER (WHERE r.hops = 0 OR r.route IN (0, 1)) AS hops
		  FROM s, LATERAL (
		    SELECT receiver, heard_at, hops, route FROM mesh_heard m
		    WHERE m.hash = s.hash AND (m.kind + 0) = $6 AND `+perHashReceivers("m.receiver", "$2")+` AND m.heard_at >= $3 AND m.heard_at < $4
		    ORDER BY m.hash, m.heard_at LIMIT $7) r
		  GROUP BY r.receiver, s.hash, s.first_heard_at
		), inw AS (
		  SELECT hash, first_heard_at FROM g GROUP BY hash, first_heard_at
		), a AS (
		  SELECT hash FROM inw ORDER BY first_heard_at DESC, hash LIMIT $5
		), c AS (
		  SELECT g.* FROM g JOIN a USING (hash)
		)
		SELECT * FROM (
		  -- What was scanned, always one row: the adverts counted, those
		  -- with a record in the window, those looked at (one more than
		  -- the scan when there are more), the oldest looked at, the
		  -- oldest with a record, and the most records read of one advert.
		  SELECT 0 AS ord, '' AS receiver, (SELECT count(*) FROM a) AS n, (SELECT count(*) FROM inw)::bigint AS x1,
		         (SELECT count(*) FROM s0)::bigint AS x2, coalesce((SELECT min(first_heard_at) FROM s), 0)::bigint AS x3,
		         coalesce((SELECT min(first_heard_at) FROM inw), -1)::bigint AS x4,
		         coalesce((SELECT max(n) FROM (SELECT sum(copies) AS n FROM g GROUP BY hash) x), 0)::double precision AS f,
		         0::bigint AS x5, 0::bigint AS x6
		  UNION ALL
		  SELECT 1, receiver, count(*), sum(copies)::bigint, min(first)::bigint, max(last)::bigint, count(hops)::bigint,
		         coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY hops), 0), coalesce(min(hops), 0)::bigint, coalesce(max(hops), 0)::bigint
		  FROM c GROUP BY receiver
		) u ORDER BY ord, n DESC, receiver COLLATE "C"`,
		node, receivers, from.UnixMilli(), to.UnixMilli(), MeshReachAdvertCap, meshKindAdvert, MeshPacketHashCap+1, meshReachScan)
	if err != nil {
		return out, fmt.Errorf("store: reading a node's reach: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r MeshReachRadio
		var ord int
		var n, x1, x2, x3, x4, x5, x6 int64
		var f float64
		if err := rows.Scan(&ord, &r.Receiver, &n, &x1, &x2, &x3, &x4, &f, &x5, &x6); err != nil {
			return out, fmt.Errorf("store: scanning a node's reach: %w", err)
		}
		if ord == 0 {
			inWindow, looked, oldestLooked, oldestInWindow, mostCopies := x1, x2, x3, x4, int64(f)
			out.Adverts = int(n)
			// More adverts than were looked at only matters when the
			// scan had not yet left the window: the oldest one looked at
			// was first heard inside it, or still had a record in it.
			scanCut := looked > int64(meshReachScan) && (oldestLooked >= from.UnixMilli() || oldestLooked == oldestInWindow)
			out.Capped = inWindow > int64(MeshReachAdvertCap) || scanCut || mostCopies > int64(MeshPacketHashCap)
			continue
		}
		r.Adverts, r.Copies, r.HopAdverts = int(n), int(x1), int(x4)
		r.FirstHeardAt, r.LastAt = time.UnixMilli(x2).UTC(), time.UnixMilli(x3).UTC()
		r.HopsMedian, r.HopsMin, r.HopsMax = f, int(x5), int(x6)
		out.Radios = append(out.Radios, r)
	}
	return out, rows.Err()
}

// MeshReachNode is one node in the network-wide reach.
type MeshReachNode struct {
	Node string // full key
	// Radios is how many of the receivers recorded an advert of it,
	// Adverts its distinct adverts they recorded.
	Radios, Adverts int
	// HopsMin is the fewest hops any copy took to any radio; HasHops is
	// false when no copy said how far it came.
	HopsMin     int
	HasHops     bool
	LastHeardAt time.Time
}

// MeshReach is the network-wide reach: the nodes whose adverts the
// receivers recorded, the most widely heard first.
type MeshReach struct {
	From      time.Time
	Shortened bool
	// Total is how many nodes there are, the ones past top included.
	Total int
	Nodes []MeshReachNode
}

// MeshReach lists the nodes whose adverts the receivers recorded in
// [from, to): most radios first, then most adverts, at most top. One SQL
// aggregate over the receivers' advert records in the window, under the
// heard-from slots and row budget: the rows never leave the database.
// only, when not nil, keeps those nodes (full keys): the caller's list of
// the nodes it may name, so that Total counts no other.
func (s *Store) MeshReach(ctx context.Context, receivers, only []string, from, to time.Time, top int) (MeshReach, error) {
	out := MeshReach{From: from}
	if len(receivers) == 0 || !from.Before(to) || top <= 0 || (only != nil && len(only) == 0) {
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
	rows, err := s.db.QueryContext(ctx, `
		WITH n AS (
		  SELECT a.sender, count(DISTINCT m.receiver) AS radios, count(DISTINCT m.hash) AS adverts,
		         min(m.hops) FILTER (WHERE m.hops = 0 OR m.route IN (0, 1)) AS hops, max(m.heard_at) AS last
		  FROM mesh_heard m JOIN mesh_heard_adverts a ON a.hash = m.hash AND NOT a.disputed
		  WHERE m.receiver = ANY($1) AND m.kind = $2 AND m.heard_at >= $3 AND m.heard_at < $4
		    AND ($5::text[] IS NULL OR a.sender = ANY($5))
		  GROUP BY a.sender
		)
		SELECT sender, radios, adverts, hops, last, count(*) OVER ()
		FROM n ORDER BY radios DESC, adverts DESC, sender COLLATE "C" LIMIT $6`,
		receivers, meshKindAdvert, out.From.UnixMilli(), to.UnixMilli(), only, top)
	if err != nil {
		return out, fmt.Errorf("store: reading the mesh's reach: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var n MeshReachNode
		var hops sql.NullInt64
		var last int64
		if err := rows.Scan(&n.Node, &n.Radios, &n.Adverts, &hops, &last, &out.Total); err != nil {
			return out, fmt.Errorf("store: scanning the mesh's reach: %w", err)
		}
		n.HopsMin, n.HasHops = int(hops.Int64), hops.Valid
		n.LastHeardAt = time.UnixMilli(last).UTC()
		out.Nodes = append(out.Nodes, n)
	}
	return out, rows.Err()
}

// MeshHeardDisputed counts the stored messages and advert senders that are
// disputed: a second, different content verified for the same packet hash.
// They are read by nobody; the maintenance tick reports the counts. Two
// partial indexes hold only such rows.
func (s *Store) MeshHeardDisputed(ctx context.Context) (messages, adverts int64, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT (SELECT count(*) FROM mesh_heard_messages WHERE disputed),
		       (SELECT count(*) FROM mesh_heard_adverts WHERE disputed)`).Scan(&messages, &adverts)
	if err != nil {
		return 0, 0, fmt.Errorf("store: counting disputed heard facts: %w", err)
	}
	return messages, adverts, nil
}

// meshHeardAnalyzeAfter is how many rows a heard table may change, once it
// has statistics, before AnalyzeMeshHeard takes them again: when that is
// also more than half the rows it holds. A table with none is analysed as
// soon as it has meshHeardAnalyzeFirst rows changed. Variables for tests.
var (
	meshHeardAnalyzeFirst int64 = 1000
	meshHeardAnalyzeAfter int64 = 100000
)

// AnalyzeMeshHeard gives the planner statistics for the heard tables when
// it has none, or none since a large change: a table that has never been
// analysed (new, restored, or filled faster than autovacuum comes round),
// or one that changed by more than half its rows and meshHeardAnalyzeAfter
// since. The reads by hash do not need statistics (perHashReceivers); the
// aggregates over a window plan better with them, and this is cheap: a
// sample, under a lock that blocks no read or write. It returns the tables
// it analysed. Autovacuum normally does the same; this is for when it has
// not.
func (s *Store) AnalyzeMeshHeard(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT relname, last_analyze IS NULL AND last_autoanalyze IS NULL, n_mod_since_analyze, n_live_tup
		FROM pg_stat_user_tables
		WHERE schemaname = current_schema() AND relname IN ('mesh_heard', 'mesh_heard_messages', 'mesh_heard_adverts')
		ORDER BY relname`)
	if err != nil {
		return nil, fmt.Errorf("store: reading the heard tables' statistics state: %w", err)
	}
	var due []string
	for rows.Next() {
		var name string
		var never bool
		var changed, live int64
		if err := rows.Scan(&name, &never, &changed, &live); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: scanning the heard tables' statistics state: %w", err)
		}
		if (never && changed >= meshHeardAnalyzeFirst) || (changed >= meshHeardAnalyzeAfter && changed > live/2) {
			due = append(due, name)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var done []string
	for _, name := range due {
		// The names are the three literals above, never input.
		if _, err := s.db.ExecContext(ctx, `ANALYZE `+name); err != nil {
			return done, fmt.Errorf("store: analysing %s: %w", name, err)
		}
		done = append(done, name)
	}
	return done, nil
}
