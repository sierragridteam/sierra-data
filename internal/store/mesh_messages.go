package store

import (
	"context"
	"database/sql"
	"fmt"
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
// the announced key of each advert. Two reads by primary key.
func (s *Store) MeshPacketFacts(ctx context.Context, hashes, channels []string) (messages map[string]MeshHeardMessage, senders map[string]string, err error) {
	messages, senders = map[string]MeshHeardMessage{}, map[string]string{}
	if len(hashes) == 0 {
		return messages, senders, nil
	}
	if len(channels) > 0 {
		rows, err := s.db.QueryContext(ctx, `
			SELECT hash, channel, sender, body, sent_at FROM mesh_heard_messages
			WHERE hash = ANY($1) AND channel = ANY($2)`, hashes, channels)
		if err != nil {
			return nil, nil, fmt.Errorf("store: reading heard messages: %w", err)
		}
		for rows.Next() {
			var hash string
			var m MeshHeardMessage
			var sent int64
			if err := rows.Scan(&hash, &m.Channel, &m.Sender, &m.Text, &sent); err != nil {
				rows.Close()
				return nil, nil, fmt.Errorf("store: scanning a heard message: %w", err)
			}
			m.SentAt = time.Unix(sent, 0).UTC()
			messages[hash] = m
		}
		if err := rows.Close(); err != nil {
			return nil, nil, fmt.Errorf("store: reading heard messages: %w", err)
		}
		if err := rows.Err(); err != nil {
			return nil, nil, fmt.Errorf("store: reading heard messages: %w", err)
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT hash, sender FROM mesh_heard_adverts WHERE hash = ANY($1)`, hashes)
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
// name is in senders, whatever its channel. The heard records of the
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
	const where = `NOT channel = ANY($1) OR hash = ANY($2) OR sender = ANY($3)`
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
	// in the window; Capped says only its newest MeshReachAdvertCap were
	// read.
	Adverts int
	Capped  bool
	Radios  []MeshReachRadio // most adverts first
}

// MeshReachAdvertCap is the most adverts of one node a reach reads, its
// newest: a node that floods adverts cannot make the route read the table.
var MeshReachAdvertCap = 2000

// MeshReachOf says which of the receivers recorded adverts of the node
// (its full key) in [from, to). It shares the heard-from slots and its row
// budget (the window is cut the same way, though one node's adverts are a
// small part of it: the cut is the same answer a caller already knows).
// Each advert is read by its hash (mesh_heard_hash_heard_at), at most
// MeshPacketHashCap+1 records of it.
func (s *Store) MeshReachOf(ctx context.Context, node string, receivers []string, from, to time.Time) (MeshReachOf, error) {
	out := MeshReachOf{From: from}
	if node == "" || len(receivers) == 0 || !from.Before(to) {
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
	late := MeshPacketLate.Milliseconds()
	rows, err := s.db.QueryContext(ctx, `
		WITH a AS (
		  SELECT hash FROM mesh_heard_adverts
		  WHERE sender = $1 AND first_heard_at >= $3 - $5::bigint AND first_heard_at < $4
		  ORDER BY first_heard_at DESC LIMIT $6
		), c AS (
		  SELECT r.receiver, a.hash, count(*) AS copies, min(r.heard_at) AS first, max(r.heard_at) AS last,
		         min(r.hops) FILTER (WHERE r.hops = 0 OR r.route IN (0, 1)) AS hops
		  FROM a, LATERAL (
		    SELECT receiver, heard_at, hops, route FROM mesh_heard m
		    WHERE m.hash = a.hash AND m.kind = $7 AND m.receiver = ANY($2) AND m.heard_at >= $3 AND m.heard_at < $4
		    ORDER BY m.heard_at LIMIT $8) r
		  GROUP BY r.receiver, a.hash
		)
		SELECT receiver, count(*), sum(copies), min(first), max(last), count(hops),
		       coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY hops), 0), coalesce(min(hops), 0), coalesce(max(hops), 0),
		       (SELECT count(DISTINCT hash) FROM c), (SELECT count(*) FROM a)
		FROM c GROUP BY receiver ORDER BY count(*) DESC, receiver COLLATE "C"`,
		node, receivers, out.From.UnixMilli(), to.UnixMilli(), late, MeshReachAdvertCap+1, meshKindAdvert, MeshPacketHashCap+1)
	if err != nil {
		return out, fmt.Errorf("store: reading a node's reach: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r MeshReachRadio
		var first, last int64
		var read int
		if err := rows.Scan(&r.Receiver, &r.Adverts, &r.Copies, &first, &last, &r.HopAdverts,
			&r.HopsMedian, &r.HopsMin, &r.HopsMax, &out.Adverts, &read); err != nil {
			return out, fmt.Errorf("store: scanning a node's reach: %w", err)
		}
		r.FirstHeardAt, r.LastAt = time.UnixMilli(first).UTC(), time.UnixMilli(last).UTC()
		out.Capped = read > MeshReachAdvertCap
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
		  FROM mesh_heard m JOIN mesh_heard_adverts a ON a.hash = m.hash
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
