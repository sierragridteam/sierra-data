package store

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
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
// A packet is the copies of one hash from the first to MeshPacketLate (ten
// minutes) after it: groupPackets, the one function both reads group with.
// Ten minutes and not the sixty seconds the hourly figures use, because
// this says of each radio whether it got the packet, and the radio checks
// (mesh_checks.go) already answer that question with ten minutes: a copy
// that arrives two minutes on, through a slow repeater, is the packet
// arriving late and must not read as a radio that did not hear it. The
// same hash heard again after that is another packet.
//
// A radio check is one packet whatever its copies' spread: the copies from
// meshCheckEarly before the send to meshCheckLate after it, which is what
// reach counts as heard, LESS the sender's own (a radio is not a receiver
// of its own check; its record of an echo is evidence of the hash only).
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

// MeshPacketLate is how long after its first copy a record of the same hash
// is still the same packet, and MeshPacketListen how long from the first
// copy a radio must have gone on listening to be said not to have received
// it: the radio checks' two bounds (meshCheckLate, meshCheckListen), shared
// so the two answers to "did this radio get it" cannot drift apart.
const (
	MeshPacketLate   = meshCheckLate
	MeshPacketListen = meshCheckListen
)

// MeshPacketCopy is one record of a packet at one receiver.
type MeshPacketCopy struct {
	Receiver string
	HeardAt  time.Time
	Kind     int
	Route    int
	Hops     int
	// HashSize is the bytes per hop of Path (hex, Hops*HashSize bytes).
	HashSize int
	Path     string
	SNR      float64
	RSSI     int
}

// MeshPacket is a packet and its records, oldest first; never empty.
type MeshPacket struct {
	Hash string
	// Check is set when the packet is one of SIERRA's radio checks. Its
	// sender's own records are not among Copies.
	Check  *MeshCheck
	Copies []MeshPacketCopy
	// Capped says the hash has more records than MeshPacketHashCap, so
	// this is not a packet as groupPackets cuts one but a ten-minute piece
	// of the hash's record (loadPiece), with at most the first
	// MeshPacketHashCap records of the piece.
	Capped bool
}

// FirstHeardAt is when the first copy was recorded.
func (p MeshPacket) FirstHeardAt() time.Time { return p.Copies[0].HeardAt }

// Kind and Route are the first copy's.
func (p MeshPacket) Kind() int  { return p.Copies[0].Kind }
func (p MeshPacket) Route() int { return p.Copies[0].Route }

// until is the last moment a record of the hash belongs to the packet.
func (p MeshPacket) until() time.Time {
	if p.Check != nil {
		return p.Check.SentAt.Add(meshCheckLate)
	}
	if p.Capped {
		return time.UnixMilli((p.FirstHeardAt().UnixMilli()/pieceMs+1)*pieceMs - 1)
	}
	return p.FirstHeardAt().Add(MeshPacketLate)
}

// groupPackets cuts every record held of one hash, with the radio checks
// that have that hash, into packets, oldest first. It is the only place a
// packet is defined: the list and the detail both call it on ALL the
// records of the hash, so a packet the list names is the packet the detail
// opens.
func groupPackets(hash string, copies []MeshPacketCopy, checks []MeshCheck) []MeshPacket {
	// One order for every reader, so "the first copy" is the same copy in
	// the list and in the detail: the earliest, then the fewest hops, then
	// the receiver's key (Go compares strings as bytes: no locale).
	sort.SliceStable(copies, func(i, j int) bool { return copyBefore(copies[i], copies[j]) })
	sort.SliceStable(checks, func(i, j int) bool {
		if !checks[i].SentAt.Equal(checks[j].SentAt) {
			return checks[i].SentAt.Before(checks[j].SentAt)
		}
		return checks[i].ID < checks[j].ID
	})
	taken := make([]bool, len(copies))
	var out []MeshPacket
	for i := range checks {
		c := checks[i]
		lo, hi := c.SentAt.Add(-meshCheckEarly), c.SentAt.Add(meshCheckLate)
		var cs []MeshPacketCopy
		for j, cp := range copies {
			if taken[j] || cp.HeardAt.Before(lo) || cp.HeardAt.After(hi) {
				continue
			}
			taken[j] = true
			if cp.Receiver != c.Sender {
				cs = append(cs, cp)
			}
		}
		if len(cs) > 0 {
			out = append(out, MeshPacket{Hash: hash, Check: &c, Copies: cs})
		}
	}
	var cur []MeshPacketCopy
	flush := func() {
		if len(cur) > 0 {
			out = append(out, MeshPacket{Hash: hash, Copies: cur})
			cur = nil
		}
	}
	for j, cp := range copies {
		if taken[j] {
			continue
		}
		if len(cur) > 0 && cp.HeardAt.Sub(cur[0].HeardAt) > MeshPacketLate {
			flush()
		}
		cur = append(cur, cp)
	}
	flush()
	sort.SliceStable(out, func(i, j int) bool { return out[i].FirstHeardAt().Before(out[j].FirstHeardAt()) })
	return out
}

// copyBefore is the order of a packet's copies: time, hops, receiver key.
func copyBefore(a, b MeshPacketCopy) bool {
	if !a.HeardAt.Equal(b.HeardAt) {
		return a.HeardAt.Before(b.HeardAt)
	}
	if a.Hops != b.Hops {
		return a.Hops < b.Hops
	}
	return a.Receiver < b.Receiver
}

// MeshPacketHashCap is the most records of ONE hash that are read at a
// time. A flood reaches a radio a handful of times, so a real packet is far
// under it; a hash recorded thousands of times (a transmitter repeating one
// packet, a bridge replaying) would otherwise be read whole by every page
// that meets it and by its detail (409 MB in review). A variable for the
// tests.
//
// Such a hash is not grouped by groupPackets, which needs all of it. It is
// shown in PIECES instead: the records of each ten minutes of the clock
// (pieceMs), each piece read on its own, its first MeshPacketHashCap
// records by time. A piece is the same whoever asks and from wherever in
// the list, so paging neither repeats nor skips one and the detail opens
// what the list named; every piece is marked Capped. Its radio checks are
// not matched: a hash in this state is not a check being measured.
var MeshPacketHashCap = 1000

var pieceMs = MeshPacketLate.Milliseconds()

// loadPackets reads every record the given receivers hold of the hashes,
// with the hashes' radio checks, and groups them. A hash with more than
// MeshPacketHashCap records is not grouped: it is returned in big, with
// the time of its newest record, for the caller to read by piece. rows is
// how many records were read. Each hash costs at most MeshPacketHashCap+1
// records, by mesh_heard_hash_heard_at.
func loadPackets(ctx context.Context, db heardQuerier, hashes, receivers []string) (packets []MeshPacket, rows int, big map[string]int64, err error) {
	if len(hashes) == 0 || len(receivers) == 0 {
		return nil, 0, nil, nil
	}
	// A read by hash must not depend on the planner's statistics. With
	// none (a table never analysed), "receiver = ANY" as written made it
	// AND a bitmap of mesh_heard_hash_heard_at with one of the receivers'
	// time index, which reads every record of those radios: 2.7 s a page
	// over 540k rows, the deadline over 1.6M (reproduced in review twice;
	// ordering by hash, heard_at alone did not stop it). perHashReceivers
	// writes the receiver test so that no index can serve it, and the kind
	// is written "kind + 0" for the same reason (with the receiver test
	// out of reach the planner ANDed the kind's time index instead, 540k
	// rows a hash): the hash's records are fetched by the hash index and
	// filtered. The maintenance
	// tick also analyses the tables (AnalyzeMeshHeard).
	r, err := db.QueryContext(ctx, `
		SELECT h.hash, r.heard_at, r.kind, r.route, r.hops, r.hash_size, r.path, r.snr, r.rssi, r.receiver
		FROM unnest($1::text[]) AS h(hash), LATERAL (
		  SELECT heard_at, kind, route, hops, hash_size, path, snr, rssi, receiver FROM mesh_heard m
		  WHERE m.hash = h.hash AND (m.kind + 0) = ANY($2) AND `+perHashReceivers("m.receiver", "$3")+`
		  ORDER BY m.hash DESC, m.heard_at DESC LIMIT $4) r`, hashes, meshBroadcastKinds, receivers, MeshPacketHashCap+1)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("store: reading heard packets: %w", err)
	}
	copies := map[string][]MeshPacketCopy{}
	for r.Next() {
		var c MeshPacketCopy
		var hash string
		var ms int64
		if err := r.Scan(&hash, &ms, &c.Kind, &c.Route, &c.Hops, &c.HashSize, &c.Path, &c.SNR, &c.RSSI, &c.Receiver); err != nil {
			r.Close()
			return nil, 0, nil, fmt.Errorf("store: scanning a heard packet: %w", err)
		}
		c.HeardAt = time.UnixMilli(ms).UTC()
		copies[hash] = append(copies[hash], c)
		rows++
	}
	if err := r.Close(); err != nil {
		return nil, 0, nil, fmt.Errorf("store: reading heard packets: %w", err)
	}
	if err := r.Err(); err != nil {
		return nil, 0, nil, fmt.Errorf("store: reading heard packets: %w", err)
	}
	for hash, cs := range copies {
		if len(cs) > MeshPacketHashCap {
			if big == nil {
				big = map[string]int64{}
			}
			for _, c := range cs {
				big[hash] = max(big[hash], c.HeardAt.UnixMilli())
			}
			delete(copies, hash)
		}
	}
	if len(copies) == 0 {
		return nil, rows, big, nil
	}
	r, err = db.QueryContext(ctx, `SELECT id, sender, sent_at, hash, channel FROM mesh_checks WHERE hash = ANY($1)`, hashes)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("store: reading the packets' radio checks: %w", err)
	}
	checks := map[string][]MeshCheck{}
	for r.Next() {
		var c MeshCheck
		var ms int64
		if err := r.Scan(&c.ID, &c.Sender, &ms, &c.Hash, &c.Channel); err != nil {
			r.Close()
			return nil, 0, nil, fmt.Errorf("store: scanning a radio check: %w", err)
		}
		c.SentAt = time.UnixMilli(ms).UTC()
		checks[c.Hash] = append(checks[c.Hash], c)
	}
	if err := r.Close(); err != nil {
		return nil, 0, nil, fmt.Errorf("store: reading the packets' radio checks: %w", err)
	}
	if err := r.Err(); err != nil {
		return nil, 0, nil, fmt.Errorf("store: reading the packets' radio checks: %w", err)
	}
	for hash, cs := range copies {
		packets = append(packets, groupPackets(hash, cs, checks[hash])...)
	}
	return packets, rows, big, nil
}

// perHashReceivers is "column = ANY(param)" for a read that already names
// one hash, written as an expression no index is on, so that the planner
// can only reach the rows by the hash (see loadPackets).
func perHashReceivers(column, param string) string {
	return "(" + column + " || '') = ANY(" + param + ")"
}

// loadPiece reads the piece of a big hash that holds the time at (unix
// ms): its first MeshPacketHashCap records by time. ok is false when the
// receivers recorded nothing of the hash in that piece.
func loadPiece(ctx context.Context, db heardQuerier, hash string, at int64, receivers []string) (p MeshPacket, ok bool, err error) {
	lo := at / pieceMs * pieceMs
	r, err := db.QueryContext(ctx, `
		SELECT heard_at, kind, route, hops, hash_size, path, snr, rssi, receiver FROM mesh_heard
		WHERE hash = $1 AND (kind + 0) = ANY($2) AND `+perHashReceivers("receiver", "$3")+` AND heard_at >= $4 AND heard_at < $5
		ORDER BY heard_at, hops, receiver COLLATE "C" LIMIT $6`, hash, meshBroadcastKinds, receivers, lo, lo+pieceMs, MeshPacketHashCap)
	if err != nil {
		return p, false, fmt.Errorf("store: reading a piece of a heard packet's record: %w", err)
	}
	defer r.Close()
	p = MeshPacket{Hash: hash, Capped: true}
	for r.Next() {
		var c MeshPacketCopy
		var ms int64
		if err := r.Scan(&ms, &c.Kind, &c.Route, &c.Hops, &c.HashSize, &c.Path, &c.SNR, &c.RSSI, &c.Receiver); err != nil {
			return p, false, fmt.Errorf("store: scanning a heard packet: %w", err)
		}
		c.HeardAt = time.UnixMilli(ms).UTC()
		p.Copies = append(p.Copies, c)
	}
	return p, len(p.Copies) > 0, r.Err()
}

// The list's bounds. meshPacketChunk is how many rows one read of one
// stream takes; MeshPacketScanLimit how many records one request may read
// in all (rows walked to find packets plus the packets' own records), which
// bounds its time and its memory whatever the filter. Variables so a test
// can make a page span several reads and reach the limit.
var (
	meshPacketChunk     = 500
	MeshPacketScanLimit = 60000
)

// MeshPacketQuery selects a page of packets.
type MeshPacketQuery struct {
	// From and To bound FirstHeardAt: [From, To).
	From, To time.Time
	// Before, when BeforeMs is not 0, continues a list: only packets after
	// (BeforeMs, BeforeHash) in the list's order (newest first, then hash).
	BeforeMs   int64
	BeforeHash string
	// Kinds narrows the payload types (nil: every broadcast kind; a kind
	// that is not a broadcast is dropped, not honoured).
	Kinds []int
	// ChecksOnly keeps radio checks alone; NoChecks leaves them out.
	ChecksOnly, NoChecks bool
	// Receivers are the radios whose records may be read at all.
	Receivers []string
	// Scope, when not nil, keeps the packets one of these radios recorded
	// (a subset of Receivers). Empty: nothing.
	Scope []string
	Limit int
	// Messages keeps the packets that carry a stored public channel
	// message of one of MessageChannels (the channels' names), each where
	// its hash was first heard: the packet whose first copy is within
	// MeshPacketLate of the message's first record. The same hash heard
	// again later is another packet, which this filter does not list (the
	// plain list does). Kinds then only matters when it excludes channel
	// text, which leaves nothing.
	Messages        bool
	MessageChannels []string
}

// MeshPacketPage is a page of packets, newest first.
type MeshPacketPage struct {
	Packets []MeshPacket
	// More says the window holds packets after these; NextMs and NextHash
	// are then the Before of the next page.
	More     bool
	NextMs   int64
	NextHash string
	// ScanLimited says the page was cut by MeshPacketScanLimit, not by
	// Limit: it can be short, even empty, with More set.
	ScanLimited bool
}

// packetStream is one index walk, newest first: a kind's records (of every
// receiver that may be read, or of one), or the radio checks.
type packetStream struct {
	checks   bool
	messages bool // mesh_heard_messages by first record
	kind     int64
	receiver string // "" : every receiver of the query
	cursor   int64  // rows at or before it are still to read
	done     bool
}

// MeshPackets returns a page of broadcast packets, newest first.
//
// Every filter is an index walk, so what is read is what is wanted and not
// a window to pick from:
//
//   - by kind: mesh_heard_kind_heard_at, one stream a kind;
//   - by place (Scope): mesh_heard_receiver_kind_heard_at, one stream a
//     radio and kind, so a radio that recorded nothing costs one empty read;
//   - radio checks: mesh_checks by send time, never the channel text.
//
// The streams are merged newest first. Each hash met is loaded whole (every
// record of it, by mesh_heard_hash) and grouped by groupPackets, so the
// packets are exactly the detail's. A packet is settled once every stream
// has been read past it, and the walk stops at Limit+1 settled packets, at
// the end of the window, or at MeshPacketScanLimit records (once past the
// first ten minutes, so a page always moves the list on). One snapshot.
func (s *Store) MeshPackets(ctx context.Context, q MeshPacketQuery) (MeshPacketPage, error) {
	var page MeshPacketPage
	var kinds []int64
	for _, k := range meshBroadcastKinds {
		if len(q.Kinds) == 0 {
			kinds = append(kinds, k)
		}
		for _, want := range q.Kinds {
			if int64(want) == k {
				kinds = append(kinds, k)
				break
			}
		}
	}
	if len(kinds) == 0 || len(q.Receivers) == 0 || q.Limit <= 0 || !q.From.Before(q.To) || (q.Scope != nil && len(q.Scope) == 0) {
		return page, nil
	}
	if q.Messages {
		if len(q.MessageChannels) == 0 || !slices.Contains(kinds, meshKindChannelText) {
			return page, nil
		}
		kinds = []int64{meshKindChannelText}
	}
	fromMs := q.From.UnixMilli()
	newest := q.To.UnixMilli() - 1 // the newest FirstHeardAt wanted
	if q.BeforeMs != 0 && q.BeforeMs < newest {
		newest = q.BeforeMs
	}
	if newest < fromMs {
		return page, nil
	}
	late, early := meshCheckLate.Milliseconds(), meshCheckEarly.Milliseconds()

	// slack is how much later than a stream's cursor the first copy of a
	// packet not met yet can be: none for a walk of the records themselves
	// (a packet starts at or before each of its records), meshCheckLate
	// for the checks (a check's packet starts after its send).
	var streams []*packetStream
	var slack int64
	// msgAt is each message met: its hash and first record.
	msgAt := map[string]int64{}
	switch {
	case q.Messages:
		// A message's packet starts at its first record or up to late
		// after it (a radio that may not be read heard it first).
		streams = []*packetStream{{messages: true, cursor: newest}}
		slack = late
	case q.ChecksOnly:
		streams = []*packetStream{{checks: true, cursor: newest + early}}
		slack = late
	default:
		// A packet first heard by `newest` has records up to late after it
		// (a check: early more).
		top := newest + late + early
		for _, k := range kinds {
			if q.Scope == nil {
				streams = append(streams, &packetStream{kind: k, cursor: top})
				continue
			}
			for _, rx := range q.Scope {
				streams = append(streams, &packetStream{kind: k, receiver: rx, cursor: top})
			}
		}
	}
	inScope := map[string]bool{}
	for _, rx := range q.Scope {
		inScope[rx] = true
	}
	wants := func(p MeshPacket) bool {
		first := p.FirstHeardAt().UnixMilli()
		switch {
		case first < fromMs || first > newest:
			return false
		case q.BeforeMs != 0 && first == q.BeforeMs && p.Hash <= q.BeforeHash:
			return false
		case q.ChecksOnly && p.Check == nil, q.NoChecks && p.Check != nil:
			return false
		}
		if q.Messages {
			if at, ok := msgAt[p.Hash]; !ok || first < at || first > at+late {
				return false
			}
		}
		ok := false
		for _, k := range kinds {
			ok = ok || int64(p.Kind()) == k
		}
		if !ok {
			return false
		}
		if q.Scope == nil || p.Capped {
			// A piece was met through a record of a radio in scope, which
			// need not be among the records it was cut down to.
			return true
		}
		for _, c := range p.Copies {
			if inScope[c.Receiver] {
				return true
			}
		}
		return false
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return page, fmt.Errorf("store: reading heard packets: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	read := func(st *packetStream, limit int) (hashes []string, ats []int64, err error) {
		var rows *sql.Rows
		switch {
		case st.messages && len(q.MessageChannels) == 1:
			// mesh_heard_messages_channel.
			rows, err = tx.QueryContext(ctx, `
				SELECT hash, first_heard_at FROM mesh_heard_messages
				WHERE channel = $1 AND first_heard_at <= $2 AND first_heard_at >= $3 AND NOT disputed
				ORDER BY first_heard_at DESC LIMIT $4`, q.MessageChannels[0], st.cursor, fromMs-late, limit)
		case st.messages:
			// mesh_heard_messages_first: the channels kept are nearly
			// every row (the rest are purged within the hour).
			rows, err = tx.QueryContext(ctx, `
				SELECT hash, first_heard_at FROM mesh_heard_messages
				WHERE first_heard_at <= $1 AND first_heard_at >= $2 AND channel = ANY($3) AND NOT disputed
				ORDER BY first_heard_at DESC LIMIT $4`, st.cursor, fromMs-late, q.MessageChannels, limit)
		case st.checks:
			rows, err = tx.QueryContext(ctx, `
				SELECT hash, sent_at FROM mesh_checks WHERE sent_at <= $1 AND sent_at >= $2
				ORDER BY sent_at DESC LIMIT $3`, st.cursor, fromMs-late, limit)
		case st.receiver != "":
			rows, err = tx.QueryContext(ctx, `
				SELECT hash, heard_at FROM mesh_heard WHERE receiver = $1 AND kind = $2 AND heard_at <= $3 AND heard_at >= $4
				ORDER BY heard_at DESC LIMIT $5`, st.receiver, st.kind, st.cursor, fromMs, limit)
		default:
			rows, err = tx.QueryContext(ctx, `
				SELECT hash, heard_at FROM mesh_heard WHERE kind = $1 AND heard_at <= $2 AND heard_at >= $3 AND receiver = ANY($4)
				ORDER BY heard_at DESC LIMIT $5`, st.kind, st.cursor, fromMs, q.Receivers, limit)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("store: walking heard packets: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var h string
			var at int64
			if err := rows.Scan(&h, &at); err != nil {
				return nil, nil, fmt.Errorf("store: scanning a heard packet: %w", err)
			}
			hashes, ats = append(hashes, h), append(ats, at)
		}
		return hashes, ats, rows.Err()
	}

	seen := map[string]bool{}  // hashes loaded
	big := map[string]bool{}   // of them, the ones read by piece
	piece := map[string]bool{} // hash@piece read
	var found []MeshPacket
	scanned := 0
	// settledAfter is the time after which every wanted packet is in found.
	settledAfter := func() int64 {
		at := int64(math.MinInt64)
		for _, st := range streams {
			if !st.done && st.cursor > at {
				at = st.cursor
			}
		}
		if at == math.MinInt64 {
			return at
		}
		return at + slack
	}
	for {
		var st *packetStream
		for _, c := range streams {
			if !c.done && (st == nil || c.cursor > st.cursor) {
				st = c
			}
		}
		if st == nil {
			break
		}
		limit := meshPacketChunk
		hashes, ats, err := read(st, limit)
		if err != nil {
			return page, err
		}
		for len(hashes) == limit && ats[0] == ats[len(ats)-1] && limit < MeshPacketScanLimit {
			// A whole chunk at one millisecond: take more, so the
			// millisecond is never split between two reads.
			limit *= 4
			if hashes, ats, err = read(st, limit); err != nil {
				return page, err
			}
		}
		if len(hashes) < limit {
			st.done = true
		} else {
			// The chunk may end inside a millisecond: leave that one for
			// the next read, which takes it whole.
			last := ats[len(ats)-1]
			n := len(ats)
			for n > 0 && ats[n-1] == last {
				n--
			}
			if n == 0 {
				// More records at one millisecond than a request may
				// read: take what was read and move on.
				n, last = len(ats), last-1
			}
			hashes, st.cursor = hashes[:n], last
		}
		scanned += len(hashes)
		ats = ats[:len(hashes)]
		var fresh []string
		for i, h := range hashes {
			if st.messages {
				msgAt[h] = ats[i]
			}
			if !seen[h] {
				seen[h] = true
				fresh = append(fresh, h)
			}
		}
		packets, rows, bigNow, err := loadPackets(ctx, tx, fresh, q.Receivers)
		if err != nil {
			return page, err
		}
		scanned += rows
		for h := range bigNow {
			big[h] = true
		}
		for _, p := range packets {
			if wants(p) {
				found = append(found, p)
			}
		}
		for i, h := range hashes {
			// A big hash is read by the piece each record met is in. (Not
			// from the checks' walk: a big hash's checks are not matched.)
			k := fmt.Sprintf("%s@%d", h, ats[i]/pieceMs)
			if !big[h] || st.checks || piece[k] {
				continue
			}
			piece[k] = true
			p, ok, err := loadPiece(ctx, tx, h, ats[i], q.Receivers)
			if err != nil {
				return page, err
			}
			scanned += len(p.Copies)
			if ok && wants(p) {
				found = append(found, p)
			}
		}
		after := settledAfter()
		settled := 0
		for _, p := range found {
			if p.FirstHeardAt().UnixMilli() > after {
				settled++
			}
		}
		if settled > q.Limit {
			break
		}
		// The limit stops the walk only once it has got somewhere: every
		// stream read past the newest packet wanted, so the next page
		// starts further back than this one did. (That much is always
		// read: ten minutes of each stream, the length of a packet.) And
		// never when no stream is left: the read that reached the limit
		// was then also the last, everything is settled, and there is no
		// position to continue from.
		if scanned >= MeshPacketScanLimit && after < newest && after != math.MinInt64 {
			page.ScanLimited = true
			break
		}
	}
	after := settledAfter()
	sort.Slice(found, func(i, j int) bool {
		if a, b := found[i].FirstHeardAt(), found[j].FirstHeardAt(); !a.Equal(b) {
			return a.After(b)
		}
		return found[i].Hash < found[j].Hash
	})
	n := 0
	for n < len(found) && found[n].FirstHeardAt().UnixMilli() > after {
		n++
	}
	found = found[:n]
	switch {
	case len(found) > q.Limit:
		found = found[:q.Limit]
		page.More, page.ScanLimited = true, false
		page.NextMs, page.NextHash = found[len(found)-1].FirstHeardAt().UnixMilli(), found[len(found)-1].Hash
	case page.ScanLimited:
		// Everything after `after` is here; the rest is from there on.
		page.More, page.NextMs, page.NextHash = true, after, ""
	}
	page.Packets = found
	return page, nil
}

// MeshPacketByHash returns one broadcast packet by its hash with every
// record the given receivers hold of it: the newest packet of that hash,
// or with at set the one at covers (from its first copy to the last moment
// a record still belongs to it, so any copy's time opens it). Of a hash
// with more than MeshPacketHashCap records it returns a piece (loadPiece),
// marked Capped. ErrNotFound
// when there is none, which is also the answer for a hash that exists and
// is not a broadcast: the two must not be told apart.
func (s *Store) MeshPacketByHash(ctx context.Context, hash string, at time.Time, receivers []string) (MeshPacket, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return MeshPacket{}, fmt.Errorf("store: reading a heard packet: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	packets, _, big, err := loadPackets(ctx, tx, []string{hash}, receivers)
	if err != nil {
		return MeshPacket{}, err
	}
	if newest, ok := big[hash]; ok {
		if !at.IsZero() {
			newest = at.UnixMilli()
		}
		p, ok, err := loadPiece(ctx, tx, hash, newest, receivers)
		if err != nil {
			return MeshPacket{}, err
		}
		if !ok || (!at.IsZero() && at.Before(p.FirstHeardAt())) {
			return MeshPacket{}, ErrNotFound
		}
		return p, nil
	}
	for i := len(packets) - 1; i >= 0; i-- { // newest first
		p := packets[i]
		if at.IsZero() || (!at.Before(p.FirstHeardAt()) && !at.After(p.until())) {
			return p, nil
		}
	}
	return MeshPacket{}, ErrNotFound
}

// MeshPacketListening says, for each receiver with a stretch of listening
// that touches the MeshPacketListen from first, whether its record of that
// time is whole: its stretches, joined, cover all of it and none that lost
// a record overlaps it. This is the test ComputeMeshCheckResults applies
// from a check's send time before it calls a check missed, on the same
// constant. A receiver that is absent, or false, was not listening through
// it or cannot say what it missed: unknown, never "did not hear".
func (s *Store) MeshPacketListening(ctx context.Context, first time.Time) (map[string]bool, error) {
	lo, hi := first.UnixMilli(), first.Add(MeshPacketListen).UnixMilli()
	rows, err := s.db.QueryContext(ctx, `
		SELECT receiver, from_at, to_at, lost FROM mesh_heard_windows WHERE to_at >= $1 AND from_at <= $2`, lo, hi)
	if err != nil {
		return nil, fmt.Errorf("store: reading heard windows: %w", err)
	}
	defer rows.Close()
	spans, lossy := map[string][][2]int64{}, map[string][][2]int64{}
	for rows.Next() {
		var rx string
		var f, t int64
		var lost int
		if err := rows.Scan(&rx, &f, &t, &lost); err != nil {
			return nil, fmt.Errorf("store: scanning a heard window: %w", err)
		}
		if _, ok := spans[rx]; !ok {
			spans[rx] = nil
		}
		if t > f {
			spans[rx] = append(spans[rx], [2]int64{f, t})
		}
		if lost > 0 {
			lossy[rx] = append(lossy[rx], [2]int64{f, t})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: reading heard windows: %w", err)
	}
	out := make(map[string]bool, len(spans))
	for rx, sp := range spans {
		out[rx] = spanCovers(mergeSpans(sp), lo, hi) && !spansOverlap(mergeSpans(lossy[rx]), [][2]int64{{lo, hi}})
	}
	return out, nil
}
