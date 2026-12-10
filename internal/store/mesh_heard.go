package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

// What gateway radios heard (the mesh.heard ingest stream; migration 0010).
//
// Three tables. mesh_heard_windows says when a receiver was listening and
// mesh_heard what it received then; both are raw, kept a few days.
// mesh_heard_hourly is what stays: a row per receiver and hour it listened
// in. The distinction the tables exist to keep: an hour with a row and no
// packets is "listened, heard nothing"; an hour with no row is "wasn't
// listening", which is unknown, never zero.
//
// Nothing here holds a packet's payload, and a receiver is its radio's
// public key, never a gateway's name.

// MeshCore header values the rollup counts by (meshproto's Route* and
// Payload* constants; repeated here so the store imports no relay code).
const (
	meshRouteTransportFlood = 0
	meshRouteFlood          = 1
	meshKindDirectText      = 2
	meshKindChannelText     = 5
)

const hourMs = int64(time.Hour / time.Millisecond)

// MeshHeardPacket is one packet a receiver's radio got.
type MeshHeardPacket struct {
	// Idx is the record's place in the bridge's message: with the window's
	// (Receiver, Boot, Seq) it names the record for good.
	Idx     int
	HeardAt time.Time // millisecond precision
	// Hash is the firmware's packet hash (16 hex): the same for every copy
	// of a packet, at every receiver.
	Hash     string
	Kind     int
	Route    int
	Hops     int
	HashSize int
	Path     string
	SNR      float64
	RSSI     int
	Scoped   bool
	Channel  string
}

// MeshHeardWindow is one stretch of listening a bridge reported, with what
// was received in it. An empty Packets is a stretch in which nothing was.
type MeshHeardWindow struct {
	Receiver string
	Boot     string
	Seq      int64
	From, To time.Time
	// Lost counts packets received in the stretch that are not in Packets.
	Lost       int
	ReceivedAt time.Time // our clock
	Packets    []MeshHeardPacket
}

// MeshHeardHour is one receiver's hour.
type MeshHeardHour struct {
	Receiver string
	Hour     time.Time // the hour's start
	// Packets counts every copy received; Messages the distinct packets.
	Packets         int
	Messages        int
	FloodMessages   int
	ChannelMessages int
	DirectMessages  int
	// ListeningSeconds is how much of the hour the receiver's windows
	// cover, a stretch two windows share counted once.
	ListeningSeconds int
	Lost             int
	// NetworkMessages is the distinct flood packets ANY receiver heard that
	// hour: what this receiver's FloodMessages is a share of.
	NetworkMessages int
	UpdatedAt       time.Time
}

// heardChunk bounds one INSERT of packets (16 parameters a row).
const heardChunk = 1000

// InsertMeshHeard stores windows and their packets, skipping any already
// stored: the relay can hand a bridge's message over twice. It returns how
// many windows and packets were new.
func (s *Store) InsertMeshHeard(ctx context.Context, windows []MeshHeardWindow) (newWindows, newPackets int64, err error) {
	valid := make([]MeshHeardWindow, 0, len(windows))
	for _, w := range windows {
		if w.Receiver != "" && w.Boot != "" && w.Seq > 0 && !w.From.IsZero() && !w.To.Before(w.From) {
			valid = append(valid, w)
		}
	}
	if len(valid) == 0 {
		return 0, 0, nil
	}
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		newWindows, newPackets = 0, 0
		for start := 0; start < len(valid); start += heardChunk {
			chunk := valid[start:min(start+heardChunk, len(valid))]
			args := make([]any, 0, len(chunk)*7)
			var values strings.Builder
			for i, w := range chunk {
				if i > 0 {
					values.WriteString(", ")
				}
				values.WriteString("(" + params(i*7+1, 7) + ")")
				args = append(args, w.Receiver, w.Boot, w.Seq, w.From.UnixMilli(), w.To.UnixMilli(), w.Lost, w.ReceivedAt.Unix())
			}
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_heard_windows (receiver, boot, seq, from_at, to_at, lost, received_at)
				VALUES `+values.String()+` ON CONFLICT (receiver, boot, seq) DO NOTHING`, args...)
			if err != nil {
				return fmt.Errorf("store: inserting %d mesh heard windows: %w", len(chunk), err)
			}
			n, _ := res.RowsAffected()
			newWindows += n
		}
		type row struct {
			w *MeshHeardWindow
			p *MeshHeardPacket
		}
		var rows []row
		for i := range valid {
			w := &valid[i]
			for j := range w.Packets {
				if p := &w.Packets[j]; p.Hash != "" && !p.HeardAt.IsZero() {
					rows = append(rows, row{w, p})
				}
			}
		}
		for start := 0; start < len(rows); start += heardChunk {
			chunk := rows[start:min(start+heardChunk, len(rows))]
			args := make([]any, 0, len(chunk)*16)
			var values strings.Builder
			for i, r := range chunk {
				if i > 0 {
					values.WriteString(", ")
				}
				values.WriteString("(" + params(i*16+1, 16) + ")")
				args = append(args, r.w.Receiver, r.w.Boot, r.w.Seq, r.p.Idx, r.p.HeardAt.UnixMilli(), r.p.Hash,
					r.p.Kind, r.p.Route, r.p.Hops, r.p.HashSize, r.p.Path, r.p.SNR, r.p.RSSI, r.p.Scoped, r.p.Channel,
					r.w.ReceivedAt.Unix())
			}
			res, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_heard (receiver, boot, seq, idx, heard_at, hash, kind, route, hops, hash_size,
				                        path, snr, rssi, scoped, channel, received_at)
				VALUES `+values.String()+` ON CONFLICT (receiver, boot, seq, idx) DO NOTHING`, args...)
			if err != nil {
				return fmt.Errorf("store: inserting %d mesh heard packets: %w", len(chunk), err)
			}
			n, _ := res.RowsAffected()
			newPackets += n
		}
		return nil
	})
	return newWindows, newPackets, err
}

type heardKey struct {
	receiver string
	hour     int64 // hours since the epoch
}

type heardAgg struct {
	packets, messages, flood, channel, direct int
	spans                                     [][2]int64 // ms, clipped to the hour
	lost                                      int
}

// RollupMeshHeard recomputes mesh_heard_hourly for every hour touched by a
// raw row stored at or after since, from all the raw rows of those hours. It
// is safe to run again and to run with an earlier since: an hour comes out
// the same. A record that arrives late therefore updates its hour, as long
// as the hour starts at or after floor.
//
// floor (truncated to the hour) must be the cutoff PruneMeshHeard runs
// with: below it raw rows may be gone, and recomputing such an hour would
// shrink a row that was right. Pass the zero time to since for everything
// from floor on. It returns the hours recomputed.
func (s *Store) RollupMeshHeard(ctx context.Context, since, floor, now time.Time) (int, error) {
	floorHour := int64(0)
	if !floor.IsZero() {
		floorHour = floor.Truncate(time.Hour).UnixMilli() / hourMs
	}
	sinceSec := int64(0)
	if !since.IsZero() {
		sinceSec = since.Unix()
	}
	var recomputed int
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		touched, err := heardTouchedHours(ctx, tx, sinceSec, floorHour)
		if err != nil {
			return err
		}
		recomputed = len(touched)
		// Consecutive hours are read together: one range scan for the usual
		// case (the last hour or two) and for a first run over days.
		for start := 0; start < len(touched); {
			end := start
			for end+1 < len(touched) && touched[end+1] == touched[end]+1 {
				end++
			}
			if err := rollupHeardRun(ctx, tx, touched[start], touched[end], now); err != nil {
				return err
			}
			start = end + 1
		}
		return nil
	})
	return recomputed, err
}

// heardTouchedHours lists, ascending, the hours at or after floorHour that
// a raw row stored at or after sinceSec falls in.
func heardTouchedHours(ctx context.Context, tx *sql.Tx, sinceSec, floorHour int64) ([]int64, error) {
	set := map[int64]bool{}
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT heard_at / $3 FROM mesh_heard WHERE received_at >= $1 AND heard_at >= $2`,
		sinceSec, floorHour*hourMs, hourMs)
	if err != nil {
		return nil, fmt.Errorf("store: finding heard hours: %w", err)
	}
	for rows.Next() {
		var h int64
		if err := rows.Scan(&h); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: scanning a heard hour: %w", err)
		}
		set[h] = true
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("store: finding heard hours: %w", err)
	}
	rows, err = tx.QueryContext(ctx, `
		SELECT from_at, to_at FROM mesh_heard_windows WHERE received_at >= $1 AND to_at >= $2`,
		sinceSec, floorHour*hourMs)
	if err != nil {
		return nil, fmt.Errorf("store: finding heard window hours: %w", err)
	}
	for rows.Next() {
		var from, to int64
		if err := rows.Scan(&from, &to); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: scanning a heard window: %w", err)
		}
		first, last := windowHours(from, to)
		for h := max(first, floorHour); h <= last; h++ {
			set[h] = true
		}
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("store: finding heard window hours: %w", err)
	}
	out := make([]int64, 0, len(set))
	for h := range set {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// windowHours is the first and last hour a window [from, to) reaches. A
// window that ends exactly on an hour does not reach into it; one of no
// length belongs to the hour it sits in.
func windowHours(fromMs, toMs int64) (first, last int64) {
	first = fromMs / hourMs
	last = first
	if toMs > fromMs {
		last = (toMs - 1) / hourMs
	}
	return first, last
}

// rollupHeardRun recomputes every receiver's row for the hours
// firstHour..lastHour.
func rollupHeardRun(ctx context.Context, tx *sql.Tx, firstHour, lastHour int64, now time.Time) error {
	lo, hi := firstHour*hourMs, (lastHour+1)*hourMs
	aggs := map[heardKey]*heardAgg{}
	at := func(receiver string, hour int64) *heardAgg {
		k := heardKey{receiver, hour}
		if aggs[k] == nil {
			aggs[k] = &heardAgg{}
		}
		return aggs[k]
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT receiver, heard_at / $3, count(*), count(DISTINCT hash),
		       count(DISTINCT hash) FILTER (WHERE route IN ($4, $5)),
		       count(DISTINCT hash) FILTER (WHERE kind = $6),
		       count(DISTINCT hash) FILTER (WHERE kind = $7)
		FROM mesh_heard WHERE heard_at >= $1 AND heard_at < $2
		GROUP BY 1, 2`, lo, hi, hourMs,
		meshRouteTransportFlood, meshRouteFlood, meshKindChannelText, meshKindDirectText)
	if err != nil {
		return fmt.Errorf("store: counting heard packets: %w", err)
	}
	for rows.Next() {
		var receiver string
		var hour int64
		var a heardAgg
		if err := rows.Scan(&receiver, &hour, &a.packets, &a.messages, &a.flood, &a.channel, &a.direct); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning heard counts: %w", err)
		}
		*at(receiver, hour) = a
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: counting heard packets: %w", err)
	}

	network := map[int64]int{}
	rows, err = tx.QueryContext(ctx, `
		SELECT heard_at / $3, count(DISTINCT hash)
		FROM mesh_heard WHERE heard_at >= $1 AND heard_at < $2 AND route IN ($4, $5)
		GROUP BY 1`, lo, hi, hourMs, meshRouteTransportFlood, meshRouteFlood)
	if err != nil {
		return fmt.Errorf("store: counting the network's heard messages: %w", err)
	}
	for rows.Next() {
		var hour int64
		var n int
		if err := rows.Scan(&hour, &n); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning the network's heard messages: %w", err)
		}
		network[hour] = n
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: counting the network's heard messages: %w", err)
	}

	// to_at >= lo, not >: a window of no length sitting on the first hour's
	// start still says the receiver was there.
	rows, err = tx.QueryContext(ctx, `
		SELECT receiver, from_at, to_at, lost FROM mesh_heard_windows
		WHERE to_at >= $1 AND from_at < $2`, lo, hi)
	if err != nil {
		return fmt.Errorf("store: reading heard windows: %w", err)
	}
	for rows.Next() {
		var receiver string
		var from, to int64
		var lost int
		if err := rows.Scan(&receiver, &from, &to, &lost); err != nil {
			rows.Close()
			return fmt.Errorf("store: scanning a heard window: %w", err)
		}
		first, last := windowHours(from, to)
		for h := max(first, firstHour); h <= min(last, lastHour); h++ {
			a := at(receiver, h)
			a.spans = append(a.spans, [2]int64{max(from, h*hourMs), min(to, (h+1)*hourMs)})
			if h == first {
				// A window's lost packets go to the hour it starts in:
				// nothing says when in the stretch they were.
				a.lost += lost
			}
		}
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("store: reading heard windows: %w", err)
	}

	keys := make([]heardKey, 0, len(aggs))
	for k := range aggs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].hour != keys[j].hour {
			return keys[i].hour < keys[j].hour
		}
		return keys[i].receiver < keys[j].receiver
	})
	const cols = 11
	for start := 0; start < len(keys); start += heardChunk {
		chunk := keys[start:min(start+heardChunk, len(keys))]
		args := make([]any, 0, len(chunk)*cols)
		var values strings.Builder
		for i, k := range chunk {
			a := aggs[k]
			if i > 0 {
				values.WriteString(", ")
			}
			values.WriteString("(" + params(i*cols+1, cols) + ")")
			args = append(args, k.receiver, k.hour*3600, a.packets, a.messages, a.flood, a.channel, a.direct,
				coveredSeconds(a.spans), a.lost, network[k.hour], now.Unix())
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO mesh_heard_hourly (receiver, hour, packets, messages, flood_messages, channel_messages,
			                               direct_messages, listening_seconds, lost, network_messages, updated_at)
			VALUES `+values.String()+`
			ON CONFLICT (receiver, hour) DO UPDATE SET
			  packets = excluded.packets, messages = excluded.messages,
			  flood_messages = excluded.flood_messages, channel_messages = excluded.channel_messages,
			  direct_messages = excluded.direct_messages, listening_seconds = excluded.listening_seconds,
			  lost = excluded.lost, network_messages = excluded.network_messages,
			  updated_at = excluded.updated_at`, args...); err != nil {
			return fmt.Errorf("store: writing %d heard hours: %w", len(chunk), err)
		}
	}
	return nil
}

// coveredSeconds is the length of the union of spans (milliseconds), in
// whole seconds: a stretch two windows share counts once.
func coveredSeconds(spans [][2]int64) int {
	if len(spans) == 0 {
		return 0
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i][0] < spans[j][0] })
	var total int64
	curFrom, curTo := spans[0][0], spans[0][1]
	for _, sp := range spans[1:] {
		if sp[0] > curTo {
			total += curTo - curFrom
			curFrom, curTo = sp[0], sp[1]
			continue
		}
		curTo = max(curTo, sp[1])
	}
	total += curTo - curFrom
	return int(min((total+500)/1000, 3600))
}

// maxHeardHourlyRows bounds one MeshHeardHourly answer.
const maxHeardHourlyRows = 20000

// MeshHeardHourly returns the hours in [from, to) a receiver listened in,
// oldest first; every receiver's when receiver is "". An hour that is
// missing is one the receiver was not listening in (or not known to be):
// unknown, not zero. The second result says more rows matched than one
// answer carries (the newest are the ones left out).
func (s *Store) MeshHeardHourly(ctx context.Context, receiver string, from, to time.Time) ([]MeshHeardHour, bool, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT receiver, hour, packets, messages, flood_messages, channel_messages, direct_messages,
		       listening_seconds, lost, network_messages, updated_at
		FROM mesh_heard_hourly
		WHERE ($1 = '' OR receiver = $1) AND hour >= $2 AND hour < $3
		ORDER BY hour ASC, receiver ASC
		LIMIT $4`, receiver, from.Unix(), to.Unix(), maxHeardHourlyRows+1)
	if err != nil {
		return nil, false, fmt.Errorf("store: querying heard hours: %w", err)
	}
	defer rows.Close()
	var out []MeshHeardHour
	for rows.Next() {
		var h MeshHeardHour
		var hour, updated int64
		if err := rows.Scan(&h.Receiver, &hour, &h.Packets, &h.Messages, &h.FloodMessages, &h.ChannelMessages,
			&h.DirectMessages, &h.ListeningSeconds, &h.Lost, &h.NetworkMessages, &updated); err != nil {
			return nil, false, fmt.Errorf("store: scanning a heard hour: %w", err)
		}
		h.Hour, h.UpdatedAt = time.Unix(hour, 0).UTC(), time.Unix(updated, 0).UTC()
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("store: iterating heard hours: %w", err)
	}
	if len(out) > maxHeardHourlyRows {
		return out[:maxHeardHourlyRows], true, nil
	}
	return out, false, nil
}

// PruneMeshHeard deletes the raw rows of hours before cutoff's hour:
// packets heard before it and windows that ended before it. It never
// touches mesh_heard_hourly, which is the record that stays. Run
// RollupMeshHeard first, with the same time as its floor.
func (s *Store) PruneMeshHeard(ctx context.Context, cutoff time.Time) (packets, windows int64, err error) {
	ms := cutoff.Truncate(time.Hour).UnixMilli()
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM mesh_heard WHERE heard_at < $1`, ms)
		if err != nil {
			return fmt.Errorf("store: pruning heard packets: %w", err)
		}
		packets, _ = res.RowsAffected()
		res, err = tx.ExecContext(ctx, `DELETE FROM mesh_heard_windows WHERE to_at < $1`, ms)
		if err != nil {
			return fmt.Errorf("store: pruning heard windows: %w", err)
		}
		windows, _ = res.RowsAffected()
		return nil
	})
	return packets, windows, err
}
