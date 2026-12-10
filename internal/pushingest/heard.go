package pushingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sierragridteam/sierra-data/internal/store"
)

// MeshHeardStream carries what gateway radios heard while they listened:
// POST /api/v1/ingest/mesh.heard.
//
// A record says which packet a radio received (the firmware's packet hash,
// the same for every copy), how it got there (route, hops, path) and how
// strong it was. It never holds a packet's payload: no text, and for a
// direct message no source or destination. The receiver is named by its
// radio's public key only. The mesh relay is the one reporter: its bridges
// keep the records while no client uses the gateway, and the relay leaves
// out every gateway whose host asked not to be published
// (meshRelay.telemetry.excludeGateways) before anything reaches this stream.
//
// Like burn.line this stream stages rows in the store instead of a buffer:
// a bridge's message is acknowledged for good once the relay has it, so
// nothing replays it. It writes no event; the scheduler's mesh maintenance
// tick turns the rows into mesh_heard_hourly.
const MeshHeardStream = "mesh.heard"

// heardSchemaVersion is the payload contract this handler understands.
const heardSchemaVersion = 1

// Limits of one report. A bridge's message holds at most 24 records
// (meshproto.MaxHeardPackets); the relay sends up to 180 messages a report.
const (
	maxHeardMessages          = 200
	maxHeardPacketsPerMessage = 64
	maxHeardPackets           = 2400
	maxHeardWarnings          = 25
	// maxHeardStretch is the longest stretch one message may claim, and
	// maxHeardAge the oldest stretch taken: raw rows are kept a week, so
	// anything older could only be dropped by the next prune.
	maxHeardStretch = 24 * time.Hour
	maxHeardAge     = 6 * 24 * time.Hour
	// heardClockSlack is how far ahead of our clock a stretch may end: the
	// relay's clock, not a radio's, so little.
	heardClockSlack = 5 * time.Minute
	maxHeardBoot    = 64
	maxHeardPathHex = 128 // the firmware's MAX_PATH_SIZE, in hex
)

// HeardStore is what the mesh.heard stream needs (satisfied by *store.Store).
type HeardStore interface {
	InsertMeshHeard(ctx context.Context, windows []store.MeshHeardWindow) (newWindows, newPackets int64, err error)
}

// WithMeshHeard enables the mesh.heard stream, staging rows in st. retired
// is grid.meshcore.retired's keys: a retired radio's records are dropped.
// Without the option the stream still routes and answers 400.
func WithMeshHeard(st HeardStore, retired map[string]bool) Option {
	return func(r *Registry) {
		if st == nil {
			return
		}
		r.heard, r.heardRetired = st, retired
	}
}

// heardPayload is one report: bridges' messages, each a stretch of
// listening by one radio. snake_case like the other request bodies.
type heardPayload struct {
	SchemaVersion int              `json:"schema_version"`
	GeneratedAt   string           `json:"generated_at"`
	Messages      []heardMessageIn `json:"messages"`
}

type heardMessageIn struct {
	// Receiver is the hearing radio's full public key (64 hex).
	Receiver string `json:"receiver"`
	// Boot and Seq name the bridge's message: (receiver, boot, seq) is
	// stored once, however often it is sent.
	Boot string `json:"boot"`
	Seq  int64  `json:"seq"`
	// From and To bound the stretch, in unix MILLISECONDS (the bridge's
	// unit, already moved onto the relay's clock).
	From    int64           `json:"from"`
	To      int64           `json:"to"`
	Lost    int             `json:"lost"`
	Packets []heardPacketIn `json:"packets"`
}

type heardPacketIn struct {
	Idx      *int     `json:"idx"`
	At       int64    `json:"at"` // unix milliseconds
	Hash     string   `json:"hash"`
	Route    *int     `json:"route"`
	Kind     *int     `json:"kind"`
	Hops     int      `json:"hops"`
	HashSize int      `json:"hash_size"`
	Path     string   `json:"path"`
	SNR      *float64 `json:"snr"`
	RSSI     *int     `json:"rssi"`
	Scoped   bool     `json:"scoped"`
	Channel  string   `json:"channel"`
}

// unavailableError marks a failure that is ours and temporary: the handler
// answers 503 with Retry-After so the reporter keeps the report and sends
// it again, where a 400 would tell it the report is wrong.
type unavailableError struct{ err error }

func (e unavailableError) Error() string { return e.err.Error() }
func (e unavailableError) Unwrap() error { return e.err }

// ingestHeard validates one mesh.heard report and stages it.
//
// A malformed envelope rejects the request. A bad message is skipped with a
// warning and the rest land; a bad record is skipped, warned about and
// counted in its message's lost, so "received but not kept" stays visible.
// Storing is idempotent: `accepted` counts the messages staged or already
// held, so a relay that sends a report twice sees the same answer.
func (r *Registry) ingestHeard(ctx context.Context, rep *reporter, body []byte, maxItems int) (accepted int, warnings []string, err error) {
	if r.heard == nil {
		return 0, nil, errors.New("mesh.heard is not enabled on this server: no store is wired for it")
	}
	payload, err := decodeJSON[heardPayload](body)
	if err != nil {
		return 0, nil, err
	}
	if payload.SchemaVersion != heardSchemaVersion {
		return 0, nil, fmt.Errorf("unsupported schema_version %d (want %d)", payload.SchemaVersion, heardSchemaVersion)
	}
	limit := min(maxItems, maxHeardMessages)
	if len(payload.Messages) == 0 {
		return 0, nil, errors.New("report carries no messages")
	}
	if len(payload.Messages) > limit {
		return 0, nil, fmt.Errorf("report carries %d messages, limit is %d", len(payload.Messages), limit)
	}
	total := 0
	for i, m := range payload.Messages {
		if len(m.Packets) > maxHeardPacketsPerMessage {
			return 0, nil, fmt.Errorf("messages[%d] carries %d packets, limit is %d", i, len(m.Packets), maxHeardPacketsPerMessage)
		}
		total += len(m.Packets)
	}
	if total > maxHeardPackets {
		return 0, nil, fmt.Errorf("report carries %d packets, limit is %d", total, maxHeardPackets)
	}

	now := r.now()
	suppressed := 0
	warn := func(format string, a ...any) {
		if len(warnings) < maxHeardWarnings {
			warnings = append(warnings, fmt.Sprintf(format, a...))
			return
		}
		suppressed++
	}
	type msgKey struct {
		receiver, boot string
		seq            int64
	}
	seen := map[msgKey]bool{}
	windows := make([]store.MeshHeardWindow, 0, len(payload.Messages))
	retired := 0
	for i, m := range payload.Messages {
		receiver := strings.ToLower(strings.TrimSpace(m.Receiver))
		if !isHex(receiver, 64) {
			warn("messages[%d]: receiver must be the radio's full public key, 64 hex characters; skipped", i)
			continue
		}
		if r.heardRetired[receiver] {
			retired++
			continue
		}
		if msg := checkHeardMessage(m, now); msg != "" {
			warn("messages[%d]: %s; skipped", i, msg)
			continue
		}
		k := msgKey{receiver, m.Boot, m.Seq}
		if seen[k] {
			// The same message twice in one report: the first stands, as
			// it would across two reports.
			accepted++
			continue
		}
		seen[k] = true
		w := store.MeshHeardWindow{Receiver: receiver, Boot: m.Boot, Seq: m.Seq,
			From: time.UnixMilli(m.From).UTC(), To: time.UnixMilli(m.To).UTC(), Lost: m.Lost, ReceivedAt: now}
		idxSeen := map[int]bool{}
		for j, p := range m.Packets {
			pk, msg := checkHeardPacket(p, m)
			if msg == "" && idxSeen[pk.Idx] {
				msg = fmt.Sprintf("idx %d appears twice", pk.Idx)
			}
			if msg != "" {
				warn("messages[%d].packets[%d]: %s; skipped", i, j, msg)
				w.Lost++
				continue
			}
			idxSeen[pk.Idx] = true
			w.Packets = append(w.Packets, pk)
		}
		windows = append(windows, w)
		accepted++
	}
	if retired > 0 {
		warn("%d messages from retired radios dropped", retired)
	}
	if suppressed > 0 {
		warnings = append(warnings, fmt.Sprintf("... and %d more warnings", suppressed))
	}
	if accepted == 0 && retired == 0 {
		return 0, warnings, errors.New("no usable messages in report: " + strings.Join(warnings, "; "))
	}
	if _, _, err := r.heard.InsertMeshHeard(ctx, windows); err != nil {
		// Ours, not the reporter's: it must keep the report and retry.
		return 0, warnings, unavailableError{fmt.Errorf("staging heard packets: %w", err)}
	}

	// Only the rate limit's clock moves. The reporter's health
	// (lastAcceptedAt) stays with its telemetry reports: this stream posts
	// twice a minute, and would otherwise show a relay whose poller has
	// stopped as healthy.
	r.mu.Lock()
	rep.lastAcceptedByStream[MeshHeardStream] = now
	r.mu.Unlock()
	return accepted, warnings, nil
}

// checkHeardMessage returns what is wrong with a message's envelope, or "".
func checkHeardMessage(m heardMessageIn, now time.Time) string {
	switch {
	case m.Boot == "" || len(m.Boot) > maxHeardBoot || !bootClean(m.Boot):
		return fmt.Sprintf("boot must be 1-%d characters of [A-Za-z0-9._-]", maxHeardBoot)
	case m.Seq <= 0:
		return "seq must be a positive number"
	case m.From <= 0 || m.To < m.From:
		return "from and to must be unix milliseconds with from <= to"
	case time.Duration(m.To-m.From)*time.Millisecond > maxHeardStretch:
		return fmt.Sprintf("the stretch is longer than %s", maxHeardStretch)
	case time.UnixMilli(m.To).After(now.Add(heardClockSlack)):
		return "to is in the future"
	case now.Sub(time.UnixMilli(m.From)) > maxHeardAge:
		return fmt.Sprintf("the stretch began more than %s ago", maxHeardAge)
	case m.Lost < 0 || m.Lost > 1_000_000:
		return "lost must be 0 to 1000000"
	}
	return ""
}

func isBootChar(c rune) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
}

// bootClean reports whether every character of s is a boot character.
func bootClean(s string) bool {
	for _, c := range s {
		if !isBootChar(c) {
			return false
		}
	}
	return true
}

// checkHeardPacket turns one record into a row, or says what is wrong.
func checkHeardPacket(p heardPacketIn, m heardMessageIn) (store.MeshHeardPacket, string) {
	hash := strings.ToLower(p.Hash)
	path := strings.ToLower(p.Path)
	channel := strings.ToLower(p.Channel)
	switch {
	case p.Idx == nil || *p.Idx < 0 || *p.Idx >= 4096:
		return store.MeshHeardPacket{}, "idx is required, 0 to 4095"
	case p.At < m.From || p.At > m.To:
		return store.MeshHeardPacket{}, "at is outside the message's from..to"
	case !isHex(hash, 16):
		return store.MeshHeardPacket{}, "hash must be 16 hex characters"
	case p.Route == nil || *p.Route < 0 || *p.Route > 3:
		return store.MeshHeardPacket{}, "route is required, 0 to 3"
	case p.Kind == nil || *p.Kind < 0 || *p.Kind > 15:
		return store.MeshHeardPacket{}, "kind is required, 0 to 15"
	case p.Hops < 0 || p.Hops > 64:
		return store.MeshHeardPacket{}, "hops must be 0 to 64"
	case p.HashSize < 0 || p.HashSize > 3:
		return store.MeshHeardPacket{}, "hash_size must be 0 to 3"
	case len(path) > maxHeardPathHex || !isHex(path, len(path)) || len(path) != p.Hops*p.HashSize*2:
		return store.MeshHeardPacket{}, "path must be hops*hash_size bytes of hex"
	case p.SNR == nil || *p.SNR < -64 || *p.SNR > 64:
		return store.MeshHeardPacket{}, "snr is required, -64 to 64 dB"
	case p.RSSI == nil || *p.RSSI < -255 || *p.RSSI > 32:
		return store.MeshHeardPacket{}, "rssi is required, -255 to 32 dBm"
	case channel != "" && !isHex(channel, 2):
		return store.MeshHeardPacket{}, "channel must be 2 hex characters"
	}
	return store.MeshHeardPacket{Idx: *p.Idx, HeardAt: time.UnixMilli(p.At).UTC(), Hash: hash,
		Kind: *p.Kind, Route: *p.Route, Hops: p.Hops, HashSize: p.HashSize, Path: path,
		SNR: *p.SNR, RSSI: *p.RSSI, Scoped: p.Scoped, Channel: channel}, ""
}

// isHex reports whether s is exactly n lowercase hex characters.
func isHex(s string, n int) bool {
	return len(s) == n && strings.Trim(s, "0123456789abcdef") == ""
}
