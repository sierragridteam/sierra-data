package pushingest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/sierragridteam/sierra-data/internal/meshheard"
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
const MeshHeardStream = meshheard.Stream

// heardSchemaVersion is the payload contract this handler understands.
const heardSchemaVersion = meshheard.SchemaVersion

// The limits both ends of the stream agree on live in internal/meshheard,
// which the relay's forwarder reads too: a refused report is refused whole,
// so the forwarder must never queue what this handler would not take.
const (
	maxHeardWarnings = 25
	// defaultHeardRetention stands in when WithMeshHeard is given none.
	defaultHeardRetention = 7 * 24 * time.Hour
	// heardClockSlack is how far ahead of our clock a stretch may end: the
	// relay's clock, not a radio's, so little.
	heardClockSlack = 5 * time.Minute
	maxHeardPathHex = 128 // the firmware's MAX_PATH_SIZE, in hex
)

// HeardStore is what the mesh.heard stream needs (satisfied by *store.Store).
type HeardStore interface {
	InsertMeshHeard(ctx context.Context, windows []store.MeshHeardWindow) (newWindows, newPackets int64, err error)
}

// WithMeshHeard enables the mesh.heard stream, staging rows in st. dropped
// is the radios whose records are not taken: grid.meshcore.retired's keys
// (a retired node's history stays, nothing new is added) and
// grid.meshcore.heardForget's (a host asked for their radio's record to be
// removed; the maintenance tick deletes what is held).
// retention is how long the raw rows are kept (grid.meshcore.heardRetention;
// 0 for the default week): a stretch that ended within a day of it is
// refused, since its rows would be pruned before they were ever counted.
// Without the option the stream still routes and answers 400.
func WithMeshHeard(st HeardStore, dropped map[string]bool, retention time.Duration) Option {
	return func(r *Registry) {
		if st == nil {
			return
		}
		if retention <= 0 {
			retention = defaultHeardRetention
		}
		r.heard, r.heardRetired = st, dropped
		r.heardMaxAge = max(retention-24*time.Hour, time.Hour)
	}
}

// WithMeshMessages says which public channels' text messages the mesh.heard
// stream keeps: channels maps each channel's name to its 1-byte hash (2
// hex; config MessageChannelNames), and a message on any other is dropped
// with its record kept. forgetHashes and forgetSenders (sender KEYS, as
// config.MessageForgetRules gives them: meshheard.SenderKey) are the takedowns
// (grid.meshcore.messageForget): a message with that packet hash, or under
// that sender name, is not kept either. Without the option no message is
// kept. Advert senders need no option: an advert announces itself.
func WithMeshMessages(channels map[string]string, forgetHashes, forgetSenders []string) Option {
	return func(r *Registry) {
		r.heardChannels = channels
		r.heardForgetHashes, r.heardForgetSenders = map[string]bool{}, map[string]bool{}
		for _, h := range forgetHashes {
			r.heardForgetHashes[h] = true
		}
		for _, n := range forgetSenders {
			r.heardForgetSenders[n] = true
		}
	}
}

// StreamHealth is what a reporter's posts to one stream last did. It is
// kept apart from ReporterHealth (the /sources row), which for the relay
// describes its telemetry reports.
type StreamHealth struct {
	ReporterID     string
	LastAttemptAt  time.Time
	LastAcceptedAt time.Time
	// LastError is the last attempt's failure; empty when it was accepted.
	// FailingSince is the first failure since the last acceptance and
	// Failures how many there have been since.
	LastError    string
	LastErrorAt  time.Time
	FailingSince time.Time
	Failures     int64
	// Totals since the writer term began: reports accepted, and the
	// messages and records in them that were staged (or already held), and
	// the messages skipped because something was wrong with them. NotTaken
	// counts apart the messages from radios this server is configured not
	// to take (retired, or in heardForget): the Grid doing what it was
	// told, not a fault.
	Reports  int64
	Messages int64
	Records  int64
	Skipped  int64
	NotTaken int64
}

// HeardHealth returns each granted reporter's mesh.heard state. In memory:
// it starts empty with every writer term.
func (r *Registry) HeardHealth() []StreamHealth {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []StreamHealth
	for _, rep := range r.order {
		if rep.streams[MeshHeardStream] {
			h := rep.heardHealth
			h.ReporterID = rep.cfg.ID
			out = append(out, h)
		}
	}
	return out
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
	// Seq is decoded as unsigned, as the bridge counts it, so a number
	// past meshheard.MaxSeq is a skipped message and not a rejected report.
	Seq uint64 `json:"seq"`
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
	// Sender is an advert's announced key (64 hex) and Message a public
	// channel's text message: the two things a record may say about its
	// payload. Both optional; a relay that predates them sends neither.
	Sender  string       `json:"sender"`
	Message *heardTextIn `json:"message"`
}

// heardTextIn is a public channel message. Its sender and text are what a
// stranger typed: they are validated, stored and served, and never put in
// a log line, a warning or an error.
type heardTextIn struct {
	Channel string `json:"channel"`
	Sender  string `json:"sender"`
	Text    string `json:"text"`
	SentAt  int64  `json:"sent_at"` // unix seconds, the sender's clock
}

// unavailableError marks a failure that is ours and temporary: the handler
// answers 503 with Retry-After so the reporter keeps the report and sends
// it again, where a 400 would tell it the report is wrong.
type unavailableError struct{ err error }

func (e unavailableError) Error() string { return e.err.Error() }
func (e unavailableError) Unwrap() error { return e.err }

// tooLargeError marks a report over one of the count or size limits. The
// handler answers 413, the one status the relay's forwarder halves a report
// for: the limit a server enforces (grid.ingest.maxItems) can be lower than
// the size the relay builds its reports to, and a 400 there, which the
// relay keeps and resends unchanged, would hold its queue for good.
type tooLargeError struct{ msg string }

func (e tooLargeError) Error() string { return e.msg }

// ingestHeard validates one mesh.heard report and stages it.
//
// A malformed envelope rejects the request (400), a report over a count
// limit too (413: see tooLargeError). A bad message is skipped
// with a warning and the rest land; a bad record is skipped, warned about
// and counted in its message's lost, so "received but not kept" stays
// visible. A well-formed report is answered 202 whatever its messages are,
// even when all were skipped (`accepted: 0`): see below for why.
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
	limit := min(maxItems, meshheard.MaxMessages)
	if len(payload.Messages) == 0 {
		return 0, nil, errors.New("report carries no messages")
	}
	if len(payload.Messages) > limit {
		return 0, nil, tooLargeError{fmt.Sprintf("report carries %d messages, limit is %d", len(payload.Messages), limit)}
	}
	total := 0
	for i, m := range payload.Messages {
		if len(m.Packets) > meshheard.MaxPacketsPerMessage {
			return 0, nil, tooLargeError{fmt.Sprintf("messages[%d] carries %d packets, limit is %d", i, len(m.Packets), meshheard.MaxPacketsPerMessage)}
		}
		total += len(m.Packets)
	}
	if total > meshheard.MaxPackets {
		return 0, nil, tooLargeError{fmt.Sprintf("report carries %d packets, limit is %d", total, meshheard.MaxPackets)}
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
		seq            uint64
	}
	seen := map[msgKey]bool{}
	windows := make([]store.MeshHeardWindow, 0, len(payload.Messages))
	retired := 0
	for i, m := range payload.Messages {
		receiver := strings.ToLower(strings.TrimSpace(m.Receiver))
		if !meshheard.ValidReceiver(receiver) {
			warn("messages[%d]: receiver must be the radio's full public key, 64 hex characters; skipped", i)
			continue
		}
		if r.heardRetired[receiver] {
			retired++
			continue
		}
		if msg := checkHeardMessage(m, now, r.heardMaxAge); msg != "" {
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
		w := store.MeshHeardWindow{Receiver: receiver, Boot: m.Boot, Seq: int64(m.Seq),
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
			// What the record says of its payload is checked apart: a
			// fact that is refused costs the fact, never the record.
			if msg := r.heardFacts(&pk, p); msg != "" {
				warn("messages[%d].packets[%d]: %s; the record is kept without it", i, j, msg)
			}
			w.Packets = append(w.Packets, pk)
		}
		windows = append(windows, w)
		accepted++
	}
	if retired > 0 {
		warn("%d messages from radios this server does not take dropped", retired)
	}
	if suppressed > 0 {
		warnings = append(warnings, fmt.Sprintf("... and %d more warnings", suppressed))
	}
	// A report is never refused because of its messages, not even when
	// every one was skipped: a 400 from this stream always means the
	// envelope or the server. The relay relies on that. A 400 it gets is
	// never the fault of a message it could drop, so it keeps the report;
	// and what a 202 covers (stored, already held, or skipped with a
	// warning) is settled and leaves its queue.
	records := 0
	for _, w := range windows {
		records += len(w.Packets)
	}
	if _, _, err := r.heard.InsertMeshHeard(ctx, windows); err != nil {
		// Ours, not the reporter's: it must keep the report and retry.
		return 0, warnings, unavailableError{fmt.Errorf("staging heard packets: %w", err)}
	}

	// The rate limit's clock and the stream's own health move. The
	// reporter's health (lastAcceptedAt, lastError: the /sources row) stays
	// with its telemetry reports: this stream posts every few seconds, and
	// would otherwise show a relay whose poller has stopped as healthy, or
	// wipe the poller's last error.
	r.mu.Lock()
	rep.lastAcceptedByStream[MeshHeardStream] = now
	rep.heardHealth.LastAcceptedAt = now
	rep.heardHealth.LastError, rep.heardHealth.LastErrorAt = "", time.Time{}
	rep.heardHealth.FailingSince, rep.heardHealth.Failures = time.Time{}, 0
	rep.heardHealth.Reports++
	rep.heardHealth.Messages += int64(len(windows))
	rep.heardHealth.Records += int64(records)
	rep.heardHealth.Skipped += int64(len(payload.Messages) - accepted - retired)
	rep.heardHealth.NotTaken += int64(retired)
	r.mu.Unlock()
	return accepted, warnings, nil
}

// checkHeardMessage returns what is wrong with a message's envelope, or "".
func checkHeardMessage(m heardMessageIn, now time.Time, maxAge time.Duration) string {
	switch {
	case !meshheard.ValidBoot(m.Boot):
		return fmt.Sprintf("boot must be 1-%d characters of [A-Za-z0-9._-]", meshheard.MaxBoot)
	case m.Seq == 0 || m.Seq > meshheard.MaxSeq:
		return "seq must be 1 to 9223372036854775807"
	case m.From <= 0 || m.To < m.From:
		return "from and to must be unix milliseconds with from <= to"
	case m.To-m.From > meshheard.MaxStretch.Milliseconds():
		return fmt.Sprintf("the stretch is longer than %s", meshheard.MaxStretch)
	case time.UnixMilli(m.To).After(now.Add(heardClockSlack)):
		return "to is in the future"
	case now.Sub(time.UnixMilli(m.To)) > maxAge:
		// By its end, not its start: a bridge that was away for days
		// reports one long stretch, and its recent hours still count.
		return fmt.Sprintf("the stretch ended more than %s ago", maxAge)
	case m.Lost < 0 || m.Lost > meshheard.MaxLost:
		return fmt.Sprintf("lost must be 0 to %d", meshheard.MaxLost)
	}
	return ""
}

// checkHeardPacket turns one record into a row, or says what is wrong.
func checkHeardPacket(p heardPacketIn, m heardMessageIn) (store.MeshHeardPacket, string) {
	hash := strings.ToLower(p.Hash)
	path := strings.ToLower(p.Path)
	channel := strings.ToLower(p.Channel)
	switch {
	case p.Idx == nil || *p.Idx < 0 || *p.Idx >= 4096:
		return store.MeshHeardPacket{}, "idx is required, 0 to 4095"
	case p.At < m.From-meshheard.AtSlack.Milliseconds() || p.At > m.To+meshheard.AtSlack.Milliseconds():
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
	// Within the slack: the record belongs to the stretch, so it is filed
	// at the end it overshot. (The store files a record stamped exactly at
	// the stretch's end a millisecond inside it; see InsertMeshHeard.)
	at := min(max(p.At, m.From), m.To)
	return store.MeshHeardPacket{Idx: *p.Idx, HeardAt: time.UnixMilli(at).UTC(), Hash: hash,
		Kind: *p.Kind, Route: *p.Route, Hops: p.Hops, HashSize: p.HashSize, Path: path,
		SNR: *p.SNR, RSSI: *p.RSSI, Scoped: p.Scoped, Channel: channel}, ""
}

// heardFacts sets on pk what the record p may say of its payload: an
// advert's sender, a public channel message. It returns what was wrong
// with a fact it refused, or "": a message this server is configured not
// to keep (a channel not in messageChannels, a takedown) is no fault and
// says nothing. The reason never quotes the record: a name or a text must
// not reach the answer or a log.
func (r *Registry) heardFacts(pk *store.MeshHeardPacket, p heardPacketIn) (problem string) {
	if p.Sender != "" {
		sender := strings.ToLower(p.Sender)
		switch {
		case pk.Kind != meshheard.KindAdvert:
			problem = "sender is only for an advert"
		case !meshheard.ValidSender(sender):
			problem = "sender must be the announced public key, 64 hex characters"
		default:
			pk.Sender = sender
		}
	}
	m := p.Message
	if m == nil {
		return problem
	}
	if pk.Kind != meshheard.KindChannelText {
		return "message is only for a channel text packet"
	}
	hash, kept := r.heardChannels[m.Channel]
	if !kept {
		return problem // not a channel this server publishes
	}
	sender, okSender := meshheard.CleanText(m.Sender, meshheard.MaxSenderBytes)
	text, okText := meshheard.CleanText(m.Text, meshheard.MaxTextBytes)
	switch {
	case pk.Channel != hash:
		return "message names a channel whose hash is not the record's"
	case !okSender:
		return fmt.Sprintf("message sender must be 1 to %d bytes of UTF-8", meshheard.MaxSenderBytes)
	case !okText:
		return fmt.Sprintf("message text must be 1 to %d bytes of UTF-8", meshheard.MaxTextBytes)
	case m.SentAt < 0 || m.SentAt > math.MaxUint32:
		return "message sent_at must be unix seconds"
	}
	if r.heardForgetHashes[pk.Hash] || r.heardForgetSenders[meshheard.SenderKey(sender)] {
		return problem // taken down
	}
	pk.Message = &store.MeshHeardMessage{Channel: m.Channel, Sender: sender, Text: text, SentAt: time.Unix(m.SentAt, 0).UTC()}
	return problem
}

// isHex reports whether s is exactly n lowercase hex characters.
func isHex(s string, n int) bool {
	return len(s) == n && strings.Trim(s, "0123456789abcdef") == ""
}
