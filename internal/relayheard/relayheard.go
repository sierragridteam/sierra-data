// Package relayheard takes what gateway radios hear while nobody uses them
// (the relay's Listener.Heard) and forwards it to the Grid's mesh.heard
// ingest stream.
//
// It runs inside cmd/mesh-relay, beside the telemetry poller, behind
// meshRelay.telemetry.heard. What it forwards is a record per received
// packet: which packet, how it travelled, how strong it was. Never a
// payload. Three rules:
//
//   - A gateway in meshRelay.telemetry.excludeGateways, or one that pins a
//     radio such a gateway pins, is acknowledged and dropped here: an
//     excluded host's records never leave the relay.
//   - The receiver is named by its radio's public key. No gateway name is
//     sent, queued or logged.
//   - Logs carry counts. Never a path, a hash or a key.
//
// Heard is called on the goroutine reading a bridge's socket, so it only
// queues. The queue is bounded: when it is full Heard returns an error, the
// relay does not acknowledge, and the bridge keeps the message and sends it
// again (about every 45 s). That is the protocol's back-pressure, and it
// means a Grid outage fills the bridges' buffers, not this process. A
// message is taken off the queue only once the Grid has it, or has said it
// never will.
//
// The queue is memory. Messages acknowledged to a bridge and not yet
// posted are lost if the relay stops; Run makes one last attempt on the way
// out.
package relayheard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-data/internal/relaytelemetry"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// Stream is the Grid ingest stream the forwarder posts to
// (pushingest.MeshHeardStream; repeated so the relay imports no Grid code).
const Stream = "mesh.heard"

const schemaVersion = 1

// Defaults. The Grid rate-limits the relay reporter to one report per
// stream every 30 s and takes at most 200 messages and 2400 records in one.
const (
	DefaultInterval    = 35 * time.Second
	DefaultQueueSize   = 2000
	DefaultMaxMessages = 180
	DefaultMaxPackets  = 2000
	maxBackoff         = 10 * time.Minute
	flushTimeout       = 5 * time.Second
)

// Gateways lists the relay's gateways: *meshrelay.Store.
type Gateways interface {
	Gateways() ([]*meshrelay.GatewayRecord, error)
}

// Config configures a Forwarder.
type Config struct {
	GridURL     string // e.g. https://data.sierragridteam.org
	IngestToken string // the Grid `relay` reporter token
	// ExcludeGateways is meshRelay.telemetry.excludeGateways.
	ExcludeGateways []string
	// Interval is the time between reports, and between refreshes of the
	// excluded radios.
	Interval time.Duration
	// QueueSize is how many bridge messages wait for the Grid at most.
	QueueSize int
	// MaxMessages and MaxPackets bound one report.
	MaxMessages, MaxPackets int
	HTTPClient              *http.Client
	Now                     func() time.Time
}

// Forwarder queues heard messages and posts them to the Grid.
type Forwarder struct {
	cfg Config
	gws Gateways

	mu    sync.Mutex
	queue []message
	// excludedGateways is fixed; excludedRadios is refreshed from the
	// gateway list. loaded is false until that list was read once: until
	// then nothing is taken, since nobody can say who is excluded.
	excludedGateways map[string]bool
	excludedRadios   map[string]bool
	loaded           bool
	// Counters since the last log line.
	taken, dropped, refused int
}

// message is one bridge message as the Grid's mesh.heard stream takes it.
// It has no gateway name by construction.
type message struct {
	Receiver string   `json:"receiver"`
	Boot     string   `json:"boot"`
	Seq      uint64   `json:"seq"`
	From     int64    `json:"from"` // unix ms
	To       int64    `json:"to"`
	Lost     int      `json:"lost"`
	Packets  []packet `json:"packets"`
}

type packet struct {
	Idx      int     `json:"idx"`
	At       int64   `json:"at"` // unix ms
	Hash     string  `json:"hash"`
	Route    int     `json:"route"`
	Kind     int     `json:"kind"`
	Hops     int     `json:"hops"`
	HashSize int     `json:"hash_size"`
	Path     string  `json:"path,omitempty"`
	SNR      float64 `json:"snr"`
	RSSI     int     `json:"rssi"`
	Scoped   bool    `json:"scoped,omitempty"`
	Channel  string  `json:"channel,omitempty"`
}

type report struct {
	SchemaVersion int       `json:"schema_version"`
	GeneratedAt   string    `json:"generated_at"`
	Messages      []message `json:"messages"`
}

// ErrQueueFull is returned by Heard when the Grid is not keeping up.
var ErrQueueFull = errors.New("relayheard: the queue for the Grid is full")

// ErrNotReady is returned by Heard until the gateway list has been read.
var ErrNotReady = errors.New("relayheard: the excluded gateways are not known yet")

// New builds a Forwarder. It reads the gateway list once; if that fails,
// Heard refuses messages until Run's next refresh succeeds.
func New(cfg Config, gws Gateways) *Forwarder {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = DefaultQueueSize
	}
	if cfg.MaxMessages <= 0 {
		cfg.MaxMessages = DefaultMaxMessages
	}
	if cfg.MaxPackets <= 0 {
		cfg.MaxPackets = DefaultMaxPackets
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.GridURL = strings.TrimRight(cfg.GridURL, "/")
	f := &Forwarder{cfg: cfg, gws: gws}
	f.excludedGateways, _ = relaytelemetry.Excluded(cfg.ExcludeGateways, nil)
	_ = f.refresh()
	return f
}

// refresh reads the gateway list and recomputes the excluded radios.
func (f *Forwarder) refresh() error {
	recs, err := f.gws.Gateways()
	if err != nil {
		return err
	}
	_, radios := relaytelemetry.Excluded(f.cfg.ExcludeGateways, recs)
	f.mu.Lock()
	f.excludedRadios, f.loaded = radios, true
	// Whatever was queued before a radio became excluded goes too.
	kept := f.queue[:0]
	for _, m := range f.queue {
		if radios[m.Receiver] {
			f.dropped++
			continue
		}
		kept = append(kept, m)
	}
	clear(f.queue[len(kept):])
	f.queue = kept
	f.mu.Unlock()
	return nil
}

// Heard takes one bridge message (relay.Listener). nil means it is ours
// for good and the relay acknowledges it: queued, or dropped because its
// host is excluded. An error leaves it with the bridge.
func (f *Forwarder) Heard(h meshrelay.Heard) error {
	receiver := strings.ToLower(h.Pubkey)
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.loaded {
		f.refused++
		return ErrNotReady
	}
	if f.excludedGateways[h.Gateway] || f.excludedRadios[receiver] || f.excludedRadios[h.Pubkey] {
		f.dropped++
		return nil
	}
	if receiver == "" {
		// A gateway with no pinned radio: nothing to file it under.
		f.dropped++
		return nil
	}
	if len(f.queue) >= f.cfg.QueueSize {
		f.refused++
		return ErrQueueFull
	}
	m := message{Receiver: receiver, Boot: h.Boot, Seq: h.Seq, From: h.From.UnixMilli(), To: h.To.UnixMilli(),
		Lost: h.Lost, Packets: make([]packet, 0, len(h.Packets))}
	for _, r := range h.Packets {
		m.Packets = append(m.Packets, packet{Idx: r.Index, At: r.At, Hash: r.Hash, Route: r.Route, Kind: r.Kind,
			Hops: r.Hops, HashSize: r.HashSize, Path: r.Path, SNR: r.SNR, RSSI: r.RSSI, Scoped: r.Scoped, Channel: r.Channel})
	}
	f.queue = append(f.queue, m)
	f.taken++
	return nil
}

// Queued is how many messages wait for the Grid.
func (f *Forwarder) Queued() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.queue)
}

// Run posts the queue to the Grid until ctx ends, then tries once more.
func (f *Forwarder) Run(ctx context.Context) {
	ctx = logging.EnsureLogger(ctx)
	logging.Infow(ctx, "Relay heard-packet forwarder started", "interval", f.cfg.Interval,
		"queueSize", f.cfg.QueueSize, "excludedGateways", len(f.cfg.ExcludeGateways))
	wait := f.cfg.Interval
	failures := 0
	for {
		select {
		case <-ctx.Done():
			flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushTimeout)
			f.step(flush)
			cancel()
			logging.Infow(ctx, "Relay heard-packet forwarder stopped", "leftQueued", f.Queued())
			return
		case <-time.After(wait):
		}
		retryAfter, ok := f.step(ctx)
		switch {
		case ok:
			failures, wait = 0, f.cfg.Interval
		default:
			failures++
			wait = min(f.cfg.Interval<<min(failures, 8), maxBackoff)
		}
		if retryAfter > wait {
			wait = min(retryAfter, maxBackoff)
		}
	}
}

// step refreshes the exclusions and posts one report. ok is false when the
// Grid could not be reached or would not take it yet.
func (f *Forwarder) step(ctx context.Context) (retryAfter time.Duration, ok bool) {
	ctx = logging.EnsureLogger(ctx)
	if err := f.refresh(); err != nil {
		// The last sets stand: an excluded gateway's name is config and
		// never goes stale; only a radio pinned since could be missed, and
		// the next refresh drops it from the queue.
		logging.Warnw(ctx, "Relay heard packets: could not list gateways", "error", err)
	}
	batch := f.batch()
	f.logCounts(ctx, len(batch))
	if len(batch) == 0 {
		return 0, true
	}
	outcome, retryAfter := f.post(ctx, batch)
	if outcome == keep {
		return retryAfter, false
	}
	// Taken, or refused for good: either way these leave the queue. Only
	// this goroutine removes, and Heard only appends, so the batch is still
	// the queue's head unless refresh dropped an excluded radio's, which
	// can only have happened before batch() above.
	f.mu.Lock()
	n := copy(f.queue, f.queue[len(batch):])
	clear(f.queue[n:])
	f.queue = f.queue[:n]
	f.mu.Unlock()
	return retryAfter, true
}

// batch is the queue's head, as much as one report holds. The messages stay
// queued until the Grid has them.
func (f *Forwarder) batch() []message {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, packets := 0, 0
	for n < len(f.queue) && n < f.cfg.MaxMessages {
		packets += len(f.queue[n].Packets)
		if n > 0 && packets > f.cfg.MaxPackets {
			break
		}
		n++
	}
	return append([]message(nil), f.queue[:n]...)
}

func (f *Forwarder) logCounts(ctx context.Context, sending int) {
	f.mu.Lock()
	taken, dropped, refused, queued := f.taken, f.dropped, f.refused, len(f.queue)
	f.taken, f.dropped, f.refused = 0, 0, 0
	f.mu.Unlock()
	if taken+dropped+refused+sending == 0 {
		return
	}
	logging.Debugw(ctx, "Relay heard packets", "taken", taken, "droppedExcluded", dropped,
		"refused", refused, "queued", queued, "sending", sending)
	if refused > 0 {
		logging.Warnw(ctx, "Relay heard packets: messages left with their bridges", "refused", refused, "queued", queued)
	}
}

type outcome int

const (
	done    outcome = iota // the Grid has them
	discard                // the Grid will never take this report
	keep                   // try again
)

// post sends one report. The body is never logged: the Grid's answer is,
// cut short, since it names positions and reasons and no record.
func (f *Forwarder) post(ctx context.Context, batch []message) (outcome, time.Duration) {
	records := 0
	for _, m := range batch {
		records += len(m.Packets)
	}
	body, err := json.Marshal(report{SchemaVersion: schemaVersion,
		GeneratedAt: f.cfg.Now().UTC().Format(time.RFC3339), Messages: batch})
	if err != nil {
		logging.Errorw(ctx, "Relay heard packets: encoding a report failed; dropped", "messages", len(batch), "error", err)
		return discard, 0
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.cfg.GridURL+"/api/v1/ingest/"+Stream, bytes.NewReader(body))
	if err != nil {
		logging.Errorw(ctx, "Relay heard packets: building the ingest request failed", "error", err)
		return keep, 0
	}
	req.Header.Set("Authorization", "Bearer "+f.cfg.IngestToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.cfg.HTTPClient.Do(req)
	if err != nil {
		logging.Warnw(ctx, "Relay heard packets: the Grid could not be reached; kept", "messages", len(batch), "error", err)
		return keep, 0
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	retryAfter := time.Duration(0)
	if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
		retryAfter = time.Duration(s) * time.Second
	}
	switch {
	case resp.StatusCode == http.StatusAccepted:
		var ack struct {
			Accepted int      `json:"accepted"`
			Warnings []string `json:"warnings"`
		}
		_ = json.Unmarshal(out, &ack)
		if len(ack.Warnings) > 0 {
			logging.Warnw(ctx, "Relay heard packets: report accepted with warnings", "messages", len(batch),
				"records", records, "accepted", ack.Accepted, "warnings", ack.Warnings)
		} else {
			logging.Debugw(ctx, "Relay heard packets: report accepted", "messages", len(batch), "records", records)
		}
		return done, 0
	case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusRequestEntityTooLarge ||
		resp.StatusCode == http.StatusUnprocessableEntity:
		// The report itself is refused, and would be every time: keeping
		// it would hold everything behind it for ever.
		logging.Errorw(ctx, "Relay heard packets: the Grid refused a report for good; dropped", "status", resp.StatusCode,
			"messages", len(batch), "records", records, "body", string(out))
		return discard, 0
	default:
		// 429, 401/403/404 (a deploy fixes those), 5xx: the report is fine.
		logging.Warnw(ctx, "Relay heard packets: the Grid did not take the report; kept", "status", resp.StatusCode,
			"messages", len(batch), "retryAfter", retryAfter.String(), "body", string(out))
		return keep, retryAfter
	}
}
