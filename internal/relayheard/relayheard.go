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
// means a Grid outage fills the bridges' buffers, not this process.
//
// What is acknowledged, and what can still be lost:
//
//   - Heard takes a message only while Run is running. Before Run, once Run
//     has begun to stop, and after it has returned (or panicked), Heard
//     returns an error and the message stays with its bridge.
//   - A message the Grid could never take (meshheard's limits) is
//     acknowledged and dropped at the door, counted; so is an excluded
//     host's. Neither is queued.
//   - A queued message leaves the queue when the Grid has it. A report the
//     Grid refuses as wrong (400, 413, 422) is halved and sent again until
//     the one message it objects to is alone, and only that one is dropped.
//   - While the gateway list cannot be read nothing is posted: nobody can
//     say who is excluded. The queue fills and Heard refuses.
//   - The queue is memory. When Run stops it posts what is queued, batch
//     after batch, for up to flushTimeout. Whatever is still queued when
//     the process ends is lost: the bridges were told the relay had it.
//     That is everything queued on a crash or a kill, and on a clean stop
//     whatever the Grid did not take in those seconds.
package relayheard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-data/internal/relaytelemetry"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// Stream is the Grid ingest stream the forwarder posts to.
const Stream = meshheard.Stream

// Defaults. The Grid's limits on a report are meshheard's; a report is
// kept a little under them.
const (
	DefaultInterval    = meshheard.PostInterval
	DefaultQueueSize   = 2000
	DefaultMaxMessages = meshheard.MaxMessages * 9 / 10
	DefaultMaxPackets  = meshheard.MaxPackets * 5 / 6
	// DefaultRefreshTimeout bounds one read of the gateway list.
	DefaultRefreshTimeout = 5 * time.Second
	maxBackoff            = 10 * time.Minute
	// flushTimeout is how long Run keeps posting after it is told to stop.
	// The relay waits 10 s for its workers (control.workerStopTimeout).
	flushTimeout = 8 * time.Second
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
	// Interval is the time between reports, and between reads of the
	// gateway list.
	Interval time.Duration
	// QueueSize is how many bridge messages wait for the Grid at most.
	QueueSize int
	// MaxMessages and MaxPackets bound one report.
	MaxMessages, MaxPackets int
	// RefreshTimeout bounds one read of the gateway list.
	RefreshTimeout time.Duration
	HTTPClient     *http.Client
	Now            func() time.Time
}

// Forwarder queues heard messages and posts them to the Grid.
type Forwarder struct {
	cfg Config
	gws Gateways

	mu    sync.Mutex
	queue []message
	// accepting is true from Run's start until it begins to stop. Outside
	// that Heard takes nothing: nobody would post it.
	accepting bool
	// excludedGateways is fixed; excludedRadios comes from the gateway
	// list. loaded is false until that list was read once: until then
	// nothing is taken. current says the LAST read succeeded: while it did
	// not, nothing is posted (a radio excluded since could be in the queue).
	excludedGateways map[string]bool
	excludedRadios   map[string]bool
	loaded, current  bool
	// refreshing is a read of the gateway list that has not answered yet.
	refreshing chan error
	// limit is how many messages the next report may hold: MaxMessages,
	// halved while the Grid refuses a report and doubled as it takes them.
	limit int
	// Counters since the last log line.
	taken, excluded, unusable, refused, rejected int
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

// ErrNotRunning is returned by Heard while Run is not running: before it
// starts, once it has begun to stop, and after it has returned.
var ErrNotRunning = errors.New("relayheard: the forwarder is not running")

// New builds a Forwarder. It reads the gateway list once; if that fails,
// Heard refuses messages until a later read succeeds. Nothing is taken
// until Run is running.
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
	if cfg.RefreshTimeout <= 0 {
		cfg.RefreshTimeout = DefaultRefreshTimeout
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.GridURL = strings.TrimRight(cfg.GridURL, "/")
	f := &Forwarder{cfg: cfg, gws: gws, limit: cfg.MaxMessages}
	f.excludedGateways, _ = relaytelemetry.Excluded(cfg.ExcludeGateways, nil)
	_ = f.refresh(cfg.RefreshTimeout)
	return f
}

var errRefreshPending = errors.New("the gateway list has not answered")

// refresh reads the gateway list, waiting at most d, and recomputes the
// excluded radios. The read has no context of its own (the relay's store
// interface takes none), so it runs on a goroutine: one that has not
// answered is waited for again by the next call, and no second one is
// started beside it. Any failure leaves the forwarder not current, which
// stops posting until a read succeeds.
func (f *Forwarder) refresh(d time.Duration) error {
	f.mu.Lock()
	ch := f.refreshing
	if ch == nil {
		ch = make(chan error, 1)
		f.refreshing = ch
		go func() {
			// Nothing else would recover a panic on this goroutine, and a
			// bug in a store read must not take the relay down.
			defer func() {
				if r := recover(); r != nil {
					ch <- fmt.Errorf("listing gateways panicked: %v", r)
				}
			}()
			recs, err := f.gws.Gateways()
			if err == nil {
				f.apply(recs)
			}
			ch <- err
		}()
	}
	f.mu.Unlock()

	timer := time.NewTimer(d)
	defer timer.Stop()
	var err error
	select {
	case err = <-ch:
		f.mu.Lock()
		f.refreshing = nil
		f.mu.Unlock()
	case <-timer.C:
		err = errRefreshPending
	}
	if err != nil {
		f.mu.Lock()
		f.current = false
		f.mu.Unlock()
	}
	return err
}

// apply takes a gateway list that was just read.
func (f *Forwarder) apply(recs []*meshrelay.GatewayRecord) {
	_, radios := relaytelemetry.Excluded(f.cfg.ExcludeGateways, recs)
	lower := make(map[string]bool, len(radios))
	for k := range radios {
		lower[strings.ToLower(k)] = true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.excludedRadios, f.loaded, f.current = lower, true, true
	// Whatever was queued before a radio became excluded goes too.
	kept := f.queue[:0]
	for _, m := range f.queue {
		if lower[m.Receiver] {
			f.excluded++
			continue
		}
		kept = append(kept, m)
	}
	clear(f.queue[len(kept):])
	f.queue = kept
}

// usable reports whether the Grid's stream could take the message at all.
// One it could not would be refused with its whole report, every time, so
// it must not reach the queue.
func usable(receiver string, h meshrelay.Heard) bool {
	return meshheard.ValidReceiver(receiver) && meshheard.ValidBoot(h.Boot) &&
		h.Seq >= 1 && h.Seq <= meshheard.MaxSeq &&
		len(h.Packets) <= meshheard.MaxPacketsPerMessage &&
		h.From.UnixMilli() > 0 && !h.To.Before(h.From) && h.To.Sub(h.From) <= meshheard.MaxStretch
}

// Heard takes one bridge message (relay.Listener). nil means it is ours
// for good and the relay acknowledges it: queued, or dropped because its
// host is excluded or the Grid could never take it. An error leaves it
// with the bridge.
func (f *Forwarder) Heard(h meshrelay.Heard) error {
	receiver := strings.ToLower(h.Pubkey)
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.accepting {
		f.refused++
		return ErrNotRunning
	}
	if !f.loaded {
		f.refused++
		return ErrNotReady
	}
	if f.excludedGateways[h.Gateway] || f.excludedRadios[receiver] {
		f.excluded++
		return nil
	}
	if !usable(receiver, h) {
		// Sent again it would be no more usable (the relay's own rule for
		// a message it cannot use).
		f.unusable++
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

func (f *Forwarder) setAccepting(v bool) {
	f.mu.Lock()
	f.accepting = v
	f.mu.Unlock()
}

// Run posts the queue to the Grid until ctx ends, then keeps posting what
// is left for up to flushTimeout. Heard takes messages only between Run's
// start and the moment ctx ends, however Run leaves (a panic included).
func (f *Forwarder) Run(ctx context.Context) {
	ctx = logging.EnsureLogger(ctx)
	defer f.setAccepting(false)
	f.setAccepting(true)
	logging.Infow(ctx, "Relay heard-packet forwarder started", "interval", f.cfg.Interval,
		"queueSize", f.cfg.QueueSize, "excludedGateways", len(f.cfg.ExcludeGateways))
	wait := f.cfg.Interval
	failures := 0
	for {
		select {
		case <-ctx.Done():
			f.setAccepting(false)
			f.flush(ctx)
			logging.Infow(ctx, "Relay heard-packet forwarder stopped", "leftQueued", f.Queued())
			return
		case <-time.After(wait):
		}
		retryAfter, ok := f.step(ctx, f.cfg.RefreshTimeout)
		switch {
		case ok:
			failures, wait = 0, f.cfg.Interval
		default:
			failures++
			wait = min(f.cfg.Interval<<min(failures, 8), maxBackoff)
		}
		if retryAfter > 0 {
			// The Grid said when: sooner than the backoff, or later.
			wait = min(retryAfter, maxBackoff)
		}
	}
}

// flush posts what is queued, batch after batch, until the queue is empty,
// the Grid stops taking reports, or flushTimeout has passed. The read of
// the gateway list comes out of the same time: if it has not answered,
// nothing is posted.
func (f *Forwarder) flush(parent context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), flushTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	refresh := min(f.cfg.RefreshTimeout, flushTimeout/2)
	for f.Queued() > 0 {
		retryAfter, ok := f.step(ctx, refresh)
		if ok {
			continue
		}
		// Not taken. Worth another try only if the Grid said when and
		// that is still inside the time we have (its rate limit).
		if retryAfter <= 0 || time.Until(deadline) <= retryAfter {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryAfter):
		}
	}
}

// step reads the gateway list and posts one report. ok is false when
// nothing could be posted: the gateway list could not be read, or the Grid
// could not be reached or would not take the report yet.
func (f *Forwarder) step(ctx context.Context, refreshTimeout time.Duration) (retryAfter time.Duration, ok bool) {
	ctx = logging.EnsureLogger(ctx)
	if err := f.refresh(refreshTimeout); err != nil {
		// Fail closed. The excluded gateways' names are config, but which
		// radios they pin is in the list: without it a radio excluded
		// since the last read could be in the queue. Nothing leaves until
		// the list is read again; the queue fills and Heard refuses.
		f.logCounts(ctx, 0)
		logging.Warnw(ctx, "Relay heard packets: could not list gateways; nothing is sent until it can",
			"error", err, "queued", f.Queued())
		return 0, false
	}
	for {
		batch := f.batch()
		f.logCounts(ctx, len(batch))
		if len(batch) == 0 {
			return 0, true
		}
		outcome, retryAfter := f.post(ctx, batch)
		switch {
		case outcome == keep:
			return retryAfter, false
		case outcome == discard && len(batch) > 1:
			// The Grid refuses the report as wrong. Something in it is,
			// and the rest was acknowledged to its bridges: send half, and
			// go on halving until the one it objects to is alone. A
			// refusal does not move the Grid's rate limit, so this needs
			// no waiting.
			f.mu.Lock()
			f.limit = len(batch) / 2
			f.mu.Unlock()
			continue
		}
		// Taken, or a single message refused for good: these leave the
		// queue. Only this goroutine removes, Heard only appends, and
		// apply (which may drop an excluded radio's) ran before batch().
		f.mu.Lock()
		n := copy(f.queue, f.queue[len(batch):])
		clear(f.queue[n:])
		f.queue = f.queue[:n]
		f.limit = min(max(f.limit, 1)*2, f.cfg.MaxMessages)
		if outcome == discard {
			f.rejected++
		}
		f.mu.Unlock()
		return 0, true
	}
}

// batch is the queue's head, as much as one report may hold now. The
// messages stay queued until the Grid has them.
func (f *Forwarder) batch() []message {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, packets := 0, 0
	for n < len(f.queue) && n < max(f.limit, 1) {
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
	taken, excluded, unusable, refused, rejected, queued := f.taken, f.excluded, f.unusable, f.refused, f.rejected, len(f.queue)
	f.taken, f.excluded, f.unusable, f.refused, f.rejected = 0, 0, 0, 0, 0
	f.mu.Unlock()
	if taken+excluded+unusable+refused+rejected+sending == 0 {
		return
	}
	logging.Debugw(ctx, "Relay heard packets", "taken", taken, "droppedExcluded", excluded,
		"droppedUnusable", unusable, "refused", refused, "queued", queued, "sending", sending)
	if refused > 0 {
		logging.Warnw(ctx, "Relay heard packets: messages left with their bridges", "refused", refused, "queued", queued)
	}
	if unusable+rejected > 0 {
		logging.Warnw(ctx, "Relay heard packets: messages the Grid cannot take were dropped",
			"atTheDoor", unusable, "refusedByTheGrid", rejected)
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
	body, err := json.Marshal(report{SchemaVersion: meshheard.SchemaVersion,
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
		// The report itself is refused, and would be every time. step
		// halves it and sends again; a report of one message is dropped.
		logging.Errorw(ctx, "Relay heard packets: the Grid refused a report as wrong", "status", resp.StatusCode,
			"messages", len(batch), "records", records, "body", string(out))
		return discard, 0
	default:
		// 429, 401/403/404 (a deploy fixes those), 5xx: the report is fine.
		logging.Warnw(ctx, "Relay heard packets: the Grid did not take the report; kept", "status", resp.StatusCode,
			"messages", len(batch), "retryAfter", retryAfter.String(), "body", string(out))
		return keep, retryAfter
	}
}
