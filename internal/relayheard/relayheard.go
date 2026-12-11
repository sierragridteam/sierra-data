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
//   - A queued message leaves the queue when the Grid has answered for it:
//     a 202 covers every message of the report, stored or skipped with a
//     warning (the Grid never refuses a report because of a message in
//     it). Anything else keeps the whole report: a 400 or 422 means the
//     envelope or the server is wrong (a schema version, a stream not
//     enabled, a proxy), not a message, so nothing is dropped and the
//     forwarder backs off and logs. Only a 413 makes the report smaller:
//     the Grid answers it for a report over one of its count or size
//     limits (which may be set below meshheard's, grid.ingest.maxItems),
//     and the report is halved and sent again. A report of one message
//     answered 413 is kept too when the message is within the shared size
//     rules (ordinary): the refusal is then not about it. Only a lone
//     message over them is dropped, which the check at the door rules
//     out.
//   - While the gateway list cannot be read nothing is posted: nobody can
//     say who is excluded. A report is only posted on a list whose read
//     began in the same step. The queue fills and Heard refuses.
//   - The queue is memory. When Run stops it has StopTimeout, counted from
//     the stop signal, for the gateway read and the posting together. The
//     A step in progress at the signal gives up at once. The Grid's rate
//     limit (meshheard.MinInterval) makes that one report, or two;
//     anything but a 202 or a rate limit ends it. Whatever is still
//     queued when the process ends is lost: the bridges were told the
//     relay had it. That is everything queued on a crash or a kill, and on
//     a clean stop all but the first report or two.
//   - A panic in the loop does not end the forwarder: Run logs it, waits
//     (5 s, doubling to 5 min) and starts again, with the queue as it was.
//     Heard refuses while it waits.
package relayheard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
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
	// DefaultStopTimeout is how long Run has after it is told to stop, for
	// everything. The relay waits 10 s for its workers
	// (control.workerStopTimeout).
	DefaultStopTimeout = 8 * time.Second
	// abandonReadAfter is how many RefreshTimeouts a read of the gateway
	// list may stay unanswered before a second one is started beside it.
	abandonReadAfter = 3
	// A loop that panicked starts again after restartPause, doubling up to
	// maxRestartPause; a run that lasted that long resets it.
	restartPause    = 5 * time.Second
	maxRestartPause = 5 * time.Minute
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
	// StopTimeout is how long Run has after ctx ends: one deadline for the
	// gateway read and the posting together.
	StopTimeout time.Duration
	HTTPClient  *http.Client
	Now         func() time.Time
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
	// nothing is taken from a gateway not excluded by name.
	excludedGateways map[string]bool
	excludedRadios   map[string]bool
	loaded           bool
	// stopAt is when the stop signal came (Run's ctx ended).
	stopAt time.Time
	// pending is a read of the gateway list that did not answer in its
	// step; parked is an older one given up on. See refresh.
	pending, parked *gatewayRead
	// limit is how many messages the next report may hold: MaxMessages,
	// halved while the Grid answers 413 and doubled as it takes them.
	limit int
	// Counters since the last log line.
	taken, excluded, unusable, refused, rejected int
	// keptSaid is when the kept lone-message 413 was last logged: the
	// zero time when the Grid has taken a report since.
	keptSaid time.Time

	// clock and after are time.Now and time.After, and pause the first
	// wait after a panic; tests replace them.
	clock func() time.Time
	after func(time.Duration) <-chan time.Time
	pause time.Duration
}

// gatewayRead is one read of the gateway list, on its own goroutine.
type gatewayRead struct {
	ch      chan gatewayList // buffered: the goroutine never blocks on it
	started time.Time
}

type gatewayList struct {
	recs []*meshrelay.GatewayRecord
	err  error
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
	// Sender is an advert's announced key and Message a public channel's
	// text message (sierra-meshrelay PROTOCOL.md, "Advert senders" and
	// "Public channel messages"): the relay library has checked both, and
	// the Grid checks them again from the proofs below.
	// Optional, and a Grid that does not know them ignores them (its
	// decoder takes unknown fields), so a relay ahead of its Grid loses
	// the two facts and nothing else.
	Sender  string     `json:"sender,omitempty"`
	Message *heardText `json:"message,omitempty"`
	// Advert is the advert's whole payload (base64 in JSON), the proof of
	// Sender: with it the Grid checks the signature and the hash itself
	// (meshproto.VerifyHeardAdvert) and keeps no sender without it. The
	// forwarder passes it through as it is, unread.
	Advert []byte `json:"advert,omitempty"`
}

// heardText is a public channel message as the stream carries it. Never
// logged: the text and the name are what a stranger typed.
type heardText struct {
	Channel string `json:"channel"`
	Sender  string `json:"sender"`
	Text    string `json:"text"`
	SentAt  int64  `json:"sent_at"` // unix seconds, by the sender's clock
	// Plain is the message's decrypted plaintext as it was on the air
	// (base64 in JSON), from which the Grid recomputes the packet's hash
	// with the public channel's key (meshproto.VerifyHeardMessage) and
	// reads the name, the text and the time; it keeps no message without
	// it. Passed through unread, like packet.Advert. Never logged: it
	// holds the name and the text.
	Plain []byte `json:"plain,omitempty"`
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
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = DefaultStopTimeout
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cfg.GridURL = strings.TrimRight(cfg.GridURL, "/")
	f := &Forwarder{cfg: cfg, gws: gws, limit: cfg.MaxMessages, clock: time.Now, after: time.After, pause: restartPause}
	f.excludedGateways, _ = relaytelemetry.Excluded(cfg.ExcludeGateways, nil)
	_ = f.refresh(context.Background(), cfg.RefreshTimeout)
	return f
}

var (
	errRefreshPending = errors.New("the gateway list has not answered")
	errRefreshStopped = errors.New("stopped while the gateway list was being read")
	errRefreshStuck   = errors.New("two reads of the gateway list have not answered; no third is started while both are outstanding")
)

// refresh reads the gateway list, waiting at most d, and recomputes the
// excluded radios. nil means the list in force was read by THIS call: the
// only state in which a report may be posted.
//
// The read has no context of its own (the relay's store interface takes
// none), so it runs on a goroutine, and one that does not answer in d is
// left pending. A pending read's answer is never used: it tells who was
// excluded when it began, which may be several backoffs ago, and a radio
// excluded since would be posted. So the next call fails closed while the
// read is still out, and once it has answered throws the answer away and
// reads again.
//
// A read that never returns must not stop reads for good. After
// abandonReadAfter timeouts it is parked and a fresh one started. Only one
// read is ever parked: if the fresh one hangs too, refresh fails (and step
// logs it) at every step until one of the two returns. A third would only
// be a third goroutine stuck in the same store.
//
// The whole call takes at most d, and ends at once when ctx does (the stop
// signal): a read still out is then left pending, never waited for.
func (f *Forwarder) refresh(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	f.mu.Lock()
	if f.parked != nil {
		select {
		case <-f.parked.ch:
			f.parked = nil
		default:
		}
	}
	if r := f.pending; r != nil {
		answered := false
		select {
		case <-r.ch:
			answered = true
		default:
		}
		switch {
		case answered:
			f.pending = nil // answered a question asked earlier: discarded
		case time.Since(r.started) >= abandonReadAfter*f.cfg.RefreshTimeout:
			if f.parked != nil {
				f.mu.Unlock()
				return errRefreshStuck
			}
			f.parked, f.pending = r, nil
		default:
			// Still out, and not for long: give it what this call has.
			// Its answer is only waited for so that a fresh read can
			// follow; it is not used.
			f.mu.Unlock()
			select {
			case <-r.ch:
			case <-timer.C:
				return errRefreshPending
			case <-ctx.Done():
				return errRefreshStopped
			}
			f.mu.Lock()
			f.pending = nil
		}
	}
	r := &gatewayRead{ch: make(chan gatewayList, 1), started: time.Now()}
	f.mu.Unlock()
	go func() {
		// Nothing else would recover a panic on this goroutine, and a bug
		// in a store read must not take the relay down.
		defer func() {
			if p := recover(); p != nil {
				r.ch <- gatewayList{err: fmt.Errorf("listing gateways panicked: %v", p)}
			}
		}()
		recs, err := f.gws.Gateways()
		r.ch <- gatewayList{recs: recs, err: err}
	}()

	var err error
	select {
	case res := <-r.ch:
		if res.err != nil {
			return res.err
		}
		f.apply(res.recs)
		return nil
	case <-timer.C:
		err = errRefreshPending
	case <-ctx.Done():
		err = errRefreshStopped
	}
	f.mu.Lock()
	f.pending = r
	f.mu.Unlock()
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
	f.excludedRadios, f.loaded = lower, true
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

// usable reports whether the Grid's stream could take the message at all
// (meshheard's rules). One it could not would be skipped there every time,
// and one with too many records would have its whole report refused, so
// neither reaches the queue.
func usable(receiver string, h meshrelay.Heard) bool {
	return meshheard.ValidReceiver(receiver) && meshheard.ValidBoot(h.Boot) &&
		h.Seq >= 1 && h.Seq <= meshheard.MaxSeq &&
		len(h.Packets) <= meshheard.MaxPacketsPerMessage &&
		h.Lost >= 0 && h.Lost <= meshheard.MaxLost &&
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
	// A gateway excluded by name is known from the config alone: dropped
	// even before the gateway list was ever read.
	if f.excludedGateways[h.Gateway] {
		f.excluded++
		return nil
	}
	if !f.loaded {
		f.refused++
		return ErrNotReady
	}
	if f.excludedRadios[receiver] {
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
		p := packet{Idx: r.Index, At: r.At, Hash: r.Hash, Route: r.Route, Kind: r.Kind,
			Hops: r.Hops, HashSize: r.HashSize, Path: r.Path, SNR: r.SNR, RSSI: r.RSSI, Scoped: r.Scoped, Channel: r.Channel}
		// Only on the kind each belongs to, whatever the library handed
		// over: the Grid would drop the fact anyway, and a direct
		// message's record must never carry either.
		// The proofs (Advert, Plain) go through as they came, unread: the
		// Grid checks each against the record's hash and reads the sender,
		// the name and the text from the proof alone. What is sent beside
		// them is a convenience the Grid does not use.
		if r.Kind == meshheard.KindAdvert {
			p.Sender, p.Advert = strings.ToLower(r.Sender), r.Advert
		}
		if msg := r.Message; msg != nil && r.Kind == meshheard.KindChannelText {
			p.Message = &heardText{Channel: msg.Channel, Sender: msg.Sender, Text: msg.Text, SentAt: msg.SentAt.Unix(), Plain: msg.Plain}
		}
		m.Packets = append(m.Packets, p)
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

// Run posts the queue to the Grid until ctx ends, then has StopTimeout to
// post what it can of the rest. Heard takes messages only while the loop
// is running. A panic in the loop is logged and the loop started again
// after a pause, the queue as it was; Run returns only when ctx has ended.
func (f *Forwarder) Run(ctx context.Context) {
	ctx = logging.EnsureLogger(ctx)
	logging.Infow(ctx, "Relay heard-packet forwarder started", "interval", f.cfg.Interval,
		"queueSize", f.cfg.QueueSize, "excludedGateways", len(f.cfg.ExcludeGateways))
	// The stop's deadline counts from the signal itself, not from when the
	// loop gets round to noticing it.
	stopNoted := context.AfterFunc(ctx, func() {
		now := f.clock()
		f.mu.Lock()
		f.stopAt = now
		f.mu.Unlock()
	})
	defer stopNoted()
	pause := f.pause
	for {
		began := time.Now()
		p := f.loop(ctx)
		if p == nil || ctx.Err() != nil {
			// Stopped; or it panicked while stopping, and there is no
			// time for a second try.
			logging.Infow(ctx, "Relay heard-packet forwarder stopped", "leftQueued", f.Queued(), "panicked", p != nil)
			return
		}
		if time.Since(began) >= maxRestartPause {
			pause = f.pause
		}
		logging.Errorw(ctx, "Relay heard-packet forwarder panicked; it starts again after a pause and takes nothing until then",
			"panic", fmt.Sprint(p), "pause", pause.String(), "queued", f.Queued())
		select {
		case <-ctx.Done(): // the loop runs once more, to flush
		case <-f.after(pause):
		}
		pause = min(pause*2, maxRestartPause)
	}
}

// loop is Run's loop. It returns nil when ctx ended and the flush is done,
// or the value it panicked with. Either way Heard takes nothing afterwards.
func (f *Forwarder) loop(ctx context.Context) (panicked any) {
	defer func() {
		f.setAccepting(false)
		if panicked = recover(); panicked != nil {
			logging.Errorw(ctx, "Relay heard-packet forwarder: panic in the loop", "panic", fmt.Sprint(panicked),
				"stack", string(debug.Stack()))
		}
	}()
	f.setAccepting(true)
	wait := f.cfg.Interval
	failures := 0
	for {
		select {
		case <-ctx.Done():
			f.setAccepting(false)
			f.flush(ctx)
			return nil
		case <-f.after(wait):
		}
		res := f.step(ctx, f.cfg.RefreshTimeout)
		if res.ok {
			failures, wait = 0, f.cfg.Interval
		} else {
			failures++
			wait = min(f.cfg.Interval<<min(failures, 8), maxBackoff)
		}
		if res.retryAfter > 0 {
			// The Grid said when: sooner than the backoff, or later.
			wait = min(res.retryAfter, maxBackoff)
		}
	}
}

// flush posts what it can of the queue before the process ends. It has one
// deadline, StopTimeout from the stop SIGNAL, and the read of the gateway
// list, every post and every wait come out of it. A step that was running
// when the signal came gave up at once (its read is left pending, its post
// cancelled), so the flush has all but an instant of that time; a pending
// read is waited for within it, and may leave nothing to post in. A report taken is followed by the
// next; a rate limit (429) is waited out when the wait fits; anything else
// ends the flush with the rest still queued: a Grid that is down or
// refusing will not change its mind in these seconds.
func (f *Forwarder) flush(parent context.Context) {
	f.mu.Lock()
	stopAt := f.stopAt
	f.mu.Unlock()
	if stopAt.IsZero() {
		stopAt = f.clock()
	}
	deadline := stopAt.Add(f.cfg.StopTimeout)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), deadline.Sub(f.clock()))
	defer cancel()
	for f.Queued() > 0 {
		left := deadline.Sub(f.clock())
		if left <= 0 {
			return
		}
		res := f.step(ctx, min(f.cfg.RefreshTimeout, left))
		if res.ok {
			continue
		}
		if !res.limited || res.retryAfter <= 0 || deadline.Sub(f.clock()) <= res.retryAfter {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-f.after(res.retryAfter):
		}
	}
}

// stepResult is what one step did. ok: a report was taken, or there was
// nothing to send. Otherwise nothing left the queue; limited says the Grid
// answered with its rate limit, and retryAfter when it asked to be tried.
type stepResult struct {
	ok         bool
	limited    bool
	retryAfter time.Duration
}

// step reads the gateway list and posts one report.
func (f *Forwarder) step(ctx context.Context, refreshTimeout time.Duration) stepResult {
	ctx = logging.EnsureLogger(ctx)
	if err := f.refresh(ctx, refreshTimeout); err != nil {
		// Fail closed. The excluded gateways' names are config, but which
		// radios they pin is in the list: without a list read now, a radio
		// excluded since the last one could be in the queue. Nothing
		// leaves until a read answers in its own step; the queue fills and
		// Heard refuses.
		f.logCounts(ctx, 0)
		logging.Warnw(ctx, "Relay heard packets: could not list gateways; nothing is sent until it can",
			"error", err, "queued", f.Queued())
		return stepResult{}
	}
	for {
		batch := f.batch()
		f.logCounts(ctx, len(batch))
		if len(batch) == 0 {
			return stepResult{ok: true}
		}
		outcome, retryAfter := f.post(ctx, batch)
		switch {
		case outcome == keep || outcome == limited:
			return stepResult{limited: outcome == limited, retryAfter: retryAfter}
		case outcome == tooLarge && len(batch) == 1 && ordinary(batch[0]):
			// One message, within every shared limit, and still "too
			// large": that is not this message's doing (a proxy, a body
			// limit set below one message). The next would be answered
			// the same, so dropping it would empty the queue one message
			// at a time. Kept, like any refusal no message causes.
			// It repeats every step until someone fixes it: said at the
			// first, then every ten minutes.
			if f.sayKept() {
				logging.Errorw(ctx, "Relay heard packets: a report of one ordinary message was answered 413; kept, nothing is sent until that is fixed",
					"queued", f.Queued())
			}
			return stepResult{}
		case outcome == tooLarge && len(batch) > 1:
			// 413 is the one answer that is about the report's size. Send
			// half. It does not move the Grid's rate limit, so this needs
			// no waiting.
			f.mu.Lock()
			f.limit = len(batch) / 2
			f.mu.Unlock()
			continue
		}
		// Taken, or a single message that is itself over the size bound
		// (which the shared limits rule out): these leave the queue. Only this
		// goroutine removes, Heard only appends, and apply (which may drop
		// an excluded radio's) ran before batch().
		f.mu.Lock()
		n := copy(f.queue, f.queue[len(batch):])
		clear(f.queue[n:])
		f.queue = f.queue[:n]
		f.limit = min(max(f.limit, 1)*2, f.cfg.MaxMessages)
		if outcome == tooLarge {
			f.rejected++
		} else {
			f.keptSaid = time.Time{}
		}
		f.mu.Unlock()
		return stepResult{ok: true}
	}
}

// keptRepeat is how often the kept lone-message 413 is logged while it
// lasts.
const keptRepeat = 10 * time.Minute

// sayKept reports whether the kept lone-message 413 is to be logged now:
// the first time, and again every keptRepeat until a report is taken.
func (f *Forwarder) sayKept() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock()
	if !f.keptSaid.IsZero() && now.Sub(f.keptSaid) < keptRepeat && !now.Before(f.keptSaid) {
		return false
	}
	f.keptSaid = now
	return true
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
			"atTheDoor", unusable, "tooLargeForTheGrid", rejected)
	}
}

// ordinary reports whether a queued message is within the size rules both
// ends share: its records, and its size as post sends it. Heard checks the
// first at the door, so a message that is not ordinary is a defect here;
// it is the only kind a 413 may drop.
func ordinary(m message) bool {
	if len(m.Packets) > meshheard.MaxPacketsPerMessage {
		return false
	}
	b, err := json.Marshal(m)
	return err == nil && len(b) <= meshheard.MaxMessageBytes
}

type outcome int

const (
	done     outcome = iota // the Grid answered for every message
	tooLarge                // 413: the report is too big
	limited                 // 429: the report is fine, the Grid said when
	keep                    // anything else: keep the report, try later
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
		// Cannot happen for these types; kept, like every failure that is
		// not the Grid's answer for the messages.
		logging.Errorw(ctx, "Relay heard packets: encoding a report failed; kept", "messages", len(batch), "error", err)
		return keep, 0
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
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		logging.Errorw(ctx, "Relay heard packets: the Grid found a report too large", "messages", len(batch),
			"records", records, "bytes", len(body), "reason", reason(out))
		return tooLarge, 0
	case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity:
		// Never a message's fault: the Grid skips a bad message and
		// answers 202. This is the envelope (a schema version this relay
		// and the Grid disagree on), a Grid without the stream, or
		// something in between. Dropping would lose messages nothing is
		// wrong with, so the report is kept until a deploy settles it.
		logging.Errorw(ctx, "Relay heard packets: the Grid refused the report itself, not a message in it; kept",
			"status", resp.StatusCode, "messages", len(batch), "records", records, "reason", reason(out))
		return keep, retryAfter
	case resp.StatusCode == http.StatusTooManyRequests:
		logging.Debugw(ctx, "Relay heard packets: rate limited; kept", "messages", len(batch), "retryAfter", retryAfter.String())
		return limited, retryAfter
	default:
		// 401/403/404 (a deploy fixes those), 5xx: the report is fine.
		logging.Warnw(ctx, "Relay heard packets: the Grid did not take the report; kept", "status", resp.StatusCode,
			"messages", len(batch), "retryAfter", retryAfter.String(), "reason", reason(out))
		return keep, retryAfter
	}
}

// reason is the answer's body for a log line, cut short: the Grid's names
// positions and reasons, never a record.
func reason(body []byte) string {
	const most = 400
	if len(body) > most {
		return string(body[:most]) + "..."
	}
	return string(body)
}
