// Package relaychecks has the gateways' radios send a few short test
// messages a day on a hashtag channel, and tells the Grid each one that
// went out (the mesh.check ingest stream). With what the other radios
// record of the packets they receive (mesh.heard), that lets the Grid say
// whether a message sent from one gateway's radio reached another: the
// heard-packet record alone only ever says what arrived.
//
// A check TRANSMITS from a host's radio, which nothing else the relay does
// on its own does to this extent, so it is off unless
// meshRelay.telemetry.checks.enabled is set, and the rules are narrow:
//
//   - Background priority. A gateway that is busy, paused or offline is
//     skipped for that send; a skipped send is gone, never made up later.
//   - An excluded gateway (meshRelay.telemetry.excludeGateways) never
//     sends, through any gateway pinning its radio, and nothing about its
//     radio is reported.
//   - The message is a fixed prefix and a random id. It names no host,
//     gateway or place; the node puts its own advertised name in front, as
//     it does on every channel message.
//   - The channel is added to the node only into a free slot; a node with
//     none is skipped. A host's channels are never overwritten.
//   - Each radio sends at its own minute of the cycle, so two never send in
//     the same minute.
//
// The report to the Grid carries the check id, the sending radio's key,
// the time and the packet's hash. Never the text.
package relaychecks

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-data/internal/meshcheck"
	"github.com/sierragridteam/sierra-data/internal/relaytelemetry"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// ClientName is the lease holder's name in the relay's audit log.
const ClientName = "sierra-checks"

const (
	// DefaultChannel is the hashtag channel checks are sent on.
	DefaultChannel = "#sierra-test"
	// DefaultPerDay is how many checks each radio sends a day.
	DefaultPerDay = 4
	// MaxPerDay bounds the setting: a check is airtime on a shared channel.
	MaxPerDay = 24
	// Spacing is the least time between two radios' sends: each radio's
	// offset is a whole number of these, and no two share one.
	Spacing = 2 * time.Minute
	// sendGrace is how late a send may start. A send that could not start
	// within it (the relay was down, the loop was stuck) is skipped.
	sendGrace = Spacing / 2
	// maxPending bounds the checks waiting to be reported.
	maxPending = meshcheck.MaxChecks
	// pendingMaxAge is how long a check waits to be reported before it is
	// dropped: the Grid refuses one older than its raw record, less a day.
	pendingMaxAge = 5 * 24 * time.Hour
	tick          = 15 * time.Second
	sendTimeout   = 45 * time.Second
	postEvery     = time.Minute
)

// Sender is the part of the relay a check needs (satisfied by
// *meshrelay.Relay).
type Sender interface {
	SendChannelCheck(ctx context.Context, req meshrelay.ChannelCheckRequest) (meshrelay.ChannelCheck, error)
}

// Config configures a Scheduler.
type Config struct {
	// Channel is the hashtag channel, "#" included. Empty: DefaultChannel.
	Channel string
	// PerDay is the checks each radio sends a day. 0: DefaultPerDay.
	PerDay int
	// QuietStart and QuietEnd, minutes after midnight in Location, bound a
	// daily stretch in which nothing is sent (it may cross midnight). Equal:
	// no quiet hours.
	QuietStart, QuietEnd int
	Location             *time.Location
	// ExcludeGateways never send, and neither does any gateway pinning the
	// same radio (relaytelemetry.Excluded).
	ExcludeGateways []string
	// GatewayStaleAfter skips gateways not seen for this long. 0: 7 days.
	GatewayStaleAfter time.Duration
	GridURL           string
	IngestToken       string
	HTTPClient        *http.Client
	Now               func() time.Time
	// NewID returns a new check id; tests fix it.
	NewID func() string
}

// Scheduler sends the checks and reports them.
type Scheduler struct {
	cfg      Config
	relay    Sender
	gateways relaytelemetry.Gateways

	// started is when Run began: a send due before it is never made, so a
	// restart repeats nothing.
	started time.Time
	// done is, per radio, the due time of the last send attempted or
	// skipped.
	done map[string]time.Time
	// warned is the radios already logged as having no free channel slot.
	warned map[string]bool

	mu       sync.Mutex
	pending  []Check
	lastPost time.Time
}

// Check is one check sent, as reported to the Grid.
type Check struct {
	ID      string `json:"id"`
	Sender  string `json:"sender"`
	SentAt  int64  `json:"sent_at"` // unix milliseconds
	Hash    string `json:"hash"`
	Channel string `json:"channel"`
}

type report struct {
	SchemaVersion int     `json:"schema_version"`
	GeneratedAt   string  `json:"generated_at"`
	Checks        []Check `json:"checks"`
}

// Validate reports what is wrong with the settings, or nil.
func (c Config) Validate() error {
	ch := c.Channel
	if ch == "" {
		ch = DefaultChannel
	}
	if !meshcheck.ValidChannel(ch) {
		return fmt.Errorf("channel %q must be a hashtag channel's name (\"#\" and up to %d characters, no spaces)", c.Channel, meshcheck.MaxChannel-1)
	}
	if c.PerDay < 0 || c.PerDay > MaxPerDay {
		return fmt.Errorf("perDay %d must be between 1 and %d", c.PerDay, MaxPerDay)
	}
	if c.QuietStart < 0 || c.QuietStart >= 24*60 || c.QuietEnd < 0 || c.QuietEnd >= 24*60 {
		return errors.New("quiet hours must be times of day")
	}
	return nil
}

// New builds a Scheduler. cfg must pass Validate.
func New(cfg Config, relay Sender, gateways relaytelemetry.Gateways) *Scheduler {
	if cfg.Channel == "" {
		cfg.Channel = DefaultChannel
	}
	if cfg.PerDay <= 0 {
		cfg.PerDay = DefaultPerDay
	}
	if cfg.Location == nil {
		cfg.Location = time.UTC
	}
	if cfg.GatewayStaleAfter <= 0 {
		cfg.GatewayStaleAfter = 7 * 24 * time.Hour
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 15 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewID == nil {
		cfg.NewID = func() string {
			b := make([]byte, meshcheck.IDBytes)
			_, _ = rand.Read(b)
			return hex.EncodeToString(b)
		}
	}
	return &Scheduler{cfg: cfg, relay: relay, gateways: gateways, done: map[string]time.Time{}, warned: map[string]bool{}}
}

// Period is the time between one radio's sends.
func (s *Scheduler) Period() time.Duration { return 24 * time.Hour / time.Duration(s.cfg.PerDay) }

// Run sends and reports until ctx ends, then makes one last attempt to
// report what it holds.
func (s *Scheduler) Run(ctx context.Context) {
	s.started = s.cfg.Now()
	logging.Infow(ctx, "Relay radio checks on", "channel", s.cfg.Channel, "perDay", s.cfg.PerDay)
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			s.Report(last)
			cancel()
			return
		case <-t.C:
			s.Step(ctx)
		}
	}
}

// Step makes the sends that are due and reports what is waiting. Run calls
// it every few seconds; tests call it with their own clock.
func (s *Scheduler) Step(ctx context.Context) {
	now := s.cfg.Now()
	if s.started.IsZero() {
		s.started = now
	}
	recs, err := s.gateways.Gateways()
	if err != nil {
		// Without the list nobody is known not to be excluded: nothing is
		// sent and nothing reported.
		logging.Warnw(ctx, "Relay radio checks: reading the gateway list failed; nothing sent or reported", "error", err)
		return
	}
	radios := s.radios(recs, now)
	offsets := Offsets(keys(radios), s.Period())
	for _, radio := range keys(radios) {
		due := lastDue(now, offsets[radio], s.Period())
		if !due.After(s.started) || !due.After(s.done[radio]) {
			continue
		}
		s.done[radio] = due
		switch {
		case now.Sub(due) > sendGrace:
			logging.Infow(ctx, "Relay radio checks: a send was missed and is not made up", "radio", short(radio), "late", now.Sub(due).String())
		case s.quiet(due):
		default:
			s.send(ctx, radio, radios[radio])
		}
	}
	if now.Sub(s.lastPost) >= postEvery {
		s.report(ctx, recs)
	}
}

// radios groups the gateways that may send by pinned radio, most recently
// seen first: the poller's rule (relaytelemetry), including exclusion by
// radio.
func (s *Scheduler) radios(recs []*meshrelay.GatewayRecord, now time.Time) map[string][]string {
	excluded, excludedRadio := relaytelemetry.Excluded(s.cfg.ExcludeGateways, recs)
	type cand struct {
		name string
		seen time.Time
	}
	groups := map[string][]cand{}
	for _, r := range recs {
		if r.PinnedPubkey == "" || excluded[r.Name] || excludedRadio[r.PinnedPubkey] {
			continue
		}
		seen := r.LastSeen
		if seen.IsZero() {
			seen = r.CreatedAt
		}
		if now.Sub(seen) > s.cfg.GatewayStaleAfter {
			continue
		}
		groups[r.PinnedPubkey] = append(groups[r.PinnedPubkey], cand{r.Name, seen})
	}
	out := make(map[string][]string, len(groups))
	for radio, cs := range groups {
		sort.Slice(cs, func(i, j int) bool {
			if !cs[i].seen.Equal(cs[j].seen) {
				return cs[i].seen.After(cs[j].seen)
			}
			return cs[i].name < cs[j].name
		})
		for _, c := range cs {
			out[radio] = append(out[radio], c.name)
		}
	}
	return out
}

func keys(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Offsets gives each radio its place in the cycle: a whole number of
// Spacings into the period, no two radios on the same one. A radio's place
// comes from its key, so it is the same from run to run; when two keys
// land on one place, the later key (in order) moves to the next free one.
// With more radios than places (period / Spacing), the extra ones share,
// which the settings' bounds rule out below 30 radios at 24 a day.
func Offsets(radios []string, period time.Duration) map[string]time.Duration {
	slots := int(period / Spacing)
	if slots < 1 {
		slots = 1
	}
	sorted := append([]string(nil), radios...)
	sort.Strings(sorted)
	taken := map[int]bool{}
	out := make(map[string]time.Duration, len(sorted))
	for _, r := range sorted {
		sum := sha256.Sum256([]byte("sierra radio check offset:" + r))
		slot := int(binary.BigEndian.Uint64(sum[:8]) % uint64(slots))
		for i := 0; i < slots && taken[slot]; i++ {
			slot = (slot + 1) % slots
		}
		taken[slot] = true
		out[r] = time.Duration(slot) * Spacing
	}
	return out
}

// lastDue is the latest send time at or before now for a radio at offset:
// the cycle counts from midnight UTC.
func lastDue(now time.Time, offset, period time.Duration) time.Time {
	day := now.UTC().Truncate(24 * time.Hour)
	since := now.Sub(day) - offset
	if since < 0 {
		// Before today's first: yesterday's last, one period earlier.
		return day.Add(offset - period)
	}
	return day.Add(offset + since/period*period)
}

// quiet reports whether at falls in the quiet hours.
func (s *Scheduler) quiet(at time.Time) bool {
	if s.cfg.QuietStart == s.cfg.QuietEnd {
		return false
	}
	l := at.In(s.cfg.Location)
	m := l.Hour()*60 + l.Minute()
	if s.cfg.QuietStart < s.cfg.QuietEnd {
		return m >= s.cfg.QuietStart && m < s.cfg.QuietEnd
	}
	return m >= s.cfg.QuietStart || m < s.cfg.QuietEnd
}

// send has one radio send one check, through the first of its gateways
// that is there. Whatever happens, this send is not tried again.
func (s *Scheduler) send(ctx context.Context, radio string, gateways []string) {
	id := s.cfg.NewID()
	for _, gw := range gateways {
		sctx, cancel := context.WithTimeout(ctx, sendTimeout)
		res, err := s.relay.SendChannelCheck(sctx, meshrelay.ChannelCheckRequest{Gateway: gw, Client: ClientName,
			Priority: meshrelay.PriorityBackground, Channel: s.cfg.Channel, Text: meshcheck.Text(id)})
		cancel()
		var unavailable *meshrelay.UnavailableError
		switch {
		case err == nil:
		case errors.As(err, &unavailable):
			// Offline, paused or not this radio's gateway any more: the
			// radio may be on another gateway that pins it.
			logging.Debugw(ctx, "Relay radio checks: gateway not available; skipped", "radio", short(radio), "why", unavailable.Code)
			continue
		case errors.Is(err, meshrelay.ErrBusy):
			logging.Debugw(ctx, "Relay radio checks: gateway in use; skipped", "radio", short(radio))
			return
		case errors.Is(err, meshrelay.ErrNoFreeChannel):
			if !s.warned[radio] {
				s.warned[radio] = true
				logging.Warnw(ctx, "Relay radio checks: the node has no free channel slot for the check channel; it sends no checks "+
					"(its channels are never overwritten)", "radio", short(radio), "channel", s.cfg.Channel)
			}
			return
		case errors.Is(err, meshrelay.ErrLeaseEnded):
			// Someone took the gateway mid-send. Whether the node sent is
			// not known, so nothing is reported.
			logging.Infow(ctx, "Relay radio checks: the gateway was taken during a send; not reported", "radio", short(radio))
			return
		default:
			logging.Warnw(ctx, "Relay radio checks: a send failed; not reported", "radio", short(radio), "error", err)
			return
		}
		if res.Hash == "" || res.Pubkey != radio {
			// Not the radio this gateway pins, or no hash to report it by.
			logging.Warnw(ctx, "Relay radio checks: a send returned no usable result; not reported", "radio", short(radio))
			return
		}
		delete(s.warned, radio)
		if res.ChannelAdded {
			logging.Infow(ctx, "Relay radio checks: added the check channel to a node's free slot", "radio", short(radio), "channel", s.cfg.Channel)
		}
		s.mu.Lock()
		s.pending = append(s.pending, Check{ID: id, Sender: radio, SentAt: res.SentAt.UnixMilli(), Hash: res.Hash, Channel: s.cfg.Channel})
		if over := len(s.pending) - maxPending; over > 0 {
			logging.Warnw(ctx, "Relay radio checks: too many checks waiting to be reported; oldest dropped", "dropped", over)
			s.pending = append([]Check(nil), s.pending[over:]...)
		}
		s.mu.Unlock()
		logging.Infow(ctx, "Relay radio checks: sent", "radio", short(radio), "check", id)
		return
	}
}

// Pending returns the checks waiting to be reported.
func (s *Scheduler) Pending() []Check {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Check(nil), s.pending...)
}

// Report posts what is waiting, reading the gateway list for the
// exclusions first. Nothing is posted when the list cannot be read.
func (s *Scheduler) Report(ctx context.Context) {
	recs, err := s.gateways.Gateways()
	if err != nil {
		logging.Warnw(ctx, "Relay radio checks: reading the gateway list failed; nothing reported", "error", err)
		return
	}
	s.report(ctx, recs)
}

// report posts the waiting checks to the Grid. A check whose radio has
// been excluded since it was sent, or that has waited too long, is dropped
// first. Anything but a 202 keeps the rest for the next try.
func (s *Scheduler) report(ctx context.Context, recs []*meshrelay.GatewayRecord) {
	now := s.cfg.Now()
	s.lastPost = now
	_, excludedRadio := relaytelemetry.Excluded(s.cfg.ExcludeGateways, recs)
	s.mu.Lock()
	keep := s.pending[:0:0]
	for _, c := range s.pending {
		if excludedRadio[c.Sender] || now.Sub(time.UnixMilli(c.SentAt)) > pendingMaxAge {
			continue
		}
		keep = append(keep, c)
	}
	s.pending = keep
	batch := append([]Check(nil), keep...)
	s.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	body, err := json.Marshal(report{SchemaVersion: meshcheck.SchemaVersion, GeneratedAt: now.UTC().Format(time.RFC3339), Checks: batch})
	if err != nil {
		logging.Errorw(ctx, "Relay radio checks: encoding a report failed; kept", "error", err)
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.GridURL+"/api/v1/ingest/"+meshcheck.Stream, bytes.NewReader(body))
	if err != nil {
		logging.Errorw(ctx, "Relay radio checks: building the ingest request failed", "error", err)
		return
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.IngestToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		logging.Warnw(ctx, "Relay radio checks: the Grid could not be reached; kept", "checks", len(batch), "error", err)
		return
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	if resp.StatusCode != http.StatusAccepted {
		logging.Warnw(ctx, "Relay radio checks: the Grid did not take the report; kept", "checks", len(batch),
			"status", resp.StatusCode, "answer", string(out))
		return
	}
	var ack struct {
		Warnings []string `json:"warnings"`
	}
	_ = json.Unmarshal(out, &ack)
	if len(ack.Warnings) > 0 {
		logging.Warnw(ctx, "Relay radio checks: report accepted with warnings", "checks", len(batch), "warnings", ack.Warnings)
	}
	// The Grid is idempotent on the check id, so what it answered 202 for
	// is settled; checks sent since the batch was taken stay.
	sent := make(map[string]bool, len(batch))
	for _, c := range batch {
		sent[c.ID] = true
	}
	s.mu.Lock()
	rest := s.pending[:0:0]
	for _, c := range s.pending {
		if !sent[c.ID] {
			rest = append(rest, c)
		}
	}
	s.pending = rest
	s.mu.Unlock()
}

// short is a radio's key cut for a log line.
func short(key string) string {
	if len(key) > 8 {
		return key[:8]
	}
	return key
}
