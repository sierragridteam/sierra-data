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
//   - The channel is on a host's radio only for the moment of its own
//     send. Under the one lease the relay finds the channel or writes it
//     to an empty slot, sends, and writes that slot back to empty if and
//     only if it wrote it. A host that already has the channel (the same
//     key) is used and left alone, and so receives the other gateways'
//     checks as channel messages: its own choice. A node with no empty
//     slot is skipped. A host's channels are never overwritten. Left on, a
//     radio would decrypt every other gateway's check into its host's
//     16-message offline queue and tell the host's app about each.
//   - A removal that could not be made is owed (Remover): recorded in the
//     relay's store BEFORE the channel is written, logged, tried again
//     every minute before anything else, and never cancelled by turning
//     checks off or excluding the gateway. The radio sends nothing more
//     until it is paid. That is two writes to the node's flash per check.
//   - Each radio has its own minute of the cycle, from its key alone: who
//     else is paired never moves it. Two radios whose keys give the same
//     minute take turns, one cycle each; nothing is shifted. Whatever the
//     schedule says, a radio is never asked twice within half a period.
//   - A send whose answer never came (a timeout, a lease that ended after
//     the command went out) MAY have been transmitted. It is not reported:
//     if it did not go out, every listening receiver would be given a miss
//     that never happened, while a check left out costs one sample and
//     biases nothing. It is logged as "may have been sent" with its id and
//     hash, and counts as a send for the half-period rule.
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
	"slices"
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
	// offset is a whole number of these, and two radios on the same one
	// take turns.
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
	RemoveChannel(ctx context.Context, req meshrelay.ChannelRemoveRequest) (meshrelay.ChannelRemoval, error)
}

// Config configures a Scheduler.
type Config struct {
	// Channel is the hashtag channel, "#" included. Empty: DefaultChannel.
	Channel string
	// KeepChannel leaves the check channel on a node once written
	// (resident) instead of taking it off after every send (transient).
	// See the package comment for what each costs a host.
	KeepChannel bool
	// Retry names gateways whose radio is given another go after its host
	// deleted a kept channel (the saved "declined" mark is removed, once,
	// when the process starts).
	Retry []string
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
	gateways Store
	retried  bool // clearRetries has run
	// excludedRadio is the radios excluded as of the last gateway list.
	excludedRadio map[string]bool
	// rem holds the durable state (removals owed, slots, last sends) and
	// pays the removals before each round of sends.
	rem *Remover

	// started is when Run began; seen is when each radio was first in the
	// list. A send due before its radio was seen is never made, so a
	// restart repeats nothing.
	started time.Time
	seen    map[string]time.Time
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
		return fmt.Errorf("perDay %d must be between 1 and %d (unset or 0 means the default, %d)", c.PerDay, MaxPerDay, DefaultPerDay)
	}
	if c.QuietStart < 0 || c.QuietStart >= 24*60 || c.QuietEnd < 0 || c.QuietEnd >= 24*60 {
		return errors.New("quiet hours must be times of day")
	}
	return nil
}

// New builds a Scheduler. cfg must pass Validate.
func New(cfg Config, relay Sender, gateways Store) *Scheduler {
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
	s := &Scheduler{cfg: cfg, relay: relay, gateways: gateways, rem: NewRemover(relay, gateways, cfg.Now),
		done: map[string]time.Time{}, seen: map[string]time.Time{}, warned: map[string]bool{}}
	// A channel kept on purpose stays while keepChannel is on, the channel
	// is the one in use and the radio is not excluded. Anything else is a
	// removal to make.
	s.rem.keeps = func(o Owed) bool {
		return s.cfg.KeepChannel && o.Kept && o.Confirmed && o.Channel == s.cfg.Channel && !s.excludedRadio[o.Radio]
	}
	return s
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
	// Removals owed come before anything else, for every radio, whatever
	// the exclusions say (an excluded gateway's kept channel is one).
	_, s.excludedRadio = relaytelemetry.Excluded(s.cfg.ExcludeGateways, recs)
	s.rem.Step(ctx, recs)
	s.clearRetries(ctx, recs)
	radios := s.radios(recs, now)
	period := s.Period()
	offsets := Offsets(keys(radios), period)
	// The radios present on each place, in order: they take turns.
	sharing := map[time.Duration][]string{}
	for _, radio := range keys(radios) {
		sharing[offsets[radio]] = append(sharing[offsets[radio]], radio)
	}
	for _, radio := range keys(radios) {
		if _, ok := s.seen[radio]; !ok {
			s.seen[radio] = now
		}
		due := lastDue(now, offsets[radio], period)
		// A send due before the radio was first seen is never made: not
		// after a restart, and not for a radio paired a few seconds after
		// its minute (it may share that minute with one that just sent).
		if !due.After(s.seen[radio]) || !due.After(s.done[radio]) {
			continue
		}
		s.done[radio] = due
		shared := sharing[offsets[radio]]
		switch {
		case now.Sub(due) > sendGrace:
			logging.Infow(ctx, "Relay radio checks: a send was missed and is not made up", "radio", short(radio), "late", now.Sub(due).String())
		case s.quiet(due):
		case shared[turn(due, period, len(shared))] != radio:
			logging.Infow(ctx, "Relay radio checks: two radios' keys give the same minute; they take turns, and this cycle is the other's",
				"radio", short(radio), "sharedWith", len(shared)-1)
		case !s.rem.loaded:
			// Logged by the Remover: without the saved state nothing is sent.
		case now.Sub(s.rem.st.Last[radio]) < period/2:
			logging.Warnw(ctx, "Relay radio checks: this radio was asked to send less than half a period ago; skipped",
				"radio", short(radio), "last", s.rem.st.Last[radio].UTC().Format(time.RFC3339))
		case !s.rem.st.Declined[radio].IsZero():
			// Said when it was found, and at each start (clearRetries).
		case s.rem.blocks(radio):
			logging.Infow(ctx, "Relay radio checks: the check channel is still to be taken off this radio; it sends nothing until then",
				"radio", short(radio))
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

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Offset is a radio's place in the cycle: a whole number of Spacings into
// the period, from its key alone. It is the same from run to run and does
// not depend on which other radios are paired, so a gateway that is paired,
// removed or excluded never moves another radio's send within a cycle (a
// place that moved could put a radio's send time behind it and again ahead
// of it, and the radio would send twice).
func Offset(radio string, period time.Duration) time.Duration {
	slots := int(period / Spacing)
	if slots < 1 {
		slots = 1
	}
	sum := sha256.Sum256([]byte("sierra radio check offset:" + radio))
	return time.Duration(binary.BigEndian.Uint64(sum[:8])%uint64(slots)) * Spacing
}

// Offsets is Offset for each radio. Two radios can have the same place
// (with 10 radios at 4 a day, about one deployment in four has such a
// pair); they then take turns (turn) and each sends half as often. Nothing
// is shifted to make room.
func Offsets(radios []string, period time.Duration) map[string]time.Duration {
	out := make(map[string]time.Duration, len(radios))
	for _, r := range radios {
		out[r] = Offset(r, period)
	}
	return out
}

// turn is whose turn a shared place is at the send time due, among n
// radios in key order: the send's number within its UTC day plus the day's
// number, so the turn moves on with each send AND from one day to the
// next. Counting sends alone, two radios at 4 a day would each have the
// same hours every day, and quiet hours covering one radio's hours would
// silence it for good. The answer is the same for every radio and across
// restarts.
func turn(due time.Time, period time.Duration, n int) int {
	if n <= 1 {
		return 0
	}
	u := due.UTC()
	start := u.Truncate(24 * time.Hour)
	day := start.Unix() / 86400
	inDay := int64(u.Sub(start) / period)
	return int((day + inDay) % int64(n))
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

// errDeclined stops a channel write to a radio whose host deleted the
// channel that was left on it.
var errDeclined = errors.New("relaychecks: the host deleted the check channel; not written again")

// trust is for how long after the channel was seen in place a removal still
// clears it: until the next send would have seen it again, and a little.
func (s *Scheduler) trust() time.Duration { return s.Period() + 2*sendGrace }

// clearRetries removes, once a process, the declined mark of the radios
// whose gateway the operator named in checks.retry, and says which radios
// stay declined.
func (s *Scheduler) clearRetries(ctx context.Context, recs []*meshrelay.GatewayRecord) {
	if s.retried || !s.rem.loaded {
		return
	}
	s.retried = true
	for _, g := range recs {
		if _, ok := s.rem.st.Declined[g.PinnedPubkey]; ok && slices.Contains(s.cfg.Retry, g.Name) {
			delete(s.rem.st.Declined, g.PinnedPubkey)
			s.rem.dirty = true
			logging.Infow(ctx, "Relay radio checks: the declined mark of a radio is removed (checks.retry); the check channel may be "+
				"written to it again. Take the gateway out of checks.retry now, or the next restart tries once more",
				"radio", short(g.PinnedPubkey), "gateway", g.Name)
		}
	}
	for _, radio := range keys(s.rem.st.Declined) {
		logging.Warnw(ctx, "Relay radio checks: this radio's host deleted the check channel that was left on it; it sends no checks "+
			"(meshRelay.telemetry.checks.retry lifts this)", "radio", short(radio), "since", s.rem.st.Declined[radio].UTC().Format(time.RFC3339))
	}
	s.rem.flush(ctx)
}

// send has one radio send one check, through the first of its gateways
// that is there. Whatever happens, this send is not tried again.
func (s *Scheduler) send(ctx context.Context, radio string, gateways []string) {
	id := s.cfg.NewID()
	now := s.cfg.Now()
	for _, gw := range gateways {
		recorded := false
		req := meshrelay.ChannelCheckRequest{Gateway: gw, Client: ClientName, Priority: meshrelay.PriorityBackground,
			Channel: s.cfg.Channel, Text: meshcheck.Text(id), Now: s.cfg.Now, KeepChannel: s.cfg.KeepChannel,
			// Before the channel is written to a radio that doesn't have
			// it, the removal that will be owed is on disk. If it can't be
			// saved, nothing is written.
			WillAdd: func(slot int) error {
				// A channel we left on purpose, confirmed, and no longer on
				// the radio: its host deleted it. That is a no. Nothing is
				// written, now or later.
				if i := s.rem.find(radio, s.cfg.Channel); i >= 0 && s.rem.st.Owed[i].Kept && s.rem.st.Owed[i].Confirmed {
					s.rem.drop(radio, s.cfg.Channel)
					s.rem.st.Declined[radio] = now
					return errDeclined
				}
				if err := s.rem.record(Owed{Radio: radio, Gateway: gw, Channel: s.cfg.Channel, Slot: slot, Since: now}); err != nil {
					return err
				}
				recorded = true
				return nil
			},
			// The node answered the write: saved before the send.
			DidAdd: func(slot int) error {
				return s.rem.confirm(radio, s.cfg.Channel, slot, now, s.trust())
			}}
		if slot, ok := s.rem.st.Slots[radio]; ok {
			req.SlotHint = &slot
		}
		sctx, cancel := context.WithTimeout(ctx, sendTimeout)
		res, err := s.relay.SendChannelCheck(sctx, req)
		cancel()

		// The channel first, whatever became of the send. node is the
		// radio that answered: the one this gateway pins, unless the relay
		// let through a node it should not have.
		node := res.Pubkey
		if node == "" {
			node = radio
		}
		switch i := s.rem.find(radio, s.cfg.Channel); {
		case res.ChannelLeft:
			// Still on the node, or may be. The debt WillAdd saved is
			// brought up to date IN PLACE (never dropped and re-added: a
			// failed save in between lost it): on which node, whether the
			// write was answered, whether it was kept on purpose.
			o := Owed{Radio: node, Gateway: gw, Channel: s.cfg.Channel, Slot: res.Slot, Since: now,
				Confirmed: res.ChannelAdded, Kept: res.ChannelKept}
			if o.Confirmed {
				o.Verified, o.TrustUntil = now, now.Add(s.trust())
			}
			if i >= 0 {
				s.rem.st.Owed[i] = o
			} else {
				s.rem.st.Owed = append(s.rem.st.Owed, o)
			}
			s.rem.dirty = true
			if res.ChannelKept {
				logging.Infow(ctx, "Relay radio checks: wrote the check channel to a radio's empty slot and left it there (keepChannel); "+
					"it is taken off when checks stop for this radio", "radio", short(node), "gateway", gw, "slot", res.Slot, "channel", s.cfg.Channel)
			} else {
				logging.Warnw(ctx, "Relay radio checks: the check channel was written to a radio and could not be taken off again; "+
					"a removal is owed and is tried before anything else", "radio", short(node), "gateway", gw, "slot", res.Slot,
					"channel", s.cfg.Channel, "writeAnswered", res.ChannelAdded)
			}
		case recorded && i >= 0:
			// The node answered the clear, or refused the write: the slot
			// does not hold our channel.
			s.rem.drop(radio, s.cfg.Channel)
		case i >= 0 && err == nil && res.SlotKnown && !res.ChannelAdded && s.rem.st.Owed[i].Kept && s.rem.st.Owed[i].Confirmed:
			// A kept channel and a send that found the channel on the node.
			if res.Slot == s.rem.st.Owed[i].Slot {
				// Seen in place: good for another period.
				s.rem.st.Owed[i].Verified, s.rem.st.Owed[i].TrustUntil = now, now.Add(s.trust())
				s.rem.dirty = true
			} else {
				// Not in our slot (it is looked at first) and in another:
				// that one is the host's own. Nothing of ours is there.
				logging.Infow(ctx, "Relay radio checks: the channel we left is gone from its slot and the host has the channel in another; nothing owed",
					"radio", short(radio), "gateway", gw, "ourSlot", s.rem.st.Owed[i].Slot, "theirSlot", res.Slot)
				s.rem.drop(radio, s.cfg.Channel)
			}
		}
		if node != radio {
			logging.Warnw(ctx, "Relay radio checks: the gateway's node is not the radio it pins; nothing reported", "radio", short(radio), "gateway", gw)
			s.saveState(ctx)
			return
		}
		if res.SlotKnown {
			s.rem.st.Slots[radio] = res.Slot
		}
		if res.ChannelAdded && !res.ChannelLeft {
			logging.Infow(ctx, "Relay radio checks: wrote the check channel to a radio's empty slot for one send and took it off again",
				"radio", short(radio), "gateway", gw, "slot", res.Slot, "channel", s.cfg.Channel)
		}
		if err == nil || res.MaybeSent {
			s.rem.st.Last[radio] = now
		}
		s.saveState(ctx)

		var unavailable *meshrelay.UnavailableError
		switch {
		case err == nil:
		case errors.Is(err, errDeclined):
			logging.Warnw(ctx, "Relay radio checks: the check channel we left on this radio (keepChannel) is no longer on it: its host "+
				"deleted it. Taken as a no: the radio sends no checks and no channel is written to it again. To try again, name its "+
				"gateway in meshRelay.telemetry.checks.retry and restart", "radio", short(radio), "gateway", gw, "channel", s.cfg.Channel)
			return
		case res.MaybeSent:
			// The command went to the node and no answer came. Not
			// reported (see the package comment); said, with what to look
			// for in the heard records.
			logging.Warnw(ctx, "Relay radio checks: a check may have been sent (the node's answer never came); not reported",
				"radio", short(radio), "gateway", gw, "check", id, "hash", res.MaybeHash, "at", res.MaybeSentAt.UTC().Format(time.RFC3339), "error", err)
			return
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
			logging.Infow(ctx, "Relay radio checks: the gateway was taken before the send; nothing was sent", "radio", short(radio))
			return
		default:
			logging.Warnw(ctx, "Relay radio checks: a send failed before anything was sent; not reported", "radio", short(radio), "error", err)
			return
		}
		if res.Hash == "" || res.Pubkey != radio {
			logging.Warnw(ctx, "Relay radio checks: a send returned no usable result; not reported", "radio", short(radio))
			return
		}
		delete(s.warned, radio)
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

func (s *Scheduler) saveState(ctx context.Context) {
	s.rem.dirty = true
	s.rem.flush(ctx)
}

// Owed returns the removals owed.
func (s *Scheduler) Owed() []Owed { return s.rem.Owed() }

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
