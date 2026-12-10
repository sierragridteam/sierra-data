package relaychecks

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/dpup/prefab/logging"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// StateKey is the key the checks' state is kept under in the relay's
// settings (relay.db): the removals owed, each radio's last slot and last
// send. It is the relay's own poll state, never sent anywhere.
const StateKey = "sierra_checks"

const (
	// removeRetry is how often an owed removal is tried again.
	removeRetry = time.Minute
	// removeTimeout bounds one removal.
	removeTimeout = 20 * time.Second
	// removeWarnEvery is how often an owed removal that cannot be made is
	// said again.
	removeWarnEvery = time.Hour
)

// Store is the part of the relay's store the checks need (satisfied by
// *meshrelay.Store and its other Storage implementations).
type Store interface {
	Gateways() ([]*meshrelay.GatewayRecord, error)
	// Setting returns meshrelay.ErrNotFound when the key is unset.
	Setting(key string) ([]byte, error)
	SetSetting(key string, value []byte) error
}

// Owed is a check channel still on a host's radio, or possibly on it, that
// the relay put there and has not taken off: the send's own removal failed,
// the lease ended first, or the process stopped in between. It is recorded
// BEFORE the channel is written, so there is no moment at which the channel
// is on a radio and nothing says so.
type Owed struct {
	Radio   string    `json:"radio"`   // the node's public key
	Gateway string    `json:"gateway"` // the gateway it was written through
	Channel string    `json:"channel"`
	Slot    int       `json:"slot"`
	Since   time.Time `json:"since"`
}

type savedState struct {
	Owed []Owed `json:"owed,omitempty"`
	// Slots is, per radio, the slot the channel was in at its last send:
	// looked at first next time, instead of a walk over every slot.
	Slots map[string]int `json:"slots,omitempty"`
	// Last is, per radio, when it was last asked to send (and may have).
	Last map[string]time.Time `json:"last,omitempty"`
}

// Remover holds the checks' durable state and pays the removals owed. The
// Scheduler runs one before every round of sends. On its own (Run) it is
// what a relay with checks switched OFF runs, so that a channel left on a
// radio is still taken off at the next lease: turning the setting off, or
// excluding a gateway, cancels the sends, never a removal.
type Remover struct {
	relay Sender
	store Store
	now   func() time.Time

	loaded bool
	st     savedState
	tried  map[string]time.Time // radio -> last removal attempt
	warned map[string]time.Time // radio -> last warning
}

// NewRemover builds a Remover. now may be nil.
func NewRemover(relay Sender, store Store, now func() time.Time) *Remover {
	if now == nil {
		now = time.Now
	}
	return &Remover{relay: relay, store: store, now: now, tried: map[string]time.Time{}, warned: map[string]time.Time{}}
}

// load reads the saved state once. Until it has been read nothing may be
// added to a radio (record fails), since what is owed is not known.
func (r *Remover) load() error {
	if r.loaded {
		return nil
	}
	raw, err := r.store.Setting(StateKey)
	switch {
	case errors.Is(err, meshrelay.ErrNotFound):
	case err != nil:
		return err
	default:
		var st savedState
		if err := json.Unmarshal(raw, &st); err != nil {
			return err
		}
		r.st = st
	}
	if r.st.Slots == nil {
		r.st.Slots = map[string]int{}
	}
	if r.st.Last == nil {
		r.st.Last = map[string]time.Time{}
	}
	r.loaded = true
	return nil
}

func (r *Remover) save() error {
	b, err := json.Marshal(r.st)
	if err != nil {
		return err
	}
	return r.store.SetSetting(StateKey, b)
}

// Owed returns the removals owed.
func (r *Remover) Owed() []Owed { return append([]Owed(nil), r.st.Owed...) }

func (r *Remover) owes(radio string) bool {
	for _, o := range r.st.Owed {
		if o.Radio == radio {
			return true
		}
	}
	return false
}

// record saves that a removal is owed, before the channel is written.
func (r *Remover) record(o Owed) error {
	if err := r.load(); err != nil {
		return err
	}
	r.st.Owed = append(r.st.Owed, o)
	if err := r.save(); err != nil {
		r.st.Owed = r.st.Owed[:len(r.st.Owed)-1]
		return err
	}
	return nil
}

// settle drops a radio's owed removals (the channel is known to be off it).
func (r *Remover) settle(radio string) {
	keep := r.st.Owed[:0:0]
	for _, o := range r.st.Owed {
		if o.Radio != radio {
			keep = append(keep, o)
		}
	}
	r.st.Owed = keep
}

// Step tries every owed removal that is due a try, on whichever gateway
// has the radio now: excluded or stale, it makes no difference, a removal
// is never skipped by a setting. Nothing is transmitted.
func (r *Remover) Step(ctx context.Context, recs []*meshrelay.GatewayRecord) {
	if err := r.load(); err != nil {
		logging.Warnw(ctx, "Relay radio checks: reading the saved state failed; no channel is added to any radio until it is read", "error", err)
		return
	}
	if len(r.st.Owed) == 0 {
		return
	}
	now := r.now()
	changed := false
	for _, o := range r.Owed() {
		if now.Sub(r.tried[o.Radio]) < removeRetry {
			continue
		}
		r.tried[o.Radio] = now
		// The gateway it was written through first, then any other that
		// has the radio.
		var gws []string
		for _, g := range recs {
			if g.PinnedPubkey == o.Radio && g.Name != o.Gateway {
				gws = append(gws, g.Name)
			}
		}
		sort.Strings(gws)
		for _, g := range recs {
			if g.PinnedPubkey == o.Radio && g.Name == o.Gateway {
				gws = append([]string{g.Name}, gws...)
			}
		}
		why := "no gateway has this radio any more"
		done := false
		for _, gw := range gws {
			rctx, cancel := context.WithTimeout(ctx, removeTimeout)
			res, err := r.relay.RemoveChannel(rctx, meshrelay.ChannelRemoveRequest{Gateway: gw, Client: ClientName,
				Priority: meshrelay.PriorityBackground, Channel: o.Channel, Slot: o.Slot, Pubkey: o.Radio})
			cancel()
			if err == nil {
				if res.Removed {
					logging.Infow(ctx, "Relay radio checks: took the check channel off a radio it had been left on",
						"radio", short(o.Radio), "gateway", gw, "slot", o.Slot, "owedSince", o.Since.UTC().Format(time.RFC3339))
				} else {
					logging.Infow(ctx, "Relay radio checks: the check channel is not on the radio (the slot does not hold it); nothing owed",
						"radio", short(o.Radio), "gateway", gw, "slot", o.Slot)
				}
				done = true
				break
			}
			why = err.Error()
		}
		if done {
			r.settle(o.Radio)
			delete(r.warned, o.Radio)
			changed = true
			continue
		}
		if now.Sub(r.warned[o.Radio]) >= removeWarnEvery {
			r.warned[o.Radio] = now
			logging.Warnw(ctx, "Relay radio checks: the check channel is still on a host's radio and could not be taken off; "+
				"tried again every minute, and the radio sends no checks meanwhile",
				"radio", short(o.Radio), "gateway", o.Gateway, "slot", o.Slot, "channel", o.Channel,
				"owedSince", o.Since.UTC().Format(time.RFC3339), "why", why)
		}
	}
	if changed {
		if err := r.save(); err != nil {
			logging.Warnw(ctx, "Relay radio checks: saving the state failed; a removal already made will be looked for again", "error", err)
		}
	}
}

// Run pays the removals owed and returns once none is left, or when ctx
// ends. For a relay whose checks are off: nothing new can become owed.
func (r *Remover) Run(ctx context.Context) {
	step := func() bool {
		recs, err := r.store.Gateways()
		if err != nil {
			logging.Warnw(ctx, "Relay radio checks: reading the gateway list failed; owed removals wait", "error", err)
			return false
		}
		r.Step(ctx, recs)
		return r.loaded && len(r.st.Owed) == 0
	}
	if step() {
		return
	}
	logging.Infow(ctx, "Relay radio checks are off, and a check channel is still on a radio: it is taken off at the next lease",
		"owed", len(r.st.Owed))
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if step() {
				return
			}
		}
	}
}
