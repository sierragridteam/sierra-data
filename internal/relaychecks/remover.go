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
	// removeTimeout bounds one removal, and removeBudget the removals of
	// one pass: no new one is started once a pass has spent it, so a pass
	// takes at most the two together, well inside the grace a send has
	// (sendGrace). The rest are tried on the next pass, least recently
	// tried first.
	removeTimeout = 15 * time.Second
	removeBudget  = 15 * time.Second
	// removeWarnEvery is how often an owed removal that cannot be made is
	// said again.
	removeWarnEvery = time.Hour
	// unpinnedGiveUp is how long a removal is kept for a radio that no
	// gateway has: after it the debt is dropped, loudly. Nothing can reach
	// that radio, and a list that only grows would be tried for ever.
	unpinnedGiveUp = 30 * 24 * time.Hour
)

// Store is the part of the relay's store the checks need (satisfied by
// *meshrelay.Store and its other Storage implementations).
type Store interface {
	Gateways() ([]*meshrelay.GatewayRecord, error)
	// Setting returns meshrelay.ErrNotFound when the key is unset.
	Setting(key string) ([]byte, error)
	SetSetting(key string, value []byte) error
}

// Owed is a check channel on a host's radio, or possibly on it, that the
// relay put there: kept on purpose (keepChannel), or the send's own removal
// failed, the lease ended first, or the process stopped in between. It is
// recorded BEFORE the channel is written, so there is no moment at which
// the channel is on a radio and nothing says so. It is dropped only when
// the slot is known not to hold our channel any more: a clear the node
// answered, or a read that shows something else there.
type Owed struct {
	Radio   string    `json:"radio"`   // the node's public key
	Gateway string    `json:"gateway"` // the gateway it was written through
	Channel string    `json:"channel"`
	Slot    int       `json:"slot"`
	Since   time.Time `json:"since"` // when the write was about to be made
	// Confirmed: the node answered OK to the write. Without it the channel
	// may or may not be there, and if the slot holds it later nothing tells
	// our write from one the host made since: such a slot is read, never
	// cleared.
	Confirmed bool `json:"confirmed,omitempty"`
	// Kept: left on purpose (meshRelay.telemetry.checks.keepChannel). Not
	// removed while that setting is on and the gateway is not excluded.
	Kept bool `json:"kept,omitempty"`
	// UnpinnedSince: since when no gateway has had this radio.
	UnpinnedSince *time.Time `json:"unpinned_since,omitempty"`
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
//
// Memory is the truth and the disk follows it. A debt is added to memory
// only together with a successful save (the channel is not written
// otherwise), and leaves memory only on a confirmed clear or read. A save
// that fails leaves memory as it is and is tried again on every pass, so
// the disk can lag behind but a failed write never loses a debt.
type Remover struct {
	relay Sender
	store Store
	now   func() time.Time
	// keeps says a debt is a channel kept on purpose that is to stay for
	// now. nil: nothing is kept (checks are off).
	keeps func(Owed) bool

	loaded bool
	dirty  bool // memory has changes the disk does not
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

// flush writes memory to the disk if they differ. A failure keeps the
// difference for the next try.
func (r *Remover) flush(ctx context.Context) {
	if !r.loaded || !r.dirty {
		return
	}
	b, err := json.Marshal(r.st)
	if err == nil {
		err = r.store.SetSetting(StateKey, b)
	}
	if err != nil {
		logging.Warnw(ctx, "Relay radio checks: saving the state failed; kept in memory and tried again on the next pass",
			"owed", len(r.st.Owed), "error", err)
		return
	}
	r.dirty = false
}

// Owed returns the removals owed, kept channels included.
func (r *Remover) Owed() []Owed { return append([]Owed(nil), r.st.Owed...) }

func (r *Remover) find(radio, channel string) int {
	for i, o := range r.st.Owed {
		if o.Radio == radio && o.Channel == channel {
			return i
		}
	}
	return -1
}

// blocks reports whether the radio has a removal to be made before it may
// send: any debt that is not a channel kept on purpose.
func (r *Remover) blocks(radio string) bool {
	for _, o := range r.st.Owed {
		if o.Radio == radio && !(r.keeps != nil && r.keeps(o)) {
			return true
		}
	}
	return false
}

// record saves that a removal is owed, BEFORE the channel is written: if
// the save fails the debt is not kept and the caller must not write. A
// debt the radio already has for the channel is replaced (the channel was
// not on the node any more, or it would have been found).
func (r *Remover) record(o Owed) error {
	if err := r.load(); err != nil {
		return err
	}
	before := append([]Owed(nil), r.st.Owed...)
	if i := r.find(o.Radio, o.Channel); i >= 0 {
		r.st.Owed[i] = o
	} else {
		r.st.Owed = append(r.st.Owed, o)
	}
	b, err := json.Marshal(r.st)
	if err == nil {
		err = r.store.SetSetting(StateKey, b)
	}
	if err != nil {
		r.st.Owed = before // nothing will be written to the node
		return err
	}
	r.dirty = false
	return nil
}

// drop forgets a debt: only after a confirmed clear, or a read or refusal
// that shows the channel is not in the slot.
func (r *Remover) drop(radio, channel string) {
	if i := r.find(radio, channel); i >= 0 {
		r.st.Owed = append(r.st.Owed[:i:i], r.st.Owed[i+1:]...)
		r.dirty = true
	}
}

// Step tries the owed removals that are due a try, least recently tried
// first, on whichever gateway has the radio now: excluded or stale, it
// makes no difference, a removal is never skipped by a setting. It stops
// starting new ones once it has spent removeBudget. Nothing is transmitted.
func (r *Remover) Step(ctx context.Context, recs []*meshrelay.GatewayRecord) {
	if err := r.load(); err != nil {
		logging.Warnw(ctx, "Relay radio checks: reading the saved state failed; no channel is added to any radio until it is read", "error", err)
		return
	}
	defer r.flush(ctx)
	if len(r.st.Owed) == 0 {
		return
	}
	began := r.now()
	due := r.Owed()
	sort.SliceStable(due, func(i, j int) bool { return r.tried[due[i].Radio].Before(r.tried[due[j].Radio]) })
	for _, o := range due {
		if r.keeps != nil && r.keeps(o) {
			continue
		}
		now := r.now()
		if now.Sub(began) >= removeBudget {
			return // the rest on the next pass
		}
		if !r.tried[o.Radio].IsZero() && now.Sub(r.tried[o.Radio]) < removeRetry {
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
		i := r.find(o.Radio, o.Channel)
		if len(gws) == 0 {
			switch {
			case o.UnpinnedSince == nil:
				at := now
				r.st.Owed[i].UnpinnedSince, r.dirty = &at, true
			case now.Sub(*o.UnpinnedSince) >= unpinnedGiveUp:
				logging.Errorw(ctx, "Relay radio checks: GIVING UP a removal: no gateway has had this radio for 30 days. "+
					"If the radio is still in use, the check channel may still be in the slot named; tell its host",
					"radio", short(o.Radio), "gateway", o.Gateway, "slot", o.Slot, "channel", o.Channel,
					"owedSince", o.Since.UTC().Format(time.RFC3339), "confirmed", o.Confirmed)
				r.drop(o.Radio, o.Channel)
				continue
			}
		} else if o.UnpinnedSince != nil {
			r.st.Owed[i].UnpinnedSince, r.dirty = nil, true
		}
		why := "no gateway has this radio"
		done := false
		for _, gw := range gws {
			rctx, cancel := context.WithTimeout(ctx, removeTimeout)
			res, err := r.relay.RemoveChannel(rctx, meshrelay.ChannelRemoveRequest{Gateway: gw, Client: ClientName,
				Priority: meshrelay.PriorityBackground, Channel: o.Channel, Slot: o.Slot, Pubkey: o.Radio, Confirmed: o.Confirmed})
			cancel()
			if err != nil {
				why = err.Error()
				continue
			}
			switch {
			case res.Removed:
				logging.Infow(ctx, "Relay radio checks: took the check channel off a radio",
					"radio", short(o.Radio), "gateway", gw, "slot", o.Slot, "owedSince", o.Since.UTC().Format(time.RFC3339), "wasKept", o.Kept)
			case res.Present:
				// Our write was never answered, and the channel is there:
				// ours or the host's, nothing tells. It is left.
				logging.Warnw(ctx, "Relay radio checks: a radio has the check channel in the slot a write of ours was never answered for; "+
					"it may be ours or its host's own, so it is LEFT there and no longer tracked. Tell the host: with it the node "+
					"takes in every other gateway's checks as channel messages",
					"radio", short(o.Radio), "gateway", gw, "slot", o.Slot, "channel", o.Channel, "writtenAt", o.Since.UTC().Format(time.RFC3339))
			default:
				logging.Infow(ctx, "Relay radio checks: the check channel is not on the radio (the slot does not hold it); nothing owed",
					"radio", short(o.Radio), "gateway", gw, "slot", o.Slot)
			}
			done = true
			break
		}
		if done {
			r.drop(o.Radio, o.Channel)
			delete(r.warned, o.Radio)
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
}

// Run pays the removals owed and returns once none is left and the disk
// says so, or when ctx ends. For a relay whose checks are off: nothing new
// can become owed.
func (r *Remover) Run(ctx context.Context) {
	step := func() bool {
		recs, err := r.store.Gateways()
		if err != nil {
			logging.Warnw(ctx, "Relay radio checks: reading the gateway list failed; owed removals wait", "error", err)
			return false
		}
		r.Step(ctx, recs)
		return r.loaded && len(r.st.Owed) == 0 && !r.dirty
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
