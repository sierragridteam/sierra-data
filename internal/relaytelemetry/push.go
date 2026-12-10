package relaytelemetry

// Telemetry push (repeater firmware 1.19). A repeater shared with a
// read-only or admin password can be asked to send its voltage and
// temperature by itself when they change, so the poller transmits less:
//
//   - While it holds a subscription the repeater's cycle runs once per
//     subscription lifetime (an hour, less PushMargin) instead of every
//     RepeaterInterval, and is one request: the renewal. Every
//     PushStatusEvery (2h) the cycle also reads the status, which a push
//     doesn't carry (airtime, packet counts, noise floor). No login: the
//     repeater remembers the gateway's node. That is 8 packets in 110
//     minutes against 12 an hour when polling.
//   - A renewal's answer, and a push, show the repeater alive, so its
//     last success advances between status reads.
//   - Anything that isn't a held subscription is polled exactly as
//     before, from the same cycle: a guest password, firmware before 1.19,
//     a repeater with no region, a renewal that went unanswered (the
//     repeater restarted: the next attempt in the cycle logs in again), the
//     subscribing gateway away. A repeater that couldn't be subscribed to is
//     asked again after PushRetryAfter (a day), or when its share changes.
//   - The subscription belongs to one gateway's node. Another gateway
//     reading the repeater while it is held doesn't subscribe too: two
//     subscriptions would be two pushes for every change.
//
// A push doesn't say which repeater sent it; the tag the poller subscribed
// with does (4 random bytes per repeater, saved with the schedule).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-meshrelay/meshops"
	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

const (
	// pushVoltageDelta and pushTemperatureDelta are the changes a repeater
	// reports. A battery moves about 0.05 V in an hour of sun or load.
	pushVoltageDelta     = 0.05
	pushTemperatureDelta = 2.0
	// maxPushesPerHour is what a repeater may push before its thresholds are
	// doubled at the next renewal (and halved back once it is quiet).
	maxPushesPerHour = 6
	maxPushWiden     = 8
)

// How a repeater's last success came about (ReportEntry.How).
const (
	howPush  = "push"  // it sent its telemetry by itself
	howAlive = "alive" // it answered a renewal: alive, nothing read
)

// pushState is a repeater's subscription, saved with its reading.
type pushState struct {
	// Gateway is the one whose node subscribed, and Until when the
	// repeater forgets it.
	Gateway string    `json:"gateway,omitempty"`
	Until   time.Time `json:"until,omitzero"`
	// Tag is what its pushes carry (8 hex characters).
	Tag string `json:"tag,omitempty"`
	// StatusAt is the last status read.
	StatusAt time.Time `json:"status_at,omitzero"`
	// NotBefore is when to ask again after the repeater couldn't be
	// subscribed to, and Why what happened (a SubscriptionResult outcome).
	NotBefore time.Time `json:"not_before,omitzero"`
	Why       string    `json:"why,omitempty"`
	// Widen multiplies the thresholds (1, 2, 4, 8).
	Widen int `json:"widen,omitempty"`
}

func (s *pushState) held(gw string, now time.Time) bool {
	return s != nil && s.Gateway != "" && s.Gateway == gw && now.Before(s.Until)
}

func (s *pushState) heldAnywhere(now time.Time) bool {
	return s != nil && s.Gateway != "" && now.Before(s.Until)
}

// plan decides what the cycle's next check on gw asks for.
func (p *Poller) plan(j *repeaterJob, c meshrelay.RepeaterCredential, gw string, req *meshrelay.CheckRequest) {
	if !p.cfg.Push || c.Access == meshops.AccessGuest {
		return
	}
	now := p.cfg.Now()
	if j.push == nil {
		j.push = &pushState{}
	}
	ps := j.push
	if ps.Tag == "" {
		var b [4]byte
		_, _ = rand.Read(b[:])
		ps.Tag = hex.EncodeToString(b[:])
	}
	held := ps.held(gw, now)
	switch {
	case held && !j.cycle.needLogin:
		req.SkipLogin = true
		req.SkipStatus = now.Sub(ps.StatusAt) < p.cfg.PushStatusEvery
	case held:
		// Logging in again: renew too.
	case ps.heldAnywhere(now):
		return // another gateway's node holds it: read, don't subscribe twice
	case now.Before(ps.NotBefore) && !c.UpdatedAt.After(ps.NotBefore.Add(-p.cfg.PushRetryAfter)):
		return // couldn't be subscribed to lately
	}
	ps.Widen = min(max(ps.Widen, 1), maxPushWiden)
	switch n := p.pushesLastHour(c.Pubkey, now); {
	case n > maxPushesPerHour && ps.Widen < maxPushWiden:
		ps.Widen *= 2
	case n == 0 && ps.Widen > 1 && held:
		ps.Widen /= 2
	}
	sub := &meshops.Subscription{For: meshops.MaxSubscription, Deltas: []meshops.Delta{
		meshops.VoltageDelta(pushVoltageDelta * float64(ps.Widen)),
		meshops.TemperatureDelta(pushTemperatureDelta * float64(ps.Widen))}}
	tag, _ := hex.DecodeString(ps.Tag)
	copy(sub.Tag[:], tag)
	req.Subscribe = sub
}

// subscribed records how a check's subscribe request went.
func (p *Poller) subscribed(ctx context.Context, j *repeaterJob, c meshrelay.RepeaterCredential, gw string, res *meshrelay.RepeaterCheck) {
	ps, now := j.push, p.cfg.Now()
	if ps == nil {
		return
	}
	if res.Status != nil {
		ps.StatusAt = now
	}
	sub := res.Subscription
	if sub == nil {
		return
	}
	was := ps.Why
	if sub.Outcome == meshrelay.SubscribeGranted {
		ps.Gateway, ps.Until, ps.NotBefore, ps.Why = gw, now.Add(sub.For()), time.Time{}, ""
		p.setTag(c.Pubkey, ps.Tag)
		if was != "" || !j.pushLogged {
			j.pushLogged = true
			logging.Infow(ctx, "Relay telemetry: repeater reports changes by itself", "repeater", c.Pubkey,
				"name", c.Name, "via", gw, "for", sub.For(), "scope", sub.Scope)
		}
		return
	}
	if ps.Gateway == gw {
		ps.Gateway, ps.Until = "", time.Time{}
	}
	switch sub.Outcome {
	case meshrelay.SubscribeFailed, meshrelay.SubscribeNotKnown:
		// Nothing learned about the repeater (the request couldn't be made,
		// or this gateway's node doesn't keep it as a contact): the next
		// cycle asks again.
		return
	}
	ps.NotBefore, ps.Why = now.Add(p.cfg.PushRetryAfter), sub.Outcome
	if was != sub.Outcome {
		logging.Infow(ctx, "Relay telemetry: repeater can't be subscribed to; polling it", "repeater", c.Pubkey,
			"name", c.Name, "via", gw, "why", sub.Outcome)
	}
}

// nextCycle is when a repeater's next cycle starts after one that began at
// start and went through via: before its subscription runs out when that
// gateway's node holds one, else after the polling interval.
func (p *Poller) nextCycle(j *repeaterJob, via string, start, now time.Time) time.Time {
	if j.push.held(via, now) {
		if next := j.push.Until.Add(-p.cfg.PushMargin); next.After(now) {
			return next
		}
	}
	next := start.Add(p.cfg.RepeaterInterval)
	if !next.After(now) {
		next = now.Add(p.cfg.RepeaterInterval)
	}
	return next
}

func (p *Poller) setTag(pubkey, tag string) {
	b, err := hex.DecodeString(tag)
	if err != nil || len(b) != 4 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for t, pk := range p.tags {
		if pk == pubkey {
			delete(p.tags, t)
		}
	}
	p.tags[[4]byte(b)] = pubkey
}

func (p *Poller) pushesLastHour(pubkey string, now time.Time) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	ns := p.repeaters[pubkey]
	if ns == nil {
		return 0
	}
	keep := ns.pushes[:0]
	for _, t := range ns.pushes {
		if now.Sub(t) < time.Hour {
			keep = append(keep, t)
		}
	}
	ns.pushes = keep
	return len(keep)
}

// Push takes a frame a gateway's node sent on its own (the relay's
// Listener): a subscribed repeater's telemetry. It returns at once. Anything
// that isn't a reading under a tag the poller subscribed with is ignored;
// so is one from a repeater never read, which has no status to sit beside.
func (p *Poller) Push(push meshrelay.Push) {
	reading, ok := meshops.ParsePush(push.Data)
	if !ok {
		return
	}
	now := p.cfg.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	ns := p.repeaters[p.tags[push.Tag]]
	if ns == nil || ns.sample == nil {
		return
	}
	s := *ns.sample
	if reading.Voltage != nil {
		s.BatteryVoltage = reading.Voltage
	}
	if reading.TemperatureC != nil {
		s.TemperatureC = reading.TemperatureC
	}
	ns.sample, ns.how = &s, howPush
	ns.lastAttempt, ns.lastSuccess, ns.outcome = now, now, outcomeOK
	if len(ns.pushes) < 64 {
		ns.pushes = append(ns.pushes, now)
	}
}
