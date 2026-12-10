package relaytelemetry

// Telemetry push (repeater firmware 1.19). A repeater shared with a
// read-only or admin password can be asked to send its voltage and
// temperature by itself when they change, so the poller transmits less:
//
//   - While it holds a subscription the repeater costs one request per
//     subscription lifetime (an hour, less PushMargin): the renewal. With
//     every second renewal (PushStatusEvery, 2h) the status is read too,
//     which a push doesn't carry (airtime, packet counts, noise floor). No
//     login: the repeater remembers the gateway's node. That is 8 packets
//     in 110 minutes against 12 an hour when polling.
//   - A renewal's answer, and a push, show the repeater alive, so its
//     last success advances between status reads. Neither is a reading of
//     the status: the report says which it was (how).
//   - The cycle clock keeps the polling pace. A cycle with nothing due
//     only asks the relay whether the subscribing gateway is still there
//     (nothing is sent to the node); if it isn't, the cycle polls through
//     another gateway, as before.
//   - Anything that isn't a held subscription is polled exactly as
//     before, from the same cycle: a guest password, firmware before 1.19,
//     a repeater with no region, a renewal that went unanswered (the
//     repeater restarted: the next attempt in the cycle logs in again,
//     over the same route). A repeater that couldn't be subscribed to is
//     asked again after PushRetryAfter (a day), doubling each time up to a
//     month, or when its share changes.
//   - A subscription belongs to one gateway's node. While the repeater
//     may hold one, no other gateway subscribes: two would be two pushes
//     for every change. And while it may hold one, a single refused login
//     isn't believed: a push can pose as the login's reply.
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
	// reports. A battery's reading wanders by a few hundredths of a volt
	// with nothing happening, so the voltage threshold sits above that.
	pushVoltageDelta     = 0.1
	pushTemperatureDelta = 2.0
	// maxPushesPerHour is what a repeater may push before its thresholds are
	// widened at the next renewal: doubled, or taken straight to the widest
	// when it pushed more than twice that. One still over it at the widest
	// isn't renewed: it is polled, and asked again like any that couldn't
	// be subscribed to. Thresholds don't narrow again by themselves.
	maxPushesPerHour = 6
	maxPushWiden     = 8
	// maxPushBackoff bounds how long a repeater that keeps not answering a
	// subscribe request (firmware before 1.19 can't be told apart at login)
	// is left alone: the wait doubles from PushRetryAfter each time.
	maxPushBackoff   = 32 * 24 * time.Hour
	whyTooManyPushes = "too_many_pushes"
)

// How a repeater's last success came about (ReportEntry.How).
const (
	howPush  = "push"  // it sent its telemetry by itself
	howAlive = "alive" // it answered a renewal: alive, nothing read
)

// pushState is a repeater's subscription, saved with its reading.
type pushState struct {
	// Gateway is the one whose node the poller takes to hold a
	// subscription, until Until.
	Gateway string    `json:"gateway,omitempty"`
	Until   time.Time `json:"until,omitzero"`
	// AskedVia is the gateway a subscribe request last went through, and
	// AskedUntil how long the repeater may hold a subscription from it,
	// whether or not the answer came back. Until then no other gateway
	// subscribes, and a refused login isn't believed at once.
	AskedVia   string    `json:"asked_via,omitempty"`
	AskedUntil time.Time `json:"asked_until,omitzero"`
	// Tag is what its pushes carry (8 hex characters).
	Tag string `json:"tag,omitempty"`
	// StatusAt is the last status read.
	StatusAt time.Time `json:"status_at,omitzero"`
	// GrantedAt is when a subscription was last granted.
	GrantedAt time.Time `json:"granted_at,omitzero"`
	// NotBefore is when to ask again after the repeater couldn't be
	// subscribed to; MissedAt when that was, Misses how many times running,
	// and Why what happened (a SubscriptionResult outcome).
	NotBefore time.Time `json:"not_before,omitzero"`
	MissedAt  time.Time `json:"missed_at,omitzero"`
	Misses    int       `json:"misses,omitempty"`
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

// mayBeLive: the repeater may hold a subscription from a gateway's node.
func (s *pushState) mayBeLive(now time.Time) bool {
	return s != nil && s.AskedVia != "" && now.Before(s.AskedUntil)
}

// miss records that the repeater couldn't be subscribed to. No answer from
// a repeater that granted one within the last month is a lost packet, not
// old firmware: the wait doesn't grow.
func (s *pushState) miss(now time.Time, why string, retry time.Duration) {
	s.Misses++
	if why == meshrelay.SubscribeNoReply && !s.GrantedAt.IsZero() && now.Sub(s.GrantedAt) < maxPushBackoff {
		s.Misses = 1
	}
	wait := retry
	for i := 1; i < s.Misses && wait < maxPushBackoff; i++ {
		wait *= 2
	}
	s.NotBefore, s.MissedAt, s.Why = now.Add(min(wait, maxPushBackoff)), now, why
}

// statusDue: with a renewal every lifetime less the margin, "every
// PushStatusEvery" is the renewal nearest to it.
func (p *Poller) statusDue(ps *pushState, now time.Time) bool {
	return now.Sub(ps.StatusAt) >= p.cfg.PushStatusEvery-2*p.cfg.PushMargin
}

// idle reports whether a due cycle has nothing to do: the repeater is
// subscribed through a gateway that is still there, and neither the renewal
// nor the status read is due. A subscribed repeater is quiet while nothing
// changes, so the cycle clock keeps its polling pace only to notice the
// gateway going away; when it has, the subscription is given up as lost and
// the cycle polls through whoever can.
func (p *Poller) idle(j *repeaterJob, now time.Time) bool {
	ps := j.push
	if !p.cfg.Push || !ps.heldAnywhere(now) {
		return false
	}
	if !p.gatewayUp(ps.Gateway) {
		ps.Gateway, ps.Until = "", time.Time{}
		return false
	}
	return ps.Until.Sub(now) > p.cfg.PushMargin && !p.statusDue(ps, now)
}

// relayGatewayUp asks the relay whether a gateway's node can be used. No
// lease is taken: nothing is sent to the bridge or recorded. A node someone
// else is using is up.
func (p *Poller) relayGatewayUp(gw string) bool {
	if p.reps == nil {
		return true
	}
	return p.reps.GatewayUsable(gw)
}

// newTag returns a tag no other repeater has: random, and never zero.
func (p *Poller) newTag() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		var b [4]byte
		_, _ = rand.Read(b[:])
		if _, taken := p.tags[b]; !taken && b != ([4]byte{}) {
			return hex.EncodeToString(b[:])
		}
	}
}

// plan decides what the cycle's next check on gw asks for.
func (p *Poller) plan(j *repeaterJob, c meshrelay.RepeaterCredential, gw string, req *meshrelay.CheckRequest) {
	if !p.cfg.Push || c.Access == meshops.AccessGuest || j.cycle.fallback {
		// The fallback adds the repeater to the node's contacts for the check
		// alone, and such a node can't read pushes.
		return
	}
	now := p.cfg.Now()
	if j.push == nil {
		j.push = &pushState{}
	}
	ps := j.push
	if ps.Tag == "" {
		ps.Tag = p.newTag()
	}
	held := ps.held(gw, now)
	switch {
	case held && !j.cycle.needLogin:
		req.SkipLogin = true
		req.SkipStatus = !p.statusDue(ps, now)
	case held:
		// Logging in again: renew too.
	case ps.mayBeLive(now) && ps.AskedVia != gw:
		return // another gateway's node may hold one: read, don't subscribe twice
	case now.Before(ps.NotBefore) && !c.UpdatedAt.After(ps.MissedAt):
		return // couldn't be subscribed to lately
	case c.UpdatedAt.After(ps.MissedAt):
		ps.Misses = 0 // the share changed: start over
	}
	ps.Widen = min(max(ps.Widen, 1), maxPushWiden)
	switch n := p.pushesLastHour(c.Pubkey, now); {
	case n > maxPushesPerHour && ps.Widen >= maxPushWiden:
		// Still too many at the widest: let the subscription run out.
		ps.miss(now, whyTooManyPushes, p.cfg.PushRetryAfter)
		ps.Gateway, ps.Until = "", time.Time{}
		req.SkipLogin, req.SkipStatus = false, false
		return
	case n > 2*maxPushesPerHour:
		ps.Widen = maxPushWiden
	case n > maxPushesPerHour:
		ps.Widen *= 2
	}
	sub := &meshops.Subscription{For: meshops.MaxSubscription, Deltas: []meshops.Delta{
		meshops.VoltageDelta(pushVoltageDelta * float64(ps.Widen)),
		meshops.TemperatureDelta(pushTemperatureDelta * float64(ps.Widen))}}
	tag, _ := hex.DecodeString(ps.Tag)
	copy(sub.Tag[:], tag)
	req.Subscribe = sub
}

// asked notes that a subscribe request went out through gw: from now the
// repeater may hold a subscription from that node, answered or not.
func (p *Poller) asked(j *repeaterJob, gw string) {
	if j.push != nil {
		j.push.AskedVia, j.push.AskedUntil = gw, p.cfg.Now().Add(meshops.MaxSubscription)
	}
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
		ps.Gateway, ps.Until, ps.NotBefore, ps.Why, ps.Misses = gw, now.Add(sub.For()), time.Time{}, "", 0
		ps.AskedVia, ps.AskedUntil, ps.GrantedAt = gw, ps.Until, now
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
	if sub.Outcome != meshrelay.SubscribeNoReply {
		ps.AskedVia, ps.AskedUntil = "", time.Time{} // answered, or never sent: none is live
	}
	ps.miss(now, sub.Outcome, p.cfg.PushRetryAfter)
	if was != sub.Outcome {
		logging.Infow(ctx, "Relay telemetry: repeater can't be subscribed to; polling it", "repeater", c.Pubkey,
			"name", c.Name, "via", gw, "why", sub.Outcome)
	}
}

// nextCycle is when a repeater's next cycle starts after one that began at
// start and went through via: after the polling interval, or sooner when
// that gateway's node holds a subscription that runs out before then.
func (p *Poller) nextCycle(j *repeaterJob, via string, start, now time.Time) time.Time {
	next := start.Add(p.cfg.RepeaterInterval)
	if !next.After(now) {
		next = now.Add(p.cfg.RepeaterInterval)
	}
	if j.push.held(via, now) {
		if renew := j.push.Until.Add(-p.cfg.PushMargin); renew.After(now) && renew.Before(next) {
			next = renew
		}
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

// pushed is one telemetry push: when it arrived, and what it carried.
type pushed struct {
	at      time.Time
	volts   *float64
	celsius *float64
}

// reportedPushes bounds the pushes one report entry repeats: the newest.
const reportedPushes = 16

func (p *Poller) pushesLastHour(pubkey string, now time.Time) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	ns := p.repeaters[pubkey]
	if ns == nil {
		return 0
	}
	keep := ns.pushes[:0]
	for _, t := range ns.pushes {
		if now.Sub(t.at) < time.Hour {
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
	if ns.how == "" && ns.readAt.IsZero() {
		ns.readAt = ns.lastSuccess // the sample was read then
	}
	ns.sample, ns.how = &s, howPush
	if now.After(ns.lastSuccess) {
		ns.lastAttempt, ns.lastSuccess = now, now
	}
	ns.outcome = outcomeOK
	for len(ns.pushes) > 0 && now.Sub(ns.pushes[0].at) >= time.Hour {
		ns.pushes = ns.pushes[1:]
	}
	if len(ns.pushes) < 64 {
		ns.pushes = append(ns.pushes, pushed{at: now, volts: reading.Voltage, celsius: reading.TemperatureC})
	}
}
