package relaytelemetry

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-meshrelay/meshops"
	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// pushSched is a schedule harness with push on and a read-only share.
func pushSched(t *testing.T, gateways []string, script map[string][]error) *schedHarness {
	h := newSched(t, gateways, script, meshrelay.RepeaterPollState{})
	h.p.cfg.Push = true
	h.reps.cred.Access = meshops.AccessReadOnly
	return h
}

// kind names what a request asked for.
func kind(r meshrelay.CheckRequest) string {
	k := "login+status"
	switch {
	case r.SkipLogin && r.SkipStatus:
		k = "renew"
	case r.SkipLogin:
		k = "status"
	}
	if r.Subscribe != nil && !(r.SkipLogin && r.SkipStatus) {
		k += "+subscribe"
	}
	return k
}

func (h *schedHarness) kinds() []string {
	var out []string
	for _, r := range h.reps.reqs {
		out = append(out, kind(r))
	}
	return out
}

// run ticks every 30 seconds up to t0+d.
func (h *schedHarness) run(d time.Duration) {
	for at := h.now.Sub(t0); at <= d; at += 30 * time.Second {
		h.at(at)
	}
}

func (h *schedHarness) entry() ReportEntry {
	rep := h.p.Report()
	require.Len(h.t, rep.Repeaters, 1)
	return rep.Repeaters[0]
}

// pushFrame is what the relay's listener gets for a telemetry push.
func (h *schedHarness) pushFrame(volts, celsius float64) meshrelay.Push {
	var saved savedReading
	require.NoError(h.t, jsonUnmarshal(h.reps.state.Reading, &saved))
	require.NotNil(h.t, saved.Push)
	tag, err := hex.DecodeString(saved.Push.Tag)
	require.NoError(h.t, err)
	data := binary.LittleEndian.AppendUint32(nil, uint32(h.now.Unix()))
	data = append(data, 1, 116)
	data = binary.BigEndian.AppendUint16(data, uint16(volts*100))
	data = append(data, 1, 103)
	data = binary.BigEndian.AppendUint16(data, uint16(int16(celsius*10)))
	return meshrelay.Push{Gateway: "a", At: h.now, Tag: [4]byte(tag), Data: data}
}

// A subscribed repeater costs one request an hour, with a status read at
// every second one; none of them logs in, and the cycles between send
// nothing.
func TestPushModeSchedule(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.run(60 * time.Minute)
	// A renewal is proof of life, not a reading.
	e := h.entry()
	assert.Equal(t, "alive", e.How)
	assert.Equal(t, t0.Add(55*time.Minute).Unix(), *e.LastSuccess)
	assert.InDelta(t, 4.0, *e.BatteryVoltage, 1e-9)
	assert.True(t, e.Online)

	h.run(4 * time.Hour)
	assert.Equal(t, []string{"login+status+subscribe", "renew", "status+subscribe", "renew", "status+subscribe"}, h.kinds())
	var at []time.Duration
	for _, c := range h.calls() {
		at = append(at, c.at)
	}
	assert.Equal(t, []time.Duration{0, 55 * time.Minute, 110 * time.Minute, 165 * time.Minute, 220 * time.Minute}, at,
		"each renewal five minutes before the subscription runs out")
	assert.Len(t, h.reps.usableAsked, 8, "every 30 minutes the relay is asked whether the gateway is there; only 4 of those send anything")
	sub := h.reps.reqs[0].Subscribe
	require.NotNil(t, sub)
	assert.Equal(t, time.Hour, sub.For)
	assert.NotEqual(t, [4]byte{}, sub.Tag)
	assert.Equal(t, []meshops.Delta{meshops.VoltageDelta(0.1), meshops.TemperatureDelta(2)}, sub.Deltas)
	for _, r := range h.reps.reqs[1:] {
		assert.Equal(t, sub.Tag, r.Subscribe.Tag, "one tag per repeater")
		assert.False(t, r.FloodFirst)
	}
	assert.Equal(t, "", h.entry().How, "a status read is a read")
}

// With push off, or a guest share, nothing changes.
func TestPushModeNeedsTheSettingAndTheAccess(t *testing.T) {
	for name, set := range map[string]func(*schedHarness){
		"off":   func(h *schedHarness) { h.p.cfg.Push = false },
		"guest": func(h *schedHarness) { h.reps.cred.Access = meshops.AccessGuest },
	} {
		h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
		set(h)
		h.run(time.Hour)
		assert.Equal(t, []string{"login+status", "login+status", "login+status"}, h.kinds(), name)
	}
}

// A push updates the reading between cycles; only a tag the poller gave out
// counts, and only a reading.
func TestPushUpdatesTheReading(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	h.now = t0.Add(20 * time.Minute)
	good := h.pushFrame(3.71, -4.5)

	stranger := good
	stranger.Tag = [4]byte{9, 9, 9, 9}
	h.p.Push(stranger)
	grant := good
	grant.Data = []byte{0x10, 0x0E, 0, 0, 'C', 'O', 'A'}
	h.p.Push(grant)
	e := h.entry()
	assert.Equal(t, "", e.How)
	assert.Equal(t, t0.Unix(), *e.LastSuccess)

	h.p.Push(good)
	e = h.entry()
	assert.Equal(t, "push", e.How)
	assert.Equal(t, h.now.Unix(), *e.LastSuccess)
	assert.InDelta(t, 3.71, *e.BatteryVoltage, 1e-9)
	assert.InDelta(t, -4.5, *e.TemperatureC, 1e-9)
	// The report lists the push itself, and goes on listing it for an hour
	// whatever happens next, so the Grid gets it from whichever report
	// arrives.
	require.Len(t, e.Pushes, 1)
	assert.Equal(t, t0.Add(20*time.Minute).Unix(), e.Pushes[0].At)
	assert.InDelta(t, 3.71, *e.Pushes[0].BatteryVoltage, 1e-9)
	assert.Equal(t, t0.Unix(), *e.ReadAt)
	h.run(56 * time.Minute) // a renewal: the entry is "alive" now
	e = h.entry()
	assert.Equal(t, "alive", e.How)
	require.Len(t, e.Pushes, 1)
	require.NotNil(t, e.ReadAt, "the values are still the first read's")
	assert.Equal(t, t0.Unix(), *e.ReadAt)

	// The next status read is a read again.
	h.reps.mv = 3650
	h.run(3 * time.Hour)
	e = h.entry()
	assert.InDelta(t, 3.65, *e.BatteryVoltage, 1e-9)
}

// A repeater that can't be subscribed to is polled as before, and asked
// again a day later, then two, then four, or when its share changes.
func TestPushFallsBackToPolling(t *testing.T) {
	for _, why := range []string{meshrelay.SubscribeNoReply, meshrelay.SubscribeNotGranted, meshrelay.SubscribeNotAllowed} {
		h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
		h.reps.subOutcome = why
		h.run(90 * time.Minute)
		assert.Equal(t, []string{"login+status+subscribe", "login+status", "login+status", "login+status"}, h.kinds(), why)
		assert.Equal(t, 30*time.Minute, h.calls()[1].at, "on the polling clock, with no gap")

		h.run(8 * 24 * time.Hour)
		var asked []time.Duration
		for i, r := range h.reps.reqs {
			if r.Subscribe != nil {
				asked = append(asked, h.calls()[i].at)
			}
		}
		assert.Equal(t, []time.Duration{0, 24 * time.Hour, 72 * time.Hour, 168 * time.Hour}, asked, why)

		// A changed share is asked at once.
		h = pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
		h.reps.subOutcome = why
		h.at(0)
		h.reps.subOutcome = ""
		h.reps.cred.UpdatedAt = t0.Add(10 * time.Minute)
		h.run(30 * time.Minute)
		assert.Equal(t, []string{"login+status+subscribe", "login+status+subscribe"}, h.kinds(), why)
	}
}

// A subscribe request that couldn't be made, or went through a node that
// doesn't keep the repeater, says nothing about the repeater: asked again
// at the next cycle, not a day later.
func TestPushAskedAgainWhenNothingWasLearned(t *testing.T) {
	for _, why := range []string{meshrelay.SubscribeFailed, meshrelay.SubscribeNotKnown} {
		h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
		h.reps.subOutcome = why
		h.run(31 * time.Minute)
		assert.Equal(t, []string{"login+status+subscribe", "login+status+subscribe"}, h.kinds(), why)
	}
}

// A renewal that goes unanswered (the repeater restarted and forgot the
// node) is followed at once by a check that logs in, over the same route.
func TestUnansweredRenewalLogsInAgain(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, nil}})
	h.run(56 * time.Minute)
	assert.Equal(t, []string{"login+status+subscribe", "renew", "login+status+subscribe"}, h.kinds())
	assert.Equal(t, h.calls()[1].at, h.calls()[2].at)
	assert.False(t, h.reps.reqs[2].FloodFirst, "a direct login first: the route was fine")
	assert.Zero(t, h.reps.state.FailedCycles)
	assert.Equal(t, "", h.entry().How)
}

// A repeater that stops answering leaves push mode and is polled, with the
// usual failure handling.
func TestSilentRepeaterLeavesPushMode(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply}})
	h.run(3 * time.Hour)
	assert.Equal(t, "renew", h.kinds()[1])
	for _, k := range h.kinds()[2:] {
		assert.Equal(t, "login+status+subscribe", k)
	}
	assert.GreaterOrEqual(t, h.reps.state.FailedCycles, 2)
	assert.False(t, h.entry().Online)
	var at []time.Duration
	for _, c := range h.calls() {
		at = append(at, c.at)
	}
	assert.Contains(t, at, 85*time.Minute, "back on the 30-minute clock")
}

// While the repeater may hold a subscription, one refused login isn't
// final: a push can pose as the reply.
func TestRefusalDoubtedWhileSubscribed(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, refused, nil}})
	h.run(57 * time.Minute)
	assert.Equal(t, []string{"login+status+subscribe", "renew", "login+status+subscribe", "login+status+subscribe"}, h.kinds())
	assert.Nil(t, h.reps.state.RefusedAt)

	// Twice is believed.
	h = pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, refused}})
	h.run(57 * time.Minute)
	assert.NotNil(t, h.reps.state.RefusedAt)
	// And with no subscription asked for, once is.
	h = pushSched(t, []string{"a"}, map[string][]error{"a": {refused}})
	h.reps.cred.Access = meshops.AccessGuest
	h.at(0)
	assert.NotNil(t, h.reps.state.RefusedAt)
	assert.Len(t, h.calls(), 1)

	// A renewal that reached the repeater, whose answer was lost, leaves it
	// subscribed for an hour while the poller thinks it isn't: a refusal in
	// that hour is still doubted.
	h = pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, noReply, noReply, noReply, noReply, refused, nil}})
	h.run(86 * time.Minute)
	assert.Nil(t, h.reps.state.RefusedAt, "calls: %v", h.kinds())
	assert.True(t, h.entry().Online)
}

// A renewal through a node that no longer keeps the repeater asks nothing.
// That is not the repeater answering.
func TestNothingAskedIsNotAlive(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	h.reps.check = func(req meshrelay.CheckRequest) (meshrelay.RepeaterCheck, error, bool) {
		if req.SkipLogin && req.SkipStatus {
			return meshrelay.RepeaterCheck{}, meshrelay.ErrNotKnown, true
		}
		if !req.OnlyIfKnown { // the fallback, contact added: the repeater is gone
			assert.False(t, req.SkipLogin || req.SkipStatus || req.Subscribe != nil, "a fallback check is a plain one")
			return meshrelay.RepeaterCheck{}, noReply, true
		}
		return meshrelay.RepeaterCheck{}, meshrelay.ErrNotKnown, true
	}
	h.reps.cred.LastGateway = "a"
	h.run(62 * time.Minute) // the fallback's retries included
	e := h.entry()
	assert.False(t, e.Online)
	assert.Equal(t, t0.Unix(), *e.LastSuccess)
	assert.Equal(t, 1, h.reps.state.FailedCycles)

	// Nor is a result with no status and no answered subscribe, should a
	// relay ever return one.
	h = pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	h.reps.check = func(req meshrelay.CheckRequest) (meshrelay.RepeaterCheck, error, bool) {
		return meshrelay.RepeaterCheck{Gateway: req.Gateway,
			Subscription: &meshrelay.SubscriptionResult{Outcome: meshrelay.SubscribeNotKnown}}, nil, req.SkipStatus
	}
	h.run(56 * time.Minute)
	assert.Equal(t, t0.Unix(), *h.entry().LastSuccess)
	assert.Equal(t, "", h.entry().How)
}

// The gateway whose node holds the subscription goes away: the next cycle
// on the polling clock reads the repeater through another, which doesn't
// subscribe while the first one's subscription may still be live.
func TestSubscribingGatewayAway(t *testing.T) {
	h := pushSched(t, []string{"a", "b"}, map[string][]error{"a": {nil, busy}, "b": {nil}})
	h.at(0)
	h.reps.away = map[string]bool{"a": true}
	h.run(100 * time.Minute)
	var got []string
	for i, c := range h.calls() {
		got = append(got, fmt.Sprintf("%s@%v %s", c.gw, c.at, kind(h.reps.reqs[i])))
	}
	// No gap: at the next polling cycle a is found away. It is still asked
	// first (it can't try), then b reads, without subscribing while a's
	// node may hold the subscription. Once a's has run out, b, which read
	// it last, subscribes.
	assert.Equal(t, []string{"a@0s login+status+subscribe", "a@30m0s login+status+subscribe", "b@30m0s login+status",
		"b@1h0m0s login+status+subscribe"}, got)
}

// The poller's own way of asking is the relay's GatewayUsable; with no
// repeater registry there is nothing to ask and nothing subscribed.
func TestGatewayUpAsksTheRelay(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	assert.True(t, h.p.gatewayUp("a"))
	h.reps.away = map[string]bool{"a": true}
	assert.False(t, h.p.gatewayUp("a"))
	assert.Equal(t, []string{"a", "a"}, h.reps.usableAsked)
}

// A password that is really refused costs one login, as before: the
// subscribe request never went out, so there is nothing to doubt.
func TestGenuineRefusalCostsOneLogin(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {refused}})
	h.run(2 * time.Minute)
	assert.Len(t, h.calls(), 1)
	assert.NotNil(t, h.reps.state.RefusedAt)
}

// Lost answers from a repeater that granted a subscription lately don't
// lengthen the wait, and a changed share starts the count again.
func TestBackoffIsForRepeatersThatNeverAnswered(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0) // granted
	h.reps.subOutcome = meshrelay.SubscribeNoReply
	h.p.cfg.PushStatusEvery = time.Minute // every cycle reads the status, so a lost answer doesn't fail it
	h.run(5 * 24 * time.Hour)
	var asked []time.Duration
	for i, r := range h.reps.reqs {
		if r.Subscribe != nil {
			asked = append(asked, h.calls()[i].at.Truncate(time.Hour))
		}
	}
	require.GreaterOrEqual(t, len(asked), 5, "%v", asked)
	for i := 2; i < len(asked); i++ {
		assert.LessOrEqual(t, asked[i]-asked[i-1], 25*time.Hour, "asked daily: %v", asked)
	}

	never := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	never.reps.subOutcome = meshrelay.SubscribeNoReply
	never.run(4 * 24 * time.Hour) // asked at 0, 1 and 3 days: the next would be day 7
	never.reps.cred.UpdatedAt = never.now
	never.run(4*24*time.Hour + 31*time.Minute) // asked at once, and it is a first miss again
	var saved savedReading
	require.NoError(t, jsonUnmarshal(never.reps.state.Reading, &saved))
	assert.Equal(t, 1, saved.Push.Misses)
}

// The subscription survives a restart of the relay: the schedule, the tag
// and what the last success was are saved with the reading.
func TestPushStateSurvivesARestart(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.run(56 * time.Minute) // a full check, then a renewal
	frame := h.pushFrame(3.5, 1)
	before := h.entry()
	require.Equal(t, "alive", before.How)

	saved := *h.reps.state
	first, renewed := t0, t0.Add(55*time.Minute)
	h2 := newSched(t, []string{"a"}, map[string][]error{"a": {nil}}, saved)
	h2.p.cfg.Push = true
	h2.reps.cred.Access = meshops.AccessReadOnly
	h2.reps.cred.LastAttemptAt, h2.reps.cred.LastOKAt = &renewed, &renewed
	_ = first
	h2.at(60 * time.Minute)
	assert.Empty(t, h2.calls(), "nothing is due")
	after := h2.entry()
	require.NotNil(t, after.ReadAt)
	assert.Equal(t, t0.Unix(), *after.ReadAt, "nor forget when it was read")
	assert.Equal(t, "alive", after.How, "a renewal doesn't turn into a read")
	assert.Equal(t, *before.LastSuccess, *after.LastSuccess)
	h2.now = t0.Add(70 * time.Minute)
	h2.p.Push(frame)
	assert.Equal(t, "push", h2.entry().How)
	h2.run(111 * time.Minute)
	assert.Equal(t, []string{"status+subscribe"}, h2.kinds())
}

// A push that arrives while a cycle is running isn't overwritten by the
// cycle's older result.
func TestCycleEndKeepsANewerPush(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	frame := h.pushFrame(3.5, 1)
	h.reps.check = func(req meshrelay.CheckRequest) (meshrelay.RepeaterCheck, error, bool) {
		if req.SkipStatus { // during the renewal, a push comes in
			h.now = h.now.Add(20 * time.Second)
			h.p.Push(frame)
		}
		return meshrelay.RepeaterCheck{}, nil, false
	}
	h.run(55 * time.Minute)
	e := h.entry()
	assert.Equal(t, "push", e.How)
	assert.Equal(t, t0.Add(55*time.Minute+20*time.Second).Unix(), *e.LastSuccess)
	assert.InDelta(t, 3.5, *e.BatteryVoltage, 1e-9)
}

// A repeater that pushes too often gets wider thresholds at its renewal:
// doubled, or the widest at once when it is far over. One still over at the
// widest is no longer renewed, and is polled.
func TestChattyRepeaterGetsWiderThresholds(t *testing.T) {
	pushes := func(h *schedHarness, from time.Duration, n int) {
		for i := range n {
			h.now = t0.Add(from + time.Duration(i)*time.Minute)
			h.p.Push(h.pushFrame(3.5+float64(i%5)/10, 1))
		}
	}
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	pushes(h, 10*time.Minute, 8)
	h.run(56 * time.Minute)
	last := func() *meshops.Subscription { return h.reps.reqs[len(h.reps.reqs)-1].Subscribe }
	assert.Equal(t, []meshops.Delta{meshops.VoltageDelta(0.2), meshops.TemperatureDelta(4)}, last().Deltas)

	h = pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	pushes(h, 10*time.Minute, 40)
	h.run(56 * time.Minute)
	assert.Equal(t, []meshops.Delta{meshops.VoltageDelta(0.8), meshops.TemperatureDelta(16)}, last().Deltas)
	// Quiet since: it stays wide.
	h.run(111 * time.Minute)
	assert.Equal(t, []meshops.Delta{meshops.VoltageDelta(0.8), meshops.TemperatureDelta(16)}, last().Deltas)
	// Still noisy at the widest: polled from here on.
	pushes(h, 120*time.Minute, 20)
	h.run(5 * time.Hour)
	ks := h.kinds()
	assert.Equal(t, []string{"login+status", "login+status", "login+status"}, ks[len(ks)-3:])
}

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
