package relaytelemetry

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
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

// A subscribed repeater costs one request an hour, and a status read every
// two; none of them logs in.
func TestPushModeSchedule(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.run(4 * time.Hour)
	assert.Equal(t, []string{"login+status+subscribe", "renew", "renew", "status+subscribe", "renew"}, h.kinds())
	var at []time.Duration
	for _, c := range h.calls() {
		at = append(at, c.at)
	}
	assert.Equal(t, []time.Duration{0, 55 * time.Minute, 110 * time.Minute, 165 * time.Minute, 220 * time.Minute}, at,
		"each cycle starts five minutes before the subscription runs out")
	sub := h.reps.reqs[0].Subscribe
	require.NotNil(t, sub)
	assert.Equal(t, time.Hour, sub.For)
	assert.Equal(t, []meshops.Delta{meshops.VoltageDelta(0.05), meshops.TemperatureDelta(2)}, sub.Deltas)
	for _, r := range h.reps.reqs[1:] {
		assert.Equal(t, sub.Tag, r.Subscribe.Tag, "one tag per repeater")
	}
	// A renewal is proof of life, not a reading.
	e := h.entry()
	assert.Equal(t, "alive", e.How)
	assert.Equal(t, t0.Add(220*time.Minute).Unix(), *e.LastSuccess)
	assert.InDelta(t, 4.0, *e.BatteryVoltage, 1e-9)
	assert.True(t, e.Online)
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

	// The next status read is a read again.
	h.reps.mv = 3650
	h.run(3 * time.Hour)
	e = h.entry()
	assert.InDelta(t, 3.65, *e.BatteryVoltage, 1e-9)
}

// A repeater that can't be subscribed to is polled as before, and asked
// again a day later or when its share changes.
func TestPushFallsBackToPolling(t *testing.T) {
	for _, why := range []string{meshrelay.SubscribeNoReply, meshrelay.SubscribeNotGranted, meshrelay.SubscribeNotAllowed} {
		h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
		h.reps.subOutcome = why
		h.run(90 * time.Minute)
		assert.Equal(t, []string{"login+status+subscribe", "login+status", "login+status", "login+status"}, h.kinds(), why)
		assert.Equal(t, 30*time.Minute, h.calls()[1].at, "on the polling clock, with no gap")

		h.reps.subOutcome = ""
		h.run(24*time.Hour + 30*time.Minute)
		ks := h.kinds()
		assert.Equal(t, "login+status+subscribe", ks[len(ks)-1], "asked again after a day")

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
// node) is followed at once by a check that logs in.
func TestUnansweredRenewalLogsInAgain(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, nil}})
	h.run(56 * time.Minute)
	assert.Equal(t, []string{"login+status+subscribe", "renew", "login+status+subscribe"}, h.kinds())
	assert.Equal(t, h.calls()[1].at, h.calls()[2].at)
	assert.True(t, h.reps.reqs[2].FloodFirst)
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

// While a subscription is held, one refused login isn't final: a push can
// pose as the reply.
func TestRefusalDoubtedWhileSubscribed(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, refused, nil}})
	h.run(57 * time.Minute)
	assert.Equal(t, []string{"login+status+subscribe", "renew", "login+status+subscribe", "login+status+subscribe"}, h.kinds())
	assert.Nil(t, h.reps.state.RefusedAt)

	// Twice is believed.
	h = pushSched(t, []string{"a"}, map[string][]error{"a": {nil, noReply, refused}})
	h.run(57 * time.Minute)
	assert.NotNil(t, h.reps.state.RefusedAt)
	// And with no subscription, once is.
	h = pushSched(t, []string{"a"}, map[string][]error{"a": {refused}})
	h.at(0)
	assert.NotNil(t, h.reps.state.RefusedAt)
	assert.Len(t, h.calls(), 1)
}

// Another gateway reading the repeater while one holds the subscription
// doesn't subscribe too.
func TestOneSubscriptionAtATime(t *testing.T) {
	h := pushSched(t, []string{"a", "b"}, map[string][]error{"a": {nil, busy}, "b": {nil}})
	h.run(56 * time.Minute)
	assert.Equal(t, []string{"a", "a", "b"}, []string{h.calls()[0].gw, h.calls()[1].gw, h.calls()[2].gw})
	assert.Equal(t, []string{"login+status+subscribe", "renew", "login+status"}, h.kinds())
	// Once a's has run out, b's node may hold it.
	h.run(2 * time.Hour)
	ks := h.kinds()
	assert.Contains(t, ks[3:], "login+status+subscribe")
}

// The subscription survives a restart of the relay: the schedule and the
// tag are saved with the reading.
func TestPushStateSurvivesARestart(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	frame := h.pushFrame(3.5, 1)
	saved := *h.reps.state
	attempt := t0
	h2 := newSched(t, []string{"a"}, map[string][]error{"a": {nil}}, saved)
	h2.p.cfg.Push = true
	h2.reps.cred.Access = meshops.AccessReadOnly
	h2.reps.cred.LastAttemptAt, h2.reps.cred.LastOKAt = &attempt, &attempt
	h2.at(10 * time.Minute)
	assert.Empty(t, h2.calls(), "nothing is due")
	h2.p.Push(frame)
	assert.Equal(t, "push", h2.entry().How)
	h2.run(56 * time.Minute)
	assert.Equal(t, []string{"renew"}, h2.kinds())
}

// A repeater that pushes too often gets wider thresholds at its renewal.
func TestChattyRepeaterGetsWiderThresholds(t *testing.T) {
	h := pushSched(t, []string{"a"}, map[string][]error{"a": {nil}})
	h.at(0)
	for i := range 8 {
		h.now = t0.Add(time.Duration(10+5*i) * time.Minute)
		h.p.Push(h.pushFrame(3.5+float64(i)/10, 1))
	}
	h.run(56 * time.Minute)
	last := h.reps.reqs[len(h.reps.reqs)-1].Subscribe
	assert.Equal(t, []meshops.Delta{meshops.VoltageDelta(0.1), meshops.TemperatureDelta(4)}, last.Deltas)
}

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
