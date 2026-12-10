package relaychecks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dpup/prefab/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/meshcheck"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// Made-up keys and gateway names: nothing here is a real host's.
func key(c string) string { return strings.Repeat(c, 32) }

// fakeGateways is the relay's store: the gateway list and the settings.
type fakeGateways struct {
	recs     []*meshrelay.GatewayRecord
	err      error
	settings map[string][]byte
	setErr   error
	sets     int
}

func (f *fakeGateways) Gateways() ([]*meshrelay.GatewayRecord, error) { return f.recs, f.err }

func (f *fakeGateways) Setting(key string) ([]byte, error) {
	if v, ok := f.settings[key]; ok {
		return v, nil
	}
	return nil, meshrelay.ErrNotFound
}

func (f *fakeGateways) SetSetting(key string, value []byte) error {
	if f.setErr != nil {
		return f.setErr
	}
	if f.settings == nil {
		f.settings = map[string][]byte{}
	}
	f.settings[key] = append([]byte(nil), value...)
	f.sets++
	return nil
}

// saved is the state as it is on disk.
func (f *fakeGateways) saved(t *testing.T) savedState {
	t.Helper()
	var st savedState
	if raw, ok := f.settings[StateKey]; ok {
		require.NoError(t, json.Unmarshal(raw, &st))
	}
	return st
}

type sent struct {
	gateway, text, channel string
	priority               int
	at                     time.Time
	hint                   int // the slot hint, -1 for none
}

// fakeRelay answers SendChannelCheck and RemoveChannel from a per-gateway
// script. Its nodes put the channel in slot 2.
type fakeRelay struct {
	now   func() time.Time
	pins  map[string]string // gateway -> radio
	errs  map[string]error  // gateway -> refusal before anything is written
	added map[string]bool   // gateways whose node doesn't have the channel: it is written for the send
	left  map[string]bool   // ... and can't be taken off again
	maybe map[string]bool   // gateways whose node never answers the send
	// onWillAdd runs just before the caller is told the channel is about to
	// be written; afterWillAdd once it has answered, before the "send".
	onWillAdd    func()
	afterWillAdd func()
	calls        []sent

	unanswered  map[string]bool // gateways whose node takes the channel write and never answers it
	removeErrs  map[string]error
	onNode      map[string]bool // gateways whose node has the channel in slot 2
	removes     []meshrelay.ChannelRemoveRequest
	onRemove    func()
	afterDidAdd func()
	writes      int
}

func (f *fakeRelay) SendChannelCheck(_ context.Context, req meshrelay.ChannelCheckRequest) (meshrelay.ChannelCheck, error) {
	hint := -1
	if req.SlotHint != nil {
		hint = *req.SlotHint
	}
	f.calls = append(f.calls, sent{req.Gateway, req.Text, req.Channel, req.Priority, f.now(), hint})
	res := meshrelay.ChannelCheck{Gateway: req.Gateway, ChannelHash: "a7"}
	if err := f.errs[req.Gateway]; err != nil {
		return res, err
	}
	res.Pubkey = f.pins[req.Gateway]
	// added: the node's host does not have the channel. It is written
	// unless we left it there before (onNode).
	if f.added[req.Gateway] && !f.onNode[req.Gateway] {
		if f.onWillAdd != nil {
			f.onWillAdd()
		}
		if err := req.WillAdd(2); err != nil {
			return meshrelay.ChannelCheck{Gateway: req.Gateway, Pubkey: res.Pubkey}, err
		}
		if f.afterWillAdd != nil {
			f.afterWillAdd()
		}
		if f.onNode == nil {
			f.onNode = map[string]bool{}
		}
		if f.unanswered[req.Gateway] {
			// The write landed; its answer never came, and nothing is sent.
			f.onNode[req.Gateway] = true
			return meshrelay.ChannelCheck{Gateway: req.Gateway, Pubkey: res.Pubkey, ChannelHash: "a7", Slot: 2, SlotKnown: true,
				ChannelLeft: true}, context.DeadlineExceeded
		}
		// The node answers the write.
		f.writes++
		f.onNode[req.Gateway] = true
		res.Slot, res.SlotKnown = 2, true
		if req.DidAdd != nil {
			if err := req.DidAdd(2); err != nil {
				res.ChannelAdded = true
				res.ChannelLeft = f.left[req.Gateway] // the clear fails too
				f.onNode[req.Gateway] = res.ChannelLeft
				return res, err
			}
		}
		if f.afterDidAdd != nil {
			f.afterDidAdd()
		}
		f.onNode[req.Gateway] = false
		res.ChannelAdded = true
		res.ChannelKept = req.KeepChannel
		res.ChannelLeft = f.left[req.Gateway] || req.KeepChannel
		if res.ChannelLeft {
			f.onNode[req.Gateway] = true
		}
	}
	res.Slot, res.SlotKnown = 2, true
	at := req.Now().Truncate(time.Second)
	hash := fmt.Sprintf("%016x", len(f.calls))
	if f.maybe[req.Gateway] {
		res.MaybeSent, res.MaybeHash, res.MaybeSentAt = true, hash, at
		return res, context.DeadlineExceeded
	}
	res.Hash, res.SentAt = hash, at
	return res, nil
}

// setChannelWrites is how many times the channel was written to a node.
func (f *fakeRelay) setChannelWrites() int { return f.writes }

func (f *fakeRelay) RemoveChannel(_ context.Context, req meshrelay.ChannelRemoveRequest) (meshrelay.ChannelRemoval, error) {
	f.removes = append(f.removes, req)
	if f.onRemove != nil {
		f.onRemove()
	}
	if err := f.removeErrs[req.Gateway]; err != nil {
		return meshrelay.ChannelRemoval{}, err
	}
	if f.pins[req.Gateway] != req.Pubkey {
		return meshrelay.ChannelRemoval{}, meshrelay.ErrWrongNode
	}
	was := f.onNode[req.Gateway]
	if was && !req.Confirmed {
		return meshrelay.ChannelRemoval{Pubkey: req.Pubkey, Present: true}, nil
	}
	delete(f.onNode, req.Gateway)
	return meshrelay.ChannelRemoval{Pubkey: req.Pubkey, Removed: was}, nil
}

type grid struct {
	mu     sync.Mutex
	status int
	bodies []map[string]any
	auth   []string
	srv    *httptest.Server
}

func newGrid(t *testing.T) *grid {
	g := &grid{status: http.StatusAccepted}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		if r.URL.Path != "/api/v1/ingest/mesh.check" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		g.bodies = append(g.bodies, body)
		g.auth = append(g.auth, r.Header.Get("Authorization"))
		w.WriteHeader(g.status)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(g.srv.Close)
	return g
}

func (g *grid) checks() []map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []map[string]any
	for _, b := range g.bodies {
		for _, c := range b["checks"].([]any) {
			out = append(out, c.(map[string]any))
		}
	}
	return out
}

type world struct {
	t     *testing.T
	now   time.Time
	gws   *fakeGateways
	relay *fakeRelay
	grid  *grid
	s     *Scheduler
	ids   int
}

var day = time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)

func newFakeRelay(now func() time.Time, pins map[string]string) *fakeRelay {
	return &fakeRelay{now: now, pins: pins, errs: map[string]error{}, added: map[string]bool{}, left: map[string]bool{},
		maybe: map[string]bool{}, unanswered: map[string]bool{}, removeErrs: map[string]error{}}
}

func step(s *Scheduler) { s.Step(logging.EnsureLogger(context.Background())) }

// sameplace finds two radio keys whose place in the cycle is the same, the
// first sorting before the second.
func samePlace(period time.Duration) (x, y string) {
	seen := map[time.Duration]string{}
	for i := 0; ; i++ {
		k := fmt.Sprintf("%064x", i)
		off := Offset(k, period)
		if o, ok := seen[off]; ok {
			return o, k
		}
		seen[off] = k
	}
}

// newWorld: gateways g1..gN pinning radios, the clock at midnight UTC.
func newWorld(t *testing.T, cfg Config, pins map[string]string) *world {
	w := &world{t: t, now: day, gws: &fakeGateways{}, grid: newGrid(t)}
	w.relay = newFakeRelay(func() time.Time { return w.now }, pins)
	for gw, radio := range pins {
		w.gws.recs = append(w.gws.recs, &meshrelay.GatewayRecord{Name: gw, PinnedPubkey: radio, LastSeen: day})
	}
	cfg.GridURL, cfg.IngestToken = w.grid.srv.URL, "test-token"
	cfg.Now = func() time.Time { return w.now }
	cfg.NewID = func() string { w.ids++; return fmt.Sprintf("%08x", w.ids) }
	require.NoError(t, cfg.Validate())
	w.s = New(cfg, w.relay, w.gws)
	w.s.Step(logging.EnsureLogger(context.Background())) // starts the clock; nothing is due at the start
	return w
}

// run steps the scheduler every 15 s for d, keeping gateways' last-seen
// current.
func (w *world) run(d time.Duration) {
	for end := w.now.Add(d); w.now.Before(end); {
		w.now = w.now.Add(15 * time.Second)
		for _, r := range w.gws.recs {
			r.LastSeen = w.now
		}
		w.s.Step(logging.EnsureLogger(context.Background()))
	}
}

// A radio's place comes from its key alone: the same whoever else is
// there, inside the period, on a whole Spacing.
func TestOffsetsComeFromTheKeyAlone(t *testing.T) {
	var radios []string
	for i := 0; i < 40; i++ {
		radios = append(radios, fmt.Sprintf("%064x", i*7919))
	}
	period := 6 * time.Hour
	off := Offsets(radios, period)
	require.Len(t, off, 40)
	places := map[time.Duration]bool{}
	for r, o := range off {
		assert.True(t, o >= 0 && o < period, "inside the period: %s", o)
		assert.Zero(t, o%Spacing)
		assert.Equal(t, o, Offsets([]string{r}, period)[r], "alone or among forty")
		assert.Equal(t, o, Offset(r, period))
		places[o] = true
	}
	assert.Greater(t, len(places), 30, "spread over the period")
}

// The reviewed case: radio y has sent; within two minutes a gateway is
// paired whose radio x has the same place and sorts before y. y's place
// must not move (it used to shift one Spacing on, come due again, and y
// sent twice in one period). x's turn at that place has passed.
func TestSchedulerPlaceDoesNotMoveWhenTheListChanges(t *testing.T) {
	period := 6 * time.Hour
	x, y := samePlace(period)
	offY := Offset(y, period)
	require.Equal(t, offY, Offsets([]string{x, y}, period)[y])
	now := day.Add(offY - time.Minute)
	clock := func() time.Time { return now }
	gws := &fakeGateways{recs: []*meshrelay.GatewayRecord{{Name: "gy", PinnedPubkey: y, LastSeen: now}}}
	fr := newFakeRelay(clock, map[string]string{"gx": x, "gy": y})
	s := New(Config{PerDay: 4, Now: clock, GridURL: "http://127.0.0.1:1"}, fr, gws)
	step(s)
	now = now.Add(time.Minute + 5*time.Second)
	step(s)
	require.Len(t, fr.calls, 1)
	gws.recs = append(gws.recs, &meshrelay.GatewayRecord{Name: "gx", PinnedPubkey: x, LastSeen: now})
	for i := 0; i < 20; i++ { // the next five minutes
		now = now.Add(15 * time.Second)
		step(s)
	}
	for _, c := range fr.calls {
		t.Logf("send %s at %s", c.gateway, c.at.Format(time.TimeOnly))
	}
	assert.Len(t, fr.calls, 1, "one send in the period, whoever was paired meanwhile")
}

// Two radios whose keys give the same place take turns: over a day each
// sends half its checks, never both in one cycle, and nothing is shifted.
func TestSchedulerRadiosOnOnePlaceTakeTurns(t *testing.T) {
	x, y := samePlace(6 * time.Hour)
	w := newWorld(t, Config{}, map[string]string{"gx": x, "gy": y})
	w.run(48 * time.Hour)
	require.Len(t, w.relay.calls, 8, "eight cycles, one send each")
	n := map[string]int{}
	for i, c := range w.relay.calls {
		n[c.gateway]++
		if i > 0 {
			prev := w.relay.calls[i-1]
			assert.Equal(t, 6*time.Hour, c.at.Sub(prev.at))
			if c.at.UTC().YearDay() == prev.at.UTC().YearDay() {
				assert.NotEqual(t, prev.gateway, c.gateway, "turn about within a day")
			} else {
				assert.Equal(t, prev.gateway, c.gateway, "and the order turns over at midnight, so the hours swap from day to day")
			}
		}
	}
	assert.Equal(t, map[string]int{"gx": 4, "gy": 4}, n)
}

// Whatever the schedule says, a radio asked to send less than half a
// period ago is not asked again: here the saved state says it sent an hour
// before its place came up (a perDay changed across a restart moves every
// place).
func TestSchedulerNeverTwiceWithinHalfAPeriod(t *testing.T) {
	radio := key("a1")
	off := Offset(radio, 6*time.Hour)
	w := &world{t: t, now: day.Add(off - 10*time.Minute), gws: &fakeGateways{}, grid: newGrid(t)}
	w.relay = newFakeRelay(func() time.Time { return w.now }, map[string]string{"g1": radio})
	w.gws.recs = []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: radio, LastSeen: w.now}}
	st, _ := json.Marshal(savedState{Last: map[string]time.Time{radio: day.Add(off - time.Hour)}})
	w.gws.settings = map[string][]byte{StateKey: st}
	w.s = New(Config{GridURL: w.grid.srv.URL, IngestToken: "t", Now: func() time.Time { return w.now }}, w.relay, w.gws)
	step(w.s)
	w.run(20 * time.Minute)
	assert.Empty(t, w.relay.calls, "an hour after its last send")
	w.run(6 * time.Hour)
	assert.Len(t, w.relay.calls, 1, "the next cycle's send is made")
	// The send is saved, so a restart knows of it.
	assert.Equal(t, w.relay.calls[0].at, w.gws.saved(t).Last[radio].UTC())
}

func TestLastDue(t *testing.T) {
	period, off := 6*time.Hour, 34*time.Minute
	assert.Equal(t, day.Add(-6*time.Hour+off), lastDue(day.Add(10*time.Minute), off, period), "before today's first: yesterday's last")
	assert.Equal(t, day.Add(off), lastDue(day.Add(off), off, period))
	assert.Equal(t, day.Add(off), lastDue(day.Add(6*time.Hour+off-time.Second), off, period))
	assert.Equal(t, day.Add(18*time.Hour+off), lastDue(day.Add(23*time.Hour+59*time.Minute), off, period))
}

// A day: each radio sends perDay times, a period apart, never in the same
// minute as another, at background priority, and each is reported once.
func TestSchedulerSpacingOverADay(t *testing.T) {
	pins := map[string]string{"g1": key("a1"), "g2": key("b2"), "g3": key("c3")}
	w := newWorld(t, Config{}, pins)
	w.run(24 * time.Hour)
	require.Len(t, w.relay.calls, 12, "3 radios, 4 a day")
	byGw := map[string][]time.Time{}
	minutes := map[int64]string{}
	for _, c := range w.relay.calls {
		byGw[c.gateway] = append(byGw[c.gateway], c.at)
		assert.Equal(t, meshrelay.PriorityBackground, c.priority)
		assert.Equal(t, DefaultChannel, c.channel)
		assert.Regexp(t, `^sierra check [0-9a-f]{8}$`, c.text, "a fixed prefix and an id, nothing naming a host")
		m := c.at.Unix() / 60
		assert.Empty(t, minutes[m], "two sends in one minute")
		minutes[m] = c.gateway
	}
	for gw, at := range byGw {
		require.Len(t, at, 4, gw)
		for i := 1; i < len(at); i++ {
			assert.Equal(t, 6*time.Hour, at[i].Sub(at[i-1]), gw)
		}
	}
	got := w.grid.checks()
	require.Len(t, got, 12)
	ids := map[string]bool{}
	for _, c := range got {
		ids[c["id"].(string)] = true
		assert.Len(t, c["sender"], 64)
		assert.Len(t, c["hash"], 16)
		assert.Equal(t, DefaultChannel, c["channel"])
		assert.NotContains(t, c, "text")
		assert.NotContains(t, c, "gateway")
	}
	assert.Len(t, ids, 12)
	assert.Equal(t, "Bearer test-token", w.grid.auth[0])
	assert.Empty(t, w.s.Pending())
	assert.EqualValues(t, meshcheck.SchemaVersion, w.grid.bodies[0]["schema_version"])
}

// Busy, paused, offline, no free channel slot: the send is skipped, nothing
// is reported, and it is not made up when the gateway is free again.
func TestSchedulerSkipRules(t *testing.T) {
	for name, refusal := range map[string]error{
		"busy":    meshrelay.ErrBusy,
		"paused":  &meshrelay.UnavailableError{Code: meshrelay.ReasonHostPaused},
		"offline": &meshrelay.UnavailableError{Code: "bridge_offline"},
		"no slot": meshrelay.ErrNoFreeChannel,
		"other":   errors.New("node timeout"),
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
			w.relay.errs["g1"] = refusal
			w.run(7 * time.Hour) // one send falls due, perhaps two
			tried := len(w.relay.calls)
			require.GreaterOrEqual(t, tried, 1)
			require.LessOrEqual(t, tried, 2, "one try per send that fell due, never a retry")
			assert.Empty(t, w.grid.checks())
			assert.Empty(t, w.s.Pending())
			// Free again: no burst. The next send is the next one due.
			delete(w.relay.errs, "g1")
			w.run(30 * time.Minute)
			assert.LessOrEqual(t, len(w.relay.calls)-tried, 1)
			w.run(6 * time.Hour)
			assert.Len(t, w.grid.checks(), len(w.relay.calls)-tried)
		})
	}
}

// The gateway is taken before the send: nothing went out, nothing is
// reported.
func TestSchedulerLeasePreemptedBeforeTheSend(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.relay.errs["g1"] = fmt.Errorf("sending: %w", meshrelay.ErrLeaseEnded)
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls)
	assert.Empty(t, w.s.Pending())
	assert.Empty(t, w.grid.checks())
	assert.Empty(t, w.gws.saved(t).Last, "nothing was sent, so nothing counts as a send")
}

// The send command went to the node and its answer never came: the node
// may have transmitted. The check is NOT reported (a check that did not go
// out would give every listening receiver a miss that never happened), and
// it counts as a send for the half-period rule.
func TestSchedulerSendThatMayHaveGoneOutIsNotReported(t *testing.T) {
	radio := key("a1")
	w := newWorld(t, Config{}, map[string]string{"g1": radio})
	w.relay.maybe["g1"] = true
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls)
	assert.Empty(t, w.s.Pending())
	assert.Empty(t, w.grid.checks())
	assert.Equal(t, w.relay.calls[len(w.relay.calls)-1].at, w.gws.saved(t).Last[radio].UTC(), "it may have been on the air")
}

// The record is stamped by the relay just before the send (the scheduler
// hands its clock to the relay and reports the time the relay gives back,
// never the time it started the call).
func TestSchedulerReportsTheTimeTheRelayStamped(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.relay.added["g1"] = true
	// The channel work takes 20 s: the clock moves between the call and the stamp.
	w.relay.onWillAdd = func() { w.now = w.now.Add(20 * time.Second) }
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls)
	got := w.grid.checks()
	require.Len(t, got, len(w.relay.calls))
	assert.EqualValues(t, w.relay.calls[0].at.Add(20*time.Second).UnixMilli(), got[0]["sent_at"])
}

// A node that doesn't have the channel gets it for the send only. If it
// can't be taken off again, the removal is owed: on disk before the channel
// is written, tried before anything else, and the radio sends nothing more
// until it is made.
func TestSchedulerOwedRemoval(t *testing.T) {
	radio := key("a1")
	w := newWorld(t, Config{}, map[string]string{"g1": radio})
	w.relay.added["g1"] = true
	// Written and taken off again: nothing owed, and the slot is remembered.
	var onDisk []Owed
	w.relay.onWillAdd = func() { onDisk = w.gws.saved(t).Owed }
	w.run(7 * time.Hour)
	n := len(w.relay.calls)
	require.GreaterOrEqual(t, n, 1)
	assert.Empty(t, onDisk, "nothing owed before the first write")
	assert.Empty(t, w.s.Owed())
	assert.Empty(t, w.gws.saved(t).Owed)
	assert.Equal(t, 2, w.gws.saved(t).Slots[radio])
	assert.Empty(t, w.relay.removes)
	assert.Equal(t, -1, w.relay.calls[0].hint)

	// The next one can't be taken off. The debt is saved before the write.
	w.relay.left["g1"] = true
	w.relay.removeErrs["g1"] = meshrelay.ErrBusy
	var before, between []Owed
	w.relay.onWillAdd = func() { before = w.gws.saved(t).Owed }
	w.relay.afterWillAdd = func() { between = w.gws.saved(t).Owed }
	w.run(6 * time.Hour)
	require.Len(t, w.relay.calls, n+1)
	assert.Equal(t, 2, w.relay.calls[n].hint, "the slot used last time is looked at first")
	assert.Empty(t, before)
	require.Len(t, between, 1, "the removal owed is on disk before the channel is written or anything sent")
	assert.Equal(t, Owed{Radio: radio, Gateway: "g1", Channel: DefaultChannel, Slot: 2, Since: between[0].Since}, between[0])
	require.Len(t, w.s.Owed(), 1)
	assert.Len(t, w.grid.checks(), n+1, "the check itself was sent, and is reported")
	// It is tried about every minute, with the node and the slot named.
	require.NotEmpty(t, w.relay.removes)
	rm := w.relay.removes[0]
	assert.Equal(t, meshrelay.ChannelRemoveRequest{Gateway: "g1", Client: ClientName, Priority: meshrelay.PriorityBackground,
		Channel: DefaultChannel, Slot: 2, Pubkey: radio, Confirmed: true}, rm)
	// While it is owed the radio sends nothing.
	// (Up to five hours after the write: within the period a clear is
	// still made on trust.)
	if d := w.s.Owed()[0].Verified.Add(5 * time.Hour).Sub(w.now); d > 0 {
		w.run(d)
	}
	assert.Len(t, w.relay.calls, n+1, "no send while a removal is owed")
	assert.Greater(t, len(w.relay.removes), 60)

	// A restart: the new scheduler reads the debt and pays it first.
	delete(w.relay.removeErrs, "g1")
	w.relay.left["g1"] = false
	s2 := New(Config{GridURL: w.grid.srv.URL, IngestToken: "t", Now: func() time.Time { return w.now }}, w.relay, w.gws)
	require.True(t, w.relay.onNode["g1"])
	w.now = w.now.Add(15 * time.Second)
	step(s2)
	assert.False(t, w.relay.onNode["g1"], "taken off at the next lease")
	assert.Empty(t, s2.Owed())
	assert.Empty(t, w.gws.saved(t).Owed)
	w.s = s2
	w.run(7 * time.Hour)
	assert.Greater(t, len(w.relay.calls), n+1, "and the radio sends again")
}

// A removal owed is paid whatever the settings now say: with the gateway
// excluded, and with checks switched off altogether (Remover.Run).
func TestOwedRemovalSurvivesExclusionAndTheSettingOff(t *testing.T) {
	radio := key("a1")
	owed := func() (*fakeGateways, *fakeRelay) {
		now := day
		gws := &fakeGateways{recs: []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: radio, LastSeen: now}}}
		st, _ := json.Marshal(savedState{Owed: []Owed{{Radio: radio, Gateway: "g1", Channel: "#sierra-test", Slot: 5, Since: now, Confirmed: true, Verified: now, TrustUntil: now.Add(6 * time.Hour)}}})
		gws.settings = map[string][]byte{StateKey: st}
		fr := newFakeRelay(func() time.Time { return now }, map[string]string{"g1": radio})
		fr.onNode = map[string]bool{"g1": true}
		return gws, fr
	}
	// Excluded since.
	gws, fr := owed()
	s := New(Config{ExcludeGateways: []string{"g1"}, GridURL: "http://127.0.0.1:1", Now: func() time.Time { return day }}, fr, gws)
	step(s)
	require.Len(t, fr.removes, 1)
	assert.Equal(t, 5, fr.removes[0].Slot)
	assert.False(t, fr.onNode["g1"])
	assert.Empty(t, gws.saved(t).Owed)
	assert.Empty(t, fr.calls, "an excluded gateway still sends nothing")

	// Checks off: the remover alone, and it returns once nothing is owed.
	gws, fr = owed()
	done := make(chan struct{})
	go func() {
		NewRemover(fr, gws, func() time.Time { return day }).Run(logging.EnsureLogger(context.Background()))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the remover did not return")
	}
	assert.False(t, fr.onNode["g1"])
	assert.Empty(t, gws.saved(t).Owed)

	// The radio is on another gateway now: the removal follows the radio,
	// and is refused on a gateway that has another node.
	gws, fr = owed()
	fr.pins = map[string]string{"g1": key("b2"), "g9": radio}
	fr.onNode = map[string]bool{"g9": true}
	gws.recs = []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: key("b2")}, {Name: "g9", PinnedPubkey: radio}}
	r := NewRemover(fr, gws, func() time.Time { return day })
	r.Step(logging.EnsureLogger(context.Background()), gws.recs)
	require.Len(t, fr.removes, 1)
	assert.Equal(t, "g9", fr.removes[0].Gateway)
	assert.Empty(t, r.Owed())

	// No gateway has the radio: the debt stays.
	gws, fr = owed()
	gws.recs = nil
	r = NewRemover(fr, gws, func() time.Time { return day })
	r.Step(logging.EnsureLogger(context.Background()), nil)
	assert.Len(t, r.Owed(), 1)
	assert.Len(t, gws.saved(t).Owed, 1)
}

// If the debt cannot be saved, the channel is not written and nothing is
// sent; and with the saved state unreadable nothing is sent at all.
func TestSchedulerWritesNoChannelItCannotRecord(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.relay.added["g1"] = true
	w.gws.setErr = errors.New("disk full")
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls, "the send was tried, and stopped at the record")
	assert.Empty(t, w.grid.checks())
	assert.Empty(t, w.s.Pending())

	gws := &fakeGateways{recs: []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: key("a1"), LastSeen: day}},
		settings: map[string][]byte{StateKey: []byte("not json")}}
	now := day
	fr := newFakeRelay(func() time.Time { return now }, map[string]string{"g1": key("a1")})
	s := New(Config{GridURL: "http://127.0.0.1:1", Now: func() time.Time { return now }}, fr, gws)
	step(s)
	for end := now.Add(7 * time.Hour); now.Before(end); now = now.Add(15 * time.Second) {
		gws.recs[0].LastSeen = now
		step(s)
	}
	assert.Empty(t, fr.calls)
}

// A host that already has the channel: used and left alone. Nothing is
// recorded as owed and no removal is ever asked for.
func TestSchedulerLeavesAHostsOwnChannelAlone(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.run(24 * time.Hour)
	require.Len(t, w.relay.calls, 4)
	assert.Empty(t, w.relay.removes)
	assert.Empty(t, w.gws.saved(t).Owed)
	assert.Len(t, w.grid.checks(), 4)
}

// Check ids are 64 random bits.
func TestCheckIDs(t *testing.T) {
	s := New(Config{}, newFakeRelay(time.Now, nil), &fakeGateways{})
	a, b := s.cfg.NewID(), s.cfg.NewID()
	assert.Regexp(t, `^[0-9a-f]{16}$`, a)
	assert.NotEqual(t, a, b)
	assert.True(t, meshcheck.ValidID(a))
}

// An excluded gateway never sends, through any gateway pinning its radio,
// and a check its radio sent before it was excluded is not reported.
func TestSchedulerExclusions(t *testing.T) {
	pins := map[string]string{"g1": key("a1"), "g1-old": key("a1"), "g2": key("b2")}
	w := newWorld(t, Config{ExcludeGateways: []string{"g1"}}, pins)
	w.run(24 * time.Hour)
	require.Len(t, w.relay.calls, 4)
	for _, c := range w.relay.calls {
		assert.Equal(t, "g2", c.gateway, "neither g1 nor the other gateway pinning its radio")
	}
	for _, c := range w.grid.checks() {
		assert.Equal(t, key("b2"), c["sender"])
	}

	// Excluded between the send and the report: dropped, never posted.
	w = newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.grid.status = http.StatusServiceUnavailable
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.s.Pending())
	posted := len(w.grid.bodies)
	w.s.cfg.ExcludeGateways = []string{"g1"}
	w.grid.status = http.StatusAccepted
	w.run(10 * time.Minute)
	assert.Empty(t, w.s.Pending())
	assert.Len(t, w.grid.bodies, posted, "nothing about the excluded radio was posted")

	// The gateway list cannot be read: nobody is known not to be excluded,
	// so nothing is sent.
	w = newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.gws.err = errors.New("store closed")
	w.run(24 * time.Hour)
	assert.Empty(t, w.relay.calls)
}

// A radio on two gateways sends through the one that is there, once.
func TestSchedulerFallsBackToAnotherGatewayOfTheRadio(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g-new": key("a1"), "g-old": key("a1")})
	w.relay.errs["g-new"] = &meshrelay.UnavailableError{Code: "bridge_offline"}
	w.relay.errs["g-old"] = &meshrelay.UnavailableError{Code: "bridge_offline"}
	delete(w.relay.errs, "g-old")
	w.run(24 * time.Hour)
	assert.Len(t, w.grid.checks(), 4)
}

// The channel already on the node, or added to a free slot: both send and
// report; only the log differs.
func TestSchedulerChannelAlreadyPresentOrAdded(t *testing.T) {
	w := newWorld(t, Config{Channel: "#other-test", PerDay: 2}, map[string]string{"g1": key("a1"), "g2": key("b2")})
	w.relay.added["g1"] = true
	w.run(24 * time.Hour)
	require.Len(t, w.relay.calls, 4)
	assert.Len(t, w.grid.checks(), 4)
	assert.Equal(t, "#other-test", w.relay.calls[0].channel)
}

// A refused or failed report is kept and sent again; a 202 settles it.
func TestSchedulerKeepsAReportTheGridDidNotTake(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.grid.status = http.StatusTooManyRequests
	w.run(13 * time.Hour)
	held := w.s.Pending()
	require.Len(t, held, 2)
	w.grid.status = http.StatusAccepted
	w.run(2 * time.Minute)
	assert.Empty(t, w.s.Pending())
	last := w.grid.bodies[len(w.grid.bodies)-1]["checks"].([]any)
	assert.Len(t, last, 2, "both, in one report")
}

// Quiet hours: nothing is sent in them, and nothing is made up after.
func TestSchedulerQuietHours(t *testing.T) {
	loc := time.FixedZone("test", -8*3600)
	// 22:00 to 07:00 local is 06:00 to 15:00 UTC.
	w := newWorld(t, Config{PerDay: 24, QuietStart: 22 * 60, QuietEnd: 7 * 60, Location: loc}, map[string]string{"g1": key("a1")})
	w.run(24 * time.Hour)
	require.Len(t, w.relay.calls, 15, "24 hourly sends less the 9 quiet hours")
	for _, c := range w.relay.calls {
		h := c.at.In(loc).Hour()
		assert.False(t, h >= 22 || h < 7, "sent at %s", c.at.In(loc))
	}
}

// A restart repeats nothing: a send due before the scheduler started is
// never made, and one the loop reaches too late is skipped.
func TestSchedulerNoCatchUp(t *testing.T) {
	pins := map[string]string{"g1": key("a1")}
	off := Offsets([]string{key("a1")}, 6*time.Hour)[key("a1")]
	w := &world{t: t, now: day.Add(off + 30*time.Second), gws: &fakeGateways{}, grid: newGrid(t)}
	w.relay = newFakeRelay(func() time.Time { return w.now }, pins)
	w.gws.recs = []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: key("a1"), LastSeen: w.now}}
	w.s = New(Config{GridURL: w.grid.srv.URL, IngestToken: "t", Now: func() time.Time { return w.now }}, w.relay, w.gws)
	w.s.Step(logging.EnsureLogger(context.Background())) // started 30 s after a send was due
	w.run(10 * time.Minute)
	assert.Empty(t, w.relay.calls, "the send due before the start is not made")

	// The loop stalls across the next send by five minutes: skipped.
	w.now = day.Add(off + 6*time.Hour + 5*time.Minute)
	w.s.Step(logging.EnsureLogger(context.Background()))
	w.run(10 * time.Minute)
	assert.Empty(t, w.relay.calls)
	w.run(6 * time.Hour)
	assert.Len(t, w.relay.calls, 1)
}

func TestConfigValidate(t *testing.T) {
	assert.NoError(t, Config{}.Validate())
	assert.Error(t, Config{Channel: "sierra-test"}.Validate())
	assert.Error(t, Config{Channel: "#has space"}.Validate())
	assert.Error(t, Config{PerDay: 25}.Validate())
	// 0 is "unset": the default. The error for a bad value says so.
	assert.NoError(t, Config{PerDay: 0}.Validate())
	assert.Equal(t, DefaultPerDay, New(Config{}, newFakeRelay(time.Now, nil), &fakeGateways{}).cfg.PerDay)
	assert.ErrorContains(t, Config{PerDay: -1}.Validate(), "perDay -1 must be between 1 and 24 (unset or 0 means the default, 4)")
	assert.Error(t, Config{QuietStart: 24 * 60}.Validate())
}

// failNth is the relay's store with its n-th write refused.
type failNth struct {
	*fakeGateways
	n, writes int
}

func (f *failNth) SetSetting(k string, v []byte) error {
	f.writes++
	if f.writes == f.n {
		return errors.New("database is locked")
	}
	return f.fakeGateways.SetSetting(k, v)
}

// The reviewed case and every other single failed write: a channel is
// written to a radio and cannot be taken off for a while, then can. With
// any one write to the relay's store refused, at no moment is the channel
// on the radio without a removal owed in memory; the disk catches up on the
// next pass; and at the end the channel is off and nothing is owed.
func TestOwedRemovalSurvivesAnyOneFailedWrite(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	radio := key("a1")
	period := 6 * time.Hour
	scenario := func(t *testing.T, failAt int) int {
		now := day.Add(Offset(radio, period) - time.Minute)
		clock := func() time.Time { return now }
		inner := &fakeGateways{recs: []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: radio, LastSeen: now}}}
		st := &failNth{fakeGateways: inner, n: failAt}
		fr := newFakeRelay(clock, map[string]string{"g1": radio})
		fr.added["g1"], fr.left["g1"] = true, true
		fr.removeErrs["g1"] = meshrelay.ErrBusy
		s := New(Config{PerDay: 4, Now: clock, GridURL: "http://127.0.0.1:1"}, fr, st)
		check := func(when string) {
			t.Helper()
			if fr.onNode["g1"] && len(s.Owed()) != 1 {
				t.Fatalf("%s: the channel is on the radio and %d removals are owed in memory", when, len(s.Owed()))
			}
		}
		s.Step(ctx)
		now = now.Add(time.Minute + 5*time.Second)
		s.Step(ctx) // the send; the channel stays on the node
		check("after the send")
		for i := 0; i < 4; i++ { // the gateway is busy: removals fail
			now = now.Add(time.Minute)
			s.Step(ctx)
			check("while the removal fails")
		}
		if fr.onNode["g1"] {
			// Every pass since the failed write has tried the save again.
			disk := inner.saved(t).Owed
			if len(disk) != 1 || !disk[0].Confirmed || disk[0].Radio != radio || disk[0].Slot != 2 {
				t.Fatalf("the channel is on the radio and the disk says %+v", disk)
			}
			// A restart at this point reads the debt and pays it.
			fr2 := newFakeRelay(clock, map[string]string{"g1": radio})
			fr2.onNode = map[string]bool{"g1": true}
			s2 := New(Config{PerDay: 4, Now: clock, GridURL: "http://127.0.0.1:1"}, fr2, &fakeGateways{recs: inner.recs,
				settings: map[string][]byte{StateKey: inner.settings[StateKey]}})
			s2.Step(ctx)
			if fr2.onNode["g1"] {
				t.Fatal("a restarted scheduler did not take the channel off")
			}
		}
		delete(fr.removeErrs, "g1")
		fr.left["g1"] = false
		for i := 0; i < 4; i++ {
			now = now.Add(time.Minute)
			s.Step(ctx)
			check("once the gateway is free")
		}
		if fr.onNode["g1"] || len(s.Owed()) != 0 || len(inner.saved(t).Owed) != 0 {
			t.Fatalf("at the end: on the node %v, owed in memory %d, on disk %d", fr.onNode["g1"], len(s.Owed()), len(inner.saved(t).Owed))
		}
		return st.writes
	}
	writes := scenario(t, 0)
	require.GreaterOrEqual(t, writes, 3, "the debt before the write, the result of the send, the removal")
	for k := 1; k <= writes; k++ {
		t.Run(fmt.Sprintf("write %d of %d fails", k, writes), func(t *testing.T) { scenario(t, k) })
	}
}

// keepChannel: the channel is written once and stays. The radio goes on
// sending with it there; the debt is kept all the while, and is paid when
// keepChannel goes off, when the gateway is excluded, or when checks stop.
func TestKeptChannelIsRemovedWhenItNoLongerApplies(t *testing.T) {
	radio := key("a1")
	w := newWorld(t, Config{KeepChannel: true}, map[string]string{"g1": radio})
	w.relay.added["g1"] = true
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls)
	require.True(t, w.relay.onNode["g1"], "left on the node")
	owed := w.gws.saved(t).Owed
	require.Len(t, owed, 1)
	assert.True(t, owed[0].Kept && owed[0].Confirmed)
	// The node has it now: later sends find it, and nothing removes it.
	w.relay.added["g1"] = false
	n := len(w.relay.calls)
	w.run(12 * time.Hour)
	assert.Equal(t, n+2, len(w.relay.calls), "a kept channel does not stop the radio sending")
	assert.Empty(t, w.relay.removes)
	assert.Len(t, w.grid.checks(), n+2)

	for name, cfg := range map[string]Config{
		"keepChannel off":      {},
		"the gateway excluded": {KeepChannel: true, ExcludeGateways: []string{"g1"}},
		"another channel":      {KeepChannel: true, Channel: "#other"},
	} {
		t.Run(name, func(t *testing.T) {
			gws := &fakeGateways{recs: w.gws.recs, settings: map[string][]byte{StateKey: w.gws.settings[StateKey]}}
			fr := newFakeRelay(func() time.Time { return w.now }, map[string]string{"g1": radio})
			fr.onNode = map[string]bool{"g1": true}
			cfg.GridURL, cfg.Now = "http://127.0.0.1:1", func() time.Time { return w.now }
			s := New(cfg, fr, gws)
			step(s)
			require.Len(t, fr.removes, 1)
			assert.True(t, fr.removes[0].Confirmed)
			assert.False(t, fr.onNode["g1"])
			assert.Empty(t, gws.saved(t).Owed)
		})
	}
	// Checks off altogether: the remover alone.
	gws := &fakeGateways{recs: w.gws.recs, settings: map[string][]byte{StateKey: w.gws.settings[StateKey]}}
	fr := newFakeRelay(func() time.Time { return w.now }, map[string]string{"g1": radio})
	fr.onNode = map[string]bool{"g1": true}
	NewRemover(fr, gws, func() time.Time { return w.now }).Run(logging.EnsureLogger(context.Background()))
	assert.False(t, fr.onNode["g1"])
	assert.Empty(t, gws.saved(t).Owed)
}

// A write the node never answered: the channel may be there. If the slot
// holds it when it is next read, nothing tells our write from one the host
// made, so it is left, the debt is dropped and the operator is told. The
// radio then sends on it as on any host's own channel.
func TestUnansweredWriteIsReadNeverCleared(t *testing.T) {
	radio := key("a1")
	w := newWorld(t, Config{}, map[string]string{"g1": radio})
	w.relay.added["g1"], w.relay.unanswered["g1"] = true, true
	w.relay.removeErrs["g1"] = meshrelay.ErrBusy
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls)
	owed := w.s.Owed()
	require.Len(t, owed, 1)
	assert.False(t, owed[0].Confirmed)
	assert.Empty(t, w.grid.checks(), "nothing was sent")
	require.NotEmpty(t, w.relay.removes)
	assert.False(t, w.relay.removes[0].Confirmed, "the relay is asked to read, not to clear")
	delete(w.relay.removeErrs, "g1")
	w.run(2 * time.Minute)
	assert.True(t, w.relay.onNode["g1"], "left where it is")
	assert.Empty(t, w.s.Owed())
	assert.Empty(t, w.gws.saved(t).Owed)
}

// A debt whose channel has not been seen in place for 30 days is dropped,
// loudly: a radio no gateway has, and equally a kept channel on a radio
// that stopped sending, for which no removal is ever tried.
func TestOwedRemovalIsGivenUpAfter30DaysUnseen(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	gone, quiet := key("a1"), key("b2")
	now := day
	st, _ := json.Marshal(savedState{Owed: []Owed{
		{Radio: gone, Gateway: "g1", Channel: "#sierra-test", Slot: 5, Since: now, Confirmed: true, Verified: now, TrustUntil: now.Add(6 * time.Hour)},
		{Radio: quiet, Gateway: "g2", Channel: "#sierra-test", Slot: 3, Since: now.Add(-48 * time.Hour), Confirmed: true, Kept: true,
			Verified: now.Add(time.Hour), TrustUntil: now.Add(7 * time.Hour)},
	}})
	recs := []*meshrelay.GatewayRecord{{Name: "g2", PinnedPubkey: quiet}} // pinned, and never heard from again
	gws := &fakeGateways{recs: recs, settings: map[string][]byte{StateKey: st}}
	fr := newFakeRelay(func() time.Time { return now }, map[string]string{"g2": quiet})
	r := NewRemover(fr, gws, func() time.Time { return now })
	r.keeps = func(o Owed) bool { return o.Kept } // keepChannel is on: the kept one is never tried
	now = now.Add(30*24*time.Hour - time.Minute)
	r.Step(ctx, recs)
	require.Len(t, r.Owed(), 2)
	now = now.Add(time.Minute)
	r.Step(ctx, recs)
	require.Len(t, r.Owed(), 1, "the one no gateway has, 30 days after it was written")
	assert.Equal(t, quiet, r.Owed()[0].Radio)
	now = now.Add(time.Hour)
	r.Step(ctx, recs)
	assert.Empty(t, r.Owed(), "the kept one, 30 days after a send last found it in place")
	assert.Empty(t, gws.saved(t).Owed)
	assert.Empty(t, fr.removes, "nothing was tried for either")
}

// One pass of removals is time-boxed, so the sends that follow it in the
// same step are not pushed past their grace; the rest go on the next pass.
func TestRemovalsAreTimeBoxed(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	now := day
	var owed []Owed
	var recs []*meshrelay.GatewayRecord
	pins := map[string]string{}
	for i := 0; i < 6; i++ {
		gw, radio := fmt.Sprintf("g%d", i), fmt.Sprintf("%064x", i+1)
		owed = append(owed, Owed{Radio: radio, Gateway: gw, Channel: "#sierra-test", Slot: 2, Since: now, Confirmed: true})
		recs = append(recs, &meshrelay.GatewayRecord{Name: gw, PinnedPubkey: radio})
		pins[gw] = radio
	}
	st, _ := json.Marshal(savedState{Owed: owed})
	gws := &fakeGateways{recs: recs, settings: map[string][]byte{StateKey: st}}
	fr := newFakeRelay(func() time.Time { return now }, pins)
	for gw := range pins {
		fr.removeErrs[gw] = errors.New("node timeout")
	}
	fr.onRemove = func() { now = now.Add(10 * time.Second) } // every removal hangs for 10 s
	r := NewRemover(fr, gws, func() time.Time { return now })
	began := now
	r.Step(ctx, recs)
	assert.Len(t, fr.removes, 2, "a third would start past the budget")
	assert.LessOrEqual(t, now.Sub(began), removeBudget, "the budget is for the pass, not for each removal")
	assert.Less(t, removeBudget, sendGrace)
	// The next passes take the ones not yet tried, not the same two again.
	r.Step(ctx, recs)
	r.Step(ctx, recs)
	tried := map[string]bool{}
	for _, rm := range fr.removes {
		tried[rm.Gateway] = true
	}
	assert.Len(t, tried, 6)
	assert.Len(t, r.Owed(), 6, "a failed removal is still owed")
}

// Two radios on one place with quiet hours over half the cycles: the turn
// moves on by day as well as by send, so neither is silenced for good.
func TestTurnsMoveOnByDaySoQuietHoursStarveNobody(t *testing.T) {
	period := 6 * time.Hour
	x, _ := samePlace(period)
	off := Offset(x, period)
	// Quiet through the first and third send of each UTC day.
	quiet := map[int]bool{0: true, 2: true}
	n := map[string]int{}
	for d := 0; d < 4; d++ {
		for k := 0; k < 4; k++ {
			due := day.Add(time.Duration(d)*24*time.Hour + off + time.Duration(k)*period)
			if quiet[k] {
				continue
			}
			n[[]string{"gx", "gy"}[turn(due, period, 2)]]++
		}
	}
	assert.Equal(t, map[string]int{"gx": 4, "gy": 4}, n, "each radio has the open hours on alternate days")
}

// The reviewed crash: the process dies after the node answered the channel
// write and before SendChannelCheck returned. What is on disk at that
// moment already says the channel is confirmed ours, so the restarted
// relay clears it instead of leaving it as "maybe the host's".
func TestCrashAfterTheWriteIsAnsweredStillRemovesOurChannel(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	radio := key("a1")
	period := 6 * time.Hour
	now := day.Add(Offset(radio, period) - time.Minute)
	clock := func() time.Time { return now }
	st := &fakeGateways{recs: []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: radio, LastSeen: now}}}
	fr := newFakeRelay(clock, map[string]string{"g1": radio})
	fr.added["g1"], fr.left["g1"] = true, true // the clear never happens: the process is gone
	var disk []byte
	fr.afterDidAdd = func() { disk = append([]byte(nil), st.settings[StateKey]...) }
	s := New(Config{PerDay: 4, Now: clock, GridURL: "http://127.0.0.1:1"}, fr, st)
	s.Step(ctx)
	now = now.Add(time.Minute + 5*time.Second)
	s.Step(ctx)
	require.NotNil(t, disk)
	var at savedState
	require.NoError(t, json.Unmarshal(disk, &at))
	require.Len(t, at.Owed, 1)
	assert.True(t, at.Owed[0].Confirmed, "saved as soon as the node answered, before the send")

	fr2 := newFakeRelay(clock, map[string]string{"g1": radio})
	fr2.onNode = map[string]bool{"g1": true}
	s2 := New(Config{PerDay: 4, Now: clock, GridURL: "http://127.0.0.1:1"}, fr2, &fakeGateways{recs: st.recs, settings: map[string][]byte{StateKey: disk}})
	now = now.Add(2 * time.Minute)
	s2.Step(ctx)
	require.Len(t, fr2.removes, 1)
	assert.True(t, fr2.removes[0].Confirmed)
	assert.False(t, fr2.onNode["g1"], "our channel is off the radio")
	assert.Empty(t, s2.Owed())
}

// The confirmation cannot be saved: the channel is taken off again and
// nothing is sent or reported.
func TestNoSendWhenTheConfirmationCannotBeSaved(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	radio := key("a1")
	now := day.Add(Offset(radio, 6*time.Hour) - time.Minute)
	clock := func() time.Time { return now }
	inner := &fakeGateways{recs: []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: radio, LastSeen: now}}}
	st := &failNth{fakeGateways: inner, n: 2} // 1: the debt; 2: the confirmation
	fr := newFakeRelay(clock, map[string]string{"g1": radio})
	fr.added["g1"] = true
	s := New(Config{PerDay: 4, Now: clock, GridURL: "http://127.0.0.1:1"}, fr, st)
	s.Step(ctx)
	now = now.Add(time.Minute + 5*time.Second)
	s.Step(ctx)
	require.Len(t, fr.calls, 1)
	assert.False(t, fr.onNode["g1"])
	assert.Empty(t, s.Owed())
	s.mu.Lock()
	assert.Empty(t, s.pending, "nothing was sent, so nothing is reported")
	s.mu.Unlock()
}

// keepChannel, and the host deletes the channel the relay left: that is a
// no. It is not written again, the radio sends no checks, and the mark
// survives a restart until the operator names the gateway in checks.retry.
func TestKeptChannelDeletedByItsHostIsNeverWrittenAgain(t *testing.T) {
	radio := key("a1")
	w := newWorld(t, Config{KeepChannel: true}, map[string]string{"g1": radio})
	w.relay.added["g1"] = true
	writes := 0
	w.relay.onWillAdd = func() { writes++ }
	w.run(13 * time.Hour)
	require.Equal(t, 1, writes)
	sends := len(w.grid.checks())
	require.GreaterOrEqual(t, sends, 2, "it sends on the channel it left")
	owed := w.gws.saved(t).Owed
	require.Len(t, owed, 1)
	assert.Equal(t, w.relay.calls[len(w.relay.calls)-1].at, owed[0].Verified, "each send that finds it in place renews the trust")

	delete(w.relay.onNode, "g1") // the host removes it in their app
	w.run(24 * time.Hour)
	assert.Equal(t, 1, w.relay.setChannelWrites(), "never written again")
	assert.Len(t, w.grid.checks(), sends, "and it sends no more checks")
	saved := w.gws.saved(t)
	assert.Empty(t, saved.Owed, "nothing of ours is on the radio")
	assert.Contains(t, saved.Declined, radio)
	calls := len(w.relay.calls)
	w.run(24 * time.Hour)
	assert.Len(t, w.relay.calls, calls, "a declined radio is not even asked")

	// A restart keeps the mark; checks.retry lifts it, once.
	for name, tc := range map[string]struct {
		retry []string
		sends bool
	}{"restart": {nil, false}, "checks.retry": {[]string{"g1"}, true}} {
		t.Run(name, func(t *testing.T) {
			now := w.now
			clock := func() time.Time { return now }
			gws := &fakeGateways{recs: w.gws.recs, settings: map[string][]byte{StateKey: w.gws.settings[StateKey]}}
			fr := newFakeRelay(clock, map[string]string{"g1": radio})
			fr.added["g1"] = true
			s := New(Config{KeepChannel: true, PerDay: 4, Retry: tc.retry, Now: clock, GridURL: "http://127.0.0.1:1"}, fr, gws)
			for i := 0; i < 8*60; i++ {
				now = now.Add(time.Minute)
				for _, g := range gws.recs {
					g.LastSeen = now
				}
				s.Step(logging.EnsureLogger(context.Background()))
			}
			assert.Equal(t, tc.sends, len(fr.calls) > 0)
			assert.Equal(t, tc.sends, fr.onNode["g1"])
			_, still := gws.saved(t).Declined[radio]
			assert.Equal(t, !tc.sends, still)
		})
	}
}

// Transient mode: a channel that vanished between the write and the clear
// is a paid debt, nothing more. The radio goes on sending.
func TestTransientChannelThatVanishedIsJustPaid(t *testing.T) {
	radio := key("a1")
	w := newWorld(t, Config{}, map[string]string{"g1": radio})
	w.relay.added["g1"], w.relay.left["g1"] = true, true
	w.run(7 * time.Hour)
	delete(w.relay.onNode, "g1")
	w.relay.left["g1"] = false
	w.run(12 * time.Hour)
	saved := w.gws.saved(t)
	assert.Empty(t, saved.Owed)
	assert.Empty(t, saved.Declined)
	assert.GreaterOrEqual(t, len(w.grid.checks()), 2)
}

// A confirmed debt is cleared on trust only while the channel was seen in
// place within a period. After that the host may have deleted ours and put
// the same channel back in the same slot: the slot is read, a channel found
// there is left, the debt dropped.
func TestConfirmedDebtIsNotClearedOnTrustAfterAPeriod(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	radio := key("a1")
	for name, late := range map[string]bool{"within a period": false, "after it": true} {
		t.Run(name, func(t *testing.T) {
			now := day
			st, _ := json.Marshal(savedState{Owed: []Owed{{Radio: radio, Gateway: "g1", Channel: "#sierra-test", Slot: 2, Since: now,
				Confirmed: true, Verified: now, TrustUntil: now.Add(6*time.Hour + 2*sendGrace)}}})
			recs := []*meshrelay.GatewayRecord{{Name: "g1", PinnedPubkey: radio}}
			gws := &fakeGateways{recs: recs, settings: map[string][]byte{StateKey: st}}
			fr := newFakeRelay(func() time.Time { return now }, map[string]string{"g1": radio})
			fr.onNode = map[string]bool{"g1": true}
			r := NewRemover(fr, gws, func() time.Time { return now })
			now = now.Add(5 * time.Hour)
			if late {
				now = now.Add(2 * time.Hour)
			}
			r.Step(ctx, recs)
			require.Len(t, fr.removes, 1)
			assert.Equal(t, !late, fr.removes[0].Confirmed)
			assert.Equal(t, late, fr.onNode["g1"], "left where it is once it can no longer be told from the host's")
			assert.Empty(t, r.Owed())
			assert.Empty(t, gws.saved(t).Owed)
		})
	}
}
