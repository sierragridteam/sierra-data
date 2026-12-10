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

type fakeGateways struct {
	recs []*meshrelay.GatewayRecord
	err  error
}

func (f *fakeGateways) Gateways() ([]*meshrelay.GatewayRecord, error) { return f.recs, f.err }

type sent struct {
	gateway, text, channel string
	priority               int
	at                     time.Time
}

// fakeRelay answers SendChannelCheck from a per-gateway script.
type fakeRelay struct {
	now   func() time.Time
	pins  map[string]string // gateway -> radio
	errs  map[string]error  // gateway -> refusal
	added map[string]bool   // gateways whose node gets the channel added
	calls []sent
}

func (f *fakeRelay) SendChannelCheck(_ context.Context, req meshrelay.ChannelCheckRequest) (meshrelay.ChannelCheck, error) {
	f.calls = append(f.calls, sent{req.Gateway, req.Text, req.Channel, req.Priority, f.now()})
	if err := f.errs[req.Gateway]; err != nil {
		return meshrelay.ChannelCheck{Gateway: req.Gateway}, err
	}
	return meshrelay.ChannelCheck{Gateway: req.Gateway, Pubkey: f.pins[req.Gateway], Hash: fmt.Sprintf("%016x", len(f.calls)),
		ChannelHash: "a7", SentAt: f.now().Truncate(time.Second), ChannelAdded: f.added[req.Gateway]}, nil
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

// newWorld: gateways g1..gN pinning radios, the clock at midnight UTC.
func newWorld(t *testing.T, cfg Config, pins map[string]string) *world {
	w := &world{t: t, now: day, gws: &fakeGateways{}, grid: newGrid(t)}
	w.relay = &fakeRelay{now: func() time.Time { return w.now }, pins: pins, errs: map[string]error{}, added: map[string]bool{}}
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

func TestOffsetsNeverShareAMinute(t *testing.T) {
	var radios []string
	for i := 0; i < 40; i++ {
		radios = append(radios, fmt.Sprintf("%064x", i*7919))
	}
	period := 6 * time.Hour
	off := Offsets(radios, period)
	require.Len(t, off, 40)
	seen := map[time.Duration]string{}
	for r, o := range off {
		assert.True(t, o >= 0 && o < period, "inside the period: %s", o)
		assert.Zero(t, o%Spacing)
		assert.Empty(t, seen[o], "two radios at %s", o)
		seen[o] = r
	}
	// The same radios in another order get the same places.
	rev := append([]string(nil), radios...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	assert.Equal(t, off, Offsets(rev, period))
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

// The gateway is taken while the node is sending: whether the message went
// out is unknown, so the check is not reported.
func TestSchedulerLeasePreemptedMidSend(t *testing.T) {
	w := newWorld(t, Config{}, map[string]string{"g1": key("a1")})
	w.relay.errs["g1"] = fmt.Errorf("sending: %w", meshrelay.ErrLeaseEnded)
	w.run(7 * time.Hour)
	require.NotEmpty(t, w.relay.calls)
	assert.Empty(t, w.s.Pending())
	assert.Empty(t, w.grid.checks())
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
	w.relay = &fakeRelay{now: func() time.Time { return w.now }, pins: pins, errs: map[string]error{}, added: map[string]bool{}}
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
	assert.Error(t, Config{QuietStart: 24 * 60}.Validate())
}
