package relayheard

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/meshheard"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

const (
	radioA = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	radioB = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	radioX = "ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55"
)

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

type fakeGateways struct {
	mu   sync.Mutex
	recs []*meshrelay.GatewayRecord
	err  error
}

func (g *fakeGateways) Gateways() ([]*meshrelay.GatewayRecord, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.recs, g.err
}

func (g *fakeGateways) set(recs []*meshrelay.GatewayRecord, err error) {
	g.mu.Lock()
	g.recs, g.err = recs, err
	g.mu.Unlock()
}

// hangingGateways blocks in Gateways while hang is set, until release.
type hangingGateways struct {
	*fakeGateways
	hang    atomic.Bool
	calls   atomic.Int64
	release chan struct{}
}

func (g *hangingGateways) Gateways() ([]*meshrelay.GatewayRecord, error) {
	g.calls.Add(1)
	if g.hang.Load() {
		<-g.release
	}
	return g.fakeGateways.Gateways()
}

// panickingGateways panics in Gateways once told to.
type panickingGateways struct {
	*fakeGateways
	panic atomic.Bool
}

func (g *panickingGateways) Gateways() ([]*meshrelay.GatewayRecord, error) {
	if g.panic.Load() {
		panic("gateway store bug")
	}
	return g.fakeGateways.Gateways()
}

func gateways() *fakeGateways {
	return &fakeGateways{recs: []*meshrelay.GatewayRecord{
		{Name: "arnold", PinnedPubkey: radioA},
		{Name: "dorrington", PinnedPubkey: radioB},
		{Name: "private", PinnedPubkey: radioX},
		// The private host's radio, moved to a second computer.
		{Name: "private-new", PinnedPubkey: radioX},
	}}
}

func heard(gateway, pubkey string, seq uint64, n int) meshrelay.Heard {
	h := meshrelay.Heard{Gateway: gateway, Pubkey: pubkey, Boot: "boot-1", Seq: seq,
		From: t0.Add(time.Duration(seq) * time.Minute), To: t0.Add(time.Duration(seq+1) * time.Minute), Lost: 1}
	for i := 0; i < n; i++ {
		var r meshrelay.HeardRecord
		r.Index = i
		r.At = h.From.UnixMilli() + int64(i)
		r.Hash, r.Route, r.Kind, r.Hops, r.HashSize, r.Path = "0123456789abcdef", 1, 5, 2, 1, "a1b2"
		r.SNR, r.RSSI, r.Channel = 6.25, -98, "7f"
		h.Packets = append(h.Packets, r)
	}
	return h
}

// grid is a stand-in for the Grid's ingest endpoint.
type grid struct {
	mu       sync.Mutex
	statuses []int // answered in order; 202 once used up
	retry    string
	refuse   string // a report whose body contains this is answered refuseAs
	refuseAs int
	bodies   []string
	auth     []string
	paths    []string
}

func (g *grid) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	g.mu.Lock()
	g.bodies = append(g.bodies, string(b))
	g.auth = append(g.auth, r.Header.Get("Authorization"))
	g.paths = append(g.paths, r.Method+" "+r.URL.Path)
	status := http.StatusAccepted
	if len(g.statuses) > 0 {
		status, g.statuses = g.statuses[0], g.statuses[1:]
	}
	if g.refuse != "" && strings.Contains(string(b), g.refuse) {
		status = g.refuseAs
	}
	retry := g.retry
	g.mu.Unlock()
	if retry != "" && status != http.StatusAccepted {
		w.Header().Set("Retry-After", retry)
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"accepted":1}`))
}

func (g *grid) reports(t *testing.T) []report {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []report
	for _, b := range g.bodies {
		var r report
		require.NoError(t, json.Unmarshal([]byte(b), &r))
		out = append(out, r)
	}
	return out
}

func forwarder(t *testing.T, g *grid, gws Gateways, mut ...func(*Config)) *Forwarder {
	t.Helper()
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	cfg := Config{GridURL: srv.URL + "/", IngestToken: "tok", ExcludeGateways: []string{"private"},
		Now: func() time.Time { return t0.Add(time.Hour) }}
	for _, m := range mut {
		m(&cfg)
	}
	f := New(cfg, gws)
	// As between Run's start and its stop; the tests drive step themselves.
	f.setAccepting(true)
	return f
}

func TestForwardsWhatWasHeardWithoutTheGateway(t *testing.T) {
	g := &grid{}
	f := forwarder(t, g, gateways())
	require.NoError(t, f.Heard(heard("arnold", strings.ToUpper(radioA), 1, 2)))
	require.NoError(t, f.Heard(heard("dorrington", radioB, 1, 0))) // listened, heard nothing
	assert.Equal(t, 2, f.Queued())

	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	assert.Zero(t, f.Queued())

	assert.Equal(t, []string{"POST /api/v1/ingest/mesh.heard"}, g.paths)
	assert.Equal(t, []string{"Bearer tok"}, g.auth)
	for _, name := range []string{"arnold", "dorrington", "gateway"} {
		assert.NotContains(t, g.bodies[0], name, "a receiver is its radio, never a gateway")
	}
	reps := g.reports(t)
	require.Len(t, reps, 1)
	assert.Equal(t, 1, reps[0].SchemaVersion)
	require.Len(t, reps[0].Messages, 2)
	m := reps[0].Messages[0]
	assert.Equal(t, radioA, m.Receiver)
	assert.Equal(t, "boot-1", m.Boot)
	assert.EqualValues(t, 1, m.Seq)
	assert.Equal(t, t0.Add(time.Minute).UnixMilli(), m.From)
	assert.Equal(t, t0.Add(2*time.Minute).UnixMilli(), m.To)
	assert.Equal(t, 1, m.Lost)
	require.Len(t, m.Packets, 2)
	assert.Equal(t, packet{Idx: 1, At: m.From + 1, Hash: "0123456789abcdef", Route: 1, Kind: 5, Hops: 2,
		HashSize: 1, Path: "a1b2", SNR: 6.25, RSSI: -98, Channel: "7f"}, m.Packets[1])
	// An empty stretch is sent as one: `packets` is there, and empty.
	assert.Contains(t, g.bodies[0], `"packets":[]`)

	// Nothing queued: nothing posted.
	ok = f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	assert.Len(t, g.paths, 1)
}

// An excluded gateway's records are acknowledged and go nowhere, through
// that gateway or any other that pins the same radio.
func TestExcludedHostsNeverLeaveTheRelay(t *testing.T) {
	g := &grid{}
	f := forwarder(t, g, gateways())
	require.NoError(t, f.Heard(heard("private", radioX, 1, 3)), "acknowledged, so the bridge lets go of it")
	require.NoError(t, f.Heard(heard("private-new", radioX, 1, 3)), "the same radio through another gateway")
	// Excluded by name alone, whatever radio it reports.
	require.NoError(t, f.Heard(heard("private", radioB, 2, 1)))
	assert.Zero(t, f.Queued())
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.Len(t, g.bodies, 1)
	assert.NotContains(t, g.bodies[0], radioX)
	assert.NotContains(t, g.bodies[0], radioB)
}

// A radio that becomes excluded while its messages wait is taken out of
// the queue before the next report.
func TestQueuedMessagesOfANewlyExcludedRadioAreDropped(t *testing.T) {
	g := &grid{}
	gws := gateways()
	f := forwarder(t, g, gws)
	require.NoError(t, f.Heard(heard("dorrington", radioB, 1, 1)))
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	// The excluded gateway is re-pinned to dorrington's radio.
	gws.set([]*meshrelay.GatewayRecord{{Name: "arnold", PinnedPubkey: radioA},
		{Name: "dorrington", PinnedPubkey: radioB}, {Name: "private", PinnedPubkey: radioB}}, nil)
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.Len(t, g.bodies, 1)
	assert.NotContains(t, g.bodies[0], radioB)
	assert.Contains(t, g.bodies[0], radioA)
	assert.Zero(t, f.Queued())
}

// Until the gateway list has been read nobody can say who is excluded, so
// nothing is taken: the bridges keep their messages.
func TestNothingIsTakenBeforeTheGatewaysAreKnown(t *testing.T) {
	g := &grid{}
	gws := gateways()
	recs := gws.recs
	gws.set(nil, errors.New("store is away"))
	f := forwarder(t, g, gws)
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 1, 1)), ErrNotReady)
	assert.Zero(t, f.Queued())

	gws.set(recs, nil)
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	require.NoError(t, f.Heard(heard("private", radioX, 1, 1)))
	assert.Equal(t, 1, f.Queued())

	// A later failure: who is excluded may have changed, so nothing is
	// sent. Heard still queues (against the sets it had, and the next good
	// read filters the queue again) until the queue is full.
	gws.set(nil, errors.New("store is away"))
	ok = f.step(context.Background(), time.Second).ok
	require.False(t, ok)
	assert.Empty(t, g.bodies, "nothing leaves while the gateway list cannot be read")
	require.NoError(t, f.Heard(heard("private-new", radioX, 2, 1)))
	require.NoError(t, f.Heard(heard("arnold", radioA, 2, 1)))
	assert.Equal(t, 2, f.Queued())

	gws.set(recs, nil)
	ok = f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.Len(t, g.bodies, 1)
	assert.Zero(t, f.Queued())
}

// The read of the gateway list is bounded: one that hangs stops posting,
// it does not stop the forwarder, and no second read piles up behind it.
func TestAHungGatewayListStopsPostingNotTheForwarder(t *testing.T) {
	g := &grid{}
	gws := &hangingGateways{fakeGateways: gateways(), release: make(chan struct{})}
	f := forwarder(t, g, gws)
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	gws.hang.Store(true)
	for i := 0; i < 3; i++ {
		start := time.Now()
		ok := f.step(context.Background(), 20*time.Millisecond).ok
		require.False(t, ok)
		assert.Less(t, time.Since(start), 2*time.Second)
	}
	assert.Empty(t, g.bodies)
	assert.EqualValues(t, 2, gws.calls.Load(), "New's read, and one that hangs: not one per step")

	gws.hang.Store(false)
	close(gws.release)
	require.Eventually(t, func() bool { return f.step(context.Background(), time.Second).ok && f.Queued() == 0 },
		5*time.Second, 10*time.Millisecond)
	assert.Len(t, g.bodies, 1)
}

// A radio that becomes excluded while a report holding its messages is
// being retried is gone from the next attempt.
func TestAnExcludedRadioLeavesABatchBeingRetried(t *testing.T) {
	g := &grid{statuses: []int{503}}
	gws := gateways()
	f := forwarder(t, g, gws)
	require.NoError(t, f.Heard(heard("dorrington", radioB, 1, 1)))
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	ok := f.step(context.Background(), time.Second).ok
	require.False(t, ok)
	require.Contains(t, g.bodies[0], radioB)

	gws.set([]*meshrelay.GatewayRecord{{Name: "arnold", PinnedPubkey: radioA},
		{Name: "dorrington", PinnedPubkey: radioB}, {Name: "private", PinnedPubkey: strings.ToUpper(radioB)}}, nil)
	ok = f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.Len(t, g.bodies, 2)
	assert.NotContains(t, g.bodies[1], radioB)
	assert.Contains(t, g.bodies[1], radioA)
}

func TestAFullQueueLeavesMessagesWithTheBridge(t *testing.T) {
	g := &grid{statuses: []int{http.StatusServiceUnavailable}}
	f := forwarder(t, g, gateways(), func(c *Config) { c.QueueSize = 3 })
	for seq := uint64(1); seq <= 3; seq++ {
		require.NoError(t, f.Heard(heard("arnold", radioA, seq, 1)))
	}
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 4, 1)), ErrQueueFull)
	// An excluded host's message is still acknowledged: it was never going
	// to be queued.
	require.NoError(t, f.Heard(heard("private", radioX, 1, 1)))
	assert.Equal(t, 3, f.Queued())

	// The Grid is down: still full.
	ok := f.step(context.Background(), time.Second).ok
	require.False(t, ok)
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 4, 1)), ErrQueueFull)

	// It comes back: the queue drains and the bridge's resend is taken.
	ok = f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.NoError(t, f.Heard(heard("arnold", radioA, 4, 1)))
	assert.Equal(t, 1, f.Queued())
}

// A report the Grid did not take is sent again, whole and in order, and
// what was queued meanwhile follows it.
func TestAFailedPostLosesNothing(t *testing.T) {
	for name, status := range map[string]int{"unavailable": 503, "rate limited": 429, "unauthorized": 401, "old grid": 404,
		"refused envelope": 400, "unprocessable": 422} {
		t.Run(name, func(t *testing.T) {
			g := &grid{statuses: []int{status, status}, retry: "40"}
			f := forwarder(t, g, gateways())
			require.NoError(t, f.Heard(heard("arnold", radioA, 1, 2)))
			require.NoError(t, f.Heard(heard("arnold", radioA, 2, 1)))

			res := f.step(context.Background(), time.Second)
			require.False(t, res.ok)
			assert.Equal(t, 40*time.Second, res.retryAfter)
			assert.Equal(t, status == 429, res.limited)
			assert.Equal(t, 2, f.Queued())
			require.NoError(t, f.Heard(heard("dorrington", radioB, 1, 1)))
			ok := f.step(context.Background(), time.Second).ok
			require.False(t, ok)
			assert.Equal(t, 3, f.Queued())

			ok = f.step(context.Background(), time.Second).ok
			require.True(t, ok)
			assert.Zero(t, f.Queued())
			reps := g.reports(t)
			require.Len(t, reps, 3)
			assert.Len(t, reps[0].Messages, 2)
			require.Len(t, reps[2].Messages, 3)
			assert.EqualValues(t, 1, reps[2].Messages[0].Seq)
			assert.EqualValues(t, 2, reps[2].Messages[1].Seq)
			assert.Equal(t, radioB, reps[2].Messages[2].Receiver)
		})
	}
}

func TestAnUnreachableGridLosesNothing(t *testing.T) {
	g := &grid{}
	srv := httptest.NewServer(g)
	url := srv.URL
	srv.Close()
	f := New(Config{GridURL: url, IngestToken: "tok"}, gateways())
	f.setAccepting(true)
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	ok := f.step(context.Background(), time.Second).ok
	require.False(t, ok)
	assert.Equal(t, 1, f.Queued())
}

// Only a 413 is about the report's size: it is halved, and what fits is
// delivered in order. When the halving ends on one ordinary message that is
// still answered 413, the message is not what is wrong: it stays, with
// everything behind it. (A message that is itself over the size rules is
// dropped alone: TestAMessageOverTheRecordLimitIsDroppedAlone.)
func TestOnlyATooLargeReportIsHalved(t *testing.T) {
	g := &grid{refuse: `"boot":"poison"`, refuseAs: http.StatusRequestEntityTooLarge}
	f := forwarder(t, g, gateways(), func(c *Config) { c.MaxMessages = 16 })
	for seq := uint64(1); seq <= 40; seq++ {
		h := heard("arnold", radioA, seq, 1)
		if seq == 11 {
			h.Boot = "poison"
		}
		require.NoError(t, f.Heard(h))
	}
	for i := 0; f.Queued() > 30; i++ {
		require.Less(t, i, 40, "what is ahead of it drains")
		require.True(t, f.step(context.Background(), time.Second).ok)
	}
	for i := 0; i < 3; i++ {
		assert.False(t, f.step(context.Background(), time.Second).ok)
	}
	assert.Equal(t, 30, f.Queued(), "the message answered 413 alone is kept, and those behind it")
	var got []uint64
	g.mu.Lock()
	bodies := append([]string(nil), g.bodies...)
	g.mu.Unlock()
	for _, b := range bodies {
		if strings.Contains(b, `"boot":"poison"`) {
			continue // refused
		}
		var r report
		require.NoError(t, json.Unmarshal([]byte(b), &r))
		for _, m := range r.Messages {
			got = append(got, m.Seq)
		}
	}
	assert.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, got)
}

// A 400 or 422 is never a message's fault (the Grid skips a bad message
// and answers 202): it is the envelope, the server or a proxy. Nothing is
// dropped and the report is not cut up: it is kept whole and tried again.
func TestARefusalNoMessageCausesDropsNothing(t *testing.T) {
	for name, status := range map[string]int{"bad request": 400, "unprocessable": 422} {
		t.Run(name, func(t *testing.T) {
			g := &grid{}
			for i := 0; i < 5; i++ {
				g.statuses = append(g.statuses, status)
			}
			f := forwarder(t, g, gateways(), func(c *Config) { c.MaxMessages = 16 })
			for seq := uint64(1); seq <= 40; seq++ {
				require.NoError(t, f.Heard(heard("arnold", radioA, seq, 1)))
			}
			for i := 0; i < 5; i++ {
				res := f.step(context.Background(), time.Second)
				require.False(t, res.ok)
				require.False(t, res.limited)
				require.Equal(t, 40, f.Queued(), "nothing is dropped")
			}
			reps := g.reports(t)
			require.Len(t, reps, 5, "one post a step: no halving")
			for _, r := range reps {
				assert.Len(t, r.Messages, 16, "the report is not cut up")
			}
			// The Grid is put right: everything arrives, in order.
			for f.Queued() > 0 {
				require.True(t, f.step(context.Background(), time.Second).ok)
			}
			var got []uint64
			for _, r := range g.reports(t)[5:] {
				for _, m := range r.Messages {
					got = append(got, m.Seq)
				}
			}
			require.Len(t, got, 40)
			assert.EqualValues(t, 1, got[0])
			assert.EqualValues(t, 40, got[39])
		})
	}
}

// The stop against a Grid that refuses every report (a schema version, a
// stream not enabled): one try, and every message is still queued. It used
// to drop all 2,000, one at a time, in 4,005 posts.
func TestStoppingAgainstARefusingGridDropsNothing(t *testing.T) {
	g := &grid{}
	for i := 0; i < 10000; i++ {
		g.statuses = append(g.statuses, http.StatusBadRequest)
	}
	f := forwarder(t, g, gateways(), func(c *Config) { c.Interval, c.QueueSize = time.Hour, 2000 })
	f.setAccepting(false)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	require.Eventually(t, func() bool { return f.Heard(heard("arnold", radioA, 1, 1)) == nil }, 5*time.Second, time.Millisecond)
	for seq := uint64(2); seq <= 2000; seq++ {
		require.NoError(t, f.Heard(heard("arnold", radioA, seq, 1)))
	}
	cancel()
	<-done
	assert.Equal(t, 2000, f.Queued(), "messages nothing is wrong with are not dropped")
	assert.Len(t, g.reports(t), 1, "a refusal ends the flush")
}

// slowGateways takes `each` for a read and tells when one begins.
type slowGateways struct {
	*fakeGateways
	each  atomic.Int64
	began chan struct{}
}

func (g *slowGateways) Gateways() ([]*meshrelay.GatewayRecord, error) {
	select {
	case g.began <- struct{}{}:
	default:
	}
	time.Sleep(time.Duration(g.each.Load()))
	return g.fakeGateways.Gateways()
}

// The stop's deadline counts from the stop signal. A step that is reading
// the gateway list when the signal comes gives up on the read at once (it
// cannot be cancelled, so it is left pending), and the flush gets what
// remains. Run used to finish the read first and only then start counting,
// returning after RefreshTimeout + StopTimeout: 13 s against the 10 s the
// relay waits for its workers. Scaled here: reads of 500 ms, 600 ms to stop
// (finishing the read first took a second).
func TestTheStopDeadlineCountsFromTheSignal(t *testing.T) {
	g := &grid{retry: "1"}
	for i := 0; i < 100; i++ {
		g.statuses = append(g.statuses, http.StatusTooManyRequests)
	}
	gws := &slowGateways{fakeGateways: gateways(), began: make(chan struct{}, 1)}
	const stop = 600 * time.Millisecond
	f := forwarder(t, g, gws, func(c *Config) {
		c.Interval, c.RefreshTimeout, c.StopTimeout = 20*time.Millisecond, 550*time.Millisecond, stop
	})
	f.setAccepting(false)
	gws.each.Store(int64(500 * time.Millisecond))
	select {
	case <-gws.began: // New's read
	default:
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	require.Eventually(t, func() bool { return f.Heard(heard("arnold", radioA, 1, 1)) == nil }, 5*time.Second, time.Millisecond)
	<-gws.began // a step's read has just begun
	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop")
	}
	took := time.Since(start)
	assert.Less(t, took, stop+250*time.Millisecond, "Run returns within StopTimeout of the signal")
	assert.Equal(t, 1, f.Queued())
}

// The stop has one deadline for everything: a gateway list that does not
// answer uses it up, and nothing is posted.
func TestTheStopDeadlineCoversTheGatewayRead(t *testing.T) {
	g := &grid{}
	gws := &hangingGateways{fakeGateways: gateways(), release: make(chan struct{})}
	defer close(gws.release)
	f := forwarder(t, g, gws, func(c *Config) { c.StopTimeout, c.RefreshTimeout = 60*time.Millisecond, time.Minute })
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	gws.hang.Store(true)
	start := time.Now()
	f.flush(context.Background())
	assert.Less(t, time.Since(start), 5*time.Second, "not RefreshTimeout: what is left of StopTimeout")
	assert.Empty(t, g.bodies)
	assert.Equal(t, 1, f.Queued())
}

// A read of the gateway list that timed out answers later, with the list
// as it was when it began. A step never posts on that: a radio excluded in
// between would leave the relay.
func TestALateGatewayReadIsNotTakenAsCurrent(t *testing.T) {
	g := &grid{}
	gws := &hangingGateways{fakeGateways: gateways(), release: make(chan struct{})}
	f := forwarder(t, g, gws)
	require.NoError(t, f.Heard(heard("dorrington", radioB, 1, 1)))
	gws.hang.Store(true)
	require.False(t, f.step(context.Background(), 20*time.Millisecond).ok, "the read has not answered")
	// The slow read answers with the list it read; meanwhile the excluded
	// gateway is pinned to dorrington's radio.
	gws.hang.Store(false)
	gws.set([]*meshrelay.GatewayRecord{{Name: "dorrington", PinnedPubkey: radioB}, {Name: "private", PinnedPubkey: radioB}}, nil)
	close(gws.release)
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.pending != nil && len(f.pending.ch) == 1
	}, 5*time.Second, time.Millisecond, "the old read has answered")
	require.True(t, f.step(context.Background(), time.Second).ok)
	assert.Empty(t, g.bodies, "the step read the list again and dropped the excluded radio's message")
	assert.Zero(t, f.Queued())
	assert.EqualValues(t, 3, gws.calls.Load(), "New's, the slow one, and a fresh one in the step that could post")
}

// A read that never returns does not stop reads for good: after
// abandonReadAfter timeouts it is parked and a fresh one started. Only one
// is ever parked.
func TestAGatewayReadThatNeverReturnsIsAbandoned(t *testing.T) {
	g := &grid{}
	gws := &hangingGateways{fakeGateways: gateways(), release: make(chan struct{})}
	defer close(gws.release)
	f := forwarder(t, g, gws, func(c *Config) { c.RefreshTimeout = 10 * time.Millisecond })
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	gws.hang.Store(true)
	require.False(t, f.step(context.Background(), 10*time.Millisecond).ok)
	require.False(t, f.step(context.Background(), 10*time.Millisecond).ok, "still out, not yet abandoned: fail closed, no new read")
	require.EqualValues(t, 2, gws.calls.Load())
	time.Sleep(abandonReadAfter * 10 * time.Millisecond)
	// The second read hangs as well: now two are out, and no third starts.
	require.False(t, f.step(context.Background(), 10*time.Millisecond).ok)
	require.EqualValues(t, 3, gws.calls.Load(), "the first is parked, a fresh one started")
	time.Sleep(abandonReadAfter * 10 * time.Millisecond)
	for i := 0; i < 3; i++ {
		require.ErrorIs(t, f.refresh(context.Background(), 10*time.Millisecond), errRefreshStuck)
	}
	require.EqualValues(t, 3, gws.calls.Load(), "never more than one parked and one pending")
	assert.Empty(t, g.bodies)
	assert.Equal(t, 1, f.Queued())
}

// The store answers again while an old read is still stuck: the fresh read
// is the one that counts.
func TestAFreshGatewayReadReplacesAStuckOne(t *testing.T) {
	g := &grid{}
	gws := &hangingGateways{fakeGateways: gateways(), release: make(chan struct{})}
	defer close(gws.release)
	f := forwarder(t, g, gws, func(c *Config) { c.RefreshTimeout = 10 * time.Millisecond })
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	gws.hang.Store(true)
	require.False(t, f.step(context.Background(), 10*time.Millisecond).ok)
	gws.hang.Store(false) // later reads answer; the first stays stuck
	time.Sleep(abandonReadAfter * 10 * time.Millisecond)
	require.True(t, f.step(context.Background(), time.Second).ok)
	assert.Len(t, g.bodies, 1)
	assert.Zero(t, f.Queued())
}

// A gateway excluded by name is known from the config: its messages are
// acknowledged and dropped even before the gateway list was ever read,
// while everyone else's stay with their bridges.
func TestAGatewayExcludedByNameIsDroppedBeforeTheFirstRead(t *testing.T) {
	g := &grid{}
	gws := gateways()
	gws.set(nil, errors.New("store is away"))
	f := forwarder(t, g, gws)
	require.NoError(t, f.Heard(heard("private", radioX, 1, 1)), "acknowledged: it is never ours to send")
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 1, 1)), ErrNotReady)
	assert.Zero(t, f.Queued())
}

// What the Grid could never take is acknowledged and dropped at the door,
// not queued where it would take a whole report down with it.
func TestMessagesTheGridCannotTakeAreNotQueued(t *testing.T) {
	g := &grid{}
	f := forwarder(t, g, gateways())
	for name, change := range map[string]func(*meshrelay.Heard){
		"seq past int64":        func(h *meshrelay.Heard) { h.Seq = 1 << 63 },
		"seq zero":              func(h *meshrelay.Heard) { h.Seq = 0 },
		"boot with a space":     func(h *meshrelay.Heard) { h.Boot = "boot 1" },
		"boot too long":         func(h *meshrelay.Heard) { h.Boot = strings.Repeat("b", meshheard.MaxBoot+1) },
		"no boot":               func(h *meshrelay.Heard) { h.Boot = "" },
		"short key":             func(h *meshrelay.Heard) { h.Pubkey = radioA[:16] },
		"no key":                func(h *meshrelay.Heard) { h.Pubkey = "" },
		"ends before it starts": func(h *meshrelay.Heard) { h.To = h.From.Add(-time.Millisecond) },
		"too long a stretch":    func(h *meshrelay.Heard) { h.From = h.To.Add(-meshheard.MaxStretch - time.Millisecond) },
		"no times":              func(h *meshrelay.Heard) { h.From, h.To = time.Time{}, time.Time{} },
		"too many records":      func(h *meshrelay.Heard) { *h = heard("arnold", radioA, 5, meshheard.MaxPacketsPerMessage+1) },
		"lost below zero":       func(h *meshrelay.Heard) { h.Lost = -1 },
		"lost past the bound":   func(h *meshrelay.Heard) { h.Lost = meshheard.MaxLost + 1 },
	} {
		h := heard("arnold", radioA, 5, 1)
		change(&h)
		require.NoError(t, f.Heard(h), name+": acknowledged, it would be no more usable sent again")
		assert.Zero(t, f.Queued(), name)
	}
	// At the bounds it is taken.
	edge := heard("arnold", radioA, meshheard.MaxSeq, meshheard.MaxPacketsPerMessage)
	edge.Boot = strings.Repeat("b", meshheard.MaxBoot)
	edge.From = edge.To.Add(-meshheard.MaxStretch)
	edge.Lost = meshheard.MaxLost
	require.NoError(t, f.Heard(edge))
	assert.Equal(t, 1, f.Queued())
}

// Heard takes a message only while Run is running: before it, once it has
// been told to stop, and after it has returned, the message stays with its
// bridge. Nothing acknowledged is left with nobody to post it.
func TestHeardTakesNothingWhileTheForwarderIsNotRunning(t *testing.T) {
	g := &grid{}
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	f := New(Config{GridURL: srv.URL, IngestToken: "tok", Interval: time.Hour}, gateways())
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 1, 1)), ErrNotRunning, "before Run")
	assert.Zero(t, f.Queued())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	require.Eventually(t, func() bool { return f.Heard(heard("arnold", radioA, 1, 1)) == nil }, 5*time.Second, time.Millisecond)
	cancel()
	<-done
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 2, 1)), ErrNotRunning, "after Run")
	assert.Zero(t, f.Queued(), "what was taken was posted on the way out")
	assert.Len(t, g.reports(t), 1)
}

// A panic in the loop does not end the forwarder. Heard refuses while it
// is down, the loop starts again after a pause, and what was queued is
// still queued and is sent.
func TestAPanicRestartsTheLoopAfterAPause(t *testing.T) {
	g := &grid{}
	var boom atomic.Bool
	f := forwarder(t, g, gateways(), func(c *Config) {
		c.Interval = time.Millisecond
		c.Now = func() time.Time {
			if boom.Load() {
				panic("bug")
			}
			return t0
		}
	})
	f.setAccepting(false)
	// The pause after a panic is held until the test lets it go.
	const pause = 7 * time.Second
	gate := make(chan time.Time)
	paused := make(chan struct{}, 8)
	f.pause = pause
	f.after = func(d time.Duration) <-chan time.Time {
		if d == pause {
			paused <- struct{}{}
			return gate
		}
		return time.After(d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	require.Eventually(t, func() bool { return f.Heard(heard("arnold", radioA, 1, 1)) == nil }, 5*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return f.Queued() == 0 }, 5*time.Second, time.Millisecond)
	// The loop panics building its next report, which needs a message.
	boom.Store(true)
	require.NoError(t, f.Heard(heard("arnold", radioA, 2, 1)))
	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not panic and pause")
	}
	assert.ErrorIs(t, f.Heard(heard("arnold", radioA, 3, 1)), ErrNotRunning, "nobody would post it")
	assert.Equal(t, 1, f.Queued(), "the queue is as it was")

	boom.Store(false)
	gate <- time.Time{}
	require.Eventually(t, func() bool { return f.Heard(heard("arnold", radioA, 4, 1)) == nil }, 5*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return f.Queued() == 0 }, 5*time.Second, time.Millisecond)
	var seqs []uint64
	for _, r := range g.reports(t) {
		for _, m := range r.Messages {
			seqs = append(seqs, m.Seq)
		}
	}
	assert.Equal(t, []uint64{1, 2, 4}, seqs, "the message queued before the panic was sent after it")
	cancel()
	<-done
}

// A panic reading the gateway list (it runs on its own goroutine, which
// nothing else would recover) is a failed read, not a dead relay.
func TestAPanicReadingGatewaysIsAFailedRead(t *testing.T) {
	g := &grid{}
	gws := &panickingGateways{fakeGateways: gateways()}
	f := forwarder(t, g, gws)
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	gws.panic.Store(true)
	ok := f.step(context.Background(), time.Second).ok
	require.False(t, ok)
	assert.Empty(t, g.bodies)
	gws.panic.Store(false)
	ok = f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	assert.Len(t, g.bodies, 1)
}

func TestAReportIsBounded(t *testing.T) {
	g := &grid{}
	f := forwarder(t, g, gateways(), func(c *Config) { c.MaxMessages, c.MaxPackets = 4, 50 })
	for seq := uint64(1); seq <= 3; seq++ {
		require.NoError(t, f.Heard(heard("arnold", radioA, seq, 24)))
	}
	for seq := uint64(4); seq <= 10; seq++ {
		require.NoError(t, f.Heard(heard("arnold", radioA, seq, 0)))
	}
	for f.Queued() > 0 {
		ok := f.step(context.Background(), time.Second).ok
		require.True(t, ok)
	}
	var sizes []int
	for _, r := range g.reports(t) {
		sizes = append(sizes, len(r.Messages))
	}
	// 24+24 records fit under 50, the third message does not; then four at
	// a time.
	assert.Equal(t, []int{2, 4, 4}, sizes)
}

// Run stops with its context and makes a last attempt on the way out.
func TestRunFlushesWhenItStops(t *testing.T) {
	g := &grid{}
	f := forwarder(t, g, gateways(), func(c *Config) { c.Interval = time.Hour })
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop")
	}
	assert.Zero(t, f.Queued())
	assert.Len(t, g.reports(t), 1)
}

func TestRunPostsOnItsInterval(t *testing.T) {
	g := &grid{}
	f := forwarder(t, g, gateways(), func(c *Config) { c.Interval = 10 * time.Millisecond })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	require.Eventually(t, func() bool { return f.Queued() == 0 }, 5*time.Second, 5*time.Millisecond)
}

// Every report answered 413, down to a single ordinary message (a proxy's
// body limit, not the Grid's count): nothing is wrong with the messages, so
// none is dropped, running or stopping.
func TestA413ForEverythingDropsNothing(t *testing.T) {
	var posts atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer srv.Close()
	f := New(Config{GridURL: srv.URL, IngestToken: "tok", Interval: time.Hour, QueueSize: 2000}, gateways())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	require.Eventually(t, func() bool { return f.Heard(heard("arnold", radioA, 1, 1)) == nil }, 5*time.Second, time.Millisecond)
	for seq := uint64(2); seq <= 2000; seq++ {
		require.NoError(t, f.Heard(heard("arnold", radioA, seq, 1)))
	}
	cancel()
	<-done
	assert.Equal(t, 2000, f.Queued(), "messages nothing is wrong with were dropped")
	assert.Less(t, posts.Load(), int64(40), "halved down to one message, then it stops")
}

// The kept 413 comes back every step: it is said at the first, then every
// ten minutes, and at once again after the Grid has taken a report.
func TestTheKept413IsNotLoggedEveryStep(t *testing.T) {
	g := &grid{statuses: []int{413, 413, 413, 202, 413}}
	f := forwarder(t, g, gateways())
	now := t0
	f.clock = func() time.Time { return now }
	ctx := context.Background()
	require.True(t, f.step(ctx, time.Second).ok) // the gateway list is read, nothing queued
	require.NoError(t, f.Heard(heard("arnold", radioA, 1, 1)))
	said := func() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.keptSaid }

	require.False(t, f.step(ctx, time.Second).ok)
	assert.Equal(t, t0, said(), "said at the first")
	now = t0.Add(9 * time.Minute)
	require.False(t, f.step(ctx, time.Second).ok)
	assert.Equal(t, t0, said(), "not again within ten minutes")
	now = t0.Add(10 * time.Minute)
	require.False(t, f.step(ctx, time.Second).ok)
	assert.Equal(t, t0.Add(10*time.Minute), said())
	assert.Equal(t, 1, f.Queued(), "kept throughout")

	// The Grid takes it: the next refusal is a new one, said at once.
	now = t0.Add(11 * time.Minute)
	require.True(t, f.step(ctx, time.Second).ok)
	assert.True(t, said().IsZero())
	require.NoError(t, f.Heard(heard("arnold", radioA, 2, 1)))
	now = t0.Add(12 * time.Minute)
	require.False(t, f.step(ctx, time.Second).ok)
	assert.Equal(t, t0.Add(12*time.Minute), said())
}

// The size bound that decides it is far above any message the rules allow.
func TestAnOrdinaryMessageIsFarUnderTheByteBound(t *testing.T) {
	h := heard("arnold", radioA, 1, meshheard.MaxPacketsPerMessage)
	for i := range h.Packets {
		h.Packets[i].Path = strings.Repeat("ab", 64)
	}
	f := forwarder(t, &grid{}, gateways())
	require.True(t, f.step(context.Background(), time.Second).ok)
	require.NoError(t, f.Heard(h))
	f.mu.Lock()
	m := f.queue[0]
	f.mu.Unlock()
	b, err := json.Marshal(m)
	require.NoError(t, err)
	assert.Less(t, len(b), meshheard.MaxMessageBytes/2)
	assert.True(t, ordinary(m))
}
