package relayheard

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-data/internal/pushingest"
	"github.com/sierragridteam/sierra-data/internal/store"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// These tests put the forwarder's real body through the Grid's real
// mesh.heard handler (the registry's ServeStream, with its auth, rate limit
// and validation), so the two ends are held to one contract.

const gridToken = "relay-ingest-token-for-tests"

// memStore keeps what the handler staged, once per key, as the store does.
type memStore struct {
	mu      sync.Mutex
	windows map[string]store.MeshHeardWindow
	packets map[string]store.MeshHeardPacket
}

func (m *memStore) InsertMeshHeard(_ context.Context, ws []store.MeshHeardWindow) (int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.windows == nil {
		m.windows, m.packets = map[string]store.MeshHeardWindow{}, map[string]store.MeshHeardPacket{}
	}
	for _, w := range ws {
		k := fmt.Sprintf("%s/%s/%d", w.Receiver, w.Boot, w.Seq)
		if _, ok := m.windows[k]; !ok {
			m.windows[k] = w
		}
		for _, p := range w.Packets {
			if pk := fmt.Sprintf("%s/%d", k, p.Idx); m.packets[pk].Hash == "" {
				m.packets[pk] = p
			}
		}
	}
	return 0, 0, nil
}

func (m *memStore) counts() (windows, packets int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.windows), len(m.packets)
}

// realGrid serves the Grid's ingest handler. Its clock is the wall clock,
// and its rate limit real, unless an option says otherwise.
func realGrid(t *testing.T, minInterval time.Duration, opts ...pushingest.Option) (*memStore, string, *pushingest.Registry) {
	t.Helper()
	st := &memStore{}
	reg, err := pushingest.NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: pushingest.TokenHash(gridToken),
		Streams: []string{pushingest.MeshHeardStream, pushingest.MeshStream}, MinInterval: minInterval,
	}}}, append([]pushingest.Option{pushingest.WithMeshHeard(st, nil, 0)}, opts...)...)
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reg.ServeStream(w, r, strings.TrimPrefix(r.URL.Path, "/api/v1/ingest/"))
	}))
	t.Cleanup(srv.Close)
	return st, srv.URL, reg
}

// recent is a message heard a few minutes ago by the wall clock.
func recent(seq uint64, n int) meshrelay.Heard {
	from := time.Now().Add(-10 * time.Minute).Add(time.Duration(seq) * time.Second).Truncate(time.Millisecond)
	h := meshrelay.Heard{Gateway: "arnold", Pubkey: radioA, Boot: "boot-1", Seq: seq, From: from, To: from.Add(time.Second)}
	for i := 0; i < n; i++ {
		var r meshrelay.HeardRecord
		r.Index, r.At = i, from.UnixMilli()+int64(i)
		r.Hash, r.Route, r.Kind, r.SNR, r.RSSI = "0123456789abcdef", 1, 2, 5, -90
		h.Packets = append(h.Packets, r)
	}
	return h
}

func against(t *testing.T, url string, mut ...func(*Config)) *Forwarder {
	t.Helper()
	cfg := Config{GridURL: url, IngestToken: gridToken, Interval: time.Hour}
	for _, m := range mut {
		m(&cfg)
	}
	f := New(cfg, gateways())
	f.setAccepting(true)
	return f
}

// Everything the forwarder queues, the Grid takes: at the bounds of seq,
// boot, records a message and stretch that the relay itself allows.
func TestTheGridTakesWhatTheForwarderSendsAtTheBounds(t *testing.T) {
	st, url, _ := realGrid(t, time.Nanosecond)
	f := against(t, url)

	plain := recent(1, 2)
	maxSeq := recent(2, 1)
	maxSeq.Seq = meshheard.MaxSeq
	longBoot := recent(3, 1)
	longBoot.Boot = strings.Repeat("Z", meshheard.MaxBoot)
	full := recent(4, meshheard.MaxPacketsPerMessage)
	// A bridge back after a week away: one stretch as long as the relay
	// lets it claim, ending a few minutes ago.
	week := recent(5, 1)
	week.From = week.To.Add(-meshheard.MaxStretch)
	week.Packets[0].At = week.To.UnixMilli()
	empty := recent(6, 0)
	for _, h := range []meshrelay.Heard{plain, maxSeq, longBoot, full, week, empty} {
		require.NoError(t, f.Heard(h))
	}
	require.Equal(t, 6, f.Queued())
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	assert.Zero(t, f.Queued())
	windows, packets := st.counts()
	assert.Equal(t, 6, windows, "every message the forwarder queued was stored")
	assert.Equal(t, 2+1+1+meshheard.MaxPacketsPerMessage+1, packets, "and every record")
	for _, w := range st.windows {
		assert.Zero(t, w.Lost, "no record was refused and counted lost")
	}
}

// The relay takes any non-zero uint64 as seq; the Grid's column is signed.
// One such message must not cost the 179 beside it (it used to: the whole
// report was a 400 and was dropped).
func TestOneBadSeqDoesNotPoisonAReport(t *testing.T) {
	st, url, _ := realGrid(t, time.Nanosecond)
	f := against(t, url)
	for seq := uint64(1); seq <= 179; seq++ {
		require.NoError(t, f.Heard(recent(seq, 1)))
	}
	bad := recent(1, 0)
	bad.Boot, bad.Seq = "other-bridge", 1<<63
	require.NoError(t, f.Heard(bad), "acknowledged: it would be no more usable sent again")
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	windows, _ := st.counts()
	assert.Equal(t, 179, windows)
	assert.Zero(t, f.Queued())
}

// The Grid never refuses a report because of its messages. Sixty at the
// queue's head that it skips (they ended longer ago than it keeps) do not
// hold up the fresh one behind them, and a report of nothing but skipped
// messages is answered for too: the 202 covers them, and they leave.
func TestTheRealGridAnswersForMessagesItSkips(t *testing.T) {
	st, url, _ := realGrid(t, time.Nanosecond)
	f := against(t, url)
	stale := func(seq uint64) meshrelay.Heard {
		h := recent(seq, 1)
		h.From, h.To = h.From.Add(-6*24*time.Hour-time.Hour), h.To.Add(-6*24*time.Hour-time.Hour)
		return h
	}
	for seq := uint64(1); seq <= 60; seq++ {
		require.NoError(t, f.Heard(stale(seq)))
	}
	require.NoError(t, f.Heard(recent(100, 1)))
	require.True(t, f.step(context.Background(), time.Second).ok)
	windows, _ := st.counts()
	assert.Equal(t, 1, windows, "the fresh message is stored by the first report")
	assert.Zero(t, f.Queued(), "the skipped ones were answered for")

	// Nothing but skipped messages: still a 202.
	for seq := uint64(200); seq < 210; seq++ {
		require.NoError(t, f.Heard(stale(seq)))
	}
	require.True(t, f.step(context.Background(), time.Second).ok, "an all-skipped report is not a refusal")
	assert.Zero(t, f.Queued())
	windows, _ = st.counts()
	assert.Equal(t, 1, windows)
}

// What the real handler does refuse with a 400 is the envelope or itself:
// here a Grid on which the stream is not enabled. Nothing is dropped and
// the report is kept, whole.
func TestTheRealGridsEnvelopeRefusalDropsNothing(t *testing.T) {
	reg, err := pushingest.NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: pushingest.TokenHash(gridToken), Streams: []string{pushingest.MeshHeardStream}, MinInterval: time.Nanosecond,
	}}})
	require.NoError(t, err)
	var posts atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		reg.ServeStream(w, r, strings.TrimPrefix(r.URL.Path, "/api/v1/ingest/"))
	}))
	t.Cleanup(srv.Close)
	f := against(t, srv.URL, func(c *Config) { c.MaxMessages = 32 })
	for seq := uint64(1); seq <= 40; seq++ {
		require.NoError(t, f.Heard(recent(seq, 1)))
	}
	for i := 0; i < 4; i++ {
		require.False(t, f.step(context.Background(), time.Second).ok)
		require.Equal(t, 40, f.Queued())
	}
	assert.EqualValues(t, 4, posts.Load(), "one post a step, never halved")
}

// The Grid's own limit on a report (grid.ingest.maxItems) can be set below
// the size the forwarder builds its reports to. The Grid answers 413 for
// that, not 400, so the forwarder halves the report and everything gets
// through; kept whole, as a 400 is, it would hold the queue for good.
func TestAGridLimitBelowTheReportSizeIsHalvedInto(t *testing.T) {
	st := &memStore{}
	reg, err := pushingest.NewRegistry(config.IngestConfig{MaxItems: 100, Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: pushingest.TokenHash(gridToken), Streams: []string{pushingest.MeshHeardStream}, MinInterval: time.Nanosecond,
	}}}, pushingest.WithMeshHeard(st, nil, 0))
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reg.ServeStream(w, r, strings.TrimPrefix(r.URL.Path, "/api/v1/ingest/"))
	}))
	t.Cleanup(srv.Close)
	f := against(t, srv.URL)
	for seq := uint64(1); seq <= 150; seq++ {
		require.NoError(t, f.Heard(recent(seq, 0)))
	}
	for i := 0; f.Queued() > 0; i++ {
		require.Less(t, i, 20, "the queue drains")
		require.True(t, f.step(context.Background(), time.Second).ok)
	}
	windows, _ := st.counts()
	assert.Equal(t, 150, windows, "every message arrived")
}

// A single message over the record limit (past the door's check, a rule
// one end has and the other lost) is found by halving and dropped alone.
func TestAMessageOverTheRecordLimitIsDroppedAlone(t *testing.T) {
	st, url, _ := realGrid(t, time.Nanosecond)
	f := against(t, url, func(c *Config) { c.MaxMessages = 32 })
	for seq := uint64(1); seq <= 40; seq++ {
		require.NoError(t, f.Heard(recent(seq, 1)))
	}
	f.mu.Lock()
	f.queue[7].Packets = make([]packet, meshheard.MaxPacketsPerMessage+1)
	f.mu.Unlock()
	for i := 0; f.Queued() > 0; i++ {
		require.Less(t, i, 60)
		require.True(t, f.step(context.Background(), time.Second).ok)
	}
	windows, _ := st.counts()
	assert.Equal(t, 39, windows, "only the oversized message is gone")
}

// The relay moves a stretch and its records onto its own clock; rounded a
// millisecond apart, a stretch's last record lands just past its end. The
// Grid files it at the end, it does not refuse it.
func TestARecordAMillisecondPastItsStretchIsKept(t *testing.T) {
	st, url, _ := realGrid(t, time.Nanosecond)
	f := against(t, url)
	skew := -1500 * time.Microsecond
	T := time.Now().Add(-10 * time.Minute).UnixMilli()
	h := meshrelay.Heard{Gateway: "arnold", Pubkey: radioA, Boot: "boot-1", Seq: 1,
		From: time.UnixMilli(T - 5000).Add(skew), To: time.UnixMilli(T).Add(skew)}
	var first, last meshrelay.HeardRecord
	first.Index, first.At = 0, T-5000+skew.Milliseconds()-1 // a millisecond before the start
	last.Index, last.At = 1, T+skew.Milliseconds()          // a millisecond after the end
	for _, r := range []*meshrelay.HeardRecord{&first, &last} {
		r.Hash, r.Route, r.Kind, r.SNR, r.RSSI = "0123456789abcdef", 1, 2, 5, -90
		h.Packets = append(h.Packets, *r)
	}
	require.Greater(t, last.At, h.To.UnixMilli(), "the case: at is past to")
	require.NoError(t, f.Heard(h))
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	require.Len(t, st.windows, 1)
	for _, w := range st.windows {
		assert.Zero(t, w.Lost)
		require.Len(t, w.Packets, 2)
		assert.Equal(t, w.From, w.Packets[0].HeardAt, "moved to the start")
		assert.Equal(t, w.To, w.Packets[1].HeardAt, "moved to the end")
	}
}

// When the relay stops it has StopTimeout, and the Grid's rate limit for
// this stream is short enough to fit one wait: after a report taken a
// moment before the stop, the flush sends ONE more, and what is left stays
// queued (and is lost with the process). The reporter's own 30 s would let
// none through. Time is the test's: the Grid's clock and the forwarder's
// are one, and waiting moves it.
func TestStoppingSendsOneMoreReportThroughTheRateLimit(t *testing.T) {
	var mu sync.Mutex
	now := time.Now()
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	var waited []time.Duration
	st, url, _ := realGrid(t, 30*time.Second, pushingest.WithClock(clock))
	f := against(t, url, func(c *Config) { c.MaxMessages = 2 })
	f.clock = clock
	f.after = func(d time.Duration) <-chan time.Time {
		mu.Lock()
		now = now.Add(d)
		waited = append(waited, d)
		mu.Unlock()
		ch := make(chan time.Time, 1)
		ch <- time.Time{}
		return ch
	}
	require.NoError(t, f.Heard(recent(1, 1)))
	require.True(t, f.step(context.Background(), time.Second).ok)
	// Acknowledged to their bridges just before the stop: two reports' worth.
	for seq := uint64(2); seq <= 4; seq++ {
		require.NoError(t, f.Heard(recent(seq, 1)))
	}
	f.setAccepting(false)
	f.flush(context.Background())

	require.Len(t, waited, 1, "one wait for the rate limit fits in StopTimeout; a second does not")
	assert.GreaterOrEqual(t, waited[0], meshheard.MinInterval)
	assert.Less(t, waited[0], DefaultStopTimeout)
	windows, _ := st.counts()
	assert.Equal(t, 3, windows, "the first report and one more")
	assert.Equal(t, 1, f.Queued(), "the second would need another wait")
	assert.ErrorIs(t, f.Heard(recent(5, 1)), ErrNotRunning)
}

// A mesh.heard failure is not the telemetry reporter's: the /sources row
// for `relay` (ReporterHealth) shows neither its errors nor its successes.
func TestHeardReportsLeaveTheReportersHealthAlone(t *testing.T) {
	_, url, reg := realGrid(t, time.Nanosecond)
	health := func() pushingest.ReporterHealth {
		h := reg.Health(pushingest.MeshStream)
		require.Len(t, h, 1)
		return h[0]
	}
	// A telemetry report fails: that IS the reporter's error.
	req, _ := http.NewRequest(http.MethodPost, url+"/api/v1/ingest/"+pushingest.MeshStream, strings.NewReader(`{"schema_version":99}`))
	req.Header.Set("Authorization", "Bearer "+gridToken)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	before := health()
	require.NotEmpty(t, before.LastError)
	require.False(t, before.LastAttemptAt.IsZero())

	// Heard reports, one accepted and one refused, change nothing there.
	f := against(t, url)
	require.NoError(t, f.Heard(recent(1, 1)))
	ok := f.step(context.Background(), time.Second).ok
	require.True(t, ok)
	assert.Equal(t, before, health(), "a heard success does not clear the poller's error or vouch for it")

	f.mu.Lock()
	f.queue = append(f.queue, message{Receiver: radioA, Boot: "b", Seq: 9, Packets: make([]packet, meshheard.MaxPacketsPerMessage+1)})
	f.mu.Unlock()
	ok = f.step(context.Background(), time.Second).ok
	require.True(t, ok, "a single message too large: dropped")
	assert.Equal(t, before, health(), "a heard failure is not written on the reporter's row")

	hh := reg.HeardHealth()
	require.Len(t, hh, 1)
	assert.Equal(t, "relay", hh[0].ReporterID)
	assert.EqualValues(t, 1, hh[0].Reports)
	assert.False(t, hh[0].LastAcceptedAt.IsZero())
	assert.Contains(t, hh[0].LastError, "limit is 64")
	assert.False(t, hh[0].LastErrorAt.IsZero())
}
