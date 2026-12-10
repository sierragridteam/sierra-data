package pushingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-data/internal/store"
)

const (
	heardRx      = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	heardRetired = "dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44dd44"
)

var heardNow = time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)

// memHeard keeps what was staged the way the store does: once per key.
type memHeard struct {
	err     error
	calls   int
	windows map[string]store.MeshHeardWindow
	packets map[string]store.MeshHeardPacket
}

func (m *memHeard) InsertMeshHeard(_ context.Context, ws []store.MeshHeardWindow) (int64, int64, error) {
	m.calls++
	if m.err != nil {
		return 0, 0, m.err
	}
	if m.windows == nil {
		m.windows, m.packets = map[string]store.MeshHeardWindow{}, map[string]store.MeshHeardPacket{}
	}
	var nw, np int64
	for _, w := range ws {
		k := fmt.Sprintf("%s/%s/%d", w.Receiver, w.Boot, w.Seq)
		if _, ok := m.windows[k]; !ok {
			m.windows[k] = w
			nw++
		}
		for _, p := range w.Packets {
			pk := fmt.Sprintf("%s/%d", k, p.Idx)
			if _, ok := m.packets[pk]; !ok {
				m.packets[pk] = p
				np++
			}
		}
	}
	return nw, np, nil
}

func heardRegistry(t *testing.T, st HeardStore) *Registry {
	t.Helper()
	r, err := NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: TokenHash(testToken), Streams: []string{MeshHeardStream, MeshStream},
		MinInterval: time.Nanosecond,
	}}}, WithMeshHeard(st, map[string]bool{heardRetired: true}, 0))
	require.NoError(t, err)
	// The clock moves a millisecond a call, so the 1ns rate limit passes.
	calls := 0
	r.now = func() time.Time { calls++; return heardNow.Add(time.Duration(calls) * time.Millisecond) }
	return r
}

type hp = map[string]any

func heardPacket(idx int, at time.Time, over hp) hp {
	p := hp{"idx": idx, "at": at.UnixMilli(), "hash": "0123456789abcdef", "route": 1, "kind": 5,
		"hops": 2, "hash_size": 1, "path": "a1b2", "snr": 6.25, "rssi": -98, "channel": "7f"}
	for k, v := range over {
		if v == nil {
			delete(p, k)
			continue
		}
		p[k] = v
	}
	return p
}

func heardMessage(seq int, over hp, packets ...hp) hp {
	from := heardNow.Add(-20 * time.Minute)
	m := hp{"receiver": heardRx, "boot": "b-1765369800", "seq": seq, "from": from.UnixMilli(),
		"to": heardNow.Add(-10 * time.Minute).UnixMilli(), "lost": 0, "packets": packets}
	for k, v := range over {
		m[k] = v
	}
	return m
}

func heardBody(t *testing.T, messages ...hp) string {
	t.Helper()
	b, err := json.Marshal(hp{"schema_version": 1, "generated_at": heardNow.Format(time.RFC3339), "messages": messages})
	require.NoError(t, err)
	return string(b)
}

func heardAt(min int) time.Time {
	return heardNow.Add(-20*time.Minute + time.Duration(min)*time.Minute)
}

func TestHeardStagesWindowsAndPackets(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	w := post(r, testToken, MeshHeardStream, heardBody(t,
		heardMessage(1, hp{"lost": 3, "receiver": strings.ToUpper(heardRx)},
			heardPacket(0, heardAt(1), nil),
			heardPacket(1, heardAt(2), hp{"hash": "FEDCBA9876543210", "route": 2, "kind": 2, "hops": 0, "hash_size": 0, "path": "", "channel": "", "scoped": true})),
		// Listened, heard nothing: still a window.
		heardMessage(2, hp{"packets": []hp{}})))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":2`)
	assert.NotContains(t, w.Body.String(), "warnings")

	require.Len(t, st.windows, 2)
	win := st.windows[heardRx+"/b-1765369800/1"]
	assert.Equal(t, heardRx, win.Receiver)
	assert.Equal(t, 3, win.Lost)
	assert.Equal(t, heardNow.Add(-20*time.Minute), win.From)
	assert.Equal(t, heardNow.Add(-10*time.Minute), win.To)
	assert.WithinDuration(t, heardNow, win.ReceivedAt, time.Second)
	require.Len(t, st.packets, 2)
	p0 := st.packets[heardRx+"/b-1765369800/1/0"]
	assert.Equal(t, store.MeshHeardPacket{Idx: 0, HeardAt: heardAt(1), Hash: "0123456789abcdef", Kind: 5, Route: 1,
		Hops: 2, HashSize: 1, Path: "a1b2", SNR: 6.25, RSSI: -98, Channel: "7f"}, p0)
	p1 := st.packets[heardRx+"/b-1765369800/1/1"]
	assert.Equal(t, "fedcba9876543210", p1.Hash)
	assert.True(t, p1.Scoped)
	assert.Empty(t, p1.Path)

	// The reporter's health is its telemetry's, not this stream's.
	h := r.Health(MeshStream)
	require.Len(t, h, 1)
	assert.True(t, h[0].LastAcceptedAt.IsZero())
}

// The relay can hand a message over twice: in one report and in the next.
func TestHeardIsIdempotent(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	m := heardMessage(1, nil, heardPacket(0, heardAt(1), nil), heardPacket(1, heardAt(2), nil))
	changed := heardMessage(1, hp{"lost": 9}, heardPacket(0, heardAt(3), hp{"hash": "ffffffffffffffff"}))

	w := post(r, testToken, MeshHeardStream, heardBody(t, m, changed))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":2`)
	require.Len(t, st.windows, 1)
	require.Len(t, st.packets, 2)

	w = post(r, testToken, MeshHeardStream, heardBody(t, changed, heardMessage(2, nil)))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":2`)
	require.Len(t, st.windows, 2)
	require.Len(t, st.packets, 2)
	assert.Equal(t, 0, st.windows[heardRx+"/b-1765369800/1"].Lost)
	assert.Equal(t, "0123456789abcdef", st.packets[heardRx+"/b-1765369800/1/0"].Hash)
}

func TestHeardRejectsBadEnvelopes(t *testing.T) {
	big := make([]hp, meshheard.MaxPacketsPerMessage+1)
	for i := range big {
		big[i] = heardPacket(i, heardAt(1), nil)
	}
	many := make([]hp, meshheard.MaxMessages+1)
	for i := range many {
		many[i] = heardMessage(i+1, nil)
	}
	// A report over a count limit is a 413, the status the relay halves a
	// report for; a 400 it keeps whole, and would resend for ever.
	cases := map[string]struct {
		body, want string
		status     int
	}{
		"not json":          {`{"schema_version":1,`, "", 400},
		"schema":            {`{"schema_version":2,"messages":[{}]}`, "unsupported schema_version", 400},
		"no messages":       {`{"schema_version":1,"messages":[]}`, "no messages", 400},
		"too many messages": {heardBody(t, many...), "limit is 200", 413},
		"too many packets":  {heardBody(t, heardMessage(1, nil, big...)), "limit is 64", 413},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			st := &memHeard{}
			w := post(heardRegistry(t, st), testToken, MeshHeardStream, c.body)
			require.Equal(t, c.status, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), c.want)
			assert.Empty(t, st.windows)
		})
	}
}

func TestHeardTotalPacketLimit(t *testing.T) {
	var msgs []hp
	for m := 0; m*meshheard.MaxPacketsPerMessage <= meshheard.MaxPackets; m++ {
		pk := make([]hp, meshheard.MaxPacketsPerMessage)
		for i := range pk {
			pk[i] = heardPacket(i, heardAt(1), nil)
		}
		msgs = append(msgs, heardMessage(m+1, nil, pk...))
	}
	st := &memHeard{}
	w := post(heardRegistry(t, st), testToken, MeshHeardStream, heardBody(t, msgs...))
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
	assert.Contains(t, w.Body.String(), "limit is 2400")
}

// A bad message is skipped with a warning; the rest of the report lands.
func TestHeardSkipsBadMessages(t *testing.T) {
	from := heardNow.Add(-20 * time.Minute).UnixMilli()
	bad := map[string]hp{
		"receiver must be":    {"receiver": heardRx[:16]},
		"boot must be":        {"boot": "b 1"},
		"seq must be":         {"seq": 0},
		"with from":           {"to": from - 1},
		"longer than":         {"from": heardNow.Add(-8 * 24 * time.Hour).UnixMilli()},
		"seq must be 1 to":    {"seq": uint64(1) << 63},
		"in the future":       {"to": heardNow.Add(time.Hour).UnixMilli()},
		"ended more than":     {"from": heardNow.Add(-7 * 24 * time.Hour).UnixMilli(), "to": heardNow.Add(-6*24*time.Hour - time.Minute).UnixMilli()},
		"lost must be":        {"lost": -1},
		"from and to must be": {"from": 0},
	}
	for want, over := range bad {
		t.Run(want, func(t *testing.T) {
			st := &memHeard{}
			w := post(heardRegistry(t, st), testToken, MeshHeardStream,
				heardBody(t, heardMessage(1, over), heardMessage(2, nil)))
			require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), `"accepted":1`)
			assert.Contains(t, w.Body.String(), "messages[0]: ")
			assert.Contains(t, w.Body.String(), want)
			require.Len(t, st.windows, 1)
		})
	}
}

// A bad record is skipped and counted as lost; its message's other records
// and its window still land.
func TestHeardSkipsBadPacketsAndCountsThemLost(t *testing.T) {
	bad := map[string]hp{
		"idx is required":   {"idx": nil},
		"at is outside":     {"at": heardNow.UnixMilli()},
		"hash must be":      {"hash": "0123"},
		"route is required": {"route": 4},
		"kind is required":  {"kind": nil},
		"hops must be":      {"hops": 65, "path": ""},
		"hash_size must be": {"hash_size": 4},
		"path must be":      {"path": "a1"},
		"snr is required":   {"snr": nil},
		"rssi is required":  {"rssi": 100},
		"channel must be":   {"channel": "xyz"},
		"appears twice":     {"idx": 0},
	}
	for want, over := range bad {
		t.Run(want, func(t *testing.T) {
			st := &memHeard{}
			w := post(heardRegistry(t, st), testToken, MeshHeardStream, heardBody(t,
				heardMessage(1, hp{"lost": 2}, heardPacket(0, heardAt(1), nil), heardPacket(1, heardAt(2), over))))
			require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "messages[0].packets[1]: ")
			assert.Contains(t, w.Body.String(), want)
			require.Len(t, st.windows, 1)
			require.Len(t, st.packets, 1)
			assert.Equal(t, 3, st.windows[heardRx+"/b-1765369800/1"].Lost)
		})
	}
}

func TestHeardWarningsAreBounded(t *testing.T) {
	var msgs []hp
	for i := 0; i < 40; i++ {
		msgs = append(msgs, heardMessage(i+1, hp{"seq": 0}))
	}
	msgs = append(msgs, heardMessage(1, nil))
	w := post(heardRegistry(t, &memHeard{}), testToken, MeshHeardStream, heardBody(t, msgs...))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	var out ingestResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	assert.Len(t, out.Warnings, maxHeardWarnings+1)
	assert.Contains(t, out.Warnings[maxHeardWarnings], "15 more")
}

// A retired radio's records are dropped: a report of nothing else is still
// taken, so the relay does not send it again for ever.
func TestHeardDropsRetiredReceivers(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	w := post(r, testToken, MeshHeardStream, heardBody(t,
		heardMessage(1, hp{"receiver": heardRetired}, heardPacket(0, heardAt(1), nil)), heardMessage(2, nil)))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":1`)
	assert.Contains(t, w.Body.String(), "1 messages from radios this server does not take dropped")
	require.Len(t, st.windows, 1)
	assert.Empty(t, st.packets)

	w = post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(3, hp{"receiver": heardRetired})))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":0`)
	require.Len(t, st.windows, 1)
	// Counted apart from the messages skipped for a fault.
	hh := r.HeardHealth()
	require.Len(t, hh, 1)
	assert.EqualValues(t, 2, hh[0].NotTaken)
	assert.Zero(t, hh[0].Skipped)
}

// A store failure is ours: 503 with Retry-After, so the relay keeps the
// report, and nothing counts as accepted.
func TestHeardStoreFailureIsRetryable(t *testing.T) {
	st := &memHeard{err: errors.New("database is away")}
	r := heardRegistry(t, st)
	body := heardBody(t, heardMessage(1, nil, heardPacket(0, heardAt(1), nil)))
	w := post(r, testToken, MeshHeardStream, body)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	assert.Equal(t, "30", w.Header().Get("Retry-After"))
	assert.NotContains(t, w.Body.String(), "database is away")
	// The failure is this stream's. The reporter's row on /sources is
	// about its telemetry and says nothing of it.
	rh := r.Health(MeshStream)
	require.Len(t, rh, 1)
	assert.Empty(t, rh[0].LastError)
	assert.True(t, rh[0].LastAttemptAt.IsZero())
	hh := r.HeardHealth()
	require.Len(t, hh, 1)
	assert.Contains(t, hh[0].LastError, "database is away")
	assert.False(t, hh[0].LastAttemptAt.IsZero())
	assert.True(t, hh[0].LastAcceptedAt.IsZero())

	st.err = nil
	w = post(r, testToken, MeshHeardStream, body)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Len(t, st.packets, 1)
	hh = r.HeardHealth()
	assert.Empty(t, hh[0].LastError)
	assert.False(t, hh[0].LastAcceptedAt.IsZero())
	assert.EqualValues(t, 1, hh[0].Reports)
}

// A heard success must not clear an error the reporter's telemetry left,
// nor move its last acceptance: /sources would vouch for a dead poller.
func TestHeardSuccessLeavesTheReportersErrorAlone(t *testing.T) {
	r := heardRegistry(t, &memHeard{})
	require.Equal(t, http.StatusBadRequest, post(r, testToken, MeshStream, `{"schema_version":99}`).Code)
	before := r.Health(MeshStream)[0]
	require.NotEmpty(t, before.LastError)
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil))).Code)
	require.Equal(t, http.StatusBadRequest, post(r, testToken, MeshHeardStream, `{"schema_version":99}`).Code)
	assert.Equal(t, before, r.Health(MeshStream)[0])
}

// The relay rounds a stretch and its records apart by a millisecond, and a
// bridge ends a stretch on its last packet: a record up to a second outside
// its stretch belongs to it and is filed at the nearer end.
func TestHeardRecordJustOutsideItsStretchIsClamped(t *testing.T) {
	st := &memHeard{}
	from, to := heardNow.Add(-20*time.Minute), heardNow.Add(-10*time.Minute)
	w := post(heardRegistry(t, st), testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil,
		heardPacket(0, from.Add(-time.Millisecond), nil),
		heardPacket(1, to.Add(time.Millisecond), nil),
		heardPacket(2, to.Add(meshheard.AtSlack), nil),
		heardPacket(3, to, nil),
		heardPacket(4, to.Add(meshheard.AtSlack+time.Millisecond), nil),
		heardPacket(5, from.Add(-meshheard.AtSlack-time.Millisecond), nil))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	k := heardRx + "/b-1765369800/1"
	require.Len(t, st.packets, 4)
	assert.Equal(t, from, st.packets[k+"/0"].HeardAt)
	assert.Equal(t, to, st.packets[k+"/1"].HeardAt)
	assert.Equal(t, to, st.packets[k+"/2"].HeardAt)
	assert.Equal(t, to, st.packets[k+"/3"].HeardAt)
	assert.Equal(t, 2, st.windows[k].Lost, "the two beyond the slack")
}

// The relay lets a bridge claim a stretch of up to seven days. It is taken
// by when it ENDED, against the raw rows' retention less a day.
func TestHeardStretchLimitsFollowTheRelayAndTheRetention(t *testing.T) {
	week := func(endedAgo time.Duration) hp {
		to := heardNow.Add(-endedAgo)
		return heardMessage(1, hp{"from": to.Add(-meshheard.MaxStretch).UnixMilli(), "to": to.UnixMilli()})
	}
	reg := func(retention time.Duration) (*Registry, *memHeard) {
		st := &memHeard{}
		r, err := NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{ID: "relay",
			TokenSha256: TokenHash(testToken), Streams: []string{MeshHeardStream}, MinInterval: time.Nanosecond}}},
			WithMeshHeard(st, nil, retention))
		require.NoError(t, err)
		r.now = func() time.Time { return heardNow }
		return r, st
	}
	// A bridge back after a week: the whole stretch, though it began 7 days ago.
	r, st := reg(0)
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, heardBody(t, week(10*time.Minute))).Code)
	require.Len(t, st.windows, 1)
	// Default retention 7 days: ended 6 days ago is the edge. Past it the
	// message is skipped (a 202 that accepted nothing), not the report refused.
	r, _ = reg(0)
	w := post(r, testToken, MeshHeardStream, heardBody(t, week(6*24*time.Hour)))
	require.Equal(t, http.StatusAccepted, w.Code)
	assert.Contains(t, w.Body.String(), `"accepted":1`)
	r, st = reg(0)
	w = post(r, testToken, MeshHeardStream, heardBody(t, week(6*24*time.Hour+time.Minute)))
	require.Equal(t, http.StatusAccepted, w.Code)
	assert.Contains(t, w.Body.String(), `"accepted":0`)
	assert.Contains(t, w.Body.String(), "ended more than 144h")
	assert.Empty(t, st.windows)
	// A longer retention takes older stretches; a shorter one fewer.
	r, _ = reg(14 * 24 * time.Hour)
	w = post(r, testToken, MeshHeardStream, heardBody(t, week(12*24*time.Hour)))
	require.Equal(t, http.StatusAccepted, w.Code)
	assert.Contains(t, w.Body.String(), `"accepted":1`)
	r, st = reg(3 * 24 * time.Hour)
	w = post(r, testToken, MeshHeardStream, heardBody(t, week(3*24*time.Hour)))
	require.Equal(t, http.StatusAccepted, w.Code)
	assert.Contains(t, w.Body.String(), `"accepted":0`)
	assert.Empty(t, st.windows)
	assert.Contains(t, w.Body.String(), "ended more than 48h")
}

func TestHeardNeedsAStoreAndAGrant(t *testing.T) {
	// No store wired: the stream routes and says so.
	r, err := NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: TokenHash(testToken), Streams: []string{MeshHeardStream}, MinInterval: time.Nanosecond}}})
	require.NoError(t, err)
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil)))
	require.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "not enabled")

	// A reporter without the grant (testRegistry's has mesh.repeater only).
	w = post(testRegistry(t), testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil)))
	require.Equal(t, http.StatusForbidden, w.Code)
}

// The rate limit is per stream: a heard report does not hold back the
// relay's telemetry report, and a second heard report waits.
func TestHeardRateLimitIsItsOwn(t *testing.T) {
	st := &memHeard{}
	r, err := NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: TokenHash(testToken), Streams: []string{MeshHeardStream, MeshStream},
		MinInterval: 30 * time.Second}}}, WithMeshHeard(st, nil, 0))
	require.NoError(t, err)
	r.now = func() time.Time { return heardNow }
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil))).Code)
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(2, nil)))
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	// The stream's own limit, not the reporter's 30 s: the relay posts
	// every ten seconds and empties its queue when it stops.
	assert.Equal(t, "6", w.Header().Get("Retry-After"))
	assert.Contains(t, w.Body.String(), "minimum interval of 5s")
	r.now = func() time.Time { return heardNow.Add(meshheard.MinInterval) }
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(2, nil))).Code)
	mesh := `{"schema_version":1,"generated_at":"2026-12-10T12:30:00+00:00","repeaters":[
	  {"id":"de0715314cfa9b5e","name":"Rptr","last_attempt":1796905800,"last_success":1796905800,"nb_sent":5}]}`
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshStream, mesh).Code)
}

// A report is never refused because of its messages, not even when every
// one is skipped: the relay takes a 400 to mean the envelope or the server
// and keeps the report, so a 400 here would hold its queue for good.
func TestHeardAnswersForAReportOfNothingUsable(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	w := post(r, testToken, MeshHeardStream, heardBody(t,
		heardMessage(1, hp{"receiver": "aa11"}),
		heardMessage(2, hp{"from": heardNow.Add(-7 * 24 * time.Hour).UnixMilli(), "to": heardNow.Add(-6*24*time.Hour - time.Minute).UnixMilli()})))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":0`)
	assert.Contains(t, w.Body.String(), "messages[0]: ")
	assert.Contains(t, w.Body.String(), "messages[1]: ")
	assert.Empty(t, st.windows)
	hh := r.HeardHealth()
	require.Len(t, hh, 1)
	assert.Empty(t, hh[0].LastError, "it was answered, not refused")
	assert.EqualValues(t, 1, hh[0].Reports)
	assert.EqualValues(t, 2, hh[0].Skipped)
	assert.Zero(t, hh[0].Messages)
}

// The stream's health counts what it took and how long it has been failing.
func TestHeardHealthCountsAndFailingSince(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	ok := heardBody(t, heardMessage(1, nil, heardPacket(0, heardAt(1), nil), heardPacket(1, heardAt(2), nil)),
		heardMessage(2, nil), heardMessage(3, hp{"seq": 0}))
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, ok).Code)
	hh := r.HeardHealth()
	require.Len(t, hh, 1)
	assert.EqualValues(t, 1, hh[0].Reports)
	assert.EqualValues(t, 2, hh[0].Messages)
	assert.EqualValues(t, 2, hh[0].Records)
	assert.EqualValues(t, 1, hh[0].Skipped)
	assert.True(t, hh[0].FailingSince.IsZero())

	st.err = errors.New("database is away")
	require.Equal(t, http.StatusServiceUnavailable, post(r, testToken, MeshHeardStream, ok).Code)
	first := r.HeardHealth()[0]
	require.False(t, first.FailingSince.IsZero())
	require.Equal(t, http.StatusServiceUnavailable, post(r, testToken, MeshHeardStream, ok).Code)
	require.Equal(t, http.StatusBadRequest, post(r, testToken, MeshHeardStream, `{"schema_version":2,"messages":[{}]}`).Code)
	later := r.HeardHealth()[0]
	assert.Equal(t, first.FailingSince, later.FailingSince, "the first failure since the last acceptance")
	assert.EqualValues(t, 3, later.Failures)
	assert.Contains(t, later.LastError, "schema_version")
	assert.True(t, later.LastErrorAt.After(first.LastErrorAt))

	st.err = nil
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, ok).Code)
	healed := r.HeardHealth()[0]
	assert.True(t, healed.FailingSince.IsZero())
	assert.Zero(t, healed.Failures)
	assert.EqualValues(t, 2, healed.Reports)
}
