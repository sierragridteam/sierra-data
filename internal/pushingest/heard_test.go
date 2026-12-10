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
	}}}, WithMeshHeard(st, map[string]bool{heardRetired: true}))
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
	big := make([]hp, maxHeardPacketsPerMessage+1)
	for i := range big {
		big[i] = heardPacket(i, heardAt(1), nil)
	}
	many := make([]hp, maxHeardMessages+1)
	for i := range many {
		many[i] = heardMessage(i+1, nil)
	}
	cases := map[string]struct{ body, want string }{
		"not json":          {`{"schema_version":1,`, ""},
		"schema":            {`{"schema_version":2,"messages":[{}]}`, "unsupported schema_version"},
		"no messages":       {`{"schema_version":1,"messages":[]}`, "no messages"},
		"too many messages": {heardBody(t, many...), "limit is 200"},
		"too many packets":  {heardBody(t, heardMessage(1, nil, big...)), "limit is 64"},
		"nothing usable":    {heardBody(t, heardMessage(1, hp{"receiver": "aa11"})), "no usable messages"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			st := &memHeard{}
			w := post(heardRegistry(t, st), testToken, MeshHeardStream, c.body)
			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), c.want)
			assert.Empty(t, st.windows)
		})
	}
}

func TestHeardTotalPacketLimit(t *testing.T) {
	var msgs []hp
	for m := 0; m*maxHeardPacketsPerMessage <= maxHeardPackets; m++ {
		pk := make([]hp, maxHeardPacketsPerMessage)
		for i := range pk {
			pk[i] = heardPacket(i, heardAt(1), nil)
		}
		msgs = append(msgs, heardMessage(m+1, nil, pk...))
	}
	st := &memHeard{}
	w := post(heardRegistry(t, st), testToken, MeshHeardStream, heardBody(t, msgs...))
	require.Equal(t, http.StatusBadRequest, w.Code)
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
		"longer than":         {"from": heardNow.Add(-5 * 24 * time.Hour).UnixMilli()},
		"in the future":       {"to": heardNow.Add(time.Hour).UnixMilli()},
		"began more than":     {"from": heardNow.Add(-7 * 24 * time.Hour).UnixMilli(), "to": heardNow.Add(-7*24*time.Hour + time.Minute).UnixMilli()},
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
	assert.Contains(t, w.Body.String(), "1 messages from retired radios dropped")
	require.Len(t, st.windows, 1)
	assert.Empty(t, st.packets)

	w = post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(3, hp{"receiver": heardRetired})))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":0`)
	require.Len(t, st.windows, 1)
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

	st.err = nil
	w = post(r, testToken, MeshHeardStream, body)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Len(t, st.packets, 1)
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
		MinInterval: 30 * time.Second}}}, WithMeshHeard(st, nil))
	require.NoError(t, err)
	r.now = func() time.Time { return heardNow }
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil))).Code)
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(2, nil)))
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.NotEmpty(t, w.Header().Get("Retry-After"))
	mesh := `{"schema_version":1,"generated_at":"2026-12-10T12:30:00+00:00","repeaters":[
	  {"id":"de0715314cfa9b5e","name":"Rptr","last_attempt":1796905800,"last_success":1796905800,"nb_sent":5}]}`
	require.Equal(t, http.StatusAccepted, post(r, testToken, MeshStream, mesh).Code)
}
