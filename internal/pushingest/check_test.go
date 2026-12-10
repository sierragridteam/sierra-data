package pushingest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
)

type memChecks struct {
	rows map[string]store.MeshCheck
	fail error
}

func (m *memChecks) InsertMeshChecks(_ context.Context, checks []store.MeshCheck) (int64, error) {
	if m.fail != nil {
		return 0, m.fail
	}
	if m.rows == nil {
		m.rows = map[string]store.MeshCheck{}
	}
	var n int64
	for _, c := range checks {
		if _, ok := m.rows[c.ID]; !ok {
			m.rows[c.ID] = c
			n++
		}
	}
	return n, nil
}

func checkRegistry(t *testing.T, st CheckStore, streams ...string) *Registry {
	t.Helper()
	if len(streams) == 0 {
		streams = []string{MeshCheckStream, MeshStream}
	}
	r, err := NewRegistry(config.IngestConfig{Reporters: []config.Reporter{{
		ID: "relay", TokenSha256: TokenHash(testToken), Streams: streams, MinInterval: time.Nanosecond,
	}}}, WithMeshHeard(&memHeard{}, map[string]bool{heardRetired: true}, 0), WithMeshChecks(st))
	require.NoError(t, err)
	calls := 0
	r.now = func() time.Time { calls++; return heardNow.Add(time.Duration(calls) * time.Millisecond) }
	return r
}

func check(id string, over hp) hp {
	c := hp{"id": id, "sender": heardRx, "sent_at": heardNow.Add(-5 * time.Minute).UnixMilli(),
		"hash": "d8a02454762c254b", "channel": "#sierra-test"}
	for k, v := range over {
		c[k] = v
	}
	return c
}

func checkBody(t *testing.T, checks ...hp) string {
	t.Helper()
	b, err := json.Marshal(hp{"schema_version": 1, "generated_at": heardNow.Format(time.RFC3339), "checks": checks})
	require.NoError(t, err)
	return string(b)
}

func TestCheckStagesAndIsIdempotent(t *testing.T) {
	st := &memChecks{}
	r := checkRegistry(t, st)
	body := checkBody(t, check("7f3a9c21", hp{"sender": strings.ToUpper(heardRx)}), check("7f3a9c22", nil))
	w := post(r, testToken, MeshCheckStream, body)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":2`)
	require.Len(t, st.rows, 2)
	c := st.rows["7f3a9c21"]
	assert.Equal(t, heardRx, c.Sender)
	assert.Equal(t, heardNow.Add(-5*time.Minute), c.SentAt)
	assert.Equal(t, "d8a02454762c254b", c.Hash)
	assert.Equal(t, "#sierra-test", c.Channel)

	// The same report again, and the same check twice in one: the answer
	// is the same and nothing is added or rewritten.
	w = post(r, testToken, MeshCheckStream, checkBody(t, check("7f3a9c21", hp{"hash": "0000000000000000"}), check("7f3a9c22", nil), check("7f3a9c22", nil)))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":3`)
	require.Len(t, st.rows, 2)
	assert.Equal(t, "d8a02454762c254b", st.rows["7f3a9c21"].Hash)

	// The reporter's telemetry row is untouched by this stream.
	h := r.Health(MeshStream)
	require.Len(t, h, 1)
	assert.True(t, h[0].LastAcceptedAt.IsZero())
	assert.True(t, h[0].LastAttemptAt.IsZero())
}

func TestCheckValidation(t *testing.T) {
	st := &memChecks{}
	r := checkRegistry(t, st)
	w := post(r, testToken, MeshCheckStream, checkBody(t,
		check("XYZ", nil),
		check("aa000001", hp{"sender": "abcd"}),
		check("aa000002", hp{"hash": "nothex"}),
		check("aa000003", hp{"channel": "sierra-test"}),
		check("aa000004", hp{"sent_at": heardNow.Add(time.Hour).UnixMilli()}),
		check("aa000005", hp{"sent_at": heardNow.Add(-30 * 24 * time.Hour).UnixMilli()}),
		check("aa000006", hp{"sent_at": 0}),
		check("aa000007", hp{"sender": heardRetired}),
		check("aa000008", hp{"text": "never stored"}),
	))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), `"accepted":1`)
	require.Len(t, st.rows, 1)
	assert.Contains(t, st.rows, "aa000008")
	for _, want := range []string{"checks[0]: id must be", "checks[1]: sender must be", "checks[2]: hash must be", "checks[3]: channel must be",
		"checks[4]: sent_at is in the future", "checks[5]: sent more than", "checks[6]: sent_at is required", "1 checks from radios this server does not take"} {
		assert.Contains(t, w.Body.String(), want)
	}

	// Every check skipped is still a 202: a 400 is the envelope's.
	w = post(r, testToken, MeshCheckStream, checkBody(t, check("XYZ", nil)))
	assert.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	for body, status := range map[string]int{
		`{"schema_version":2,"checks":[{}]}`: http.StatusBadRequest,
		`{"schema_version":1,"checks":[]}`:   http.StatusBadRequest,
		`not json`:                           http.StatusBadRequest,
	} {
		assert.Equal(t, status, post(r, testToken, MeshCheckStream, body).Code, body)
	}
	many := make([]hp, 201)
	for i := range many {
		many[i] = check("7f3a9c21", nil)
	}
	assert.Equal(t, http.StatusRequestEntityTooLarge, post(r, testToken, MeshCheckStream, checkBody(t, many...)).Code)
}

func TestCheckGrantStoreAndFailure(t *testing.T) {
	// A reporter without the grant.
	r := checkRegistry(t, &memChecks{}, MeshStream)
	assert.Equal(t, http.StatusForbidden, post(r, testToken, MeshCheckStream, checkBody(t, check("7f3a9c21", nil))).Code)
	assert.Equal(t, http.StatusUnauthorized, post(r, "wrong", MeshCheckStream, checkBody(t, check("7f3a9c21", nil))).Code)
	// No store wired.
	r = checkRegistry(t, nil)
	assert.Equal(t, http.StatusBadRequest, post(r, testToken, MeshCheckStream, checkBody(t, check("7f3a9c21", nil))).Code)
	// The store failing is ours: 503, and the reporter's row carries no
	// error from this stream.
	r = checkRegistry(t, &memChecks{fail: errors.New("down")})
	w := post(r, testToken, MeshCheckStream, checkBody(t, check("7f3a9c21", nil)))
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.NotEmpty(t, w.Header().Get("Retry-After"))
	assert.Empty(t, r.Health(MeshStream)[0].LastError)
}
