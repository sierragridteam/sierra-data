package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/pushingest"
)

const reporterToken = "reporter-token-for-tests"

func withReporter(app *gridApp) {
	sum := sha256.Sum256([]byte(reporterToken))
	app.cfg.Grid.Ingest.Reporters = []config.Reporter{{ID: "alanpi",
		TokenSha256: hex.EncodeToString(sum[:]), Streams: []string{pushingest.MeshStream}}}
}

// push sends a preflight push (auth and grant checked, nothing recorded)
// and returns the response.
func push(t *testing.T, port int, token string, hdr ...string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://127.0.0.1:%d/api/v1/ingest/%s?preflight=true", port, pushingest.MeshStream), nil)
	req.Header.Set("Authorization", "Bearer "+token)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	return resp
}

func TestIngestPathMatchesPushingest(t *testing.T) {
	assert.Equal(t, pushingest.IngestPath, ingestPath)
}

// D9: a push that lands on a reader is forwarded to the writer (same bearer,
// its answer relayed); with no live writer it is a 503 with Retry-After; a
// takeover moves where pushes land without the pusher noticing.
func TestPushIngestIsForwardedToTheWriter(t *testing.T) {
	blockOutbound(t)
	dbURL := seededGridDB(t)
	a, portA := preparedGrid(t, dbURL)
	withReporter(a)
	ha := runGrid(t, a)
	require.Eventually(t, func() bool { return push(t, portA, reporterToken).StatusCode == http.StatusNoContent },
		20*time.Second, 20*time.Millisecond, "a's writer term serves pushes")

	b, portB := preparedGrid(t, dbURL)
	withReporter(b)
	hb := runGrid(t, b)
	require.Eventually(t, func() bool { return hb.state() == "ACTIVE" }, 5*time.Second, 10*time.Millisecond)
	require.False(t, b.DatabaseHeld(), "a holds the lease; b campaigns")

	assert.Equal(t, http.StatusNoContent, push(t, portA, reporterToken).StatusCode, "the writer serves it")
	assert.Equal(t, http.StatusNoContent, push(t, portB, reporterToken).StatusCode, "a reader forwards it")
	bad := push(t, portB, "wrong")
	assert.Equal(t, http.StatusUnauthorized, bad.StatusCode, "the writer's answer is relayed")
	assert.NotEmpty(t, bad.Header.Get("WWW-Authenticate"))

	// a yields: b takes over and serves pushes itself; a now forwards to b.
	assert.Equal(t, http.StatusOK, ha.post("/yield"))
	require.Eventually(t, func() bool { return push(t, portB, reporterToken).StatusCode == http.StatusNoContent },
		5*time.Second, 10*time.Millisecond, "b took over and serves pushes")
	assert.Equal(t, http.StatusNoContent, push(t, portA, reporterToken).StatusCode)

	// A forwarded request that reaches a non-writer is not forwarded again.
	loop := push(t, portA, reporterToken, forwardedHeader, "elsewhere")
	assert.Equal(t, http.StatusServiceUnavailable, loop.StatusCode)

	// No writer at all: 503 with Retry-After, from both.
	assert.Equal(t, http.StatusOK, hb.post("/yield"))
	for _, port := range []int{portA, portB} {
		resp := push(t, port, reporterToken)
		assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
		assert.Equal(t, "2", resp.Header.Get("Retry-After"))
	}
}

// A mesh.heard report that lands on a reader is forwarded to the writer,
// which stages it in the store: the relay does not know which instance it
// reached, and a reader cannot write.
func TestHeardReportOnAReaderIsStagedByTheWriter(t *testing.T) {
	blockOutbound(t)
	dbURL := seededGridDB(t)
	withRelay := func(app *gridApp) {
		sum := sha256.Sum256([]byte(reporterToken))
		app.cfg.Grid.Ingest.Reporters = []config.Reporter{{ID: "relay",
			TokenSha256: hex.EncodeToString(sum[:]), Streams: []string{pushingest.MeshHeardStream}}}
	}
	a, portA := preparedGrid(t, dbURL)
	withRelay(a)
	runGrid(t, a)
	preflight := func(port int) int {
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://127.0.0.1:%d/api/v1/ingest/%s?preflight=true", port, pushingest.MeshHeardStream), nil)
		req.Header.Set("Authorization", "Bearer "+reporterToken)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		return resp.StatusCode
	}
	require.Eventually(t, func() bool { return preflight(portA) == http.StatusNoContent },
		20*time.Second, 20*time.Millisecond, "a's writer term serves pushes")
	b, portB := preparedGrid(t, dbURL)
	withRelay(b)
	hb := runGrid(t, b)
	require.Eventually(t, func() bool { return hb.state() == "ACTIVE" }, 5*time.Second, 10*time.Millisecond)
	require.False(t, b.DatabaseHeld(), "a holds the lease; b is a reader")

	to := time.Now().Add(-time.Minute).UnixMilli()
	body := fmt.Sprintf(`{"schema_version":1,"messages":[{"receiver":"%s","boot":"b1","seq":1,"from":%d,"to":%d,"lost":0,
		"packets":[{"idx":0,"at":%d,"hash":"0123456789abcdef","route":1,"kind":5,"hops":0,"hash_size":0,"snr":5,"rssi":-90}]}]}`,
		strings.Repeat("ab", 32), to-60000, to, to-1000)
	req, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://127.0.0.1:%d/api/v1/ingest/%s", portB, pushingest.MeshHeardStream), strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+reporterToken)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusAccepted, resp.StatusCode, string(out))
	assert.Contains(t, string(out), `"accepted":1`)

	db, err := sql.Open("pgx", dbURL)
	require.NoError(t, err)
	defer db.Close()
	var windows, packets int
	require.NoError(t, db.QueryRow(`SELECT (SELECT count(*) FROM mesh_heard_windows), (SELECT count(*) FROM mesh_heard)`).Scan(&windows, &packets))
	assert.Equal(t, 1, windows)
	assert.Equal(t, 1, packets)
}
