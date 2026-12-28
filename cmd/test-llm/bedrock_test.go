package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/lib/llm"
)

type cannedModel struct{ prompts []string }

func (c *cannedModel) CompleteJSON(_ context.Context, req llm.JSONRequest) (string, error) {
	c.prompts = append(c.prompts, req.Prompt)
	return `{"impact":"light","road_status":"closed"}`, nil
}

func TestReplayComparesWithTheRecordedAnswer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "ROAD_INCIDENT", r.URL.Query().Get("layer"))
		assert.Equal(t, "true", r.URL.Query().Get("enhancement_io"), "without it the Grid blanks both texts")
		_, _ = w.Write([]byte(`{"revisions":[
			{"event":{"enhancement":{"model":"old","request":"one","response":"{\"impact\":\"light\",\"road_status\":\"open\"}"}}},
			{"event":{"enhancement":{"model":"old","request":"one","response":"{}"}}},
			{"event":{"enhancement":null}}]}`))
	}))
	defer srv.Close()
	m := &cannedModel{}
	b := bedrockProbe{ai: m, timeout: time.Second, grid: srv.URL, replay: 5}

	set, err := b.recorded("ROAD_INCIDENT", time.Unix(0, 0), time.Unix(3600, 0))
	require.NoError(t, err)
	require.Len(t, set, 1, "one request is replayed once")

	r := &report{}
	b.replayAll(r, "new", "Incidents", set, llm.JSONRequest{}, []string{"impact", "road_status"})
	assert.Equal(t, []string{"one"}, m.prompts)
	assert.Contains(t, r.String(), "impact: same as recorded in 1 of 1")
	assert.Contains(t, r.String(), "road_status was `open`, now `closed`")
}
