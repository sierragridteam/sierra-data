package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/dpup/prefab/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/jobs"
	"github.com/sierragridteam/sierra-data/internal/store"
	"github.com/sierragridteam/sierra-data/internal/storetest"
)

// The command asks from a process without the lease; the writer does the work.
func TestJobCommandEndToEnd(t *testing.T) {
	url := storetest.URL(t)
	w, err := store.Open(url)
	require.NoError(t, err)
	defer w.Close()
	r, err := store.OpenReader(url)
	require.NoError(t, err)
	defer r.Close()

	ctx, cancel := context.WithCancel(logging.EnsureLogger(context.Background()))
	defer cancel()
	var got jobs.Params
	runner := &jobs.Runner{Store: w, Poll: 10 * time.Millisecond, Jobs: []jobs.Job{{Name: "fix",
		Run: func(_ context.Context, p jobs.Params, report func(jobs.Outcome) error) error {
			got = p
			for _, o := range []jobs.Outcome{jobs.Done, jobs.Skipped, jobs.Done, jobs.Done} {
				if err := report(o); err != nil {
					return err
				}
			}
			return nil
		}}}}
	go runner.Run(ctx)

	var out bytes.Buffer
	since := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	code := requestJob(ctx, r, "fix", jobs.Params{Limit: 2, Since: since}, true, 5*time.Millisecond, &out)
	assert.Zero(t, code, out.String())
	assert.Contains(t, out.String(), "fix: succeeded, 2 done, 1 skipped, 0 failed")
	assert.True(t, got.Since.Equal(since))

	out.Reset()
	assert.Equal(t, 1, requestJob(ctx, r, "gone", jobs.Params{}, true, 5*time.Millisecond, &out))
	assert.Contains(t, out.String(), `no job "gone"`)
}

func TestJobCommandRefusesABadRequest(t *testing.T) {
	seen := map[string]bool{}
	for _, j := range gridJobs(jobDeps{}) {
		assert.NotEmpty(t, j.Summary)
		assert.False(t, seen[j.Name], "two jobs named %s", j.Name)
		seen[j.Name] = true
	}
	var list bytes.Buffer
	assert.Zero(t, runJobCommand(nil, &list))
	assert.Contains(t, list.String(), "enhance-missing")
	for _, args := range [][]string{{"nope"}, {"-limit", "-1", "enhance-missing"}, {"-since", "monday", "enhance-missing"}, {"enhance-missing", "-limit", "2"}} {
		var out bytes.Buffer
		assert.Equal(t, 2, runJobCommand(args, &out), "%v", args)
		assert.NotEmpty(t, out.String())
	}
}
