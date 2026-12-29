package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/storetest"
)

func TestJobRequests(t *testing.T) {
	ctx := context.Background()
	url := storetest.URL(t)
	w, err := Open(url)
	require.NoError(t, err)
	defer w.Close()
	r, err := OpenReader(url) // the requesting process holds no lease
	require.NoError(t, err)
	defer r.Close()

	_, err = w.NextJob(ctx)
	require.ErrorIs(t, err, ErrNotFound)
	a, created, err := r.EnqueueJob(ctx, "fix", `{"limit":2}`)
	require.NoError(t, err)
	assert.True(t, created)
	again, created, err := r.EnqueueJob(ctx, "fix", `{}`)
	require.NoError(t, err)
	assert.False(t, created, "an unfinished request is joined")
	assert.Equal(t, a, again)
	b, _, err := r.EnqueueJob(ctx, "other", `{}`)
	require.NoError(t, err)

	next, err := w.NextJob(ctx)
	require.NoError(t, err)
	assert.Equal(t, a, next, "oldest first")
	next.Status, next.Done, next.Failed = JobRunning, 1, 1
	require.ErrorIs(t, r.SaveJob(ctx, next), ErrNotWriter)
	require.NoError(t, w.SaveJob(ctx, next))
	resumed, err := w.NextJob(ctx)
	require.NoError(t, err)
	assert.Equal(t, next, resumed, "a running job is picked up again, counts and all")

	next.Status, next.Error = JobFailed, "no"
	require.NoError(t, w.SaveJob(ctx, next))
	got, err := r.GetJob(ctx, a.ID)
	require.NoError(t, err)
	assert.Equal(t, next, got)
	assert.True(t, got.Finished())
	after, err := w.NextJob(ctx)
	require.NoError(t, err)
	assert.Equal(t, b.ID, after.ID)
	_, created, err = r.EnqueueJob(ctx, "fix", `{}`)
	require.NoError(t, err)
	assert.True(t, created, "a finished job can be asked for again")
}

func TestFillEnhancement(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	seedSource(t, s, "usgs")
	ev := testEvent("usgs:1", gridv1.Severity_SEVERE, gridv1.EventStatus_RESOLVED, "raw")
	_, err := s.UpsertEvent(ctx, ev)
	require.NoError(t, err)
	before, err := s.GetEvent(ctx, "usgs:1")
	require.NoError(t, err)
	stamp, _, err := s.EventVersion(ctx, "usgs:1")
	require.NoError(t, err)

	apply := func(e *gridv1.Event) {
		e.Headline, e.Severity = "written", gridv1.Severity_MINOR
		e.Enhancement = &gridv1.Enhancement{Model: "m"}
	}
	ok, err := s.FillEnhancement(ctx, "usgs:1", before.GetRevision()+1, apply)
	require.NoError(t, err)
	assert.False(t, ok, "the event has moved on")
	ok, err = s.FillEnhancement(ctx, "usgs:none", 1, apply)
	require.NoError(t, err)
	assert.False(t, ok)
	ok, err = s.FillEnhancement(ctx, "usgs:1", before.GetRevision(), apply)
	require.NoError(t, err)
	assert.True(t, ok)

	after, err := s.GetEvent(ctx, "usgs:1")
	require.NoError(t, err)
	want := proto.Clone(before).(*gridv1.Event)
	apply(want)
	assert.True(t, proto.Equal(want, after), "only what apply set changed: %v", after)
	assert.Equal(t, 1, revisionCount(t, s, "usgs:1"))
	moved, _, err := s.EventVersion(ctx, "usgs:1")
	require.NoError(t, err)
	assert.NotEqual(t, stamp, moved, "the ETag moves with the body")
	needs, err := s.NeedsUpdate(ctx, after)
	require.NoError(t, err)
	assert.False(t, needs, "the stored hash is the stored event's")
	found, _, err := s.QueryEvents(ctx, EventQuery{Lite: true, MinSeverity: gridv1.Severity_MODERATE,
		Statuses: []gridv1.EventStatus{gridv1.EventStatus_RESOLVED}})
	require.NoError(t, err)
	assert.Empty(t, found, "the severity column follows")

	ok, err = s.FillEnhancement(ctx, "usgs:1", before.GetRevision(), apply)
	require.NoError(t, err)
	assert.False(t, ok, "already enhanced")
}
