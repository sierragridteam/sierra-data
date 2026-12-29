package ingest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dpup/prefab/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	api "github.com/sierragridteam/sierra-data/api/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/jobs"
)

// fakeStoredEnhancer answers as the incident pipeline does.
type fakeStoredEnhancer struct {
	seen []*api.Incident
	err  error
}

func (f *fakeStoredEnhancer) EnhanceStoredIncident(_ context.Context, in *api.Incident) error {
	f.seen = append(f.seen, proto.Clone(in).(*api.Incident))
	if f.err != nil {
		return f.err
	}
	in.Description = "A tree blocks both lanes."
	in.CondensedSummary = "Tree across both lanes"
	in.Impact = api.AlertImpact_IMPACT_SEVERE
	in.AiRequest, in.AiResponse = "req", "{}"
	in.AiEnhancedAt = timestamppb.New(time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC))
	return nil
}

func TestEnhanceMissing(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	st := newSchedStore(t)
	seedSchedSources(t, st, "chp", "nws")
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	roads, weather := &fakeStoredEnhancer{}, &fakeNWSEnhancer{summary: "Snow above Arnold."}
	inc := NewRoadIncidentNormalizer(&config.Config{AI: config.AIConfig{Model: "m"}}, &fakeRoadsAPI{})

	addIncident := func(id string, at time.Time) *gridv1.Event {
		ev := inc.buildEvent(&api.Incident{
			Id: id, Type: api.AlertType_INCIDENT, Severity: api.AlertSeverity_WARNING,
			Location: &api.Coordinates{Latitude: 38.2, Longitude: -120.3}, LocationDescription: "Sr4 / Avery",
			Description: "Traffic Hazard", OriginalText: "1125 TREE ACR BOTH LNS", LastUpdated: timestamppb.New(at),
		})
		_, err := st.UpsertEvent(ctx, ev)
		require.NoError(t, err)
		return ev
	}
	addAlert := func(id string) {
		ev := schedEvent(id, "nws", gridv1.Layer_WEATHER_ALERT)
		ev.Description, ev.ObservedAt = "text", timestamppb.New(now.Add(-time.Hour))
		_, err := st.UpsertEvent(ctx, ev)
		require.NoError(t, err)
	}
	over := func(id string, at time.Time) {
		require.NoError(t, st.TransitionEvents(ctx, []string{id}, gridv1.EventStatus_RESOLVED, at))
	}
	addIncident("chp:new", now)
	over("chp:new", now.Add(-24*time.Hour))
	addIncident("chp:older", now)
	over("chp:older", now.Add(-48*time.Hour))
	addIncident("chp:ancient", now)
	over("chp:ancient", now.Add(-60*24*time.Hour))
	addIncident("chp:live", now) // its poller's
	addAlert("nws:live")
	before, err := st.GetEvent(ctx, "chp:new")
	require.NoError(t, err)

	run := func(p jobs.Params) (counts [3]int, err error) {
		job := (&EnhanceMissing{Store: st, Incidents: inc, Roads: roads, Weather: weather, Model: "m",
			now: func() time.Time { return now }}).Job()
		err = job.Run(ctx, p, func(o jobs.Outcome) error { counts[o]++; return nil })
		return counts, err
	}

	// A refusal changes nothing.
	roads.err, weather.err = errors.New("refused"), errors.New("refused")
	counts, err := run(jobs.Params{})
	require.NoError(t, err)
	assert.Equal(t, [3]int{jobs.Failed: 3}, counts)
	same, err := st.GetEvent(ctx, "chp:new")
	require.NoError(t, err)
	assert.True(t, proto.Equal(before, same))

	roads.err, weather.err, roads.seen = nil, nil, nil
	counts, err = run(jobs.Params{})
	require.NoError(t, err)
	assert.Equal(t, [3]int{jobs.Done: 3}, counts)
	require.Len(t, roads.seen, 2)
	assert.Equal(t, "chp:new", roads.seen[0].Id, "newest first")
	assert.Equal(t, "1125 TREE ACR BOTH LNS", roads.seen[0].OriginalText)
	assert.Equal(t, "Traffic Hazard", roads.seen[0].Description)
	assert.Equal(t, "Sr4 / Avery", roads.seen[0].LocationDescription)

	got, err := st.GetEvent(ctx, "chp:new")
	require.NoError(t, err)
	assert.Equal(t, "Tree across both lanes", got.GetHeadline())
	assert.Equal(t, "A tree blocks both lanes.", got.GetSummary())
	assert.Equal(t, "1125 TREE ACR BOTH LNS", got.GetDescription())
	assert.Equal(t, "severe", got.GetRoadIncident().GetImpact())
	assert.Equal(t, gridv1.Severity_SEVERE, got.GetSeverity())
	assert.Equal(t, gridv1.EventStatus_RESOLVED, got.GetStatus())
	assert.Equal(t, before.GetRevision(), got.GetRevision())
	assert.True(t, proto.Equal(before.GetObservedAt(), got.GetObservedAt()))
	assert.True(t, proto.Equal(before.GetIngestedAt(), got.GetIngestedAt()))
	alert, err := st.GetEvent(ctx, "nws:live")
	require.NoError(t, err)
	assert.Equal(t, "Snow above Arnold.", alert.GetSummary())
	for _, id := range []string{"chp:live", "chp:ancient"} {
		ev, err := st.GetEvent(ctx, id)
		require.NoError(t, err)
		assert.Nil(t, ev.GetEnhancement(), id)
	}

	// An incident whose text became its headline still has text.
	in := storedIncident(inc.buildEvent(&api.Incident{Id: "chp:x", Location: &api.Coordinates{Latitude: 38, Longitude: -120},
		Description: "TREE DOWN", OriginalText: "TREE DOWN"}))
	assert.Equal(t, "TREE DOWN", in.OriginalText)

	// Again: nothing left. Asked to look further back: the old one.
	counts, err = run(jobs.Params{})
	require.NoError(t, err)
	assert.Equal(t, [3]int{}, counts)
	counts, err = run(jobs.Params{Since: now.Add(-90 * 24 * time.Hour)})
	require.NoError(t, err)
	assert.Equal(t, [3]int{jobs.Done: 1}, counts)
}

func TestEnhanceMissingGivesUp(t *testing.T) {
	ctx := logging.EnsureLogger(context.Background())
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		_, err := st.UpsertEvent(ctx, schedEvent("nws:"+id, "nws", gridv1.Layer_WEATHER_ALERT))
		require.NoError(t, err)
	}
	// Bad answers do not end the job, however many come first.
	bad := &fakeNWSEnhancer{err: errors.New("cut off")}
	require.NoError(t, (&EnhanceMissing{Store: st, Weather: bad}).Job().Run(ctx, jobs.Params{Since: time.Unix(1, 0)},
		func(jobs.Outcome) error { return nil }))
	assert.Equal(t, 7, bad.calls)
	weather := &fakeNWSEnhancer{err: fmt.Errorf("refused: %w", context.DeadlineExceeded)}
	job := (&EnhanceMissing{Store: st, Weather: weather}).Job()
	err := job.Run(ctx, jobs.Params{Since: time.Unix(1, 0)}, func(jobs.Outcome) error { return nil })
	require.ErrorContains(t, err, "refused")
	assert.Equal(t, enhanceMissingGiveUp, weather.calls)
	require.Error(t, (&EnhanceMissing{Store: st}).Job().Run(ctx, jobs.Params{}, nil), "off")
}
