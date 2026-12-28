package ingest

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
	"github.com/sierragridteam/sierra-data/internal/storetest"
)

// fakeNormalizer returns a canned PollResult (or error), mutable between
// ticks, and captures the Prior each Poll received.
type fakeNormalizer struct {
	ids       []string
	result    *PollResult
	err       error
	polls     int
	lastPrior Prior
}

func (f *fakeNormalizer) SourceIDs() []string { return f.ids }

func (f *fakeNormalizer) Poll(ctx context.Context, prior Prior) (*PollResult, error) {
	f.polls++
	f.lastPrior = prior
	if f.err != nil {
		return nil, f.err
	}
	return f.result, nil
}

type fakeNWSEnhancer struct {
	calls        int
	lastPlaces   []string
	lastSiblings []NWSSibling
	summary      string
	// distinction answers by the alert's description (the fake's key for
	// "which alert is this"); a missing one is the empty string.
	distinction map[string]string
	err         error
}

func (f *fakeNWSEnhancer) Enhance(ctx context.Context, headline, description string, placeNames []string, siblings []NWSSibling) (NWSEnhancement, error) {
	f.calls++
	f.lastPlaces = placeNames
	f.lastSiblings = siblings
	if f.err != nil {
		return NWSEnhancement{}, f.err
	}
	return NWSEnhancement{
		Summary: f.summary, Distinction: f.distinction[description],
		Request: "req:" + headline, Response: `{"summary":"` + f.summary + `"}`,
	}, nil
}

func newSchedStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(storetest.URL(t))
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })
	return s
}

// seedSchedSources seeds registry rows so RecordAttempt and the events
// source_id foreign key work.
func seedSchedSources(t *testing.T, s *store.Store, ids ...string) {
	t.Helper()
	seeds := make([]store.SourceSeed, 0, len(ids))
	for _, id := range ids {
		seeds = append(seeds, store.SourceSeed{ID: id, Name: id, PollInterval: time.Minute})
	}
	require.NoError(t, s.SeedSources(context.Background(), seeds))
}

func schedEvent(id, src string, layer gridv1.Layer) *gridv1.Event {
	return &gridv1.Event{
		Id:         id,
		Layer:      layer,
		Severity:   gridv1.Severity_MODERATE,
		Status:     gridv1.EventStatus_ACTIVE,
		Headline:   "headline " + id,
		Provenance: &gridv1.Provenance{SourceId: src},
	}
}

func sourceByID(t *testing.T, s *store.Store, id string) *gridv1.Source {
	t.Helper()
	srcs, err := s.ListSources(context.Background())
	require.NoError(t, err)
	for _, src := range srcs {
		if src.GetId() == id {
			return src
		}
	}
	t.Fatalf("source %s not found", id)
	return nil
}

func eventStatus(t *testing.T, s *store.Store, id string) gridv1.EventStatus {
	t.Helper()
	ev, err := s.GetEvent(context.Background(), id)
	require.NoError(t, err)
	return ev.GetStatus()
}

// A failed poll must record the error for every covered source and must NOT
// resolve or expire anything — an error never becomes an all-clear.
func TestTickFailedPollNeverTransitions(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "s1")

	fn := &fakeNormalizer{
		ids:    []string{"s1"},
		result: &PollResult{Events: []*gridv1.Event{schedEvent("s1:a", "s1", gridv1.Layer_EARTHQUAKE)}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"s1": {Disappearance: store.DisappearanceResolve}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	sched.tick(ctx, spec, ps)
	require.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "s1:a"))
	assert.Equal(t, gridv1.SourceStatus_OK, sourceByID(t, st, "s1").GetStatus())

	// Now the fetch fails: the stored event must stay ACTIVE at revision 1
	// (no lifecycle transition, no new revision), and health must degrade.
	fn.err = assert.AnError
	sched.tick(ctx, spec, ps)

	ev, err := st.GetEvent(ctx, "s1:a")
	require.NoError(t, err)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, ev.GetStatus())
	assert.Equal(t, uint32(1), ev.GetRevision())

	src := sourceByID(t, st, "s1")
	assert.Equal(t, gridv1.SourceStatus_STALE, src.GetStatus()) // last success moments ago
	assert.NotEmpty(t, src.GetLastError())
}

// A successful poll upserts the returned set and resolves what disappeared
// (resolve policy: the feed is authoritatively active-only).
func TestTickResolvesDisappeared(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "s1")

	fn := &fakeNormalizer{
		ids: []string{"s1"},
		result: &PollResult{Events: []*gridv1.Event{
			schedEvent("s1:keep", "s1", gridv1.Layer_ROAD_INCIDENT),
			schedEvent("s1:gone", "s1", gridv1.Layer_ROAD_INCIDENT),
		}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"s1": {Disappearance: store.DisappearanceResolve}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	sched.tick(ctx, spec, ps)
	require.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "s1:keep"))
	require.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "s1:gone"))

	fn.result = &PollResult{Events: []*gridv1.Event{schedEvent("s1:keep", "s1", gridv1.Layer_ROAD_INCIDENT)}}
	sched.tick(ctx, spec, ps)

	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "s1:keep"))
	gone, err := st.GetEvent(ctx, "s1:gone")
	require.NoError(t, err)
	assert.Equal(t, gridv1.EventStatus_RESOLVED, gone.GetStatus())
	assert.Equal(t, uint32(2), gone.GetRevision(), "the all-clear is a recorded revision")
	assert.Equal(t, gridv1.SourceStatus_OK, sourceByID(t, st, "s1").GetStatus())
}

// Expire policy: a disappeared event only becomes EXPIRED once past its own
// expires time, or once the expire_after grace has elapsed since the LAST
// SUCCESSFUL POLL that included it. observed_at is the time of the last
// content change and must NOT anchor the grace — a stable event that misses
// one poll would be expired instantly.
func TestTickExpirePolicy(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	t0 := time.Now().UTC().Truncate(time.Second) // wall-anchored: UpsertEvent stamps last_seen_at with the store's wall clock, and TouchSeen's staleness cutoff compares against it — a mocked clock far from wall time would make the cutoff misbehave in ways production (one clock) never sees
	now := t0

	past := schedEvent("wx:past", "nws", gridv1.Layer_WEATHER_ALERT)
	past.Expires = timestamppb.New(t0.Add(-time.Hour))
	future := schedEvent("wx:future", "nws", gridv1.Layer_WEATHER_ALERT)
	future.Expires = timestamppb.New(t0.Add(48 * time.Hour))
	stale := schedEvent("wx:stale", "nws", gridv1.Layer_WEATHER_ALERT)
	stale.ObservedAt = timestamppb.New(t0.Add(-48 * time.Hour)) // no expires; content 48h old

	fn := &fakeNormalizer{
		ids:    []string{"nws"},
		result: &PollResult{Events: []*gridv1.Event{past, future, stale}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"nws": {
			Disappearance: store.DisappearanceExpire,
			ExpireAfter:   24 * time.Hour,
		}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	sched.now = func() time.Time { return now }
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	sched.tick(ctx, spec, ps) // all present: last seen = t0

	// Everything disappears from the feed.
	fn.result = &PollResult{}
	sched.tick(ctx, spec, ps)

	assert.Equal(t, gridv1.EventStatus_EXPIRED, eventStatus(t, st, "wx:past"),
		"missing and past its own expires: expired")
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:future"),
		"missing from feed but not yet past expires: stays active")
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:stale"),
		"content is 48h old but the feed listed it moments ago: the grace runs from last seen, not observed_at")

	// Missing continuously: expired once the grace since last seen elapses.
	now = t0.Add(23 * time.Hour)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:stale"),
		"still within the grace since last seen")

	now = t0.Add(25 * time.Hour)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_EXPIRED, eventStatus(t, st, "wx:stale"),
		"missing continuously past the grace since last seen: expired")
}

// A stable event (unchanged content => hash-equal no-op upserts) present in
// every poll for LONGER than the expire grace, then missing once, must not
// expire until the grace elapses after its last successful appearance.
func TestTickExpireAnchorsToLastSeen(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")

	t0 := time.Now().UTC().Truncate(time.Second) // wall-anchored: UpsertEvent stamps last_seen_at with the store's wall clock, and TouchSeen's staleness cutoff compares against it — a mocked clock far from wall time would make the cutoff misbehave in ways production (one clock) never sees
	now := t0
	ev := schedEvent("wx:stable", "nws", gridv1.Layer_WEATHER_ALERT)
	ev.ObservedAt = timestamppb.New(t0) // content never changes after this

	fn := &fakeNormalizer{ids: []string{"nws"}, result: &PollResult{Events: []*gridv1.Event{ev}}}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"nws": {
			Disappearance: store.DisappearanceExpire,
			ExpireAfter:   24 * time.Hour,
		}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	sched.now = func() time.Time { return now }
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	// Present in every poll across 30h (> the 24h grace). Each tick after
	// the first is a hash-equal no-op upsert; only TouchSeen moves.
	for _, offset := range []time.Duration{0, 10 * time.Hour, 20 * time.Hour, 30 * time.Hour} {
		now = t0.Add(offset)
		sched.tick(ctx, spec, ps)
		require.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:stable"))
	}
	got, err := st.GetEvent(ctx, "wx:stable")
	require.NoError(t, err)
	require.Equal(t, uint32(1), got.GetRevision(), "sanity: re-polls were no-op upserts")

	// Missing one poll, 1h after its last appearance (t0+30h): observed_at
	// is 31h stale, but the grace runs from last seen — stays active.
	fn.result = &PollResult{}
	now = t0.Add(31 * time.Hour)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:stable"),
		"one missed poll must not expire a stable event")

	// Still missing just inside the grace since last seen: still active.
	now = t0.Add(53 * time.Hour)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:stable"))

	// Missing continuously past the grace since last seen (t0+30h+24h): expired.
	now = t0.Add(55 * time.Hour)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_EXPIRED, eventStatus(t, st, "wx:stable"))
}

// shouldExpire falls back to observed_at then ingested_at only for rows with
// a zero LastSeenAt (pre-migration rows from an old-schema DB).
func TestShouldExpireLastSeenFallback(t *testing.T) {
	now := time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC)
	grace := 24 * time.Hour

	observedOld := &gridv1.Event{ObservedAt: timestamppb.New(now.Add(-48 * time.Hour))}
	assert.True(t, shouldExpire(store.StoredEvent{Event: observedOld}, grace, now),
		"zero last-seen falls back to observed_at")
	assert.False(t, shouldExpire(store.StoredEvent{Event: observedOld, LastSeenAt: now.Add(-time.Hour)}, grace, now),
		"a recent last-seen wins over stale observed_at")

	ingestedOld := &gridv1.Event{IngestedAt: timestamppb.New(now.Add(-48 * time.Hour))}
	assert.True(t, shouldExpire(store.StoredEvent{Event: ingestedOld}, grace, now),
		"no observed_at falls back to ingested_at")

	assert.False(t, shouldExpire(store.StoredEvent{Event: &gridv1.Event{}}, grace, now),
		"no reference time at all: never grace-expired")
}

// The enhancement budget caps Enhance calls per tick; unenhanced events are
// still upserted raw, and unchanged content on a later tick spends nothing.
func TestTickEnhancementBudget(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")

	a := schedEvent("wx:a", "nws", gridv1.Layer_WEATHER_ALERT)
	b := schedEvent("wx:b", "nws", gridv1.Layer_WEATHER_ALERT)
	fn := &fakeNormalizer{ids: []string{"nws"}, result: &PollResult{Events: []*gridv1.Event{a, b}}}
	fe := &fakeNWSEnhancer{summary: "Two plain sentences."}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning:        map[string]config.SourceTuning{"nws": {Disappearance: store.DisappearanceExpire}},
		Enhancer:      fe,
		EnhancerModel: "gpt-5-mini",
		BudgetPerTick: 1,
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	sched.tick(ctx, spec, ps)
	assert.Equal(t, 1, fe.calls, "budget of 1 caps enhancement to one call")

	enhanced, err := st.GetEvent(ctx, "wx:a")
	require.NoError(t, err)
	assert.Equal(t, "Two plain sentences.", enhanced.GetSummary())
	require.NotNil(t, enhanced.GetEnhancement())
	assert.Equal(t, "gpt-5-mini", enhanced.GetEnhancement().GetModel())
	assert.Equal(t, []string{"summary"}, enhanced.GetEnhancement().GetFields())
	// Model I/O captured for transparency.
	assert.NotEmpty(t, enhanced.GetEnhancement().GetRequest())
	assert.NotEmpty(t, enhanced.GetEnhancement().GetResponse())

	raw, err := st.GetEvent(ctx, "wx:b")
	require.NoError(t, err)
	assert.Empty(t, raw.GetSummary(), "over-budget event is served raw")
	assert.Nil(t, raw.GetEnhancement())
	assert.Equal(t, gridv1.EventStatus_ACTIVE, raw.GetStatus(), "budget never blocks ingest")

	// Unchanged content on the next tick: budget resets but nothing is
	// spent (NeedsUpdate gates the spend), and the stored summary survives
	// the no-op upsert.
	sched.tick(ctx, spec, ps)
	assert.Equal(t, 1, fe.calls)
	enhanced, err = st.GetEvent(ctx, "wx:a")
	require.NoError(t, err)
	assert.Equal(t, "Two plain sentences.", enhanced.GetSummary())
}

// A model that does not answer is waited for once a tick: the tick's other
// alerts are stored raw without asking it.
func TestTickEnhancementTimeoutEndsTheTicksBudget(t *testing.T) {
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	fn := &fakeNormalizer{ids: []string{"nws"}, result: &PollResult{Events: []*gridv1.Event{
		schedEvent("wx:a", "nws", gridv1.Layer_WEATHER_ALERT),
		schedEvent("wx:b", "nws", gridv1.Layer_WEATHER_ALERT),
	}}}
	fe := &fakeNWSEnhancer{err: fmt.Errorf("nws enhancer: %w", context.DeadlineExceeded)}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning:        map[string]config.SourceTuning{"nws": {Disappearance: store.DisappearanceExpire}},
		Enhancer:      fe,
		BudgetPerTick: 5,
	})
	sched.tick(testCtx(), PollerSpec{Normalizer: fn, Interval: time.Minute}, &pollerState{})

	assert.Equal(t, 1, fe.calls)
	for _, id := range []string{"wx:a", "wx:b"} {
		ev, err := st.GetEvent(testCtx(), id)
		require.NoError(t, err)
		assert.Equal(t, gridv1.EventStatus_ACTIVE, ev.GetStatus())
	}
}

// Enhancement failure is log-and-continue: the alert is upserted raw.
func TestTickEnhancementFailureStillUpserts(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")

	fn := &fakeNormalizer{
		ids:    []string{"nws"},
		result: &PollResult{Events: []*gridv1.Event{schedEvent("wx:a", "nws", gridv1.Layer_WEATHER_ALERT)}},
	}
	fe := &fakeNWSEnhancer{err: assert.AnError}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning:        map[string]config.SourceTuning{"nws": {Disappearance: store.DisappearanceExpire}},
		Enhancer:      fe,
		BudgetPerTick: 5,
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine

	sched.tick(ctx, PollerSpec{Normalizer: fn, Interval: time.Minute}, ps)
	assert.Equal(t, 1, fe.calls)

	ev, err := st.GetEvent(ctx, "wx:a")
	require.NoError(t, err)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, ev.GetStatus())
	assert.Empty(t, ev.GetSummary())
	assert.Nil(t, ev.GetEnhancement())
}

// Enhancement passes the event's attached places (resolved to names) as the
// localization grounding, and non-weather-alert layers are never enhanced.
func TestTickEnhancementPlaceNamesAndLayerGate(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws", "usgs")
	require.NoError(t, st.UpsertPlace(ctx, &gridv1.Place{
		Id: "area:calaveras", Kind: gridv1.PlaceKind_AREA, Name: "Calaveras County", Slug: "calaveras",
	}))

	wx := schedEvent("wx:a", "nws", gridv1.Layer_WEATHER_ALERT)
	wx.PlaceIds = []string{"area:calaveras", "area:unknown"}
	quake := schedEvent("usgs:q", "usgs", gridv1.Layer_EARTHQUAKE)
	fn := &fakeNormalizer{
		ids:    []string{"nws", "usgs"},
		result: &PollResult{Events: []*gridv1.Event{quake, wx}},
	}
	fe := &fakeNWSEnhancer{summary: "Localized summary."}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning:        map[string]config.SourceTuning{"nws": {Disappearance: store.DisappearanceExpire}},
		Enhancer:      fe,
		BudgetPerTick: 5,
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine

	sched.tick(ctx, PollerSpec{Normalizer: fn, Interval: time.Minute}, ps)
	assert.Equal(t, 1, fe.calls, "earthquake layer must not be enhanced")
	assert.Equal(t, []string{"Calaveras County"}, fe.lastPlaces, "unknown place ids are skipped")
}

// PerSource partial failure: disappearance only sweeps the healthy source;
// the failed source's events are untouched and its health degrades.
func TestTickPerSourcePartialFailure(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "chp", "caltrans")

	fn := &fakeNormalizer{
		ids: []string{"chp", "caltrans"},
		result: &PollResult{Events: []*gridv1.Event{
			schedEvent("chp:gone", "chp", gridv1.Layer_ROAD_INCIDENT),
			schedEvent("caltrans:gone", "caltrans", gridv1.Layer_ROAD_INCIDENT),
		}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{
			"chp":      {Disappearance: store.DisappearanceResolve},
			"caltrans": {Disappearance: store.DisappearanceResolve},
		},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}
	sched.tick(ctx, spec, ps)

	// Next poll: both events disappear, but caltrans failed — only chp's
	// disappearance is meaningful.
	fn.result = &PollResult{PerSource: map[string]error{"caltrans": assert.AnError}}
	sched.tick(ctx, spec, ps)

	assert.Equal(t, gridv1.EventStatus_RESOLVED, eventStatus(t, st, "chp:gone"))
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "caltrans:gone"),
		"a failed source's missing events must not transition")

	assert.Equal(t, gridv1.SourceStatus_OK, sourceByID(t, st, "chp").GetStatus())
	caltrans := sourceByID(t, st, "caltrans")
	assert.Equal(t, gridv1.SourceStatus_STALE, caltrans.GetStatus())
	assert.NotEmpty(t, caltrans.GetLastError())
}

// SweepSuppress: a source whose fetch succeeded but whose full current set
// could not be computed (e.g. wildfire's standalone-perimeter set while the
// sibling feed is down) skips the disappearance sweep — a partial view must
// never become an all-clear — while its health still records the success.
func TestTickSweepSuppression(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "firis")

	fn := &fakeNormalizer{
		ids:    []string{"firis"},
		result: &PollResult{Events: []*gridv1.Event{schedEvent("firis:fire", "firis", gridv1.Layer_WILDFIRE)}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"firis": {Disappearance: store.DisappearanceResolve}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}
	sched.tick(ctx, spec, ps)
	require.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "firis:fire"))

	// The event disappears but the poller suppresses the sweep: fetch OK,
	// disappearance evidence incomplete.
	fn.result = &PollResult{SweepSuppress: []string{"firis"}}
	sched.tick(ctx, spec, ps)

	ev, err := st.GetEvent(ctx, "firis:fire")
	require.NoError(t, err)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, ev.GetStatus(),
		"suppressed sweep must not transition disappeared events")
	assert.Equal(t, uint32(1), ev.GetRevision())
	src := sourceByID(t, st, "firis")
	assert.Equal(t, gridv1.SourceStatus_OK, src.GetStatus(), "suppression still records success")
	assert.Empty(t, src.GetLastError())

	// Suppression lifted, still missing: the disappearance now resolves.
	fn.result = &PollResult{}
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_RESOLVED, eventStatus(t, st, "firis:fire"))
}

// Poll receives a Prior populated from the store's active/scheduled sets for
// exactly the poller's sources.
func TestTickPriorPopulatedFromStore(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "calfire", "firis")

	fn := &fakeNormalizer{
		ids: []string{"calfire", "firis"},
		result: &PollResult{Events: []*gridv1.Event{
			schedEvent("calfire:one", "calfire", gridv1.Layer_WILDFIRE),
			schedEvent("firis:two", "firis", gridv1.Layer_WILDFIRE),
		}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{
			"calfire": {Disappearance: store.DisappearanceResolve},
			"firis":   {Disappearance: store.DisappearanceResolve},
		},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	sched.tick(ctx, spec, ps)
	require.NotNil(t, fn.lastPrior, "Poll always receives a non-nil Prior")
	assert.Nil(t, fn.lastPrior.ByID("calfire:one"), "first tick: store is empty")
	assert.Empty(t, fn.lastPrior.ForSource("calfire"))

	sched.tick(ctx, spec, ps)
	prior := fn.lastPrior
	require.NotNil(t, prior.ByID("calfire:one"))
	assert.Equal(t, "headline calfire:one", prior.ByID("calfire:one").GetHeadline())
	assert.Nil(t, prior.ByID("calfire:nope"))

	forCalfire := prior.ForSource("calfire")
	require.Len(t, forCalfire, 1, "ForSource splits by source id")
	assert.Equal(t, "calfire:one", forCalfire[0].GetId())
	forWfigs := prior.ForSource("firis")
	require.Len(t, forWfigs, 1)
	assert.Equal(t, "firis:two", forWfigs[0].GetId())
	assert.Empty(t, prior.ForSource("caloes"), "sources outside the poller are not loaded")
}

// --- Supersession (PollResult.Superseded) -----------------------------------
//
// The inverse of SweepSuppress: an event the poller proves is gone because it
// knows its successor. It must resolve NOW rather than sit out the expire
// grace, which exists only for ambiguous absence.

func TestTickSupersededResolvesImmediatelyDespiteExpireGrace(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	t0 := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	now := t0

	old := schedEvent("wx:old", "nws", gridv1.Layer_WEATHER_ALERT)
	other := schedEvent("wx:other", "nws", gridv1.Layer_WEATHER_ALERT)
	fn := &fakeNormalizer{
		ids:    []string{"nws"},
		result: &PollResult{Events: []*gridv1.Event{old, other}},
	}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"nws": {
			Disappearance: store.DisappearanceExpire,
			ExpireAfter:   24 * time.Hour,
		}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	sched.now = func() time.Time { return now }
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}
	sched.tick(ctx, spec, ps)

	// Next tick: both drop out of Events, but only wx:old has a named successor.
	successor := schedEvent("wx:new", "nws", gridv1.Layer_WEATHER_ALERT)
	fn.result = &PollResult{Events: []*gridv1.Event{successor}, Superseded: []string{"wx:old"}}
	now = t0.Add(time.Minute)
	sched.tick(ctx, spec, ps)

	assert.Equal(t, gridv1.EventStatus_RESOLVED, eventStatus(t, st, "wx:old"),
		"a named successor makes absence unambiguous: resolve now, don't wait out the 24h grace")
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:other"),
		"merely absent: the expire grace still protects it")
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:new"))

	// The transition is a recorded revision, not a delete — history is kept.
	hist, _, err := st.EventHistory(ctx, "wx:old", 50, "")
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(hist), 2, "supersession writes a revision")

	// Idempotent: re-superseding an already-resolved id is a no-op.
	now = t0.Add(2 * time.Minute)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_RESOLVED, eventStatus(t, st, "wx:old"))
}

// Fail-loud: supersession obeys the same guard as the sweep. A source whose
// fetch failed transitions NOTHING, even if the poller named ids.
func TestTickSupersededSkippedWhenSourceFailed(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	now := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)

	old := schedEvent("wx:old", "nws", gridv1.Layer_WEATHER_ALERT)
	fn := &fakeNormalizer{ids: []string{"nws"}, result: &PollResult{Events: []*gridv1.Event{old}}}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"nws": {
			Disappearance: store.DisappearanceExpire, ExpireAfter: 24 * time.Hour,
		}},
	})
	ps := &pollerState{} // shared across this test's ticks, like a real poller goroutine
	sched.now = func() time.Time { return now }
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}
	sched.tick(ctx, spec, ps)

	fn.result = &PollResult{
		PerSource:  map[string]error{"nws": assert.AnError},
		Superseded: []string{"wx:old"},
	}
	now = now.Add(time.Minute)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "wx:old"),
		"a failed fetch must never transition events, supersession included")
}

// TestTickIDRenameNeedsNoMigration answers "can a programmatic migration be
// applied?" for the Caltrans id change — by showing none is needed.
//
// The old ids (chp:<ClosureID>, provenance caltrans) are simply absent from the
// first successful poll under the new scheme. `caltrans` is a `resolve` source,
// so the disappearance sweep retires them with a RECORDED revision — a proper
// closing entry, not a silent delete or a rename. New closures start clean at
// revision 1.
//
// A rename migration would be strictly worse, and not merely unnecessary. The
// mapping is 1:N, not 1:1: one stored chp:C99CB row conflated 16 real closures,
// and its history interleaves them (33 distinct centroids, 30 km apart). There
// is no SQL that splits that into 16 correct histories, and attaching the whole
// mashup to whichever closure "won" the rename would give one real ramp closure
// a fabricated multi-week history.
func TestTickIDRenameNeedsNoMigration(t *testing.T) {
	st := newSchedStore(t)
	seedSchedSources(t, st, "caltrans")

	// A pre-existing event under the OLD scheme.
	_, err := st.UpsertEvent(testCtx(), schedEvent("chp:C99CB", "caltrans", gridv1.Layer_ROAD_INCIDENT))
	require.NoError(t, err)

	// The first poll after deploy emits the NEW ids for the same closures.
	n := &fakeNormalizer{ids: []string{"caltrans"}, result: &PollResult{Events: []*gridv1.Event{
		schedEvent("caltrans:C99CB-14-d65d75", "caltrans", gridv1.Layer_ROAD_INCIDENT),
		schedEvent("caltrans:C99CB-19-d47db1", "caltrans", gridv1.Layer_ROAD_INCIDENT),
	}}}
	s := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"caltrans": {Disappearance: store.DisappearanceResolve}},
	})
	s.tick(testCtx(), PollerSpec{Normalizer: n, Interval: time.Minute}, &pollerState{})

	old, err := st.GetEvent(testCtx(), "chp:C99CB")
	require.NoError(t, err, "the old id is retired, not deleted — its history stays queryable")
	assert.Equal(t, gridv1.EventStatus_RESOLVED, old.GetStatus(),
		"the sweep closes the old id on its own; no migration required")

	for _, id := range []string{"caltrans:C99CB-14-d65d75", "caltrans:C99CB-19-d47db1"} {
		got, err := st.GetEvent(testCtx(), id)
		require.NoError(t, err)
		assert.Equal(t, gridv1.EventStatus_ACTIVE, got.GetStatus())
		assert.Equal(t, uint32(1), got.GetRevision(), "a new closure starts a clean history")
	}
}

// TestTickSkipsNoopUpserts pins the write-skip gate. Mesh telemetry is zeroed
// out of the content hash by design, so a node merely re-advertising is
// hash-equal — and before this gate every such event still opened a transaction
// (BEGIN + 3 SELECTs + COMMIT). On EFS each of those is a network round trip,
// which is what stretched the mesh tick's write phase to 7-9s and gave readers
// that many more chances to block on a commit.
func TestTickSkipsNoopUpserts(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "s1")
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"s1": {Disappearance: store.DisappearanceResolve}},
	})
	ev := schedEvent("s1:a", "s1", gridv1.Layer_EARTHQUAKE)

	// The first tick of a poller's life always reconciles fully.
	assert.True(t, sched.shouldUpsert(ev, true, map[string]string{}, nil), "full reconcile always writes")

	fn := &fakeNormalizer{ids: []string{"s1"}, result: &PollResult{Events: []*gridv1.Event{ev}}}
	ps := &pollerState{}
	sched.tick(ctx, PollerSpec{Normalizer: fn, Interval: time.Minute}, ps)
	require.Equal(t, gridv1.EventStatus_ACTIVE, eventStatus(t, st, "s1:a"))
	assert.True(t, ps.reconciled, "the first tick records that it reconciled")

	// The pre-check is BATCHED — one query for the whole poll, not one per event.
	// Doing it per event cost 9.2s per mesh tick on EFS (one round trip each).
	stored := sched.storedHashes(ctx, []*gridv1.Event{ev})
	require.Contains(t, stored, "s1:a", "the batched lookup must find the stored event")

	// Unchanged content, no enhancement, places unchanged => no write needed.
	assert.False(t, sched.shouldUpsert(ev, false, stored, nil),
		"an unchanged event must not open a transaction")

	// Changed content still writes.
	changed := schedEvent("s1:a", "s1", gridv1.Layer_EARTHQUAKE)
	changed.Headline = "something new"
	assert.True(t, sched.shouldUpsert(changed, false, stored, nil), "changed content must write")

	// An event absent from the store is unknown, so it must write.
	assert.True(t, sched.shouldUpsert(schedEvent("s1:new", "s1", gridv1.Layer_EARTHQUAKE), false, stored, nil),
		"an event the store has never seen must write")

	// A nil map means the batched lookup FAILED — fail toward doing the work.
	assert.True(t, sched.shouldUpsert(ev, false, nil, nil),
		"a failed hash lookup must upsert rather than silently skip")

	// An event CARRYING an enhancement must always write, even hash-equal.
	// Enhancement and summary are excluded from the content hash, so the
	// hash-equal upsert path is the ONLY thing that persists them — road
	// incidents arrive already enhanced and are routinely hash-equal, so
	// skipping them would silently drop AI text that was just regenerated.
	enhanced := schedEvent("s1:a", "s1", gridv1.Layer_EARTHQUAKE)
	enhanced.Enhancement = &gridv1.Enhancement{Model: "m", Fields: []string{"summary"}}
	assert.True(t, sched.shouldUpsert(enhanced, false, stored, nil),
		"a carried enhancement must be persisted even when the content hash is equal")
}

// TestTickReconcilesWhenPlacesChange is the correctness guard on the skip gate.
//
// Place attachments are DERIVED state, recomputed by the hash-equal upsert path
// (refreshEventPlaces). Skipping that path for unchanged events is safe only
// because a change to the place set forces one full pass — otherwise an event
// that arrived BEFORE a place was seeded would never attach to it, and would
// silently vanish from that place's map and summary forever.
func TestTickReconcilesWhenPlacesChange(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "s1")
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"s1": {Disappearance: store.DisappearanceResolve}},
	})

	ev := schedEvent("s1:a", "s1", gridv1.Layer_EARTHQUAKE)
	ev.Geometry = &gridv1.Geometry{Geojson: []byte(`{"type":"Point","coordinates":[-120.45,38.2]}`)}
	fn := &fakeNormalizer{ids: []string{"s1"}, result: &PollResult{Events: []*gridv1.Event{ev}}}
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}
	ps := &pollerState{}

	// Tick 1: no places exist yet, so nothing to attach to.
	sched.tick(ctx, spec, ps)
	got, err := st.GetEvent(ctx, "s1:a")
	require.NoError(t, err)
	require.Empty(t, got.GetPlaceIds(), "no places seeded yet")
	v1 := ps.placesVersion

	// Tick 2 with the place set unchanged: the event is hash-equal, so it is
	// skipped entirely. Still no attachments, and the version has not moved.
	sched.tick(ctx, spec, ps)
	assert.Equal(t, v1, ps.placesVersion, "an unchanged place set must not force a reconcile")

	// A place is seeded that CONTAINS the event — after the event first arrived.
	require.NoError(t, st.UpsertPlace(ctx, &gridv1.Place{
		Id: "county:calaveras", Slug: "calaveras", Name: "Calaveras County",
		Kind: gridv1.PlaceKind_COUNTY,
		Geometry: &gridv1.Geometry{Geojson: []byte(
			`{"type":"Polygon","coordinates":[[[-120.9,38.0],[-120.0,38.0],[-120.0,38.5],[-120.9,38.5],[-120.9,38.0]]]}`)},
	}))

	// Tick 3: the place version changed, so this tick reconciles in full and the
	// pre-existing event attaches retroactively.
	sched.tick(ctx, spec, ps)
	got, err = st.GetEvent(ctx, "s1:a")
	require.NoError(t, err)
	assert.Contains(t, got.GetPlaceIds(), "county:calaveras",
		"an event that predates a place must still attach once that place is seeded")
	assert.NotEqual(t, v1, ps.placesVersion, "the reconcile records the new place version")
}

// TestTickCoalescesTouchSeen pins the WIRING: the scheduler must pass a real
// coalescing window to TouchSeen, so ticks inside the window rewrite nothing.
// The mechanism lives in the store (TestTouchSeenCoalesces); this proves the
// scheduler actually uses it — the write-amplification bug this fixes was ~400
// dirtied rows per 60s tick, every tick, from this exact call site.
func TestTickCoalescesTouchSeen(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "s1")

	t0 := time.Now().UTC().Truncate(time.Second) // wall-anchored: UpsertEvent stamps last_seen_at with the store's wall clock, and TouchSeen's staleness cutoff compares against it — a mocked clock far from wall time would make the cutoff misbehave in ways production (one clock) never sees
	now := t0
	ev := schedEvent("s1:a", "s1", gridv1.Layer_EARTHQUAKE)
	fn := &fakeNormalizer{ids: []string{"s1"}, result: &PollResult{Events: []*gridv1.Event{ev}}}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning: map[string]config.SourceTuning{"s1": {
			Disappearance: store.DisappearanceExpire, ExpireAfter: 24 * time.Hour,
		}},
	})
	sched.now = func() time.Time { return now }
	ps := &pollerState{}
	spec := PollerSpec{Normalizer: fn, Interval: time.Minute}

	sched.tick(ctx, spec, ps) // upsert stamps last_seen_at with the store's wall clock
	lastSeen := func() int64 {
		t.Helper()
		active, err := st.ActiveEventsBySource(context.Background(), "s1")
		require.NoError(t, err)
		require.Len(t, active, 1)
		return active[0].LastSeenAt.Unix()
	}
	// The upsert runs a little after t0 and may cross a second boundary, so
	// the stamp is t0 or just after it; the stamp itself is the anchor below.
	stamp := lastSeen()
	require.InDelta(t, t0.Unix(), stamp, 2, "the first tick stamps last_seen_at")

	// Ticks inside the coalescing window: the stamp must NOT move — that is the
	// whole point (no dirty pages, no cache invalidation on quiet ticks).
	now = t0.Add(time.Minute)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, stamp, lastSeen(), "a tick inside the window must not rewrite the stamp")

	// A tick past the window rewrites it, so the stamp lags truth by at most
	// touchSeenCoalesce — which is why the window must stay far below every
	// configured expireAfter.
	now = t0.Add(touchSeenCoalesce + time.Minute)
	sched.tick(ctx, spec, ps)
	assert.Equal(t, now.Unix(), lastSeen(), "a tick past the window must refresh the stamp")
}

// signalNormalizer reports each Poll on a channel, so a test can wait for a
// tick from another goroutine without racing on a counter.
type signalNormalizer struct{ polled chan struct{} }

func (n *signalNormalizer) SourceIDs() []string { return []string{"burnline"} }
func (n *signalNormalizer) Poll(ctx context.Context, prior Prior) (*PollResult, error) {
	n.polled <- struct{}{}
	return &PollResult{}, nil
}

// A wake runs a tick now rather than on the next interval: the burn line's
// pushed reading otherwise waited up to an hour to reach its event.
func TestSchedulerWakeRunsAnExtraTick(t *testing.T) {
	st, err := store.Open(storetest.URL(t))
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })

	n := &signalNormalizer{polled: make(chan struct{}, 4)}
	wake, signal := NewWake()
	s := NewScheduler(st, SchedulerConfig{Pollers: []PollerSpec{{
		Normalizer: n, Interval: time.Hour, Wake: wake,
	}}})
	s.startJitter = 0
	ctx, cancel := context.WithCancel(testCtx())
	t.Cleanup(cancel)
	s.Start(ctx)

	waitPoll := func(what string) {
		t.Helper()
		select {
		case <-n.polled:
		case <-time.After(5 * time.Second):
			t.Fatalf("no poll: %s", what)
		}
	}
	waitPoll("initial tick")
	signal()
	signal() // coalesces with the pending one: never blocks the caller
	waitPoll("woken tick")
}

// Mesh activity lands in the store on the tick that produced it, with the
// observations, and never as event content.
func TestTickPersistsMeshActivity(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "meshcore")
	at := time.Date(2026, 11, 3, 6, 0, 0, 0, time.UTC)
	key := "ab07" + strings.Repeat("0", 60)

	ev := schedEvent("meshcore:"+key, "meshcore", gridv1.Layer_MESH)
	fn := &fakeNormalizer{ids: []string{"meshcore"}, result: &PollResult{
		Events:           []*gridv1.Event{ev},
		MeshObservations: []store.MeshObservation{{PubKey: key, HeardAt: at}},
		MeshActivity:     []store.MeshActivity{{PubKey: key, LastHeardAt: at, LastRelayedAt: at.Add(time.Minute)}},
	}}
	sched := NewScheduler(st, SchedulerConfig{})
	sched.tick(ctx, PollerSpec{Normalizer: fn, Interval: time.Minute}, &pollerState{})

	got, err := st.MeshActivityFor(ctx, []string{key})
	require.NoError(t, err)
	assert.Equal(t, store.MeshActivity{PubKey: key, LastHeardAt: at, LastRelayedAt: at.Add(time.Minute)}, got[key])
	n, err := st.CountMeshObservations(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	stored, err := st.GetEvent(ctx, "meshcore:"+key)
	require.NoError(t, err)
	assert.Nil(t, stored.GetMesh().GetTelemetry().GetLastRelayedAt(), "activity is never written into the blob")
}

// blockingNormalizer's Poll blocks until its context ends (or, with
// ignoreCancel, until release is closed), so a test can hold a tick open.
type blockingNormalizer struct {
	started      chan struct{}
	release      chan struct{}
	ignoreCancel bool
	polls        atomic.Int32
}

func (n *blockingNormalizer) SourceIDs() []string { return []string{"usgs"} }
func (n *blockingNormalizer) Poll(ctx context.Context, _ Prior) (*PollResult, error) {
	n.polls.Add(1)
	select {
	case n.started <- struct{}{}:
	default:
	}
	if n.ignoreCancel {
		<-n.release
		return &PollResult{}, nil
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.release:
		return &PollResult{}, nil
	}
}

// Stop is the handoff's "background database users have stopped": a tick in
// progress past the grace is cancelled, every goroutine is waited for, and
// nothing polls afterwards.
func TestSchedulerStopCancelsAnInProgressTickAndWaits(t *testing.T) {
	st := newSchedStore(t)
	seedSchedSources(t, st, "usgs")
	n := &blockingNormalizer{started: make(chan struct{}, 1), release: make(chan struct{})}
	s := NewScheduler(st, SchedulerConfig{
		Pollers:         []PollerSpec{{Normalizer: n, Interval: 10 * time.Millisecond}},
		MeshMaintenance: MeshMaintenance{Interval: time.Hour},
	})
	s.startJitter = 0
	s.Start(testCtx())
	select {
	case <-n.started:
	case <-time.After(5 * time.Second):
		t.Fatal("poller never ticked")
	}

	start := time.Now()
	require.NoError(t, s.Stop(50*time.Millisecond, 5*time.Second))
	assert.Less(t, time.Since(start), 2*time.Second, "the blocked tick is cancelled after the grace, not waited out")
	polls := n.polls.Load()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, polls, n.polls.Load(), "no tick after Stop returns")
	require.NoError(t, s.Stop(0, time.Second), "Stop is idempotent")
}

// A tick that ignores cancellation is a database user still running: Stop
// must say so rather than report a release that did not happen.
func TestSchedulerStopReportsAGoroutineThatWillNotStop(t *testing.T) {
	st := newSchedStore(t)
	seedSchedSources(t, st, "usgs")
	n := &blockingNormalizer{started: make(chan struct{}, 1), release: make(chan struct{}), ignoreCancel: true}
	s := NewScheduler(st, SchedulerConfig{Pollers: []PollerSpec{{Normalizer: n, Interval: time.Hour}}})
	s.startJitter = 0
	s.Start(testCtx())
	<-n.started

	err := s.Stop(10*time.Millisecond, 50*time.Millisecond)
	require.Error(t, err)
	close(n.release)
	require.NoError(t, s.Stop(0, 5*time.Second), "a retry waits again and succeeds once it has stopped")
}

// Never started is nothing to stop (a failed activation tears down before
// the scheduler exists).
func TestSchedulerStopBeforeStart(t *testing.T) {
	s := NewScheduler(newSchedStore(t), SchedulerConfig{})
	require.NoError(t, s.Stop(0, 0))
}

// The whole path for the two alerts this field was added for (the real pair,
// see alert_subhead_test.go): normalizer, enhancer, scheduler, store.
//
// One product arrives as two alerts with one headline. The model is asked
// once per alert (their content is new), with the other as its sibling; one
// distinction is usable and becomes that alert's subhead, the other is too
// long and that alert gets its own zone names. After that nothing here calls
// the model or mints a revision: not a hash-equal tick, not a full reconcile
// (which sends every event down the write path with the zone-name subhead
// and no enhancement), not a sibling leaving and coming back.
func TestTickAlertSubhead(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	now := time.Now().UTC().Truncate(time.Second) // the scheduler sweeps on the real clock
	cfg := testConfig()
	cfg.Weather.NWS.Zones = ourZones
	pair := wswPair(now)
	api := &fakeWeatherAPI{alerts: pair, fetchedAt: now}
	n := NewWeatherAlertNormalizer(cfg, api)
	n.now = func() time.Time { return now }

	const written = "1 to 3 ft above 5,000 ft"
	const aboveZone = "Sierra Nevada of Calaveras-Tuolumne-Southern Alpine Counties Above 5000 ft"
	const betweenZone = "Sierra Nevada of Calaveras and Tuolumne Counties Between 3000-5000 ft"
	fe := &fakeNWSEnhancer{summary: "Heavy snow.", distinction: map[string]string{
		wswAboveDesc:   written,
		wswBetweenDesc: "Up to a foot of snow between 4000 and 5000 feet, with light flurries lower down",
	}}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning:        map[string]config.SourceTuning{"nws": {Disappearance: store.DisappearanceExpire, ExpireAfter: 24 * time.Hour}},
		Enhancer:      fe,
		EnhancerModel: "gpt-5-mini",
		BudgetPerTick: 5,
	})
	spec := PollerSpec{Normalizer: n, Interval: time.Minute}
	ps := &pollerState{}
	aboveID, betweenID := "wx:"+pair[0].ID, "wx:"+pair[1].ID
	get := func(id string) *gridv1.Event {
		ev, err := st.GetEvent(ctx, id)
		require.NoError(t, err)
		return ev
	}
	stamp := func(id string) store.EventStamp {
		s, ok, err := st.EventVersion(ctx, id)
		require.NoError(t, err)
		require.True(t, ok)
		return s
	}

	sched.tick(ctx, spec, ps)
	require.Equal(t, 2, fe.calls)
	require.Len(t, fe.lastSiblings, 1, "the other alert of the product goes to the model")
	assert.Equal(t, NWSSibling{Headline: "Winter Storm Warning", Description: wswAboveDesc}, fe.lastSiblings[0])

	above, between := get(aboveID), get(betweenID)
	assert.Equal(t, above.GetHeadline(), between.GetHeadline())
	assert.Equal(t, written, above.GetSubhead())
	assert.Equal(t, []string{"summary", "subhead"}, above.GetEnhancement().GetFields())
	assert.Equal(t, betweenZone, between.GetSubhead(), "a distinction over the cap is discarded for the zone names")
	assert.Equal(t, []string{"summary"}, between.GetEnhancement().GetFields(), "and is not claimed as AI text")
	assert.Equal(t, "Heavy snow.", between.GetSummary(), "the summary of the same response is kept")
	a0, b0 := stamp(aboveID), stamp(betweenID)
	require.Equal(t, int64(1), a0.Revision)

	// Hash-equal tick: no model call, no write at all.
	sched.tick(ctx, spec, ps)
	assert.Equal(t, 2, fe.calls, "an unchanged alert never calls the model")
	assert.Equal(t, a0, stamp(aboveID))
	assert.Equal(t, b0, stamp(betweenID))

	// A full reconcile (a restarted poller) writes every event, with the
	// zone-name subhead and no enhancement. The stored AI subhead survives.
	sched.tick(ctx, spec, &pollerState{})
	assert.Equal(t, 2, fe.calls)
	assert.Equal(t, written, get(aboveID).GetSubhead(), "the model's subhead is not overwritten by the zone names")
	assert.Equal(t, a0, stamp(aboveID))

	// The upper alert leaves the list: the lower one is alone, and its
	// zone-name subhead goes. In place, with no revision and no model call.
	api.alerts = pair[1:]
	sched.tick(ctx, spec, ps)
	between = get(betweenID)
	assert.Empty(t, between.GetSubhead(), "a lone alert has no subhead")
	assert.Equal(t, "Heavy snow.", between.GetSummary())
	assert.Equal(t, uint32(1), between.GetRevision())
	assert.Greater(t, stamp(betweenID).Refreshes, b0.Refreshes, "the served body changed")

	// And comes back (still ACTIVE: inside the expire grace).
	api.alerts = pair
	sched.tick(ctx, spec, ps)
	assert.Equal(t, betweenZone, get(betweenID).GetSubhead())
	assert.Equal(t, written, get(aboveID).GetSubhead())
	assert.Equal(t, 2, fe.calls, "a sibling arriving is not a content change")
	for _, id := range []string{aboveID, betweenID} {
		assert.Equal(t, uint32(1), get(id).GetRevision(), id)
		hist, _, err := st.EventHistory(ctx, id, 50, "")
		require.NoError(t, err)
		assert.Len(t, hist, 1, "one revision: %s", id)
	}
}

// Alerts stored before the field existed (every alert in production on the
// day it ships) get the zone-name subhead on the first tick: in place, keeping
// the summary they have, with no revision and no model call.
func TestTickAlertSubheadReachesStoredAlerts(t *testing.T) {
	ctx := testCtx()
	st := newSchedStore(t)
	seedSchedSources(t, st, "nws")
	now := time.Now().UTC().Truncate(time.Second) // the scheduler sweeps on the real clock
	cfg := testConfig()
	cfg.Weather.NWS.Zones = ourZones
	pair := wswPair(now)
	n := NewWeatherAlertNormalizer(cfg, &fakeWeatherAPI{alerts: pair, fetchedAt: now})
	n.now = func() time.Time { return now }

	// As the previous release stored them: enhanced, no subhead.
	old, err := n.Poll(ctx, nil)
	require.NoError(t, err)
	for _, ev := range old.Events {
		ev.Subhead = ""
		ev.Summary = "Stored summary."
		ev.Enhancement = &gridv1.Enhancement{Model: "gpt-5-mini", Fields: []string{"summary"}}
		_, err := st.UpsertEvent(ctx, ev)
		require.NoError(t, err)
	}

	fe := &fakeNWSEnhancer{summary: "never asked"}
	sched := NewScheduler(st, SchedulerConfig{
		Tuning:        map[string]config.SourceTuning{"nws": {Disappearance: store.DisappearanceExpire}},
		Enhancer:      fe,
		BudgetPerTick: 5,
	})
	// Not a poller's first tick, which writes everything: only ForceWrite
	// can reach a hash-equal event here.
	pv, err := st.PlacesVersion(ctx)
	require.NoError(t, err)
	ps := &pollerState{placesVersion: pv, reconciled: true}
	sched.tick(ctx, PollerSpec{Normalizer: n, Interval: time.Minute}, ps)

	assert.Zero(t, fe.calls, "their content did not change")
	for id, want := range map[string]string{
		"wx:" + pair[0].ID: "Sierra Nevada of Calaveras-Tuolumne-Southern Alpine Counties Above 5000 ft",
		"wx:" + pair[1].ID: "Sierra Nevada of Calaveras and Tuolumne Counties Between 3000-5000 ft",
	} {
		ev, err := st.GetEvent(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, want, ev.GetSubhead())
		assert.Equal(t, "Stored summary.", ev.GetSummary())
		assert.Equal(t, []string{"summary"}, ev.GetEnhancement().GetFields())
		assert.Equal(t, uint32(1), ev.GetRevision())
	}
}
