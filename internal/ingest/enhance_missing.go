package ingest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/dpup/prefab/logging"
	"google.golang.org/protobuf/types/known/timestamppb"

	api "github.com/sierragridteam/sierra-data/api/v1"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/jobs"
	"github.com/sierragridteam/sierra-data/internal/lib/llm"
	"github.com/sierragridteam/sierra-data/internal/store"
)

const (
	// enhanceMissingWindow is how far back the job looks when not told.
	enhanceMissingWindow = 30 * 24 * time.Hour
	// enhanceMissingGiveUp is how many calls in a row the model may leave
	// unanswered (llm.Unavailable) before the job ends: the rest would fail
	// too. A bad answer about one event does not count, or a few such events
	// would end every run before it reached the older ones.
	enhanceMissingGiveUp = 5
)

// StoredIncidentEnhancer runs the incident AI pipeline on an incident rebuilt
// from the store (*services.RoadsService).
type StoredIncidentEnhancer interface {
	EnhanceStoredIncident(ctx context.Context, in *api.Incident) error
}

// EnhanceMissing is the enhance-missing job: it writes the AI text of events
// that were stored without any, as after an outage of the model. The pollers
// only ask the model about an event they are polling, so an event that ended,
// or an alert that did not change, never gets its text otherwise.
type EnhanceMissing struct {
	Store     *store.Store
	Incidents *RoadIncidentNormalizer
	Roads     StoredIncidentEnhancer // nil: leave CHP incidents alone
	Weather   NWSEnhancer            // nil: leave weather alerts alone
	Model     string
	now       func() time.Time // tests
}

// Job names it for the runner.
func (e *EnhanceMissing) Job() jobs.Job {
	return jobs.Job{
		Name:    "enhance-missing",
		Summary: "write AI text for CHP incidents and weather alerts stored without it (default: the last 30 days)",
		Run:     e.run,
	}
}

func (e *EnhanceMissing) run(ctx context.Context, p jobs.Params, report func(jobs.Outcome) error) error {
	if e.Roads == nil && e.Weather == nil {
		return errors.New("AI enhancement is off")
	}
	if e.now == nil {
		e.now = time.Now
	}
	if p.Since.IsZero() {
		p.Since = e.now().Add(-enhanceMissingWindow)
	}
	todo, current, err := e.find(ctx, p.Since)
	if err != nil {
		return err
	}
	logging.Infow(ctx, "enhance-missing: found events without AI text", "events", len(todo), "since", p.Since)
	failures := 0
	for _, ev := range todo {
		filled, err := e.enhance(ctx, ev.GetId(), current)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		outcome := jobs.Skipped
		switch {
		case errors.Is(err, store.ErrNotWriter):
			return err
		case err != nil:
			logging.Warnw(ctx, "enhance-missing: event failed", "event", ev.GetId(), "error", err)
			outcome = jobs.Failed
			if llm.Unavailable(err) {
				failures++
			}
		case filled:
			outcome, failures = jobs.Done, 0
		}
		if rerr := report(outcome); rerr != nil {
			return rerr
		}
		if failures >= enhanceMissingGiveUp {
			return fmt.Errorf("gave up: the model did not answer %d times in a row, the last: %w", failures, err)
		}
	}
	return nil
}

// find lists the events to do: weather alerts still in effect first, then the
// rest newest first. current is every alert in effect, for telling alerts of
// one product apart. An incident still in the feed is left to its poller.
func (e *EnhanceMissing) find(ctx context.Context, since time.Time) (todo, current []*gridv1.Event, err error) {
	var layers []gridv1.Layer
	if e.Roads != nil {
		layers = append(layers, gridv1.Layer_ROAD_INCIDENT)
	}
	if e.Weather != nil {
		layers = append(layers, gridv1.Layer_WEATHER_ALERT)
	}
	q := store.EventQuery{
		Layers: layers, Since: since, PageSize: store.MaxPageSize, Lite: true,
		Statuses: []gridv1.EventStatus{gridv1.EventStatus_SCHEDULED, gridv1.EventStatus_ACTIVE,
			gridv1.EventStatus_RESOLVED, gridv1.EventStatus_EXPIRED},
	}
	for {
		page, next, err := e.Store.QueryEvents(ctx, q)
		if err != nil {
			return nil, nil, err
		}
		for _, ev := range page {
			weather := ev.GetLayer() == gridv1.Layer_WEATHER_ALERT
			if ev.GetEnhancement() != nil || (!weather && (ev.GetProvenance().GetSourceId() != "chp" || inEffect(ev))) {
				continue
			}
			todo = append(todo, ev)
		}
		if next == "" {
			break
		}
		q.PageToken = next
	}
	if e.Weather != nil { // however old: they are only compared with
		current, err = e.Store.EventsBySourceAndStatus(ctx, "nws", gridv1.EventStatus_ACTIVE, gridv1.EventStatus_SCHEDULED)
		if err != nil {
			return nil, nil, err
		}
	}
	slices.SortStableFunc(todo, func(a, b *gridv1.Event) int {
		if x, y := inEffect(a), inEffect(b); x != y {
			if x {
				return -1
			}
			return 1
		}
		return b.GetObservedAt().AsTime().Compare(a.GetObservedAt().AsTime())
	})
	return todo, current, nil
}

func inEffect(ev *gridv1.Event) bool {
	return ev.GetStatus() == gridv1.EventStatus_ACTIVE || ev.GetStatus() == gridv1.EventStatus_SCHEDULED
}

// enhance asks the model about one event and stores the answer. It reports
// false when the event no longer needs it.
func (e *EnhanceMissing) enhance(ctx context.Context, id string, current []*gridv1.Event) (bool, error) {
	ev, err := e.Store.GetEvent(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if ev.GetEnhancement() != nil {
		return false, nil
	}
	revision := ev.GetRevision()
	if ev.GetLayer() == gridv1.Layer_WEATHER_ALERT {
		var siblings []*gridv1.Event
		if inEffect(ev) {
			siblings = alertSiblings(current, ev)
		}
		if err := enhanceWeatherAlert(ctx, e.Store, e.Weather, e.Model, e.now(), ev, siblings); err != nil {
			return false, err
		}
		return e.Store.FillEnhancement(ctx, id, revision, func(stored *gridv1.Event) {
			stored.Summary, stored.Enhancement = ev.GetSummary(), ev.GetEnhancement()
			// Otherwise it is the poller's, which may have changed it since.
			if store.EnhancementWrote(ev, "subhead") {
				stored.Subhead = ev.GetSubhead()
			}
		})
	}

	if inEffect(ev) {
		return false, nil // back in the feed: its poller's
	}
	in := storedIncident(ev)
	if in == nil {
		return false, nil // no location
	}
	if err := e.Roads.EnhanceStoredIncident(ctx, in); err != nil {
		return false, err
	}
	made := e.Incidents.buildEvent(in)
	return e.Store.FillEnhancement(ctx, id, revision, func(stored *gridv1.Event) {
		stored.Headline, stored.Summary = made.GetHeadline(), made.GetSummary()
		stored.AreaLabel, stored.Enhancement = made.GetAreaLabel(), made.GetEnhancement()
		if d, m := stored.GetRoadIncident(), made.GetRoadIncident(); d != nil {
			d.Impact, d.Duration, d.Metadata = m.GetImpact(), m.GetDuration(), m.GetMetadata()
			if m.GetImpact() != "" { // without one the stored severity is the better guess
				stored.Severity = made.GetSeverity()
			}
		}
	})
}

// storedIncident rebuilds, from an event the incident poller stored without AI
// text, the incident it came from (the inverse of buildEvent).
func storedIncident(ev *gridv1.Event) *api.Incident {
	at := ev.GetGeometry().GetCentroid()
	if at == nil {
		return nil
	}
	text := ev.GetDescription()
	if text == "" { // buildEvent drops a text equal to the headline
		text = ev.GetHeadline()
	}
	return &api.Incident{
		Id:                  ev.GetId(),
		Type:                api.AlertType_INCIDENT,
		Location:            &api.Coordinates{Latitude: at.GetLat(), Longitude: at.GetLng()},
		LocationDescription: ev.GetAreaLabel(),
		Description:         ev.GetHeadline(),
		OriginalText:        text,
		LastUpdated:         timestamppb.New(ev.GetObservedAt().AsTime()),
	}
}
