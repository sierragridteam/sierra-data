package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dpup/prefab/errors"
	"github.com/dpup/prefab/logging"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/jobs"
	"github.com/sierragridteam/sierra-data/internal/pushingest"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// maxStartJitter spreads each poller's first tick over this window so a restart
// (or a rolling deploy's overlapping old+new tasks) doesn't hit every upstream
// at once — notably ArcGIS feature endpoints that 429 under a post-deploy burst.
// Wider than the old 15s so a fresh instance's first fetch is less likely to
// coincide with the draining instance's poll; still well under the poll
// intervals, so first data lands within ~90s of boot.
const maxStartJitter = 90 * time.Second

// PollerSpec pairs a normalizer with its poll interval. A normalizer spanning
// several sources (wildfire, road incidents) runs at one interval: the
// fastest of its sources' configured cadences.
type PollerSpec struct {
	Normalizer Normalizer
	Interval   time.Duration
	// Wake, when set, runs an extra tick as soon as it receives, on top of the
	// interval. It is for a pushed source whose data has already landed: the
	// burn line is read once a day and staged by the push endpoint, and with a
	// 1h interval the event lagged the reading by up to an hour. The extra tick
	// runs on this poller's own goroutine, so the single-writer rule and
	// pollerState are unchanged. Signal it with a non-blocking send on a
	// 1-buffered channel (see NewWake), so a burst of signals is one tick.
	Wake <-chan struct{}
}

// NewWake returns a channel for PollerSpec.Wake and the function that signals
// it. The signal never blocks: a wake already pending absorbs another one.
func NewWake() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	return ch, func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// MeshMaintenance configures the periodic compaction + prune of the MeshCore
// relay-observation store (docs/design/mesh-topology-design.md): Tier 0 receptions are
// rolled into the Tier 1 per-link-per-day history, then aged rows are pruned. A
// zero Interval disables the whole tick (meshcore off / no topology store).
type MeshMaintenance struct {
	Interval             time.Duration // compaction + prune cadence (0 disables)
	ObservationRetention time.Duration // Tier 0 raw age cap
	RollupRetention      time.Duration // Tier 1 rollup age cap
	TelemetryRetention   time.Duration // monitor-sample archive age cap
	// HeardRetention is the age cap of the raw heard-packet rows; the tick
	// also folds them into mesh_heard_hourly. 0 skips both.
	HeardRetention time.Duration
	// HeardForget are the radios (full public keys) whose heard-packet
	// rows the tick removes: grid.meshcore.heardForget. Never the retired
	// ones, whose history stays.
	HeardForget []string
	// MessageChannels are the public channels whose stored messages are
	// kept (grid.meshcore.messageChannels): the tick deletes every message
	// of any other channel, so an empty list keeps none.
	// MessageForgetHashes and MessageForgetSenders are the takedowns
	// (grid.meshcore.messageForget), deleted whatever their channel.
	MessageChannels      []string
	MessageForgetHashes  []string
	MessageForgetSenders []string
	// SierraNodes are nodes (full public keys) to count as SIERRA's in
	// the heard packets' origin split besides the ones a monitor reads
	// (grid.meshcore.sierraNodes; heard_origin.go).
	SierraNodes []string
	// HeardHealth, when set, returns the mesh.heard stream's state
	// (pushingest.Registry.HeardHealth) for the tick to log.
	HeardHealth func() []pushingest.StreamHealth
}

// RoadSampling archives each monitored road segment's status and travel time
// (store road_samples). Sample reads the roads service's current set; it must
// not fetch upstream itself. A zero Interval or nil Sample disables it.
type RoadSampling struct {
	Interval  time.Duration
	Retention time.Duration // samples older than this are pruned daily (0 = keep)
	Sample    func(ctx context.Context) ([]store.RoadSample, error)
}

// WeatherSampling archives each weather location's readings (store
// weather_samples). Sample reads the weather service's last successful
// readings; it must not fetch upstream itself. Each sample is stamped with
// its reading's own time, so a tick that finds no new reading writes nothing.
// A zero Interval or nil Sample disables it.
type WeatherSampling struct {
	Interval  time.Duration
	Retention time.Duration // samples older than this are pruned daily (0 = keep)
	Sample    func(ctx context.Context) ([]store.WeatherSample, error)
}

// SchedulerConfig wires a Scheduler. Tuning keys are source ids; missing
// entries default to the resolve policy with no expire grace. A nil Enhancer
// (or a zero BudgetPerTick) disables weather-alert enhancement.
type SchedulerConfig struct {
	Pollers         []PollerSpec
	Tuning          map[string]config.SourceTuning
	Enhancer        NWSEnhancer
	EnhancerModel   string          // stamped into Enhancement.model on enhanced events
	BudgetPerTick   int             // max Enhance calls (attempts, not successes) per tick
	MeshMaintenance MeshMaintenance // relay-observation compaction + prune (Interval 0 = off)
	RoadSampling    RoadSampling    // road segment history (Interval 0 = off)
	WeatherSampling WeatherSampling // weather location history (Interval 0 = off)
	Jobs            *jobs.Runner    // requested one-off jobs (nil = off)
}

// Scheduler drives the ingest pollers: one goroutine per PollerSpec, each
// tick polls the upstream, upserts the returned events, applies the
// per-source disappearance policy, and records source health.
type Scheduler struct {
	store         *store.Store
	pollers       []PollerSpec
	tuning        map[string]config.SourceTuning
	enhancer      NWSEnhancer
	enhancerModel string
	budgetPerTick int
	meshMaint     MeshMaintenance
	// heardRolledAt is when the last heard-packet rollup began: the next
	// one's watermark. Only the mesh maintenance goroutine touches it.
	heardRolledAt time.Time
	// heardSeen is each reporter's mesh.heard totals at the last tick.
	heardSeen map[string]pushingest.StreamHealth
	// heardQuietSaid marks the reporters whose stream going quiet has been
	// logged, until one accepts a report again.
	heardQuietSaid map[string]bool
	// heardDisputed is the count of disputed messages and advert senders
	// last said (MeshHeardDisputed).
	heardDisputed [2]int64
	roadSampling  RoadSampling
	weatherSamp   WeatherSampling
	jobs          *jobs.Runner

	// Lifecycle (Start/Stop). stopCh asks the loops to exit between ticks;
	// cancel aborts a tick in progress; wg counts every goroutine Start ran.
	stopCh      chan struct{}
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	stopOnce    sync.Once
	now         func() time.Time // injectable for lifecycle tests
	startJitter time.Duration    // maxStartJitter; tests set 0
}

// NewScheduler builds a scheduler over the given store.
func NewScheduler(st *store.Store, cfg SchedulerConfig) *Scheduler {
	return &Scheduler{
		store:         st,
		pollers:       cfg.Pollers,
		tuning:        cfg.Tuning,
		enhancer:      cfg.Enhancer,
		enhancerModel: cfg.EnhancerModel,
		budgetPerTick: cfg.BudgetPerTick,
		meshMaint:     cfg.MeshMaintenance,
		roadSampling:  cfg.RoadSampling,
		weatherSamp:   cfg.WeatherSampling,
		jobs:          cfg.Jobs,
		now:           time.Now,
		startJitter:   maxStartJitter,
	}
}

// Start launches one polling goroutine per spec. Each takes a jittered
// initial delay (0..maxStartJitter), ticks immediately, then on its interval
// until ctx is cancelled.
func (s *Scheduler) Start(ctx context.Context) {
	ctx, s.cancel = context.WithCancel(ctx)
	s.stopCh = make(chan struct{})
	goTracked := func(f func()) {
		s.wg.Add(1)
		go func() { defer s.wg.Done(); f() }()
	}
	for _, spec := range s.pollers {
		goTracked(func() { s.run(ctx, spec) })
	}
	if s.meshMaint.Interval > 0 {
		goTracked(func() { s.runMeshMaintenance(ctx) })
	}
	goTracked(func() { s.runLiteBackfill(ctx) })
	goTracked(func() { s.runSearchBackfill(ctx) })
	if s.roadSampling.Interval > 0 && s.roadSampling.Sample != nil {
		goTracked(func() { s.runRoadSampling(ctx) })
	}
	if s.weatherSamp.Interval > 0 && s.weatherSamp.Sample != nil {
		goTracked(func() { s.runWeatherSampling(ctx) })
	}
	if s.jobs != nil {
		goTracked(func() {
			// A job can be long and starts over anyway, so it does not use the
			// grace Stop gives a tick: it ends as soon as Stop is called.
			jobCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			go func() {
				select {
				case <-s.stopping():
					cancel()
				case <-jobCtx.Done():
				}
			}()
			s.jobs.Run(jobCtx)
		})
	}
	logging.Infow(ctx, "Ingest scheduler started", "pollers", len(s.pollers),
		"meshMaintenance", s.meshMaint.Interval > 0)
}

// Stop ends every goroutine Start launched and waits for them, so that once
// it returns nil the scheduler will never touch the store again (the
// handoff's "background database users have stopped" step).
//
// The loops exit between ticks. A tick already running gets grace to finish
// on its own, because a completed tick is the cleanest state to hand over;
// after that its context is cancelled. That is safe by the fail-loud design:
// a cancelled fetch is a failed poll, which writes and sweeps nothing, and a
// cancelled write rolls its transaction back. A running ANALYZE (up to a
// minute on EFS) is the usual reason to need the cancel. Stop returns an
// error if a goroutine is still running timeout after the cancel. Calling it
// again after an error waits again.
func (s *Scheduler) Stop(grace, timeout time.Duration) error {
	if s.stopCh == nil {
		return nil // never started
	}
	s.stopOnce.Do(func() { close(s.stopCh) })
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(grace):
	}
	s.cancel()
	if timeout > 0 {
		select {
		case <-done:
			return nil
		case <-time.After(timeout):
		}
	}
	select { // a stop that finished at the deadline still counts
	case <-done:
		return nil
	default:
		return fmt.Errorf("ingest: scheduler goroutines still running %s after cancellation", timeout)
	}
}

// stopping is closed by Stop; nil (never receives) before Start.
func (s *Scheduler) stopping() <-chan struct{} { return s.stopCh }

// touchSeenCoalesce is how stale a row's last_seen_at must be before TouchSeen
// rewrites it. The stamp only feeds expire graces (smallest configured: 2h for
// meshcore; 24h elsewhere), so per-minute precision bought nothing — while the
// per-tick rewrite of ~400 blob-carrying rows was the cache invalidator behind
// the 1.7-3.5s post-tick read spikes. 10m is grace/12 at the tightest; the
// worst case is an event expiring up to 10m early after already being missing
// for the full multi-hour grace. If a source is ever configured with an
// expireAfter anywhere near this window, shrink the window first.
const touchSeenCoalesce = 10 * time.Minute

// runRoadSampling archives road segment samples on its interval, and prunes
// old ones once a day. Best-effort: a failed read or write logs and waits for
// the next tick (a gap in the history, never a fabricated sample).
func (s *Scheduler) runRoadSampling(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			logging.Errorw(ctx, "Road sampling: recovered from panic", "error", r)
		}
	}()
	rs := s.roadSampling
	var lastPrune time.Time
	timer := time.NewTimer(time.Minute) // after the roads cache has warmed
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopping():
			return
		case <-timer.C:
		}
		timer.Reset(rs.Interval)
		samples, err := rs.Sample(ctx)
		if err != nil {
			logging.Warnw(ctx, "Road sampling: roads unavailable; no sample this tick", "error", err)
			continue
		}
		if err := s.store.InsertRoadSamples(ctx, samples); err != nil {
			logging.Errorw(ctx, "Road sampling: write failed", "error", err)
			continue
		}
		if rs.Retention > 0 && s.now().Sub(lastPrune) > 24*time.Hour {
			if n, err := s.store.PruneRoadSamples(ctx, s.now().Add(-rs.Retention)); err != nil {
				logging.Errorw(ctx, "Road sampling: prune failed", "error", err)
			} else {
				lastPrune = s.now()
				if n > 0 {
					logging.Infow(ctx, "Road sampling: pruned", "rows", n)
				}
			}
		}
	}
}

// runWeatherSampling archives weather readings on its interval, and prunes
// old ones once a day. Best-effort, as runRoadSampling: a failed read or write
// logs and waits for the next tick (a gap in the series, never a fabricated
// sample).
func (s *Scheduler) runWeatherSampling(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			logging.Errorw(ctx, "Weather sampling: recovered from panic", "error", r)
		}
	}()
	var lastPrune time.Time
	timer := time.NewTimer(time.Minute) // after the weather cache has warmed
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopping():
			return
		case <-timer.C:
		}
		timer.Reset(s.weatherSamp.Interval)
		lastPrune = s.sampleWeather(ctx, lastPrune)
	}
}

// sampleWeather is one weather-sampling tick: read, write, and prune when the
// last prune (lastPrune) is over a day old. It returns the time of the last
// prune.
func (s *Scheduler) sampleWeather(ctx context.Context, lastPrune time.Time) time.Time {
	ws := s.weatherSamp
	samples, err := ws.Sample(ctx)
	if err != nil {
		logging.Warnw(ctx, "Weather sampling: no readings; no sample this tick", "error", err)
		return lastPrune
	}
	if err := s.store.InsertWeatherSamples(ctx, samples); err != nil {
		logging.Errorw(ctx, "Weather sampling: write failed", "error", err)
		return lastPrune
	}
	if ws.Retention > 0 && s.now().Sub(lastPrune) > 24*time.Hour {
		n, err := s.store.PruneWeatherSamples(ctx, s.now().Add(-ws.Retention))
		if err != nil {
			logging.Errorw(ctx, "Weather sampling: prune failed", "error", err)
			return lastPrune
		}
		lastPrune = s.now()
		if n > 0 {
			logging.Infow(ctx, "Weather sampling: pruned", "rows", n)
		}
	}
	return lastPrune
}

// Lite backfill pacing: start after the boot burst, then small batches with
// a pause between them so ingest writes interleave on the single writer.
var (
	liteBackfillAfter = 2 * time.Minute
	liteBackfillPause = 2 * time.Second
)

const liteBackfillBatch = 50

// The search backfill (store event_search, event_revision_search). It starts
// as soon as the writer term does, because the index counts as complete only
// for the term whose walk finished: until this one's does, a text query is
// refused (503) rather than answered from an index the previous writer may
// not have kept.
// Batches are short writer transactions with a pause between them, so polls
// interleave. Sizes from the stored data on 2026-11-15: 12k events and 75k
// revisions, a few minutes in all on the first run and one cheap scan on
// every later one.
var (
	searchBackfillAfter = time.Second
	searchBackfillPause = 200 * time.Millisecond
	searchBackfillRetry = time.Minute
)

const (
	searchBackfillEvents    = 200
	searchBackfillRevisions = 100 // revisions carry full shapes
)

// runSearchBackfill brings the search index level with the store, then
// exits: rows for events and revisions written before the index existed or
// by a release that does not maintain it (the previous release's writer
// during a deploy), and rows built by older rules (a search.DocVersion bump).
// Every write keeps the index current after that, so each later writer term
// finds nothing to do. Unlike the lite backfill it retries after a failure:
// search stays unavailable until a walk completes.
func (s *Scheduler) runSearchBackfill(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			logging.Errorw(ctx, "Search backfill: recovered from panic", "error", r)
		}
	}()
	sleep := func(d time.Duration) bool {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-s.stopping():
			return false
		case <-timer.C:
			return true
		}
	}
	if !sleep(searchBackfillAfter) {
		return
	}
	for {
		events, revisions, skipped, err := s.searchBackfillWalk(ctx, sleep)
		if err == nil {
			if events > 0 || revisions > 0 || skipped > 0 {
				logging.Infow(ctx, "Search backfill complete", "events", events, "revisions", revisions, "skippedUnreadable", skipped)
			}
			return
		}
		if ctx.Err() != nil || stderrors.Is(err, errSearchBackfillStopped) {
			return
		}
		logging.Errorw(ctx, "Search backfill failed; text search stays unavailable until a walk completes. Retrying",
			"error", err, "events", events, "revisions", revisions, "retryIn", searchBackfillRetry.String())
		if !sleep(searchBackfillRetry) {
			return
		}
	}
}

var errSearchBackfillStopped = stderrors.New("search backfill stopped")

// searchBackfillWalk is one pass over events, then revisions.
func (s *Scheduler) searchBackfillWalk(ctx context.Context, sleep func(time.Duration) bool) (events, revisions, skipped int, err error) {
	for after := ""; ; {
		b, err := s.store.BackfillEventSearch(ctx, after, searchBackfillEvents)
		if err != nil {
			return events, revisions, skipped, err
		}
		events, skipped = events+b.Written, skipped+b.Skipped
		if b.Done {
			break
		}
		after = b.NextID
		if !sleep(searchBackfillPause) {
			return events, revisions, skipped, errSearchBackfillStopped
		}
	}
	for id, rev := "", int64(0); ; {
		b, err := s.store.BackfillRevisionSearch(ctx, id, rev, searchBackfillRevisions)
		if err != nil {
			return events, revisions, skipped, err
		}
		revisions, skipped = revisions+b.Written, skipped+b.Skipped
		if b.Done {
			return events, revisions, skipped, nil
		}
		id, rev = b.NextID, b.NextRev
		if !sleep(searchBackfillPause) {
			return events, revisions, skipped, errSearchBackfillStopped
		}
	}
}

// runLiteBackfill writes the geometry-free list copy (store event_lite) for
// events stored before it existed, then exits. Every new write keeps the copy
// current, so this runs to completion once per database; afterwards each
// boot's first batch finds nothing and it returns. Until it finishes a
// geometryFormat=NONE list falls back to the full blob, which is correct and
// merely slow.
func (s *Scheduler) runLiteBackfill(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			logging.Errorw(ctx, "Lite backfill: recovered from panic", "error", r)
		}
	}()
	wait := liteBackfillAfter
	var cursor string
	written, skipped := 0, 0
	for {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.stopping():
			timer.Stop()
			return
		case <-timer.C:
		}
		b, err := s.store.BackfillEventLite(ctx, cursor, liteBackfillBatch)
		if err != nil {
			logging.Errorw(ctx, "Lite backfill failed; will not retry until restart", "error", err, "written", written)
			return
		}
		written += b.Written
		skipped += b.Skipped
		if b.Next == "" {
			if written > 0 || skipped > 0 {
				logging.Infow(ctx, "Lite backfill complete", "written", written, "skippedUnreadable", skipped)
			}
			return
		}
		cursor = b.Next
		wait = liteBackfillPause
	}
}

// runMeshMaintenance ticks the relay-observation compaction + prune on its own
// interval. It shares the store's single writer (inTx takes the mutex), so it
// serializes with the pollers rather than being a second writer. First run is
// after one interval, keeping it off the boot burst.
func (s *Scheduler) runMeshMaintenance(ctx context.Context) {
	ticker := time.NewTicker(s.meshMaint.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopping():
			return
		case <-ticker.C:
			s.safeMeshMaintenance(ctx)
		}
	}
}

// safeMeshMaintenance runs one compaction + prune cycle, panic-isolated (a bad
// cycle must not kill the goroutine) and fully log-and-continue: topology
// maintenance is best-effort and never blocks presence ingest.
func (s *Scheduler) safeMeshMaintenance(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			logging.Errorw(ctx, "Mesh maintenance: recovered from panic", "error", r)
		}
	}()
	now := s.now()
	compacted, err := s.store.CompactMeshObservations(ctx)
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: compaction failed", "error", err)
	}
	prunedObs, err := s.store.PruneMeshObservations(ctx, now.Add(-s.meshMaint.ObservationRetention))
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: pruning observations failed", "error", err)
	}
	prunedRollup, err := s.store.PruneMeshLinkRollup(ctx, now.Add(-s.meshMaint.RollupRetention))
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: pruning rollup failed", "error", err)
	}
	prunedTelem, err := s.store.PruneMeshTelemetry(ctx, now.Add(-s.meshMaint.TelemetryRetention))
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: pruning telemetry failed", "error", err)
	}
	prunedPushed, err := s.store.PruneMeshPushed(ctx, now.Add(-s.meshMaint.TelemetryRetention))
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: pruning pushed readings failed", "error", err)
	}
	heardHours, prunedHeard, prunedWindows, purgedHeard := s.heardMaintenance(ctx, now)
	logging.Infow(ctx, "Mesh maintenance tick", "compacted", compacted, "prunedPushed", prunedPushed,
		"prunedObservations", prunedObs, "prunedRollup", prunedRollup,
		"prunedTelemetry", prunedTelem, "heardHours", heardHours,
		"prunedHeard", prunedHeard, "prunedHeardWindows", prunedWindows, "purgedHeard", purgedHeard)
}

// heardRollupOverlap is how far before the last rollup's start the next one
// looks for new rows. Rows are stamped with the ingest request's clock and
// committed a moment later, so a row can be stamped just before a rollup
// began and land just after it read; a rollup is idempotent, so reading a
// little twice costs nothing.
const heardRollupOverlap = 5 * time.Minute

// heardSilentAfter is how long the mesh.heard stream may fail with nothing
// accepted before the tick warns about it.
const heardSilentAfter = 15 * time.Minute

// heardQuietAfter is how long the stream may accept nothing, with no
// failure either, before the tick warns that it has gone quiet. Only once
// it has accepted something in this writer term: a stream nobody ever
// posted to is not expected to.
const heardQuietAfter = time.Hour

// heardMaintenance folds the raw heard-packet rows (store mesh_heard,
// mesh_heard_windows) into mesh_heard_hourly, then prunes the raw rows past
// their retention. The rollup runs first and both use the same cutoff, and
// the store remembers the greatest cutoff a prune ever used: the rollup
// never recomputes an hour a prune has reached, so a pruned hour keeps the
// counts it had, also after the retention is raised. The first run of a
// writer term recomputes every hour still held raw.
//
// Between the two, each radio check still held raw is matched with what
// the other radios recorded (store ComputeMeshCheckResults); its results
// outlive the raw rows.
//
// Before either, and whatever happens to them, the rows of radios in
// grid.meshcore.heardForget are removed (the ingest drops their new ones).
// Retired radios keep theirs.
func (s *Scheduler) heardMaintenance(ctx context.Context, now time.Time) (hours int, packets, windows, purged int64) {
	if s.meshMaint.HeardRetention <= 0 {
		return 0, 0, 0, 0
	}
	s.logHeardStream(ctx, now)
	// Whose repeater a flood first came through is read off the mesh nodes
	// stored now (heard_origin.go), before the purge so that the hours it
	// recomputes are classed with this tick's nodes, and only when there
	// is a raw record to class: a Grid nobody reports heard packets to
	// reads no mesh events here, and keeps no namer from an earlier tick.
	// A namer that cannot be built costs the origin of this tick's hours
	// and nothing else: the purge below does not wait for it.
	if held, err := s.store.MeshHeardHasRaw(ctx); err != nil {
		logging.Errorw(ctx, "Mesh maintenance: looking for raw heard rows failed", "error", err)
		s.store.SetMeshHeardOrigin(nil)
	} else if held {
		s.setHeardOriginNamer(ctx, now)
	} else {
		s.store.SetMeshHeardOrigin(nil)
	}
	// The purge, whatever else happens this tick: a host asked for the
	// record to go. It recomputes the other receivers' hours; if that part
	// fails, the rollup below starts over from every hour still raw.
	if raw, hourly, err := s.store.PurgeMeshHeardReceivers(ctx, s.meshMaint.HeardForget, now); err != nil {
		logging.Errorw(ctx, "Mesh maintenance: removing forgotten radios' heard packets failed", "error", err, "rawRows", raw, "hourlyRows", hourly)
		purged = raw + hourly
		s.heardRolledAt = time.Time{}
	} else if purged = raw + hourly; purged > 0 {
		logging.Infow(ctx, "Mesh maintenance: removed the heard-packet record of radios in grid.meshcore.heardForget",
			"radios", len(s.meshMaint.HeardForget), "rawRows", raw, "hourlyRows", hourly)
	}
	// Messages that are not to be kept: a channel taken off the list, a
	// takedown. Counts only: a line here never names a sender or a text.
	if n, err := s.store.PurgeMeshMessages(ctx, s.meshMaint.MessageChannels, s.meshMaint.MessageForgetHashes, s.meshMaint.MessageForgetSenders); err != nil {
		logging.Errorw(ctx, "Mesh maintenance: removing public channel messages that are not kept failed", "error", err)
	} else if n > 0 {
		logging.Infow(ctx, "Mesh maintenance: removed public channel messages of channels no longer listed or taken down "+
			"(grid.meshcore.messageChannels, messageForget)", "messages", n,
			"channelsKept", len(s.meshMaint.MessageChannels),
			"takedowns", len(s.meshMaint.MessageForgetHashes)+len(s.meshMaint.MessageForgetSenders))
	}
	// Planner statistics for the heard tables, when they have none or
	// none since a large change (autovacuum normally keeps them; a new or
	// restored table, or one filled fast, has none, and the window
	// aggregates then plan badly).
	if tables, err := s.store.AnalyzeMeshHeard(ctx); err != nil {
		logging.Errorw(ctx, "Mesh maintenance: analysing the heard tables failed", "error", err, "analysed", len(tables))
	} else if len(tables) > 0 {
		logging.Infow(ctx, "Mesh maintenance: analysed heard tables that had no current planner statistics", "tables", tables)
	}
	// Disputed facts: two different contents verified for one packet
	// hash, which does not happen by accident (a hash is 8 bytes: someone
	// made a collision). They are withheld from every route; said when the
	// count changes, with counts only.
	if messages, adverts, err := s.store.MeshHeardDisputed(ctx); err != nil {
		logging.Errorw(ctx, "Mesh maintenance: counting disputed heard facts failed", "error", err)
	} else if d := [2]int64{messages, adverts}; d != s.heardDisputed {
		if messages+adverts > 0 {
			logging.Warnw(ctx, "Mesh maintenance: heard facts are DISPUTED and withheld: two different contents were verified for one packet hash "+
				"(a made collision; look at which gateways reported them)", "messages", messages, "advertSenders", adverts)
		}
		s.heardDisputed = d
	}
	// A floor ahead of the clock (a prune that ran while the clock was
	// wrong, or rows stamped in the future) means the hours from now to the
	// floor are not being counted. The prune caps how far it can go, but
	// nothing lowers it: say so every tick until someone does.
	if floor, ahead := s.heardFloorAhead(ctx, now); ahead {
		logging.Errorw(ctx, "Mesh maintenance: the heard-packet rollup floor is ahead of the clock; "+
			"packets heard before it are stored but NOT counted in mesh_heard_hourly "+
			"(lower mesh_heard_state.pruned_before to correct it; see internal/store/AGENTS.md)",
			"floor", floor.Format(time.RFC3339), "now", now.UTC().Format(time.RFC3339), "ahead", floor.Sub(now).String())
	}
	cutoff := now.Add(-s.meshMaint.HeardRetention)
	since := s.heardRolledAt
	if since.After(now) {
		// The last tick ran with the clock ahead of this one: its
		// watermark is in the future and would hide every row stored
		// until then. Start over; a rollup is idempotent.
		since = time.Time{}
	}
	if !since.IsZero() {
		since = since.Add(-heardRollupOverlap)
	}
	// The rollup's floor is the STORED one (what earlier prunes reached),
	// not this tick's cutoff: every hour at or above the stored floor still
	// has all its raw rows, so recomputing it is always right, and it means
	// every row this tick's prune deletes was offered to the rollup first.
	// With the cutoff as the floor, a tick whose clock was ahead counted
	// nothing (its cutoff was past every row) and then deleted the rows
	// that had arrived since the last tick. What can still go uncounted: a
	// row stored between this rollup and this prune for an hour the prune
	// reaches, and a row for an hour pruned earlier (internal/store/AGENTS.md).
	hours, err := s.store.RollupMeshHeard(ctx, since, time.Time{}, now)
	if err != nil {
		// The watermark stays: the next tick covers this one's rows. The
		// prune is skipped too, or it could delete rows never counted;
		// while the rollup keeps failing the raw rows are kept past their
		// retention, and this is logged every tick.
		logging.Errorw(ctx, "Mesh maintenance: rolling up heard packets failed; raw rows are not pruned until it succeeds", "error", err)
		return 0, 0, 0, purged
	}
	s.heardRolledAt = now
	// Radio checks are matched with the raw rows before any are pruned,
	// for the same reason the rollup runs first; a failure skips the prune
	// too, or a check's records could go before it was ever looked at.
	if checks, written, err := s.store.ComputeMeshCheckResults(ctx, now); err != nil {
		logging.Errorw(ctx, "Mesh maintenance: matching radio checks with heard packets failed; raw rows are not pruned until it succeeds", "error", err)
		return hours, 0, 0, purged
	} else if written > 0 {
		logging.Infow(ctx, "Mesh maintenance: radio check results", "checks", checks, "written", written)
	}
	s.logUnverifiedCheckSenders(ctx, now)
	packets, windows, _, err = s.store.PruneMeshHeard(ctx, cutoff)
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: pruning heard packets failed", "error", err)
	}
	return hours, packets, windows, purged
}

// logUnverifiedCheckSenders warns, every tick while it lasts, of each radio
// whose checks no radio has ever recorded, its own included
// (store.MeshCheckUnheardSenders). That is what a hash worked out wrongly
// looks like (the relay builds the packet the firmware should; a firmware
// that builds it differently is never matched), and nothing else would
// notice: the API gives such a sender no share, and this is the line an
// operator sees. It returns the radios it named.
func (s *Scheduler) logUnverifiedCheckSenders(ctx context.Context, now time.Time) []string {
	unverified, err := s.store.MeshCheckUnheardSenders(ctx, now)
	if err != nil {
		logging.Warnw(ctx, "Mesh maintenance: reading the radio checks' senders failed", "error", err)
		return nil
	}
	radios := make([]string, 0, len(unverified))
	for radio := range unverified {
		radios = append(radios, radio)
	}
	sort.Strings(radios)
	for _, radio := range radios {
		logging.Warnw(ctx, "Mesh maintenance: no radio has recorded a check this radio sent in the last 30 days, its own included; "+
			"either nobody hears it or its checks are not the packets looked for (check one by hand against its firmware). "+
			"If none was ever recorded its reach is reported with no share (senderEvidence EVIDENCE_NEVER), not as 0%",
			"radio", radio[:min(len(radio), 8)], "checksListenedThrough", unverified[radio])
	}
	return radios
}

// logHeardStream reports how the mesh.heard stream is doing. Its health is
// kept apart from the reporter's /sources row on purpose. The delivery API
// (GET /api/v1/mesh/delivery, stream) shows when a stretch was last stored
// and how far the rollup has run, read from the store; the stream's errors
// and counts are in memory on the writer and this log is the only place
// they show.
func (s *Scheduler) logHeardStream(ctx context.Context, now time.Time) {
	for _, l := range s.heardStreamLines(now) {
		if l.warn {
			logging.Warnw(ctx, l.msg, l.fields...)
		} else {
			logging.Infow(ctx, l.msg, l.fields...)
		}
	}
}

// heardStreamLine is one line logHeardStream writes.
type heardStreamLine struct {
	warn   bool
	msg    string
	fields []any
}

// heardStreamLines decides what the tick says about each reporter's
// mesh.heard stream. A warning while its last attempt failed and nothing
// has been accepted for heardSilentAfter (the reason, how many failures,
// since when); a warning when reports arrived since the last tick and every
// message in them was skipped for a fault (messages from radios the server
// is configured not to take are counted apart and are not a fault); a
// warning, once, when it accepted reports earlier in this term and none for
// heardQuietAfter; otherwise a line with what was
// accepted since the last tick, when anything was. A stream nobody has
// posted to in this term says nothing: that includes a relay answered 401,
// which is refused before it is a reporter and leaves no trace here.
func (s *Scheduler) heardStreamLines(now time.Time) []heardStreamLine {
	if s.meshMaint.HeardHealth == nil {
		return nil
	}
	if s.heardSeen == nil {
		s.heardSeen = map[string]pushingest.StreamHealth{}
	}
	var out []heardStreamLine
	for _, h := range s.meshMaint.HeardHealth() {
		prev := s.heardSeen[h.ReporterID]
		s.heardSeen[h.ReporterID] = h
		if h.Reports > prev.Reports {
			delete(s.heardQuietSaid, h.ReporterID)
		}
		// Quiet since the last acceptance, or since the failures began
		// when this term has accepted nothing.
		quietSince := h.LastAcceptedAt
		if quietSince.IsZero() {
			quietSince = h.FailingSince
		}
		if h.LastError != "" && now.Sub(quietSince) >= heardSilentAfter {
			lastAccepted := "never (this term)"
			if !h.LastAcceptedAt.IsZero() {
				lastAccepted = h.LastAcceptedAt.UTC().Format(time.RFC3339)
			}
			out = append(out, heardStreamLine{warn: true,
				msg: "Mesh heard packets: the stream is failing and nothing has been accepted",
				fields: []any{"reporter", h.ReporterID, "reason", h.LastError, "failures", h.Failures,
					"failingSince", h.FailingSince.UTC().Format(time.RFC3339), "lastAccepted", lastAccepted}})
			continue
		}
		reports := h.Reports - prev.Reports
		messages, skipped := h.Messages-prev.Messages, h.Skipped-prev.Skipped
		fields := []any{"reporter", h.ReporterID, "reports", reports, "messages", messages,
			"records", h.Records - prev.Records, "skippedMessages", skipped,
			"notTakenMessages", h.NotTaken - prev.NotTaken,
			// What records said of their payloads: proved and kept,
			// without a proof (an older relay or bridge), refused (a
			// proof that does not hold: a wrong or a lying bridge).
			"facts", h.Facts - prev.Facts, "factsUnproven", h.FactsUnproven - prev.FactsUnproven,
			"factsRefused", h.FactsRefused - prev.FactsRefused}
		switch {
		case reports > 0 && messages == 0 && skipped > 0:
			// Reports arrive and are answered 202, and nothing in them is
			// kept: the relay sees success and so would an info line.
			out = append(out, heardStreamLine{warn: true,
				msg: "Mesh heard packets: reports arrived since the last tick but EVERY message was skipped", fields: fields})
		case reports > 0:
			out = append(out, heardStreamLine{msg: "Mesh heard packets: accepted since the last tick", fields: fields})
		case h.Reports > 0 && now.Sub(h.LastAcceptedAt) >= heardQuietAfter && !s.heardQuietSaid[h.ReporterID]:
			// Said once, when it goes quiet: a relay stopped on purpose
			// stays stopped, and a warning every tick for the rest of the
			// term would be noise. It is said again only after the stream
			// has accepted a report and gone quiet anew.
			if s.heardQuietSaid == nil {
				s.heardQuietSaid = map[string]bool{}
			}
			s.heardQuietSaid[h.ReporterID] = true
			// Gone quiet without an error: a relay that stopped posting
			// (down, the setting turned off, or refused before it is
			// identified, as a 401 is) leaves no failure to report.
			out = append(out, heardStreamLine{warn: true,
				msg: "Mesh heard packets: the stream accepted reports earlier in this term and none lately",
				fields: []any{"reporter", h.ReporterID, "lastAccepted", h.LastAcceptedAt.UTC().Format(time.RFC3339),
					"quietFor", now.Sub(h.LastAcceptedAt).Round(time.Minute).String()}})
		}
	}
	return out
}

// heardFloorAhead reports the rollup's floor when it is ahead of now: the
// hours from now to the floor are then not being counted.
func (s *Scheduler) heardFloorAhead(ctx context.Context, now time.Time) (time.Time, bool) {
	floor, err := s.store.MeshHeardFloor(ctx)
	if err != nil {
		logging.Errorw(ctx, "Mesh maintenance: reading the heard-packet floor failed", "error", err)
		return time.Time{}, false
	}
	return floor, floor.After(now)
}

func (s *Scheduler) run(ctx context.Context, spec PollerSpec) {
	// Goroutine-local across this poller's whole life; see pollerState.
	st := &pollerState{}
	if s.startJitter > 0 {
		select {
		case <-ctx.Done():
			return
		case <-s.stopping():
			return
		case <-time.After(rand.N(s.startJitter)):
		}
	}
	s.safeTick(ctx, spec, st)

	ticker := time.NewTicker(spec.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logging.Infow(ctx, "Ingest poller stopping", "sources", spec.Normalizer.SourceIDs())
			return
		case <-s.stopping():
			logging.Infow(ctx, "Ingest poller stopping", "sources", spec.Normalizer.SourceIDs())
			return
		case <-ticker.C:
			s.safeTick(ctx, spec, st)
		case <-spec.Wake: // nil channel (no Wake) never receives
			s.safeTick(ctx, spec, st)
		}
	}
}

// safeTick isolates a panicking tick so one bad poll can't kill the poller
// goroutine (mirrors periodic_refresh.go's recovery).
func (s *Scheduler) safeTick(ctx context.Context, spec PollerSpec, st *pollerState) {
	defer func() {
		if r := recover(); r != nil {
			err, _ := errors.ParseStack(debug.Stack())
			skipFrames := 3
			numFrames := 5
			logging.Errorw(ctx, "Ingest tick: recovered from panic",
				"sources", spec.Normalizer.SourceIDs(), "error", r,
				"error.stack_trace", err.MinimalStack(skipFrames, numFrames))
		}
	}()
	s.tick(ctx, spec, st)
}

// tick is one poll cycle. The critical lifecycle invariant lives here:
//
//	a failed fetch must NEVER resolve or expire events.
//
// Disappearance ("missing from the feed") is only meaningful against a
// successful poll of that source; on error we record the failure for every
// source the poller covers and stop — an error never becomes an all-clear
// (the same fail-loud contract as the evacuation layer).
// pollerState is one poller goroutine's private, cross-tick memory. Created in
// run and never shared, so it is goroutine-local by construction and needs no
// locking — do not hoist it onto Scheduler, which every poller shares.
type pollerState struct {
	placesVersion int64 // store place-set version at the last full reconcile
	reconciled    bool  // false until the first tick completes
}

// shouldUpsert decides whether an event needs the write path at all.
//
// The default was to upsert unconditionally, which on the mesh poller meant
// ~194 transactions every 60s where the great majority wrote nothing: mesh
// telemetry (SNR/RSSI/hops/path) is zeroed out of the content hash by design, so
// a node merely re-advertising is hash-equal. Those no-op transactions still pay
// BEGIN + 3 SELECTs + COMMIT, and on EFS each of those is a network round trip —
// which is what stretched the tick's write phase to 7-9 seconds and gave readers
// that many more chances to land on a commit.
//
// Four cases must still take the write path:
//
//   - fullReconcile — the place set changed, and the hash-equal path is what
//     recomputes event->place attachments (refreshEventPlaces).
//   - a carried Enhancement — enhancement, summary and subhead are EXCLUDED from the
//     content hash, so the hash-equal upsert is the ONLY thing that persists a
//     refreshed one. Road incidents arrive already enhanced from the RoadsService
//     pipeline and are routinely hash-equal, so skipping them would silently drop
//     AI text that had just been regenerated. (Weather alerts are safe either
//     way: maybeEnhance only sets Enhancement when the content changed.)
//   - a failed NeedsUpdate check — fail TOWARD doing the work. A check that
//     errors must never silently skip a write; the cost of being wrong is one
//     transaction we would have paid anyway.
//   - an id in PollResult.ForceWrite — the poller changed content that is
//     deliberately OUTSIDE the hash (mesh telemetry), which by definition
//     produces a hash-equal event. Without this case that content would be
//     persisted only on the ticks where something else about the event changed;
//     for a fixed repeater reporting battery every five minutes, that is never.
//     Pollers are expected to coalesce these, since each one is a transaction.
//
// The pre-check is BATCHED, and that is the whole point. Doing it per event
// issued one SELECT per event — on EFS, one network round trip each. Measured in
// production on the mesh poller: 399 events, zero of them written, 9.2 SECONDS
// spent in the pre-check alone on alternating ticks (~23 ms per query). That
// 9-second window is what user reads contended with, and it is why the first
// version of this gate removed the transactions but did not move the spike rate
// at all. One query for the whole poll instead.
//
// A nil map (the lookup failed) makes every event take the write path — fail
// TOWARD doing the work; see shouldUpsert.
func (s *Scheduler) storedHashes(ctx context.Context, events []*gridv1.Event) map[string]string {
	if len(events) == 0 {
		return map[string]string{}
	}
	ids := make([]string, 0, len(events))
	for _, ev := range events {
		ids = append(ids, ev.GetId())
	}
	hashes, err := s.store.ContentHashes(ctx, ids)
	if err != nil {
		logging.Warnw(ctx, "Ingest tick: batched hash pre-check failed; upserting everything",
			"count", len(ids), "error", err)
		return nil
	}
	return hashes
}

func (s *Scheduler) shouldUpsert(ev *gridv1.Event, fullReconcile bool, stored map[string]string, forceWrite map[string]bool) bool {
	if fullReconcile || ev.GetEnhancement() != nil || stored == nil || forceWrite[ev.GetId()] {
		return true
	}
	h, ok := stored[ev.GetId()]
	if !ok {
		return true // unknown event: always a write
	}
	return h != store.ContentHash(ev)
}

func (s *Scheduler) tick(ctx context.Context, spec PollerSpec, st *pollerState) {
	n := spec.Normalizer
	sourceIDs := n.SourceIDs()

	// (a) Poll, handing the normalizer the store's current active set so it
	// can keep identity/state stable across ticks. A hard error fails every
	// covered source and ends the tick.
	//
	// loadPrior is timed SEPARATELY from the fetch, and that separation is the
	// point: it calls ActiveEventsBySource, which reads and proto-unmarshals
	// every active event for the source. The sweep below calls it again. Those
	// were outside the original write-phase timing entirely, which is how a
	// tick could report ~600ms of "write phase" while still owning a multi-second
	// window of contention.
	priorStart := time.Now()
	prior := s.loadPrior(ctx, sourceIDs)
	priorDur := time.Since(priorStart)

	pollStart := time.Now()
	result, err := n.Poll(ctx, prior)
	pollDur := time.Since(pollStart)
	if err != nil {
		logging.Errorw(ctx, "Ingest tick: poll failed", "sources", sourceIDs, "error", err)
		for _, src := range sourceIDs {
			s.recordAttempt(ctx, src, err)
		}
		return
	}

	// (b) Upsert every polled event (enhancing changed weather alerts within
	// budget), tracking polled ids per source for the disappearance diff.
	now := s.now()
	budget := s.budgetPerTick
	polled := make(map[string]map[string]bool, len(sourceIDs))
	for _, src := range sourceIDs {
		polled[src] = make(map[string]bool)
	}
	var polledIDs []string

	// A tick normally upserts only events whose content actually changed (see
	// shouldUpsert). But place ATTACHMENTS are derived state that a hash-equal
	// upsert is what recomputes, so when the place set changes every event must
	// go through the full path once — otherwise an event that arrived before a
	// place was seeded would never attach to it. The first tick of a poller's
	// life also reconciles, so a restart re-derives attachments once.
	placesVersion, pvErr := s.store.PlacesVersion(ctx)
	if pvErr != nil {
		// Unknown: reconcile now (conservative), and again next tick.
		logging.Warnw(ctx, "Ingest tick: reading the places version failed; full reconcile", "error", pvErr)
		placesVersion = -1
	}
	fullReconcile := !st.reconciled || placesVersion != st.placesVersion

	// ONE round trip for the whole poll's hash pre-check (see storedHashes).
	storedHashes := s.storedHashes(ctx, result.Events)

	// Ids the poller says carry changed HASH-EXCLUDED content (mesh telemetry
	// today). They are hash-equal by construction, so without this they would be
	// skipped and the new value would never reach the store — see
	// PollResult.ForceWrite. The write persists the blob without minting a
	// revision (store.UpsertEvent's hash-equal refresh path).
	var forceWrite map[string]bool
	if len(result.ForceWrite) > 0 {
		forceWrite = make(map[string]bool, len(result.ForceWrite))
		for _, id := range result.ForceWrite {
			forceWrite[id] = true
		}
	}

	var upserted, skipped int
	writeStart := time.Now()
	for _, ev := range result.Events {
		src := ev.GetProvenance().GetSourceId()
		if ids, ok := polled[src]; ok {
			ids[ev.GetId()] = true
		}
		// Only ids from a source that fetched cleanly count as "confirmed seen".
		// A stale-served event (its source has a PerSource error, e.g. NWS down
		// and RawNWSAlerts returned the last-good list) was NOT confirmed this
		// tick — bumping its last_seen_at would reset the expire grace off a poll
		// that never reached the source, over-retaining an ended alert.
		if result.PerSource[src] == nil {
			polledIDs = append(polledIDs, ev.GetId())
		}
		s.maybeEnhance(ctx, ev, result.Events, &budget)
		if !s.shouldUpsert(ev, fullReconcile, storedHashes, forceWrite) {
			skipped++
			continue
		}
		upserted++
		if _, err := s.store.UpsertEventReading(ctx, ev, result.Readings[ev.GetId()]); err != nil {
			logging.Errorw(ctx, "Ingest tick: upsert failed", "event", ev.GetId(), "error", err)
		}
	}
	upsertDur := time.Since(writeStart)

	// Every id a clean poll returned was just confirmed by its source —
	// including hash-equal no-op upserts, which write nothing. TouchSeen anchors
	// the expire grace to this confirmation, so a stable event that later drops
	// out of one poll is not expired instantly.
	// Coalesced: only rows whose stamp is older than the window are rewritten,
	// so most ticks this UPDATE matches nothing and commits nothing. Without the
	// cutoff it rewrote all ~400 polled rows every 60s, and each of those
	// commits invalidated every reader connection's page cache — the first
	// place-scoped read after each tick then re-read hundreds of pages cold over
	// EFS (1.7-3.5s, ~7% of requests). One 400-row burst per window replaces
	// sixty per hour. The stamp may lag truth by up to the window, which is why
	// the window must stay far below the smallest expireAfter (see the const).
	touchStart := time.Now()
	touched, err := s.store.TouchSeen(ctx, polledIDs, now, now.Add(-touchSeenCoalesce))
	if err != nil {
		logging.Errorw(ctx, "Ingest tick: touch seen failed", "sources", sourceIDs, "error", err)
	}
	touchDur := time.Since(touchStart)

	// Flush the mesh reception firehose (nil for every non-mesh poller). These are
	// measurements written to the append-only observation store, outside the
	// revisioned event path; a failure logs and continues — losing a tick of raw
	// telemetry never blocks presence ingest. Reached only on a successful poll
	// (a hard Poll error returned above), so our outage never writes stale rows.
	obsStart := time.Now()
	if len(result.MeshObservations) > 0 || len(result.MeshActivity) > 0 {
		if err := s.store.RecordMeshTick(ctx, result.MeshObservations, result.MeshActivity); err != nil {
			logging.Errorw(ctx, "Ingest tick: mesh observation insert failed",
				"count", len(result.MeshObservations), "activity", len(result.MeshActivity), "error", err)
			if result.MeshActivityUnwritten != nil {
				result.MeshActivityUnwritten()
			}
		}
	}
	// Renames run BEFORE the insert: a node promoted from a prefix to its full
	// public key this tick must find its archived samples already filed under
	// the new key, or this tick's sample opens a second series for one node.
	for _, r := range result.MeshTelemetryRenames {
		moved, err := s.store.RenameMeshTelemetryPubKey(ctx, r.From, r.To)
		if err != nil {
			logging.Errorw(ctx, "Ingest tick: mesh telemetry key rename failed",
				"from", r.From, "to", r.To, "error", err)
			continue
		}
		if moved > 0 {
			logging.Infow(ctx, "Ingest tick: mesh telemetry followed a promoted key",
				"from", r.From, "to", r.To, "samples", moved)
		}
	}
	if len(result.MeshTelemetry) > 0 {
		if err := s.store.InsertMeshTelemetry(ctx, result.MeshTelemetry); err != nil {
			logging.Errorw(ctx, "Ingest tick: mesh telemetry insert failed",
				"count", len(result.MeshTelemetry), "error", err)
		}
	}
	if len(result.MeshPushed) > 0 {
		if err := s.store.InsertMeshPushed(ctx, result.MeshPushed); err != nil {
			logging.Errorw(ctx, "Ingest tick: pushed mesh readings insert failed",
				"count", len(result.MeshPushed), "error", err)
		}
	}
	obsDur := time.Since(obsStart)

	// The write phase, broken down. This exists because the cost was previously
	// only observable from OUTSIDE the process, as latency on unrelated reads:
	// under a rollback journal (no WAL MVCC on EFS) a reader blocks on the
	// writer's EXCLUSIVE commit, so a slow tick shows up as p99 latency on
	// /api/v1/events with nothing in the logs to connect it to. `skipped` is the
	// headline number — those are transactions NOT opened, each of which cost a
	// BEGIN + 3 SELECTs + COMMIT of network round trips on EFS.
	st.placesVersion = placesVersion
	st.reconciled = true

	// (c) Disappearance sweep — ONLY for sources whose fetch succeeded this
	// tick (PerSource errors mean that source's absence proves nothing) AND
	// that the poller did not suppress. Suppression is life-safety honesty:
	// a source can fetch cleanly yet be unable to prove disappearance (e.g.
	// wildfire can't compute the standalone-perimeter set while its sibling
	// feed is down) — sweeping anyway would turn a partial view into a false
	// all-clear, resolving hazards that are still burning.
	suppressed := make(map[string]bool, len(result.SweepSuppress))
	for _, src := range result.SweepSuppress {
		suppressed[src] = true
	}
	superseded := make(map[string]bool, len(result.Superseded))
	for _, id := range result.Superseded {
		superseded[id] = true
	}
	sweepStart := time.Now()
	s.retire(ctx, sourceIDs, result.Retired, now)
	for _, src := range sourceIDs {
		if result.PerSource[src] != nil || suppressed[src] {
			continue
		}
		// Supersession runs BEFORE the sweep so a named-successor event is
		// resolved on its own terms rather than sitting out the expire grace;
		// once resolved it is no longer active, so the sweep skips it.
		s.supersede(ctx, src, superseded, result.ReplacedBy, now)
		s.sweepDisappeared(ctx, src, polled[src], now)
	}
	sweepDur := time.Since(sweepStart)

	// (d) Per-source health: nil for success, the partial error otherwise.
	// Sweep-suppressed sources still record success — their fetch worked;
	// only their lifecycle evidence was incomplete.
	healthStart := time.Now()
	for _, src := range sourceIDs {
		s.recordAttempt(ctx, src, result.PerSource[src])
	}
	healthDur := time.Since(healthStart)

	// One line covering the WHOLE tick. The earlier version timed only the
	// upsert/touch/observation phases, which reported ~600ms while the tick was
	// still contending for seconds — because loadPrior and the sweep sit outside
	// that window and each proto-unmarshals every active event for the source.
	// Measure the whole thing or the next hypothesis is another guess.
	logging.Infow(ctx, "Ingest tick: write phase",
		"sources", sourceIDs, "events", len(result.Events),
		"upserted", upserted, "skipped", skipped, "fullReconcile", fullReconcile,
		"priorMs", priorDur.Milliseconds(), "pollMs", pollDur.Milliseconds(),
		"upsertMs", upsertDur.Milliseconds(), "touchSeenMs", touchDur.Milliseconds(), "touched", touched,
		"observationsMs", obsDur.Milliseconds(), "observations", len(result.MeshObservations),
		"meshActivity", len(result.MeshActivity),
		"sweepMs", sweepDur.Milliseconds(), "healthMs", healthDur.Milliseconds(),
		"totalMs", time.Since(priorStart).Milliseconds())
}

// loadPrior snapshots the store's active/scheduled events for the poller's
// sources. Store errors degrade to an empty view (logged): a normalizer can
// always call the Prior it is handed.
func (s *Scheduler) loadPrior(ctx context.Context, sourceIDs []string) Prior {
	p := &priorEvents{
		byID:     make(map[string]*gridv1.Event),
		bySource: make(map[string][]*gridv1.Event, len(sourceIDs)),
	}
	for _, src := range sourceIDs {
		stored, err := s.store.ActiveEventsBySource(ctx, src)
		if err != nil {
			logging.Warnw(ctx, "Ingest tick: loading prior events failed", "source", src, "error", err)
			continue
		}
		for _, se := range stored {
			p.byID[se.Event.GetId()] = se.Event
			p.bySource[src] = append(p.bySource[src], se.Event)
		}
	}
	return p
}

// priorEvents is the scheduler's Prior implementation. Nil-safe so tests
// (and any direct caller) can pass a zero value.
type priorEvents struct {
	byID     map[string]*gridv1.Event
	bySource map[string][]*gridv1.Event
}

func (p *priorEvents) ByID(id string) *gridv1.Event {
	if p == nil {
		return nil
	}
	return p.byID[id]
}

func (p *priorEvents) ForSource(sourceID string) []*gridv1.Event {
	if p == nil {
		return nil
	}
	return p.bySource[sourceID]
}

// maybeEnhance summarizes a changed weather alert while budget remains.
// NeedsUpdate gates the spend: unchanged content keeps its stored summary (a
// no-op upsert) and costs nothing. Enhancement failure is log-and-continue —
// the alert is served raw, never blocked (spec §3.1 policy 5).
//
// polled is the whole poll: the alert's siblings (alertSiblings) go to the
// model with it, and a distinction it returns that acceptDistinction lets
// through becomes the subhead, listed in enhancement.fields. Otherwise the
// subhead stays what the normalizer set (the alert's own zone names, or
// nothing for a lone alert). The trigger is unchanged: a sibling arriving or
// leaving is not a content change and never calls the model.
func (s *Scheduler) maybeEnhance(ctx context.Context, ev *gridv1.Event, polled []*gridv1.Event, budget *int) {
	if s.enhancer == nil || ev.GetLayer() != gridv1.Layer_WEATHER_ALERT || *budget <= 0 {
		return
	}
	changed, err := s.store.NeedsUpdate(ctx, ev)
	if err != nil {
		logging.Warnw(ctx, "Ingest tick: needs-update check failed; skipping enhancement",
			"event", ev.GetId(), "error", err)
		return
	}
	if !changed {
		return
	}
	*budget-- // attempts spend budget, so failures can't loop the API
	if err := enhanceWeatherAlert(ctx, s.store, s.enhancer, s.enhancerModel, s.now(), ev, alertSiblings(polled, ev)); err != nil {
		if stderrors.Is(err, context.DeadlineExceeded) {
			// The provider is not answering: the tick's other alerts must not
			// each wait out the same timeout before they are stored.
			*budget = 0
		}
		logging.Warnw(ctx, "Ingest tick: enhancement failed; serving raw alert",
			"event", ev.GetId(), "error", err)
	}
}

// enhanceWeatherAlert asks the model about ev and puts its answer on ev:
// summary, subhead when it has siblings, and the enhancement itself. On an
// error ev is untouched.
func enhanceWeatherAlert(ctx context.Context, st *store.Store, enhancer NWSEnhancer, model string, now time.Time, ev *gridv1.Event, siblings []*gridv1.Event) error {
	var others []NWSSibling
	for _, sib := range siblings {
		others = append(others, NWSSibling{Headline: sib.GetHeadline(), Description: sib.GetDescription()})
	}
	enh, err := enhancer.Enhance(ctx, ev.GetHeadline(), ev.GetDescription(), placeNames(ctx, st, ev), others)
	if err != nil {
		return err
	}
	ev.Summary = enh.Summary
	fields := []string{"summary"}
	// No sibling, no subhead, whatever the model returned.
	if len(siblings) > 0 && enh.Distinction != "" {
		if d, ok := acceptDistinction(enh.Distinction, ev); ok {
			ev.Subhead = d
			fields = append(fields, "subhead")
		} else {
			logging.Warnw(ctx, "Enhancer's distinction refused; using the alert's zone names",
				"event", ev.GetId(), "distinction", enh.Distinction)
		}
	}
	ev.Enhancement = &gridv1.Enhancement{
		Model:      model,
		EnhancedAt: timestamppb.New(now),
		Fields:     fields,
		Request:    enh.Request,
		Response:   enh.Response,
	}
	return nil
}

// placeNames resolves the event's attached place ids to display names — the
// grounding list the enhancer may localize against (spec §3.1 policy 1).
// Unknown ids are skipped: the list is grounding, not a requirement.
func placeNames(ctx context.Context, st *store.Store, ev *gridv1.Event) []string {
	var names []string
	for _, id := range ev.GetPlaceIds() {
		p, err := st.GetPlace(ctx, id)
		if err != nil {
			continue
		}
		if p.GetName() != "" {
			names = append(names, p.GetName())
		}
	}
	return names
}

// supersede immediately RESOLVES this source's active events that the poller
// named in PollResult.Superseded — events it proved are gone because it knows
// what replaced them (a standalone FIRIS perimeter absorbed into a CAL FIRE
// incident). Unlike the sweep this ignores the disappearance policy: the
// `expire` grace exists for AMBIGUOUS absence, and there is nothing ambiguous
// about an event with a named successor. Holding it would just draw the same
// hazard twice for the length of the grace.
//
// Called only for sources whose fetch succeeded and wasn't suppressed (same
// guard as the sweep), so the fail-loud invariant still holds: a failed fetch
// transitions nothing. RESOLVED is a recorded revision — the supersession is
// part of the event's history, not a delete.
func (s *Scheduler) supersede(ctx context.Context, src string, ids map[string]bool, replacedBy map[string]string, now time.Time) {
	if len(ids) == 0 {
		return
	}
	active, err := s.store.ActiveEventsBySource(ctx, src)
	if err != nil {
		logging.Errorw(ctx, "Ingest tick: listing active events failed; skipping supersession",
			"source", src, "error", err)
		return
	}
	var match []string
	for _, se := range active {
		if ids[se.Event.GetId()] {
			match = append(match, se.Event.GetId())
		}
	}
	if len(match) == 0 {
		return
	}
	// The replacing id is recorded in the same revision as the transition.
	amend := func(ev *gridv1.Event) {
		if by := replacedBy[ev.GetId()]; by != "" {
			if wa := ev.GetWeatherAlert(); wa != nil {
				wa.ReplacedByEventId = by
			}
		}
	}
	if err := s.store.TransitionEventsAmending(ctx, match, gridv1.EventStatus_RESOLVED, now, amend); err != nil {
		logging.Errorw(ctx, "Ingest tick: superseding transition failed",
			"source", src, "error", err)
		return
	}
	logging.Infow(ctx, "Ingest tick: resolved superseded events",
		"source", src, "count", len(match), "ids", match)
}

// retire RESOLVES the events the poller named in PollResult.Retired: ones its
// configuration says are over, whatever the feed shows. It runs outside the
// sweep's clean-fetch guard for that reason, and takes an event from any
// status (an EXPIRED node is still a relay candidate until it is RESOLVED).
// RESOLVED is a recorded revision: the history stays, and removing the config
// entry lets the next advert bring the node back. Ids that are not the
// poller's own are refused.
func (s *Scheduler) retire(ctx context.Context, sourceIDs, ids []string, now time.Time) {
	var own []string
	for _, id := range ids {
		for _, src := range sourceIDs {
			if strings.HasPrefix(id, src+":") {
				own = append(own, id)
				break
			}
		}
	}
	if len(own) != len(ids) {
		logging.Errorw(ctx, "Ingest tick: a poller retired events that are not its own; ignored those",
			"sources", sourceIDs, "ids", ids)
	}
	if len(own) == 0 {
		return
	}
	if err := s.store.TransitionEvents(ctx, own, gridv1.EventStatus_RESOLVED, now); err != nil {
		logging.Errorw(ctx, "Ingest tick: retiring transition failed", "sources", sourceIDs, "error", err)
		return
	}
	logging.Infow(ctx, "Ingest tick: resolved retired events", "sources", sourceIDs, "count", len(own), "ids", own)
}

// sweepDisappeared applies the source's disappearance policy to active
// events missing from this (successful) poll:
//
//	resolve — the feed is authoritatively active-only: missing => RESOLVED.
//	expire  — missing proves nothing by itself: EXPIRED only once past the
//	          event's own expires time, or past the expireAfter grace since
//	          it was last observed; otherwise it stays active.
func (s *Scheduler) sweepDisappeared(ctx context.Context, src string, polledIDs map[string]bool, now time.Time) {
	active, err := s.store.ActiveEventsBySource(ctx, src)
	if err != nil {
		logging.Errorw(ctx, "Ingest tick: listing active events failed; skipping sweep",
			"source", src, "error", err)
		return
	}
	var disappeared []store.StoredEvent
	for _, se := range active {
		if !polledIDs[se.Event.GetId()] {
			disappeared = append(disappeared, se)
		}
	}
	if len(disappeared) == 0 {
		return
	}

	tuning := s.tuning[src]
	var ids []string
	to := gridv1.EventStatus_RESOLVED
	if tuning.Disappearance == store.DisappearanceExpire {
		to = gridv1.EventStatus_EXPIRED
		for _, se := range disappeared {
			if shouldExpire(se, tuning.ExpireAfter, now) {
				ids = append(ids, se.Event.GetId())
			}
		}
	} else {
		for _, se := range disappeared {
			ids = append(ids, se.Event.GetId())
		}
	}
	if len(ids) == 0 {
		return
	}
	if err := s.store.TransitionEvents(ctx, ids, to, now); err != nil {
		logging.Errorw(ctx, "Ingest tick: lifecycle transition failed",
			"source", src, "to", to.String(), "error", err)
		return
	}
	logging.Infow(ctx, "Ingest tick: transitioned disappeared events",
		"source", src, "to", to.String(), "count", len(ids))
}

// shouldExpire implements the expire policy's time test. The grace is
// anchored to LastSeenAt — the last successful poll that included the event
// — NOT to observed/ingested times, which only move on content changes: a
// stable long-lived event dropping out of a single poll must not expire
// instantly. Rows that predate last-seen tracking (zero LastSeenAt) fall
// back to observed_at, then ingested_at, so the grace still terminates them.
func shouldExpire(se store.StoredEvent, expireAfter time.Duration, now time.Time) bool {
	if exp := se.Event.GetExpires(); exp != nil && now.After(exp.AsTime()) {
		return true
	}
	if expireAfter <= 0 {
		return false
	}
	ref := se.LastSeenAt
	if ref.IsZero() {
		if ts := se.Event.GetObservedAt(); ts != nil {
			ref = ts.AsTime()
		} else if ts := se.Event.GetIngestedAt(); ts != nil {
			ref = ts.AsTime()
		}
	}
	return !ref.IsZero() && now.Sub(ref) > expireAfter
}

// recordAttempt writes source health, logging (not failing the tick) on
// store errors.
func (s *Scheduler) recordAttempt(ctx context.Context, src string, attemptErr error) {
	if err := s.store.RecordAttempt(ctx, src, attemptErr); err != nil {
		logging.Errorw(ctx, "Ingest tick: recording attempt failed", "source", src, "error", err)
	}
}
