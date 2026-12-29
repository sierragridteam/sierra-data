package jobs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dpup/prefab/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/store"
)

type memStore struct {
	job store.Job
}

func (m *memStore) NextJob(context.Context) (store.Job, error) {
	if m.job.ID == 0 || m.job.Finished() {
		return store.Job{}, store.ErrNotFound
	}
	return m.job, nil
}

func (m *memStore) SaveJob(_ context.Context, j store.Job) error {
	m.job = j
	return nil
}

// items is a job over n items, all done, that counts the ones it handled.
func items(n int, handled *int) Job {
	return Job{Name: "j", Run: func(_ context.Context, _ Params, report func(Outcome) error) error {
		for range n {
			*handled++
			if err := report(Done); err != nil {
				return err
			}
		}
		return nil
	}}
}

func TestRunnerRecordsHowAJobEnds(t *testing.T) {
	var handled int
	mixed := Job{Name: "j", Run: func(_ context.Context, _ Params, report func(Outcome) error) error {
		return errors.Join(report(Done), report(Skipped), report(Failed))
	}}
	for name, c := range map[string]struct {
		job  Job
		req  store.Job
		want store.Job
	}{
		"all":            {items(3, &handled), store.Job{Params: "{}"}, store.Job{Status: store.JobSucceeded, Done: 3}},
		"limit":          {items(9, &handled), store.Job{Params: `{"limit":2}`}, store.Job{Status: store.JobSucceeded, Done: 2}},
		"limit, resumed": {items(9, &handled), store.Job{Params: `{"limit":4}`, Status: store.JobRunning, Done: 2, Failed: 1}, store.Job{Status: store.JobSucceeded, Done: 3, Failed: 1}},
		"mixed":          {mixed, store.Job{Params: "{}"}, store.Job{Status: store.JobSucceeded, Done: 1, Skipped: 1, Failed: 1}},
		"error":          {Job{Name: "j", Run: func(context.Context, Params, func(Outcome) error) error { return errors.New("no") }}, store.Job{Params: "{}"}, store.Job{Status: store.JobFailed, Error: "no"}},
		"panic":          {Job{Name: "j", Run: func(context.Context, Params, func(Outcome) error) error { panic("oh") }}, store.Job{Params: "{}"}, store.Job{Status: store.JobFailed, Error: "panic: oh"}},
		"unknown":        {Job{Name: "other"}, store.Job{Params: "{}"}, store.Job{Status: store.JobFailed, Error: `this release has no job "j"`}},
	} {
		t.Run(name, func(t *testing.T) {
			c.req.ID, c.req.Name = 1, "j"
			m := &memStore{job: c.req}
			r := &Runner{Store: m, Jobs: []Job{c.job}}
			require.NoError(t, r.runOne(logging.EnsureLogger(context.Background()), c.req))
			c.want.ID, c.want.Name, c.want.Params = 1, "j", c.req.Params
			assert.Equal(t, c.want, m.job)
		})
	}
}

// A stopped writer leaves its job running; the next one starts it over.
func TestAStoppedJobIsResumed(t *testing.T) {
	m := &memStore{job: store.Job{ID: 1, Name: "j", Params: "{}", Status: store.JobQueued}}
	ctx, cancel := context.WithCancel(logging.EnsureLogger(context.Background()))
	(&Runner{Store: m, Poll: time.Hour, Jobs: []Job{{Name: "j", Run: func(ctx context.Context, _ Params, report func(Outcome) error) error {
		_ = report(Done)
		cancel()
		return ctx.Err()
	}}}}).Run(ctx)
	assert.Equal(t, store.JobRunning, m.job.Status)
	assert.EqualValues(t, 1, m.job.Done)

	ctx, cancel = context.WithCancel(logging.EnsureLogger(context.Background()))
	defer cancel()
	(&Runner{Store: m, Poll: time.Hour, Jobs: []Job{{Name: "j", Run: func(_ context.Context, _ Params, report func(Outcome) error) error {
		time.AfterFunc(50*time.Millisecond, cancel)
		return report(Done)
	}}}}).Run(ctx)
	assert.Equal(t, store.JobSucceeded, m.job.Status)
	assert.EqualValues(t, 2, m.job.Done)
}
