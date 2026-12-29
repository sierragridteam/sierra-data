// Package jobs runs named, one-off maintenance work against the Grid's store:
// a backfill, a repair, anything too slow or too rare for a migration.
//
// To run one, start the server's image with `job NAME` (cmd/server/job.go). That
// process only records the request and reports progress. The process holding
// the writer lease does the work, because it alone may write, one job at a time.
//
// To add one, write a Job and add it to the list in cmd/server/job.go. Its Run
// must be IDEMPOTENT: it looks for what still needs doing and does that, so it
// is safe to run again, and to start over after a deploy stops it half way.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-data/internal/store"
)

// Params are what a request may set. They are stored as JSON, so add fields
// but do not rename them.
type Params struct {
	// Limit is the most items to do; 0 is all of them.
	Limit int `json:"limit,omitempty"`
	// Since leaves out anything older; zero is the job's own default.
	Since time.Time `json:"since,omitzero"`
}

// Outcome is what became of one item.
type Outcome int

const (
	Done    Outcome = iota // the item was changed
	Skipped                // it needed nothing after all
	Failed                 // it could not be done; a later run tries it again
)

// Job is a named piece of work.
type Job struct {
	Name    string
	Summary string // one line, for the list of jobs
	// Run does the work, calling report once per item. It returns nil when
	// nothing is left to do, though items may have failed, and must return
	// promptly once ctx ends. report's error ends the run: return it.
	Run func(ctx context.Context, p Params, report func(Outcome) error) error
}

// Find returns the named job.
func Find(list []Job, name string) (Job, bool) {
	i := slices.IndexFunc(list, func(j Job) bool { return j.Name == name })
	if i < 0 {
		return Job{}, false
	}
	return list[i], true
}

// errLimit ends a run that has done as many items as it was asked to.
var errLimit = errors.New("jobs: limit reached")

// Store is what the runner needs of the grid store.
type Store interface {
	NextJob(ctx context.Context) (store.Job, error)
	SaveJob(ctx context.Context, j store.Job) error
}

// Runner runs requested jobs for as long as this process is the writer.
type Runner struct {
	Store Store
	Jobs  []Job
	Poll  time.Duration // how often to look for a request
}

// Run looks for requests until ctx ends. A job that ctx stops stays "running",
// and the next writer starts it over.
func (r *Runner) Run(ctx context.Context) {
	ticker := time.NewTicker(r.Poll)
	defer ticker.Stop()
	for {
		req, err := r.Store.NextJob(ctx)
		switch {
		case err == nil:
			err = r.runOne(ctx, req)
		case errors.Is(err, store.ErrNotFound):
			err = nil
		}
		if err != nil && ctx.Err() == nil {
			logging.Errorw(ctx, "Jobs: runner error; trying again", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// runOne runs one request and records how it ended. Its error is the store's;
// the job's own failure is recorded, not returned.
func (r *Runner) runOne(ctx context.Context, req store.Job) error {
	req.Status = store.JobRunning
	if err := r.Store.SaveJob(ctx, req); err != nil {
		return err
	}
	logging.Infow(ctx, "Jobs: started", "job", req.Name, "id", req.ID, "params", req.Params)

	err := r.call(ctx, &req)
	if ctx.Err() != nil {
		return ctx.Err() // stopped, not failed: still "running"
	}
	req.Status = store.JobSucceeded
	if err != nil {
		req.Status, req.Error = store.JobFailed, err.Error()
	}
	logging.Infow(ctx, "Jobs: finished", "job", req.Name, "id", req.ID, "status", req.Status,
		"done", req.Done, "skipped", req.Skipped, "failed", req.Failed, "error", req.Error)
	return r.Store.SaveJob(ctx, req)
}

func (r *Runner) call(ctx context.Context, req *store.Job) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	job, ok := Find(r.Jobs, req.Name)
	if !ok {
		return fmt.Errorf("this release has no job %q", req.Name)
	}
	var p Params
	if err := json.Unmarshal([]byte(req.Params), &p); err != nil {
		return fmt.Errorf("reading params: %w", err)
	}
	// The limit is for the request, not for each attempt at it.
	reached := func() bool { return p.Limit > 0 && req.Done+req.Failed >= int64(p.Limit) }
	if reached() {
		return nil
	}
	err = job.Run(ctx, p, func(o Outcome) error {
		switch o {
		case Done:
			req.Done++
		case Skipped:
			req.Skipped++
		case Failed:
			req.Failed++
		}
		if err := r.Store.SaveJob(ctx, *req); err != nil {
			return err
		}
		if reached() {
			return errLimit
		}
		return ctx.Err()
	})
	if errors.Is(err, errLimit) {
		return nil
	}
	return err
}
