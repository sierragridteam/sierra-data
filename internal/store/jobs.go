package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Job statuses (jobs.status).
const (
	JobQueued    = "queued"
	JobRunning   = "running"
	JobSucceeded = "succeeded"
	JobFailed    = "failed"
)

// Job is one request to run a named job (internal/jobs).
type Job struct {
	ID     int64
	Name   string
	Params string // JSON
	Status string
	// Done, Skipped and Failed count the job's items over every attempt.
	Done, Skipped, Failed int64
	Error                 string // why it failed
}

// Finished reports whether the job will not run any further.
func (j Job) Finished() bool { return j.Status == JobSucceeded || j.Status == JobFailed }

const jobColumns = `id, name, params, status, done, skipped, failed, error`

func scanJob(row *sql.Row) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Name, &j.Params, &j.Status, &j.Done, &j.Skipped, &j.Failed, &j.Error)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("store: read job: %w", err)
	}
	return j, nil
}

// EnqueueJob asks the writer to run a job. When the job already has an
// unfinished request it returns that one, with created false and its own
// params. It is the one write a process may make WITHOUT the writer lease: a
// request changes no hazard data, and whoever asks is never the writer.
func (s *Store) EnqueueJob(ctx context.Context, name, params string) (j Job, created bool, err error) {
	// The loop covers a request that finishes between the two statements.
	for range 3 {
		j, err = scanJob(s.db.QueryRowContext(ctx, `
			INSERT INTO jobs (name, params, requested_at) VALUES ($1, $2, $3)
			ON CONFLICT (name) WHERE status IN ('queued', 'running') DO NOTHING
			RETURNING `+jobColumns, name, params, time.Now().Unix()))
		if !errors.Is(err, ErrNotFound) {
			return j, err == nil, err
		}
		j, err = scanJob(s.db.QueryRowContext(ctx, `SELECT `+jobColumns+`
			FROM jobs WHERE name = $1 AND status IN ('queued', 'running')`, name))
		if !errors.Is(err, ErrNotFound) {
			return j, false, err
		}
	}
	return Job{}, false, err
}

// GetJob returns one job request, or ErrNotFound.
func (s *Store) GetJob(ctx context.Context, id int64) (Job, error) {
	return scanJob(s.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
}

// NextJob returns the oldest unfinished request, or ErrNotFound. One already
// running was left by a writer that stopped: only the writer runs jobs, one at
// a time, so whoever asks is its successor.
func (s *Store) NextJob(ctx context.Context) (Job, error) {
	return scanJob(s.db.QueryRowContext(ctx, `SELECT `+jobColumns+`
		FROM jobs WHERE status IN ('queued', 'running') ORDER BY id LIMIT 1`))
}

// SaveJob records j's status, counts and error, as the writer.
func (s *Store) SaveJob(ctx context.Context, j Job) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE jobs SET status = $2, done = $3, skipped = $4, failed = $5, error = $6,
			  started_at = COALESCE(started_at, $7::bigint),
			  finished_at = CASE WHEN $8::boolean THEN $7::bigint END
			WHERE id = $1`,
			j.ID, j.Status, j.Done, j.Skipped, j.Failed, j.Error, time.Now().Unix(), j.Finished())
		if err != nil {
			return fmt.Errorf("store: save job %d: %w", j.ID, err)
		}
		return nil
	})
}
