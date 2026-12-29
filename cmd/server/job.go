package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os/signal"
	"syscall"
	"time"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/ingest"
	"github.com/sierragridteam/sierra-data/internal/jobs"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// jobPoll is how often the writer looks for a requested job.
const jobPoll = 10 * time.Second

// jobPickup is how long the command waits for a writer to take its request:
// longer than a deploy leaves the previous release as the writer.
const jobPickup = 20 * time.Minute

// jobDeps is what the jobs work with. `sierra-server job` builds the list with
// none of it, for the names only.
type jobDeps struct {
	store     *store.Store
	incidents *ingest.RoadIncidentNormalizer
	roads     ingest.StoredIncidentEnhancer
	weather   ingest.NWSEnhancer
	model     string
}

// gridJobs is every job there is. Add new ones here (package jobs says how).
func gridJobs(d jobDeps) []jobs.Job {
	return []jobs.Job{
		(&ingest.EnhanceMissing{Store: d.store, Incidents: d.incidents, Roads: d.roads, Weather: d.weather, Model: d.model}).Job(),
	}
}

// runJobCommand is `sierra-server job [flags] NAME`: it asks the writer to run
// the job and prints its progress until it ends; with no name it lists the
// jobs. The exit code is 0 when nothing failed, 1 when the job or an item did
// or no writer took the request, 2 for a bad command. Stopping it does not stop
// the job.
func runJobCommand(args []string, out io.Writer) int {
	list := gridJobs(jobDeps{})
	fs := flag.NewFlagSet("job", flag.ContinueOnError)
	fs.SetOutput(out)
	limit := fs.Int("limit", 0, "the most items to do (0: all)")
	since := fs.String("since", "", "leave out anything older than this date (YYYY-MM-DD, UTC) or RFC 3339 time")
	wait := fs.Bool("wait", true, "wait for the job to finish")
	fs.Usage = func() {
		fmt.Fprintln(out, "usage: sierra-server job [flags] NAME\n\njobs:")
		for _, j := range list {
			fmt.Fprintf(out, "  %-18s %s\n", j.Name, j.Summary)
		}
		fmt.Fprintln(out, "\nflags:")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if len(args) == 0 {
		fs.Usage()
		return 0
	}
	job, ok := jobs.Find(list, fs.Arg(0))
	if !ok || fs.NArg() != 1 || *limit < 0 {
		fs.Usage()
		return 2
	}
	params := jobs.Params{Limit: *limit}
	if *since != "" {
		t, err := time.Parse(time.DateOnly, *since)
		if err != nil {
			t, err = time.Parse(time.RFC3339, *since)
		}
		if err != nil {
			fmt.Fprintf(out, "-since %q is neither a date nor an RFC 3339 time\n", *since)
			return 2
		}
		params.Since = t
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	st, err := store.OpenReader(config.LoadConfig().Grid.Database.URL,
		store.WithMaxConns(2), store.WithMinConns(0), store.WithLockContext(ctx))
	if err != nil {
		fmt.Fprintln(out, "opening the store:", err)
		return 1
	}
	defer st.Close()
	return requestJob(ctx, st, job.Name, params, *wait, 5*time.Second, out)
}

func requestJob(ctx context.Context, st *store.Store, name string, params jobs.Params, wait bool, poll time.Duration, out io.Writer) int {
	raw, err := json.Marshal(params)
	if err != nil {
		fmt.Fprintln(out, err)
		return 1
	}
	j, created, err := st.EnqueueJob(ctx, name, string(raw))
	if err != nil {
		fmt.Fprintln(out, "requesting the job:", err)
		return 1
	}
	if created {
		fmt.Fprintf(out, "%s: requested, id %d, params %s\n", name, j.ID, j.Params)
	} else {
		fmt.Fprintf(out, "%s: already %s, id %d, with params %s; yours were not used\n", name, j.Status, j.ID, j.Params)
	}
	if !wait {
		return 0
	}
	last, asked := "", time.Now()
	for {
		line := fmt.Sprintf("%s: %s, %d done, %d skipped, %d failed", name, j.Status, j.Done, j.Skipped, j.Failed)
		if line != last {
			fmt.Fprintln(out, line)
			last = line
		}
		if j.Finished() {
			if j.Error != "" {
				fmt.Fprintln(out, "error:", j.Error)
			}
			if j.Status == store.JobFailed || j.Failed > 0 {
				return 1
			}
			return 0
		}
		if j.Status == store.JobQueued && time.Since(asked) > jobPickup {
			fmt.Fprintf(out, "%s: no writer has taken the request; it stays queued for one that runs jobs\n", name)
			return 1
		}
		select {
		case <-ctx.Done():
			fmt.Fprintf(out, "%s: no longer watching; the job goes on\n", name)
			return 1
		case <-time.After(poll):
		}
		if next, err := st.GetJob(ctx, j.ID); err == nil {
			j = next
		} else if ctx.Err() == nil {
			fmt.Fprintln(out, "reading the job:", err)
		}
	}
}
