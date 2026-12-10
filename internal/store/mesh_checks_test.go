package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	checkRxC  = "cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33cc33"
	checkHash = "d8a02454762c254b"
)

func checkResults(t *testing.T, s *Store, from, to time.Time) map[string]MeshCheckResult {
	t.Helper()
	rows, err := s.MeshCheckResultsBetween(context.Background(), from, to)
	require.NoError(t, err)
	out := map[string]MeshCheckResult{}
	for _, r := range rows {
		out[r.CheckID+">"+r.Receiver[:2]] = r
	}
	return out
}

// One check, three receivers: one heard it, one was listening and did not,
// one was not listening. The sender has no result of its own check.
func TestMeshCheckOutcomes(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	sent := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	rec := sent.Add(20 * time.Minute)
	n, err := s.InsertMeshChecks(ctx, []MeshCheck{{ID: "7f3a9c21", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec}})
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	// The same check again changes nothing, whatever it now says.
	n, err = s.InsertMeshChecks(ctx, []MeshCheck{{ID: "7f3a9c21", Sender: heardRxB, SentAt: sent.Add(time.Hour), Hash: "0000000000000000", Channel: "#x", ReceivedAt: rec}})
	require.NoError(t, err)
	require.Zero(t, n)

	pkt := heardPkt(0, sent.Add(1500*time.Millisecond), checkHash, 1, 5)
	pkt.Hops, pkt.SNR, pkt.RSSI = 2, -3.5, -101
	later := heardPkt(1, sent.Add(4*time.Second), checkHash, 1, 5) // a second copy, by another path
	later.Hops = 4
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		// The sender's own radio heard a repeat of its packet come back.
		heardWin(heardRxA, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0, heardPkt(0, sent.Add(2*time.Second), checkHash, 1, 5)),
		heardWin(heardRxB, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0, pkt, later),
		// Listening through the check, and another packet only.
		heardWin(checkRxC, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0, heardPkt(0, sent.Add(time.Second), "1111111111111111", 1, 5)),
		// Stopped a minute before the check, back five minutes after it.
		heardWin(heardRetiredRx, "b", 1, sent.Add(-time.Hour), sent.Add(-time.Minute), rec, 0),
		heardWin(heardRetiredRx, "b", 2, sent.Add(5*time.Minute), sent.Add(10*time.Minute), rec, 0),
	})
	require.NoError(t, err)

	checks, written, err := s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	assert.Equal(t, 1, checks)
	assert.EqualValues(t, 3, written)
	got := checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.Len(t, got, 3, "no result for the sender: %v", got)
	b := got["7f3a9c21>bb"]
	assert.Equal(t, MeshCheckHeard, b.Outcome)
	assert.Equal(t, 2, b.Hops, "the first copy")
	assert.Equal(t, -3.5, b.SNR)
	assert.Equal(t, -101, b.RSSI)
	assert.EqualValues(t, 1500, b.DelayMs)
	assert.Equal(t, heardRxA, b.Sender)
	assert.Equal(t, MeshCheckMissed, got["7f3a9c21>cc"].Outcome)
	assert.Equal(t, MeshCheckUnknown, got["7f3a9c21>dd"].Outcome, "not listening is unknown, never a miss")

	// Again: nothing moves.
	_, written, err = s.ComputeMeshCheckResults(ctx, rec.Add(time.Hour))
	require.NoError(t, err)
	assert.Zero(t, written)
	assert.Equal(t, got, checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour)))
}

// A receiver whose stretch ended just after the send, or that says it lost
// records then, has no miss held against it.
func TestMeshCheckMissNeedsAWholeRecord(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	sent := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	rec := sent.Add(20 * time.Minute)
	_, err := s.InsertMeshChecks(ctx, []MeshCheck{{ID: "aa000001", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec}})
	require.NoError(t, err)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxB, "b", 1, sent.Add(-time.Hour), sent.Add(30*time.Second), rec, 0), // stopped 30 s after
		heardWin(checkRxC, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 3), // lost three records
	})
	require.NoError(t, err)
	_, _, err = s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	got := checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour))
	assert.Equal(t, MeshCheckUnknown, got["aa000001>bb"].Outcome)
	assert.Equal(t, MeshCheckUnknown, got["aa000001>cc"].Outcome)

	// The rest of B's listening arrives: joined, it covers the check.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxB, "b", 2, sent.Add(30*time.Second), sent.Add(5*time.Minute), rec, 0)})
	require.NoError(t, err)
	_, _, err = s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	assert.Equal(t, MeshCheckMissed, checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour))["aa000001>bb"].Outcome)
}

// A record that arrives late turns a miss into heard while the raw rows
// exist, and the results outlive the raw rows.
func TestMeshCheckLateRecordAndPrune(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	sent := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	rec := sent.Add(20 * time.Minute)
	_, err := s.InsertMeshChecks(ctx, []MeshCheck{{ID: "bb000001", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec}})
	require.NoError(t, err)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxB, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0),
		heardWin(checkRxC, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0),
	})
	require.NoError(t, err)
	_, _, err = s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	got := checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.Equal(t, MeshCheckMissed, got["bb000001>bb"].Outcome)

	// A second bridge on B's radio hands over its record of the same time.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxB, "other", 1, sent.Add(-time.Minute), sent.Add(time.Minute), rec.Add(time.Hour), 0,
		heardPkt(0, sent.Add(800*time.Millisecond), checkHash, 1, 5))})
	require.NoError(t, err)
	_, written, err := s.ComputeMeshCheckResults(ctx, rec.Add(time.Hour))
	require.NoError(t, err)
	assert.EqualValues(t, 1, written)
	got = checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour))
	assert.Equal(t, MeshCheckHeard, got["bb000001>bb"].Outcome)
	assert.EqualValues(t, 800, got["bb000001>bb"].DelayMs)
	assert.Equal(t, MeshCheckMissed, got["bb000001>cc"].Outcome)

	// A week on the raw rows are pruned. The results stay, and computing
	// again (the check is below the floor now) turns none of them back.
	now := sent.Add(8 * 24 * time.Hour)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxB, "b", 9, now.Add(-time.Hour), now, now, 0)})
	require.NoError(t, err)
	packets, windows, _, err := s.PruneMeshHeard(ctx, now.Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 1, packets)
	require.EqualValues(t, 3, windows)
	checks, written, err := s.ComputeMeshCheckResults(ctx, now)
	require.NoError(t, err)
	assert.Zero(t, checks, "a check below the prune floor is not computed again")
	assert.Zero(t, written)
	assert.Equal(t, got, checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour)))
}

// A forgotten radio's checks and results go with the rest of its record.
func TestMeshCheckPurge(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	sent := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	rec := sent.Add(20 * time.Minute)
	_, err := s.InsertMeshChecks(ctx, []MeshCheck{
		{ID: "cc000001", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec},
		{ID: "cc000002", Sender: heardRxB, SentAt: sent.Add(time.Minute), Hash: "1111111111111111", Channel: "#sierra-test", ReceivedAt: rec},
	})
	require.NoError(t, err)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0),
		heardWin(heardRxB, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0),
		heardWin(checkRxC, "b", 1, sent.Add(-time.Hour), sent.Add(10*time.Minute), rec, 0),
	})
	require.NoError(t, err)
	_, _, err = s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	require.Len(t, checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour)), 4)

	_, _, err = s.PurgeMeshHeardReceivers(ctx, []string{heardRxA}, rec)
	require.NoError(t, err)
	got := checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.Len(t, got, 1, "only B's check as C received it: %v", got)
	assert.Contains(t, got, "cc000002>cc")
	left, err := s.MeshChecksBetween(ctx, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, left, 1)
	assert.Equal(t, heardRxB, left[0].Sender)
}
