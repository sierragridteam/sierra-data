package store

import (
	"context"
	"fmt"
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
	require.Equal(t, MeshCheckInsert{Added: 1}, n)
	// In one report: the same check again; its id on another radio's
	// packet; its packet under another id. Nothing is added or changed, and
	// each is told apart.
	n, err = s.InsertMeshChecks(ctx, []MeshCheck{
		{ID: "7f3a9c21", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec},
		{ID: "7f3a9c21", Sender: heardRxB, SentAt: sent.Add(time.Hour), Hash: "0000000000000000", Channel: "#x", ReceivedAt: rec},
		{ID: "99999999", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec},
	})
	require.NoError(t, err)
	require.Equal(t, MeshCheckInsert{Same: 1, IDConflicts: 1, Replays: 1}, n)
	held, err := s.MeshChecksBetween(ctx, sent.Add(-time.Hour), sent.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, held, 1)
	require.Equal(t, heardRxA, held[0].Sender)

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

	// The repeat the sender's own radio heard is kept as evidence, not as a result.
	held, err = s.MeshChecksBetween(ctx, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.NoError(t, err)
	assert.True(t, held[0].Echoed)
	assert.False(t, held[0].Settled, "C may still hand over a record of it")

	// Again: nothing moves.
	_, written, err = s.ComputeMeshCheckResults(ctx, rec.Add(time.Hour))
	require.NoError(t, err)
	assert.Zero(t, written)
	assert.Equal(t, got, checkResults(t, s, sent.Add(-time.Hour), sent.Add(time.Hour)))
}

// A check every receiver heard is settled once late copies no longer
// count, and skipped from then on; one below the prune floor too.
func TestMeshCheckSettles(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	sent := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	rec := sent.Add(5 * time.Minute)
	_, err := s.InsertMeshChecks(ctx, []MeshCheck{
		{ID: "dd000001", Sender: heardRxA, SentAt: sent, Hash: checkHash, Channel: "#sierra-test", ReceivedAt: rec},
		{ID: "dd000002", Sender: heardRxA, SentAt: sent.Add(time.Minute), Hash: "2222222222222222", Channel: "#sierra-test", ReceivedAt: rec},
	})
	require.NoError(t, err)
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxB, "b", 1, sent.Add(-time.Hour), sent.Add(4*time.Minute), rec, 0, heardPkt(0, sent.Add(time.Second), checkHash, 1, 5)),
		heardWin(checkRxC, "b", 1, sent.Add(-time.Hour), sent.Add(4*time.Minute), rec, 0, heardPkt(0, sent.Add(2*time.Second), checkHash, 1, 5)),
	})
	require.NoError(t, err)
	// Five minutes on: both heard the first, but a check that young is
	// never settled (the list of receivers is still filling).
	checks, written, err := s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	assert.Equal(t, 2, checks)
	assert.EqualValues(t, 4, written)
	// Past the late limit the first is settled on this run, the second
	// (missed by both) is not.
	checks, written, err = s.ComputeMeshCheckResults(ctx, sent.Add(15*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 2, checks)
	assert.Zero(t, written)
	held, err := s.MeshChecksBetween(ctx, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, held, 2)
	assert.True(t, held[0].Settled)
	assert.False(t, held[1].Settled)
	checks, _, err = s.ComputeMeshCheckResults(ctx, sent.Add(30*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 1, checks, "a settled check is not looked at again")
	// A late record of the second check still raises it.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxB, "other", 1, sent, sent.Add(3*time.Minute), rec.Add(time.Hour), 0,
		heardPkt(0, sent.Add(61*time.Second), "2222222222222222", 1, 5))})
	require.NoError(t, err)
	_, written, err = s.ComputeMeshCheckResults(ctx, sent.Add(2*time.Hour))
	require.NoError(t, err)
	assert.EqualValues(t, 1, written)
}

func manyChecks(sender string, prefix string, n int, from time.Time, every time.Duration, rec time.Time) []MeshCheck {
	out := make([]MeshCheck, n)
	for i := range out {
		out[i] = MeshCheck{ID: fmt.Sprintf("%s%06x", prefix, i), Sender: sender, SentAt: from.Add(time.Duration(i) * every),
			Hash: fmt.Sprintf("%s%014x", prefix, i), Channel: "#sierra-test", ReceivedAt: rec}
	}
	return out
}

// A sender whose checks nobody has ever recorded, its own radio included,
// over at least eight checks someone was listening through, is unverified:
// a hash worked out wrongly reads exactly like that. One record by anyone,
// or one repeat on its own radio, verifies it.
func TestMeshCheckUnverifiedSenders(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	start := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	rec := start.Add(24 * time.Hour)
	// A sends 8, B sends 8, C sends 7, D (retired key, as a fourth radio) sends 8.
	var all []MeshCheck
	all = append(all, manyChecks(heardRxA, "aa", 8, start.Add(time.Hour), time.Hour, rec)...)
	all = append(all, manyChecks(heardRxB, "bb", 8, start.Add(time.Hour+10*time.Minute), time.Hour, rec)...)
	all = append(all, manyChecks(checkRxC, "cc", 7, start.Add(time.Hour+20*time.Minute), time.Hour, rec)...)
	all = append(all, manyChecks(heardRetiredRx, "dd", 8, start.Add(time.Hour+30*time.Minute), time.Hour, rec)...)
	_, err := s.InsertMeshChecks(ctx, all)
	require.NoError(t, err)
	// Everyone listens all day. Nobody records any of A's or C's checks;
	// C records one of B's; D's own radio records a repeat of one of D's.
	_, _, err = s.InsertMeshHeard(ctx, []MeshHeardWindow{
		heardWin(heardRxA, "b", 1, start, rec, rec, 0),
		heardWin(heardRxB, "b", 1, start, rec, rec, 0),
		heardWin(checkRxC, "b", 1, start, rec, rec, 0, heardPkt(0, all[8+3].SentAt.Add(time.Second), all[8+3].Hash, 1, 5)),
		heardWin(heardRetiredRx, "b", 1, start, rec, rec, 0, heardPkt(0, all[23+2].SentAt.Add(3*time.Second), all[23+2].Hash, 1, 5)),
	})
	require.NoError(t, err)
	_, _, err = s.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	got, err := s.MeshCheckUnverifiedSenders(ctx, rec)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{heardRxA: 8}, got, "B was heard once, D heard its own repeat, C has only 7 checks")

	// With nobody listening through them, eight checks say nothing.
	s2 := newTestStore(t)
	_, err = s2.InsertMeshChecks(ctx, manyChecks(heardRxA, "aa", 8, start.Add(time.Hour), time.Hour, rec))
	require.NoError(t, err)
	_, _, err = s2.InsertMeshHeard(ctx, []MeshHeardWindow{heardWin(heardRxB, "b", 1, start.Add(-2*time.Hour), start, rec, 0)})
	require.NoError(t, err)
	_, _, err = s2.ComputeMeshCheckResults(ctx, rec)
	require.NoError(t, err)
	got, err = s2.MeshCheckUnverifiedSenders(ctx, rec)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// A week of checks from ten radios: the first run writes every result, and
// a run with nothing new writes none (the work is a few statements a tick,
// not some per check).
func TestMeshCheckComputeWritesOnlyWhatChanged(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	now := start.Add(7 * 24 * time.Hour)
	const radios, perDay = 10, 4
	radio := func(i int) string { return fmt.Sprintf("%064x", 0xabc000+i) }
	var wins []MeshHeardWindow
	var checks []MeshCheck
	for i := 0; i < radios; i++ {
		for d := 0; d < 7; d++ {
			wins = append(wins, heardWin(radio(i), "b", int64(d+1), start.Add(time.Duration(d)*24*time.Hour), start.Add(time.Duration(d+1)*24*time.Hour), now, 0))
		}
		checks = append(checks, manyChecks(radio(i), fmt.Sprintf("%02x", i), 7*perDay, start.Add(time.Duration(i)*2*time.Minute), 24*time.Hour/perDay, now)...)
	}
	_, _, err := s.InsertMeshHeard(ctx, wins)
	require.NoError(t, err)
	_, err = s.InsertMeshChecks(ctx, checks)
	require.NoError(t, err)
	n, written, err := s.ComputeMeshCheckResults(ctx, now)
	require.NoError(t, err)
	assert.Equal(t, radios*7*perDay, n)
	assert.EqualValues(t, radios*7*perDay*(radios-1), written)
	_, written, err = s.ComputeMeshCheckResults(ctx, now.Add(time.Hour))
	require.NoError(t, err)
	assert.Zero(t, written)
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
