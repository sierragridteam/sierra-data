package ingest

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/pushingest"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// The mesh maintenance tick folds the raw heard-packet rows into the hourly
// record, counts a record that arrives late on a later tick, and prunes raw
// rows past the retention without touching the hourly rows.
func TestMeshMaintenanceRollsUpAndPrunesHeardPackets(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const rx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: MeshMaintenance{
		Interval: time.Hour, ObservationRetention: time.Hour, RollupRetention: time.Hour,
		TelemetryRetention: time.Hour, HeardRetention: 24 * time.Hour}})
	s.now = func() time.Time { return now }

	win := func(seq int64, from time.Time, received time.Time, hash string) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: seq, From: from, To: from.Add(10 * time.Minute),
			ReceivedAt: received, Packets: []store.MeshHeardPacket{{Idx: 0, HeardAt: from.Add(time.Minute),
				Hash: hash, Route: 1, Kind: 5, SNR: 5, RSSI: -90}}}
	}
	hours := func() []store.MeshHeardHour {
		rows, _, err := st.MeshHeardHourly(ctx, rx, h.Add(-48*time.Hour), h.Add(48*time.Hour))
		require.NoError(t, err)
		return rows
	}

	_, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(1, h, now.Add(-time.Minute), "1111111111111111")})
	require.NoError(t, err)
	s.safeMeshMaintenance(ctx)
	rows := hours()
	require.Len(t, rows, 1)
	assert.Equal(t, 1, rows[0].Messages)
	assert.Equal(t, 600, rows[0].ListeningSeconds)

	// A record for the same hour arrives after the first tick.
	now = now.Add(time.Hour)
	_, _, err = st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(2, h.Add(20*time.Minute), now.Add(-time.Minute), "2222222222222222")})
	require.NoError(t, err)
	s.safeMeshMaintenance(ctx)
	rows = hours()
	require.Len(t, rows, 1)
	assert.Equal(t, 2, rows[0].Messages)
	assert.Equal(t, 1200, rows[0].ListeningSeconds)

	// Past the retention the raw rows go and the hour stays as it was.
	now = h.Add(26 * time.Hour)
	s.safeMeshMaintenance(ctx)
	assert.Equal(t, rows[0].Messages, hours()[0].Messages)
	nw, np, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(1, h, now, "1111111111111111")})
	require.NoError(t, err)
	assert.EqualValues(t, 1, nw, "the raw window was pruned, so this insert is new")
	assert.EqualValues(t, 1, np)
	// ...and a record that arrives this late is not counted: its hour's
	// other rows are gone, and recomputing would shrink it.
	now = now.Add(time.Hour)
	s.safeMeshMaintenance(ctx)
	rows = hours()
	require.Len(t, rows, 1)
	assert.Equal(t, 2, rows[0].Messages)
}

// A radio whose host asked for its record to be removed
// (grid.meshcore.heardForget): the tick removes what is held about it and
// stops counting, for the others, what only it heard. Nothing else purges:
// a RETIRED radio is not in this list and keeps its hourly history (see
// cmd/server's TestHeardForgetIsNotRetired).
func TestMeshMaintenanceForgetsARadiosHeardPackets(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const keep = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	const gone = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	win := func(rx, hash string) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: 1, From: h, To: h.Add(10 * time.Minute),
			ReceivedAt: now.Add(-time.Minute), Packets: []store.MeshHeardPacket{{Idx: 0, HeardAt: h.Add(time.Minute),
				Hash: hash, Route: 1, Kind: 5, SNR: 5, RSSI: -90}}}
	}
	_, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(keep, "1111111111111111"), win(gone, "2222222222222222")})
	require.NoError(t, err)
	maint := MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour, RollupRetention: time.Hour,
		TelemetryRetention: time.Hour, HeardRetention: 24 * time.Hour}
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: maint})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx)
	rows, _, err := st.MeshHeardHourly(ctx, "", h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, 2, rows[0].NetworkMessages)

	// The next term's config lists the radio in heardForget.
	maint.HeardForget = []string{gone}
	s = NewScheduler(st, SchedulerConfig{MeshMaintenance: maint})
	now = now.Add(time.Hour)
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx)
	rows, _, err = st.MeshHeardHourly(ctx, "", h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, keep, rows[0].Receiver)
	assert.Equal(t, 1, rows[0].NetworkMessages)
	nw, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(gone, "2222222222222222")})
	require.NoError(t, err)
	assert.EqualValues(t, 1, nw, "its raw rows were removed too")
}

// One tick with the clock far ahead cannot carry the rollup's floor past
// the data: the prune caps it an hour past the newest row, so what is heard
// after that is counted. And while a floor IS ahead of the clock, the tick
// says so.
func TestMeshMaintenanceSurvivesATickWithTheClockAhead(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const rx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	win := func(seq int64, at time.Time) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: seq, From: at, To: at.Add(10 * time.Minute),
			ReceivedAt: at.Add(11 * time.Minute), Packets: []store.MeshHeardPacket{{Idx: 0, HeardAt: at.Add(time.Minute),
				Hash: "1111111111111111", Route: 1, Kind: 5, SNR: 5, RSSI: -90}}}
	}
	_, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(1, h)})
	require.NoError(t, err)
	now := h.Add(40 * 24 * time.Hour) // one tick reads a wrong clock
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour,
		RollupRetention: time.Hour, TelemetryRetention: time.Hour, HeardRetention: 7 * 24 * time.Hour}})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx)
	floor, err := st.MeshHeardFloor(ctx)
	require.NoError(t, err)
	assert.Equal(t, h.Add(time.Hour), floor, "an hour past the newest row's hour, not 33 days ahead")

	// The clock is right again. The floor is still ahead of it for the
	// rest of this hour, and the tick knows.
	now = h.Add(30 * time.Minute)
	got, ahead := s.heardFloorAhead(ctx, now)
	assert.True(t, ahead)
	assert.Equal(t, floor, got)
	// Three days of listening are counted from the next hour on.
	for d := 0; d < 3; d++ {
		at := h.Add(time.Duration(d)*24*time.Hour + time.Hour)
		_, _, err = st.InsertMeshHeard(ctx, []store.MeshHeardWindow{win(int64(d+2), at)})
		require.NoError(t, err)
		now = at.Add(30 * time.Minute)
		s.safeMeshMaintenance(ctx)
	}
	_, ahead = s.heardFloorAhead(ctx, now)
	assert.False(t, ahead)
	rows, _, err := st.MeshHeardHourly(ctx, rx, h.Add(time.Hour), h.Add(10*24*time.Hour))
	require.NoError(t, err)
	assert.Len(t, rows, 3)
}

// The mesh.heard stream's health shows only in the maintenance tick's log:
// what was accepted since the last tick, and a warning once the stream has
// been failing with nothing accepted for a quarter of an hour.
func TestMeshMaintenanceReportsTheHeardStream(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var health []pushingest.StreamHealth
	s := NewScheduler(nil, SchedulerConfig{MeshMaintenance: MeshMaintenance{
		HeardHealth: func() []pushingest.StreamHealth { return health }}})
	field := func(l heardStreamLine, key string) any {
		for i := 0; i+1 < len(l.fields); i += 2 {
			if l.fields[i] == key {
				return l.fields[i+1]
			}
		}
		return nil
	}

	assert.Empty(t, s.heardStreamLines(t0), "nobody has posted")

	health = []pushingest.StreamHealth{{ReporterID: "relay", LastAttemptAt: t0, LastAcceptedAt: t0, Reports: 300, Messages: 900, Records: 4000, Skipped: 2}}
	lines := s.heardStreamLines(t0.Add(time.Minute))
	require.Len(t, lines, 1)
	assert.False(t, lines[0].warn)
	assert.EqualValues(t, 300, field(lines[0], "reports"))
	assert.EqualValues(t, 4000, field(lines[0], "records"))
	assert.Empty(t, s.heardStreamLines(t0.Add(2*time.Minute)), "nothing new since the last tick")

	health[0].Reports, health[0].Messages, health[0].Records, health[0].Skipped = 310, 950, 4100, 5
	lines = s.heardStreamLines(t0.Add(time.Hour))
	require.Len(t, lines, 1)
	assert.EqualValues(t, 10, field(lines[0], "reports"), "since the last tick, not since the term began")
	assert.EqualValues(t, 50, field(lines[0], "messages"))
	assert.EqualValues(t, 3, field(lines[0], "skippedMessages"))

	// Failing, but something was accepted ten minutes ago: not yet.
	failing := t0.Add(time.Hour + 5*time.Minute)
	health[0].LastError, health[0].LastErrorAt, health[0].FailingSince, health[0].Failures = "staging heard packets: boom", failing.Add(9*time.Minute), failing, 40
	health[0].LastAcceptedAt = failing.Add(-time.Minute)
	assert.Empty(t, s.heardStreamLines(failing.Add(9*time.Minute)))
	lines = s.heardStreamLines(failing.Add(14 * time.Minute))
	require.Len(t, lines, 1)
	assert.True(t, lines[0].warn)
	assert.Equal(t, "staging heard packets: boom", field(lines[0], "reason"))
	assert.EqualValues(t, 40, field(lines[0], "failures"))
	assert.Equal(t, failing.Format(time.RFC3339), field(lines[0], "failingSince"))

	// Reports arrive, are answered 202, and every message in them was
	// skipped: the relay sees success, so this is a warning.
	s.heardSeen = nil
	health = []pushingest.StreamHealth{{ReporterID: "relay", LastAttemptAt: t0, LastAcceptedAt: t0, Reports: 5, Messages: 40, Skipped: 1}}
	require.Len(t, s.heardStreamLines(t0), 1)
	health[0].Reports, health[0].Skipped, health[0].LastAcceptedAt = 365, 3000, t0.Add(time.Hour)
	lines = s.heardStreamLines(t0.Add(time.Hour))
	require.Len(t, lines, 1)
	assert.True(t, lines[0].warn, "nothing was kept")
	assert.Contains(t, lines[0].msg, "EVERY message was skipped")
	assert.EqualValues(t, 360, field(lines[0], "reports"))
	assert.EqualValues(t, 2999, field(lines[0], "skippedMessages"))
	health[0].Reports, health[0].Messages, health[0].Skipped = 366, 41, 3010
	lines = s.heardStreamLines(t0.Add(2 * time.Hour))
	require.Len(t, lines, 1)
	assert.False(t, lines[0].warn, "one message kept among the skipped is the ordinary line")

	// The stream goes quiet, with no failure: it accepted reports earlier
	// in this term and nothing for an hour.
	last := t0.Add(2 * time.Hour)
	health[0].LastAcceptedAt, health[0].LastAttemptAt = last, last
	assert.Empty(t, s.heardStreamLines(last.Add(59*time.Minute)))
	lines = s.heardStreamLines(last.Add(time.Hour))
	require.Len(t, lines, 1)
	assert.True(t, lines[0].warn)
	assert.Contains(t, lines[0].msg, "none lately")
	assert.Equal(t, last.Format(time.RFC3339), field(lines[0], "lastAccepted"))
	// Said once: a relay stopped on purpose stays stopped.
	assert.Empty(t, s.heardStreamLines(last.Add(2*time.Hour)))
	assert.Empty(t, s.heardStreamLines(last.Add(30*time.Hour)))
	// It reports again, then goes quiet again: said again.
	again := last.Add(31 * time.Hour)
	health[0].Reports++
	health[0].Messages++
	health[0].LastAcceptedAt = again
	require.Len(t, s.heardStreamLines(again), 1)
	lines = s.heardStreamLines(again.Add(time.Hour))
	require.Len(t, lines, 1)
	assert.Contains(t, lines[0].msg, "none lately")
	assert.Empty(t, s.heardStreamLines(again.Add(2*time.Hour)))

	// Every message was from a radio the server is configured not to take
	// (retired, or in heardForget): the Grid doing what it was told, not a
	// warning.
	s.heardSeen = nil
	health = []pushingest.StreamHealth{{ReporterID: "relay", LastAcceptedAt: t0, Reports: 5, Messages: 40}}
	require.Len(t, s.heardStreamLines(t0), 1)
	health[0].Reports, health[0].NotTaken, health[0].LastAcceptedAt = 365, 3000, t0.Add(time.Hour)
	lines = s.heardStreamLines(t0.Add(time.Hour))
	require.Len(t, lines, 1)
	assert.False(t, lines[0].warn)
	assert.EqualValues(t, 3000, field(lines[0], "notTakenMessages"))

	// A term that has accepted nothing counts from the first failure.
	health = []pushingest.StreamHealth{{ReporterID: "relay", LastError: "unsupported schema_version 2", LastErrorAt: failing, FailingSince: failing, Failures: 1}}
	s.heardSeen = nil
	assert.Empty(t, s.heardStreamLines(failing.Add(14*time.Minute)))
	lines = s.heardStreamLines(failing.Add(15 * time.Minute))
	require.Len(t, lines, 1)
	assert.True(t, lines[0].warn)
	assert.Equal(t, "never (this term)", field(lines[0], "lastAccepted"))
}

// A tick with the clock ahead deletes the raw rows (its cutoff is past
// them all), but not before counting them: rows that arrived since the last
// tick are rolled up first. The rollup's floor is the stored one, not the
// tick's own cutoff, which was past every row and counted nothing.
func TestMeshMaintenanceCountsWhatAWrongClockTickDeletes(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const rx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(5 * time.Minute)
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour,
		RollupRetention: time.Hour, TelemetryRetention: time.Hour, HeardRetention: 7 * 24 * time.Hour}})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx) // an ordinary tick, nothing held yet
	_, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: h.Add(10 * time.Minute),
		To: h.Add(20 * time.Minute), ReceivedAt: h.Add(21 * time.Minute), Packets: []store.MeshHeardPacket{{Idx: 0,
			HeardAt: h.Add(15 * time.Minute), Hash: "1111111111111111", Route: 1, Kind: 5, SNR: 5, RSSI: -90}}}})
	require.NoError(t, err)

	now = now.Add(40 * 24 * time.Hour) // this tick reads a wrong clock
	s.safeMeshMaintenance(ctx)
	nw, np, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: h.Add(10 * time.Minute),
		To: h.Add(20 * time.Minute), ReceivedAt: h.Add(21 * time.Minute), Packets: []store.MeshHeardPacket{{Idx: 0,
			HeardAt: h.Add(15 * time.Minute), Hash: "1111111111111111", Route: 1, Kind: 5, SNR: 5, RSSI: -90}}}})
	require.NoError(t, err)
	require.EqualValues(t, 2, nw+np, "the tick deleted the raw rows (the case)")
	rows, _, err := st.MeshHeardHourly(ctx, rx, h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 1, "and counted them first")
	assert.Equal(t, 1, rows[0].Packets)
	assert.Equal(t, 600, rows[0].ListeningSeconds)
}

// The maintenance tick matches radio checks with the raw record before it
// prunes it, so the results are there after the raw rows are gone.
func TestMeshMaintenanceComputesCheckResultsBeforeThePrune(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const tx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	const rx = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	sent := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	_, err := st.InsertMeshChecks(ctx, []store.MeshCheck{{ID: "7f3a9c21", Sender: tx, SentAt: sent, Hash: "d8a02454762c254b", Channel: "#sierra-test", ReceivedAt: sent}})
	require.NoError(t, err)
	_, _, err = st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: sent.Add(-time.Hour), To: sent.Add(10 * time.Minute),
		ReceivedAt: sent.Add(11 * time.Minute), Packets: []store.MeshHeardPacket{{Idx: 0, HeardAt: sent.Add(time.Second),
			Hash: "d8a02454762c254b", Route: 1, Kind: 5, Hops: 1, SNR: 5, RSSI: -90}}}})
	require.NoError(t, err)
	// One tick, eight days on: it is the first to see the check, and its
	// prune takes the raw rows.
	now := sent.Add(8 * 24 * time.Hour)
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour,
		RollupRetention: time.Hour, TelemetryRetention: time.Hour, HeardRetention: 7 * 24 * time.Hour}})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx)
	nw, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: sent, To: sent.Add(time.Minute), ReceivedAt: now}})
	require.NoError(t, err)
	require.EqualValues(t, 1, nw, "the raw window was pruned")
	res, err := st.MeshCheckResultsBetween(ctx, sent.Add(-time.Hour), sent.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, store.MeshCheckHeard, res[0].Outcome)
}

// A radio whose checks nobody records is named by the maintenance tick.
func TestMeshMaintenanceNamesASenderNobodyHears(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const tx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	const rx = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	start := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	now := start.Add(24 * time.Hour)
	var checks []store.MeshCheck
	for i := 0; i < store.MeshCheckSenderMinChecks; i++ {
		checks = append(checks, store.MeshCheck{ID: fmt.Sprintf("ee%06x", i), Sender: tx, SentAt: start.Add(time.Duration(i+1) * time.Hour),
			Hash: fmt.Sprintf("ee%014x", i), Channel: "#sierra-test", ReceivedAt: now})
	}
	_, err := st.InsertMeshChecks(ctx, checks)
	require.NoError(t, err)
	_, _, err = st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: start, To: now, ReceivedAt: now}})
	require.NoError(t, err)
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour,
		RollupRetention: time.Hour, TelemetryRetention: time.Hour, HeardRetention: 7 * 24 * time.Hour}})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx)
	assert.Equal(t, []string{tx}, s.logUnverifiedCheckSenders(ctx, now))

	// The receiver's record of one of them arrives: verified.
	_, _, err = st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "other", Seq: 1, From: checks[2].SentAt, To: checks[2].SentAt.Add(time.Minute),
		ReceivedAt: now, Packets: []store.MeshHeardPacket{{Idx: 0, HeardAt: checks[2].SentAt.Add(time.Second), Hash: checks[2].Hash, Route: 1, Kind: 5, Hops: 1, SNR: 5, RSSI: -90}}}})
	require.NoError(t, err)
	s.safeMeshMaintenance(ctx)
	assert.Empty(t, s.logUnverifiedCheckSenders(ctx, now))
}

// A public channel taken off grid.meshcore.messageChannels, and a message
// named in messageForget, are deleted by the next tick; the packets'
// records stay. With every channel still listed the tick removes nothing.
func TestMeshMaintenancePurgesMessagesThatAreNotKept(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	const rx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	say := func(idx int, hash, channel, sender string) store.MeshHeardPacket {
		at := h.Add(time.Duration(idx+1) * time.Minute)
		return store.MeshHeardPacket{Idx: idx, HeardAt: at, Hash: hash, Route: 1, Kind: 5, SNR: 5, RSSI: -90,
			Message: &store.MeshHeardMessage{Channel: channel, Sender: sender, Text: "text", SentAt: at}}
	}
	_, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: h, To: h.Add(10 * time.Minute),
		ReceivedAt: now.Add(-time.Minute), Packets: []store.MeshHeardPacket{
			say(0, "e100000000000000", "#fire", "Ridge 2"),
			say(1, "e200000000000000", "#sierras", "Ridge 2"),
			say(2, "e300000000000000", "#fire", "Takedown Tom"),
			say(3, "e400000000000000", "#fire", "Ridge 2")}}})
	require.NoError(t, err)
	hashes := []string{"e100000000000000", "e200000000000000", "e300000000000000", "e400000000000000"}
	held := func() int {
		msgs, _, err := st.MeshPacketFacts(ctx, hashes, []string{"#fire", "#sierras"})
		require.NoError(t, err)
		return len(msgs)
	}
	tick := func(maint MeshMaintenance) {
		maint.Interval, maint.ObservationRetention, maint.RollupRetention = time.Hour, time.Hour, time.Hour
		maint.TelemetryRetention, maint.HeardRetention = time.Hour, 24*time.Hour
		s := NewScheduler(st, SchedulerConfig{MeshMaintenance: maint})
		now = now.Add(time.Hour)
		s.now = func() time.Time { return now }
		s.safeMeshMaintenance(ctx)
	}
	tick(MeshMaintenance{MessageChannels: []string{"#fire", "#sierras"}})
	assert.Equal(t, 4, held())
	tick(MeshMaintenance{MessageChannels: []string{"#fire"}, MessageForgetSenders: []string{"Takedown Tom"},
		MessageForgetHashes: []string{"e400000000000000"}})
	msgs, _, err := st.MeshPacketFacts(ctx, hashes, []string{"#fire", "#sierras"})
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs, "e100000000000000")
	// The records of the four packets are all still there.
	page, err := st.MeshPackets(ctx, store.MeshPacketQuery{From: h, To: h.Add(time.Hour), Receivers: []string{rx}, Limit: 10})
	require.NoError(t, err)
	assert.Len(t, page.Packets, 4)
	// No channel listed at all: no message is kept.
	tick(MeshMaintenance{})
	assert.Zero(t, held())
}
