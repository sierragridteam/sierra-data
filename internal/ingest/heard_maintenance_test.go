package ingest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

// A radio retired after its records arrived: the tick removes what is held
// about it and stops counting, for the others, what only it heard.
func TestMeshMaintenancePurgesRetiredRadiosHeardPackets(t *testing.T) {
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

	// The next term's config lists the radio as retired.
	maint.HeardRetired = []string{gone}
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
