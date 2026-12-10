package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMeshPushedReadings(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	r := func(pk, rep string, at time.Time, v, c *float64) MeshPushedReading {
		return MeshPushedReading{PubKey: pk, Reporter: rep, At: at, ReceivedAt: at.Add(time.Minute), BatteryVolts: v, TemperatureC: c}
	}
	first := []MeshPushedReading{
		r("aa11", "relay", t0, f64(4.02), f64(3)),
		r("aa11", "relay", t0.Add(10*time.Minute), nil, f64(5.5)), // a push with the temperature alone
		r("bb22", "relay", t0, f64(3.7), nil),
		r("aa11", "relay", t0.Add(20*time.Minute), nil, nil), // nothing in it
		r("", "relay", t0, f64(1), nil),
	}
	require.NoError(t, s.InsertMeshPushed(ctx, first))
	// The next report repeats them, with one more; a second monitor's reading
	// at the same second is its own row.
	again := append(append([]MeshPushedReading{}, first...),
		r("aa11", "relay", t0.Add(30*time.Minute), f64(3.9), f64(6)), r("aa11", "other", t0, f64(4.0), nil))
	again[0].BatteryVolts = f64(9.9) // what is stored is not rewritten
	require.NoError(t, s.InsertMeshPushed(ctx, again))

	got, truncated, err := s.MeshPushed(ctx, "aa11", t0.Add(-time.Hour), t0.Add(time.Hour))
	require.NoError(t, err)
	assert.False(t, truncated)
	require.Len(t, got, 4)
	assert.Equal(t, []string{"other", "relay", "relay", "relay"}, []string{got[0].Reporter, got[1].Reporter, got[2].Reporter, got[3].Reporter})
	assert.InDelta(t, 4.02, *got[1].BatteryVolts, 1e-9)
	assert.Nil(t, got[2].BatteryVolts)
	assert.InDelta(t, 5.5, *got[2].TemperatureC, 1e-9)
	assert.Equal(t, t0.Add(time.Minute).Unix(), got[1].ReceivedAt.Unix())

	// The window is half open.
	got, _, err = s.MeshPushed(ctx, "aa11", t0.Add(10*time.Minute), t0.Add(30*time.Minute))
	require.NoError(t, err)
	require.Len(t, got, 1)

	// Reads are untouched: nothing here is a sample.
	_, _, n, err := s.MeshTelemetryCoverage(ctx, "aa11")
	require.NoError(t, err)
	assert.Zero(t, n)

	pruned, err := s.PruneMeshPushed(ctx, t0.Add(5*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, int64(3), pruned)
}
