package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func f64(v float64) *float64 { return &v }
func i64(v int64) *int64     { return &v }

func sample(pubkey string, at time.Time) MeshTelemetrySample {
	return MeshTelemetrySample{
		PubKey: pubkey, ReportedAt: at, ReceivedAt: at.Add(30 * time.Second), Reporter: "alanpi",
		BatteryVolts: f64(4.14), BatteryPct: f64(97), BatteryPctSource: "estimated",
		TemperatureC: f64(37), NoiseFloorDBm: i64(-116), LastSNRdB: f64(12.5),
		// Uptime runs with the clock, as it does on a real node.
		UptimeS:     2615083 + at.Unix() - time.Date(2026, 9, 15, 0, 0, 0, 0, time.UTC).Unix(),
		PacketsSent: 150305, PacketsRecv: 649331,
	}
}

func TestMeshTelemetryRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)

	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{
		sample("aa11", t0),
		sample("aa11", t0.Add(15*time.Minute)),
	}))

	got, truncated, err := s.MeshTelemetry(ctx, "aa11", t0.Add(-time.Hour), t0.Add(time.Hour))
	require.NoError(t, err)
	assert.False(t, truncated)
	require.Len(t, got, 2)
	assert.True(t, got[0].ReportedAt.Before(got[1].ReportedAt), "oldest first")

	// A gauge the monitor READ survives as a value...
	require.NotNil(t, got[0].BatteryPct)
	assert.InDelta(t, 97, *got[0].BatteryPct, 1e-9)
	assert.Equal(t, "estimated", got[0].BatteryPctSource)
	// ...and one it could not stays ABSENT. This is the whole reason the columns
	// are nullable: humidity nil must not read back as 0% humidity.
	assert.Nil(t, got[0].Humidity)
	assert.Nil(t, got[0].Pressure)
	assert.Nil(t, got[0].TxQueueLen)
	// Counters are plain — they are only written alongside a successful read.
	assert.Equal(t, int64(150305), got[0].PacketsSent)
}

// The mesh poller ticks every 60s while reports arrive every ~15 minutes, so it
// offers the same sample over and over. Keying on the monitor's own timestamp is
// what makes that free — without it one reading becomes fifteen points and every
// chart shows a flat step per report.
func TestMeshTelemetryInsertIsIdempotent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)

	for i := 0; i < 15; i++ {
		// Our receive clock moves every tick; the monitor's stamp does not.
		s2 := sample("aa11", t0)
		s2.ReceivedAt = t0.Add(time.Duration(i) * time.Minute)
		require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{s2}))
	}
	got, _, err := s.MeshTelemetry(ctx, "aa11", t0.Add(-time.Hour), t0.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, got, 1, "one reading is one row however many times it is offered")
	assert.Equal(t, t0.Unix(), got[0].ReceivedAt.Unix(),
		"receivedAt records when we FIRST held it, not the latest re-offer")
}

// The relay reads a repeater every 30 minutes but reports every 5: each
// report has a new reported_at around the same reading. Only a new read (a
// new last_success_at) makes a new row; a monitor that sends no
// last_success_at keeps one row per report.
func TestMeshTelemetrySkipsRepeatedReads(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)
	relay := func(pubkey string, at, read time.Time) MeshTelemetrySample {
		x := sample(pubkey, at)
		x.Reporter, x.LastSuccessAt, x.LastAttemptAt = "relay", read, read
		return x
	}
	var batch []MeshTelemetrySample
	for i := range 12 { // an hour of 5-minute reports, reads at :00 and :30
		at := t0.Add(time.Duration(i) * 5 * time.Minute)
		batch = append(batch, relay("aa11", at, t0.Add(time.Duration(i/6)*30*time.Minute)))
	}
	// Another reporter's row for the node doesn't hide a repeat, and isn't hidden.
	other := sample("aa11", t0.Add(7*time.Minute))
	other.Reporter, other.LastSuccessAt = "alanpi", t0
	batch = append(batch, other)
	// No last_success: kept per report.
	batch = append(batch, sample("bb22", t0), sample("bb22", t0.Add(5*time.Minute)))
	require.NoError(t, s.InsertMeshTelemetry(ctx, batch))
	// Re-offering a skipped report later is still skipped.
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{relay("aa11", t0.Add(10*time.Minute), t0)}))

	got, _, err := s.MeshTelemetry(ctx, "aa11", t0.Add(-time.Hour), t0.Add(2*time.Hour))
	require.NoError(t, err)
	var relayRows []time.Time
	for _, g := range got {
		if g.Reporter == "relay" {
			relayRows = append(relayRows, g.ReportedAt)
			assert.Equal(t, g.LastSuccessAt.Unix(), g.LastAttemptAt.Unix())
		}
	}
	assert.Equal(t, []time.Time{t0, t0.Add(30 * time.Minute)}, relayRows, "one row per read")
	assert.Len(t, got, 3, "plus the other reporter's row")
	got, _, err = s.MeshTelemetry(ctx, "bb22", t0.Add(-time.Hour), t0.Add(time.Hour))
	require.NoError(t, err)
	assert.Len(t, got, 2)
}

// A monitor sometimes re-sends a cached reading as new: a fresh reported_at
// and last_success_at around the same uptime and counters. The node's clock
// did not move, so it was not read again, and the archive keeps one row.
func TestMeshTelemetrySkipsResentCachedReading(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	first := sample("aa11", t0)
	first.LastSuccessAt = t0
	resent := first
	resent.ReportedAt, resent.ReceivedAt, resent.LastSuccessAt = t0.Add(30*time.Minute), t0.Add(30*time.Minute), t0.Add(30*time.Minute)
	next := sample("aa11", t0.Add(60*time.Minute))
	next.LastSuccessAt = next.ReportedAt
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{first, resent, next}))

	got, _, err := s.MeshTelemetry(ctx, "aa11", t0.Add(-time.Hour), t0.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, []int64{t0.Unix(), t0.Add(time.Hour).Unix()}, []int64{got[0].ReportedAt.Unix(), got[1].ReportedAt.Unix()})
}

func TestMeshTelemetryCoverageAndPrune(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)

	var batch []MeshTelemetrySample
	for i := 0; i < 5; i++ {
		batch = append(batch, sample("aa11", t0.Add(time.Duration(i)*time.Hour)))
	}
	require.NoError(t, s.InsertMeshTelemetry(ctx, batch))

	first, last, n, err := s.MeshTelemetryCoverage(ctx, "aa11")
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, t0.Unix(), first.Unix())
	assert.Equal(t, t0.Add(4*time.Hour).Unix(), last.Unix())

	removed, err := s.PruneMeshTelemetry(ctx, t0.Add(2*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, int64(2), removed)

	_, _, n, err = s.MeshTelemetryCoverage(ctx, "aa11")
	require.NoError(t, err)
	assert.Equal(t, 3, n)

	// A node we hold nothing for reports empty coverage, not an error — the
	// caller renders "we have no samples", which is not "the node was quiet".
	f, l, n, err := s.MeshTelemetryCoverage(ctx, "nobody")
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.True(t, f.IsZero() && l.IsZero())
}

// A node known only by a key prefix gets promoted when an advert supplies the
// full key. Its archived samples have to follow, or one node's battery history
// splits in two — silently, once, with nothing left pointing at the old half.
func TestMeshTelemetryFollowsAPromotedKey(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)

	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{
		sample("de0715314cfa9b5e", t0),
		sample("de0715314cfa9b5e", t0.Add(15*time.Minute)),
	}))
	full := "de0715314cfa9b5e" + "8f2c1d4e5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d"[:48]

	moved, err := s.RenameMeshTelemetryPubKey(ctx, "de0715314cfa9b5e", full)
	require.NoError(t, err)
	assert.Equal(t, int64(2), moved)

	got, _, err := s.MeshTelemetry(ctx, full, t0.Add(-time.Hour), t0.Add(time.Hour))
	require.NoError(t, err)
	assert.Len(t, got, 2, "the history moved with the node")

	got, _, err = s.MeshTelemetry(ctx, "de0715314cfa9b5e", t0.Add(-time.Hour), t0.Add(time.Hour))
	require.NoError(t, err)
	assert.Empty(t, got, "nothing is left under the retired provisional key")
}

// A reading the node sent by itself is archived although the uptime and
// counters beside it never moved (it has none), once; and it does not stand
// between two reads for the cached-reading check.
func TestMeshTelemetryKeepsPushedReadings(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	read := sample("aa11", t0)
	read.LastSuccessAt = t0
	pushed := func(reported, sent time.Time, volts float64) MeshTelemetrySample {
		return MeshTelemetrySample{PubKey: "aa11", ReportedAt: reported, ReceivedAt: reported, Reporter: "alanpi",
			LastSuccessAt: sent, BatteryVolts: f64(volts), TemperatureC: f64(30), How: TelemetryPush}
	}
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{read}))
	// One per tick, as the scheduler offers them.
	p1 := pushed(t0.Add(10*time.Minute), t0.Add(7*time.Minute), 4.02)
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{p1}))
	again := pushed(t0.Add(15*time.Minute), t0.Add(7*time.Minute), 4.02) // the next report repeats it
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{again}))
	p2 := pushed(t0.Add(20*time.Minute), t0.Add(18*time.Minute), 3.9)
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{p2}))
	// The first read re-sent as new after the pushes: still caught.
	resent := read
	resent.ReportedAt, resent.ReceivedAt, resent.LastSuccessAt = t0.Add(30*time.Minute), t0.Add(30*time.Minute), t0.Add(30*time.Minute)
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{resent}))
	next := sample("aa11", t0.Add(time.Hour))
	next.LastSuccessAt = next.ReportedAt
	require.NoError(t, s.InsertMeshTelemetry(ctx, []MeshTelemetrySample{next}))

	got, _, err := s.MeshTelemetry(ctx, "aa11", t0.Add(-time.Hour), t0.Add(2*time.Hour))
	require.NoError(t, err)
	var kinds []string
	for _, g := range got {
		kinds = append(kinds, g.How+"@"+g.ReportedAt.Sub(t0).String())
	}
	assert.Equal(t, []string{"@0s", "push@10m0s", "push@20m0s", "@1h0m0s"}, kinds)
	assert.InDelta(t, 4.02, *got[1].BatteryVolts, 1e-9)
	assert.Nil(t, got[1].NoiseFloorDBm)
	assert.Zero(t, got[1].UptimeS)
	assert.Equal(t, t0.Add(7*time.Minute).Unix(), got[1].LastSuccessAt.Unix())

	// The same, offered in one batch.
	s2 := newTestStore(t)
	require.NoError(t, s2.InsertMeshTelemetry(ctx, []MeshTelemetrySample{read, p1, again, p2, resent, next}))
	got2, _, err := s2.MeshTelemetry(ctx, "aa11", t0.Add(-time.Hour), t0.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, got2, 4)

	// Coverage counts reads.
	_, last, n, err := s.MeshTelemetryCoverage(ctx, "aa11")
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Equal(t, t0.Add(time.Hour).Unix(), last.Unix())
}
