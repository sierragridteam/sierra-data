package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// MeshPushedReading is what a mesh node sent a monitor by itself: battery
// voltage and temperature, at the moment one of them moved (MeshCore 1.19
// telemetry push). It is not a read of the node's status: no uptime, no
// counters. That is why these rows have their own table
// (mesh_pushed_readings) and never sit among the reads in mesh_telemetry,
// where every reader compares consecutive rows.
type MeshPushedReading struct {
	PubKey   string
	Reporter string
	// At is when the monitor received it; the key, with the node and the
	// reporter, so a reading offered again is stored once.
	At         time.Time
	ReceivedAt time.Time // our clock
	// Nil when the push did not carry the value.
	BatteryVolts *float64
	TemperatureC *float64
}

// pushedChunk bounds one INSERT (6 parameters a row).
const pushedChunk = 2000

// InsertMeshPushed appends pushed readings, ignoring any already stored: a
// monitor repeats its recent ones in every report.
func (s *Store) InsertMeshPushed(ctx context.Context, readings []MeshPushedReading) error {
	valid := make([]MeshPushedReading, 0, len(readings))
	for _, r := range readings {
		if r.PubKey != "" && r.Reporter != "" && !r.At.IsZero() && (r.BatteryVolts != nil || r.TemperatureC != nil) {
			valid = append(valid, r)
		}
	}
	if len(valid) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for start := 0; start < len(valid); start += pushedChunk {
			chunk := valid[start:min(start+pushedChunk, len(valid))]
			args := make([]any, 0, len(chunk)*6)
			var values strings.Builder
			for i, r := range chunk {
				if i > 0 {
					values.WriteString(", ")
				}
				values.WriteString("(" + params(i*6+1, 6) + ")")
				args = append(args, r.PubKey, r.Reporter, r.At.Unix(), r.ReceivedAt.Unix(), r.BatteryVolts, r.TemperatureC)
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO mesh_pushed_readings (pubkey, reporter, at, received_at, battery_volts, temperature_c)
				VALUES `+values.String()+` ON CONFLICT (pubkey, at, reporter) DO NOTHING`, args...); err != nil {
				return fmt.Errorf("store: inserting %d pushed mesh readings: %w", len(chunk), err)
			}
		}
		return nil
	})
}

// MeshPushed returns one node's pushed readings in [from, to), oldest first,
// and whether there were more than one response carries (the newest are the
// ones left out, as with MeshTelemetry).
func (s *Store) MeshPushed(ctx context.Context, pubkey string, from, to time.Time) ([]MeshPushedReading, bool, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT pubkey, reporter, at, received_at, battery_volts, temperature_c
		FROM mesh_pushed_readings
		WHERE pubkey = $1 AND at >= $2 AND at < $3
		ORDER BY at ASC, reporter ASC
		LIMIT $4`, pubkey, from.Unix(), to.Unix(), maxTelemetryRows+1)
	if err != nil {
		return nil, false, fmt.Errorf("store: querying pushed mesh readings: %w", err)
	}
	defer rows.Close()
	var out []MeshPushedReading
	for rows.Next() {
		var r MeshPushedReading
		var at, received int64
		var volts, temp sql.NullFloat64
		if err := rows.Scan(&r.PubKey, &r.Reporter, &at, &received, &volts, &temp); err != nil {
			return nil, false, fmt.Errorf("store: scanning pushed mesh reading: %w", err)
		}
		r.At, r.ReceivedAt = time.Unix(at, 0).UTC(), time.Unix(received, 0).UTC()
		r.BatteryVolts, r.TemperatureC = nullFloat(volts), nullFloat(temp)
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("store: iterating pushed mesh readings: %w", err)
	}
	if len(out) > maxTelemetryRows {
		return out[:maxTelemetryRows], true, nil
	}
	return out, false, nil
}

// PruneMeshPushed deletes pushed readings older than cutoff. Like
// mesh_telemetry they are gone for good: a monitor never replays.
func (s *Store) PruneMeshPushed(ctx context.Context, cutoff time.Time) (int64, error) {
	var affected int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM mesh_pushed_readings WHERE at < $1`, cutoff.Unix())
		if err != nil {
			return fmt.Errorf("store: pruning pushed mesh readings: %w", err)
		}
		affected, _ = res.RowsAffected()
		return nil
	})
	return affected, err
}
