package pushingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-data/internal/meshcheck"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// MeshCheckStream carries the radio checks the mesh relay sent: for each,
// that a gateway's radio transmitted a short test message on a hashtag
// channel, when, and the packet's hash. POST /api/v1/ingest/mesh.check.
//
// It is what lets the Grid say a packet was NOT received: the heard-packet
// record (mesh.heard) only ever says what arrived. The message's text is
// not part of a report and is never stored; the sender is named by its
// radio's public key only. Like mesh.heard it stages rows in the store
// (mesh_checks) and writes no event: the mesh maintenance tick matches each
// check with what the other radios recorded.
//
// A separate stream and not a list on the mesh.heard report: that stream's
// contract is built for a firehose that must never be refused over one
// message (202 whatever the messages, a queue under back-pressure from the
// bridges, reports halved on a 413), and a few checks a day need none of
// it. Same reporter, same token.
const MeshCheckStream = meshcheck.Stream

// CheckStore is what the mesh.check stream needs (satisfied by *store.Store).
type CheckStore interface {
	InsertMeshChecks(ctx context.Context, checks []store.MeshCheck) (store.MeshCheckInsert, error)
}

// WithMeshChecks enables the mesh.check stream, staging rows in st. It uses
// the radios and the age limit WithMeshHeard was given: a check sent by a
// retired or forgotten radio is not taken, and one sent longer ago than the
// raw heard rows are kept could never be matched. Without the option the
// stream still routes and answers 400.
func WithMeshChecks(st CheckStore) Option {
	return func(r *Registry) {
		if st != nil {
			r.checks = st
		}
	}
}

type checkPayload struct {
	SchemaVersion int       `json:"schema_version"`
	GeneratedAt   string    `json:"generated_at"`
	Checks        []checkIn `json:"checks"`
}

type checkIn struct {
	// ID is the check's id as the relay made it: lowercase hex.
	ID string `json:"id"`
	// Sender is the sending radio's full public key.
	Sender string `json:"sender"`
	// SentAt is when the radio was given the message, unix milliseconds by
	// the relay's clock (the clock heard records are stamped with).
	SentAt int64 `json:"sent_at"`
	// Hash is the packet's hash as a receiving radio records it, 16 hex.
	Hash string `json:"hash"`
	// Channel is the hashtag channel's name.
	Channel string `json:"channel"`
}

// ingestCheck validates one mesh.check report and stages it. Storing is
// idempotent on the check id: `accepted` counts the checks staged or
// already held as reported, so a report sent twice reads the same. A check
// with something wrong is skipped with a warning and the rest are taken; a
// 400 is the envelope's or the server's.
//
// Two things are refused, warned about and NOT counted as accepted: an id
// that is already held (or given earlier in the report) for another sender
// or hash, which is two checks claiming one id, and a packet (sender, hash,
// send time) already held under another id, which is a report replayed
// under new ids. Either would otherwise count a check twice or hide one.
func (r *Registry) ingestCheck(ctx context.Context, rep *reporter, body []byte, maxItems int) (accepted int, warnings []string, err error) {
	if r.checks == nil {
		return 0, nil, errors.New("mesh.check is not enabled on this server: no store is wired for it")
	}
	payload, err := decodeJSON[checkPayload](body)
	if err != nil {
		return 0, nil, err
	}
	if payload.SchemaVersion != meshcheck.SchemaVersion {
		return 0, nil, fmt.Errorf("unsupported schema_version %d (want %d)", payload.SchemaVersion, meshcheck.SchemaVersion)
	}
	if len(payload.Checks) == 0 {
		return 0, nil, errors.New("report carries no checks")
	}
	if limit := min(maxItems, meshcheck.MaxChecks); len(payload.Checks) > limit {
		return 0, nil, tooLargeError{fmt.Sprintf("report carries %d checks, limit is %d", len(payload.Checks), limit)}
	}
	now := r.now()
	maxAge := r.heardMaxAge
	if maxAge <= 0 {
		maxAge = defaultHeardRetention - 24*time.Hour
	}
	type packet struct{ sender, hash string }
	seen := map[string]packet{}
	rows := make([]store.MeshCheck, 0, len(payload.Checks))
	notTaken, repeated, conflicts := 0, 0, 0
	for i, c := range payload.Checks {
		sender := strings.ToLower(strings.TrimSpace(c.Sender))
		sent := time.UnixMilli(c.SentAt).UTC()
		msg := ""
		switch {
		case !meshcheck.ValidID(c.ID):
			msg = "id must be 8 to 32 lowercase hex characters"
		case !meshheard.ValidReceiver(sender):
			msg = "sender must be the radio's full public key, 64 hex characters"
		case !meshcheck.ValidHash(c.Hash):
			msg = "hash must be 16 lowercase hex characters"
		case !meshcheck.ValidChannel(c.Channel):
			msg = "channel must be a hashtag channel's name"
		case c.SentAt <= 0:
			msg = "sent_at is required, unix milliseconds"
		case sent.After(now.Add(heardClockSlack)):
			msg = "sent_at is in the future"
		case now.Sub(sent) > maxAge:
			msg = fmt.Sprintf("sent more than %s ago: the records it would be matched with are no longer kept", maxAge)
		}
		if msg != "" {
			warnings = append(warnings, fmt.Sprintf("checks[%d]: %s; skipped", i, msg))
			continue
		}
		if r.heardRetired[sender] {
			notTaken++
			continue
		}
		if first, ok := seen[c.ID]; ok {
			if first == (packet{sender, c.Hash}) {
				repeated++ // twice in one report: the first stands
			} else {
				conflicts++
			}
			continue
		}
		seen[c.ID] = packet{sender, c.Hash}
		rows = append(rows, store.MeshCheck{ID: c.ID, Sender: sender, SentAt: sent, Hash: c.Hash, Channel: c.Channel, ReceivedAt: now})
	}
	if notTaken > 0 {
		warnings = append(warnings, fmt.Sprintf("%d checks from radios this server does not take dropped", notTaken))
	}
	res, err := r.checks.InsertMeshChecks(ctx, rows)
	if err != nil {
		return 0, warnings, unavailableError{fmt.Errorf("staging mesh checks: %w", err)}
	}
	accepted = int(res.Added+res.Same) + repeated
	if n := conflicts + int(res.IDConflicts); n > 0 {
		warnings = append(warnings, fmt.Sprintf("%d checks give an id already used by a check of another sender or hash; not taken", n))
		logging.Warnw(ctx, "Push ingest: mesh.check ids met twice for different packets; not taken", "reporter", rep.cfg.ID, "checks", n)
	}
	if res.Replays > 0 {
		warnings = append(warnings, fmt.Sprintf("%d checks repeat a packet already held under another id; not taken", res.Replays))
		logging.Warnw(ctx, "Push ingest: mesh.check packets reported again under new ids; not taken", "reporter", rep.cfg.ID, "checks", res.Replays)
	}
	// Only the rate limit's clock moves. The reporter's /sources row stays
	// with its telemetry reports, as for mesh.heard.
	r.mu.Lock()
	rep.lastAcceptedByStream[MeshCheckStream] = now
	r.mu.Unlock()
	return accepted, warnings, nil
}
