package ingest

import (
	"context"
	"strings"
	"time"

	"github.com/dpup/prefab/logging"
	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Whose repeater a flooded packet first came through (the origin split of
// the heard-packet rollup; store mesh_heard_origin.go).
//
// The rollup asks two things of this package: which node is a path's first
// hop, and is it SIERRA's. Both answers come from the stored mesh events,
// read once per maintenance tick, and both are inferences that can be
// wrong in either direction.
//
//   - WHICH NODE is relay credit's rule 1, through the same code
//     (meshcore.RelayResolver; which paths are hops at all is
//     meshcore.PathIsRelayHops): a hop of two or more bytes that exactly
//     one known relay-capable node carries. A 1-byte hop is never named.
//     The neighbour graph (rule 2) is not used: it lives in the registry's
//     memory and is anchored at an MQTT observer, which a gateway radio's
//     record does not have. The catalog is every stored meshcore node,
//     ACTIVE or EXPIRED, so a twin that has gone quiet still makes a prefix
//     ambiguous. It can still be wrong: a repeater the Grid has never
//     catalogued that shares the 2 bytes is named as the one it knows.
//
//   - SIERRA'S is one of two things, and never a name match:
//     a key listed in grid.meshcore.sierraNodes; or a node an operator
//     monitor reads NOW: its event is ACTIVE and carries a monitor's
//     reading (mesh.telemetry.admin) whose read time (readAt, or
//     lastSuccessAt on a reading stored without one) is within
//     heardOriginMonitored (7 days). Being listed in a monitor's report is
//     not enough: a repeater it reports and cannot reach ages out, and so
//     does a reading carried forward while the monitor is silent; an
//     EXPIRED node is never SIERRA's on a reading. That set is "what SIERRA monitors", which is wider than
//     "what SIERRA runs": a host's own repeater shared with the relay
//     counts as SIERRA's while it is monitored, and a SIERRA repeater that
//     nobody monitors or listed counts as another's. So SIERRA's part can
//     be overstated as well as understated.
//
// A hop that names a node whose stored event cannot be read is unknown:
// the node is there (it keeps a prefix ambiguous), but not whose it is.

// heardOriginMonitored is how recent a monitor's last read of a node must
// be for the node to count as SIERRA's.
const heardOriginMonitored = 7 * 24 * time.Hour

// HeardOriginNamer builds the rollup's namer from the stored mesh events,
// the ids of those that could not be read, and the configured SIERRA keys
// (lowercase full keys).
func HeardOriginNamer(events []*gridv1.Event, unreadable []string, sierra map[string]bool, now time.Time) *store.MeshHeardOriginNamer {
	known := make([]meshcore.KnownNode, 0, len(events)+len(unreadable))
	ours := make(map[string]bool, len(sierra))
	for key := range sierra {
		ours[key] = true
	}
	blind := map[string]bool{}
	for _, id := range unreadable {
		// Its role is not known either: a candidate, so it can only make
		// a prefix ambiguous or the hop unknown, never name anybody.
		if key := meshEventKey(id); key != "" {
			known = append(known, meshcore.KnownNode{PubKey: key})
			blind[key] = true
		}
	}
	for _, ev := range events {
		key := meshEventKey(ev.GetId())
		if key == "" {
			continue // a prefix-keyed event names no node for good
		}
		known = append(known, meshcore.KnownNode{PubKey: key, Role: ev.GetMesh().GetNodeType()})
		if ev.GetStatus() != gridv1.EventStatus_ACTIVE {
			continue
		}
		// When a monitor last READ the node, not when it last listed it:
		// a repeater the monitor goes on reporting and cannot reach ages
		// out like any other.
		admin := ev.GetMesh().GetTelemetry().GetAdmin()
		read := admin.GetReadAt()
		if read == nil {
			read = admin.GetLastSuccessAt()
		}
		if admin.GetReporterId() == "" || read == nil {
			continue
		}
		if now.Sub(read.AsTime()) <= heardOriginMonitored {
			ours[key] = true
		}
	}
	resolver := meshcore.NewRelayResolver(known)
	return &store.MeshHeardOriginNamer{
		PathIsHops: meshcore.PathIsRelayHops,
		FirstHop: func(firstHop string) store.MeshHeardOrigin {
			key := resolver.Hop(firstHop)
			switch {
			case key == "" || blind[key]:
				return store.MeshOriginUnknown
			case ours[key]:
				return store.MeshOriginViaSierra
			}
			return store.MeshOriginViaOther
		},
	}
}

// meshEventKey is the full public key in a mesh event's id, or "".
func meshEventKey(id string) string {
	key := strings.ToLower(strings.TrimPrefix(id, "meshcore:"))
	if len(key) != 64 || strings.Trim(key, "0123456789abcdef") != "" {
		return ""
	}
	return key
}

// setHeardOriginNamer gives the store this tick's namer, or none when the
// stored nodes cannot be listed: the rollup then leaves the hours' origin
// unwritten (published as not classed) and a later tick computes it while
// the raw rows exist. Nothing else waits for it. Stored events that do not
// unmarshal are left out, counted and logged; the namer is built from the
// rest.
func (s *Scheduler) setHeardOriginNamer(ctx context.Context, now time.Time) {
	events, unreadable, err := s.store.EventsBySourceReadable(ctx, "meshcore", gridv1.EventStatus_ACTIVE, gridv1.EventStatus_EXPIRED)
	if err != nil {
		s.store.SetMeshHeardOrigin(nil)
		logging.Errorw(ctx, "Mesh maintenance: the stored mesh nodes could not be listed; the heard packets' origin is not computed "+
			"for the hours rolled up this tick (they are published as not classed, and computed by a later tick while their raw rows are kept). "+
			"The rollup, the radio checks and the prune are not affected", "error", err)
		return
	}
	if len(unreadable) > 0 {
		logging.Errorw(ctx, "Mesh maintenance: stored mesh events could not be read and are left out of the heard packets' origin; "+
			"a path whose first hop names one of them is counted as unknown", "events", len(unreadable), "first", unreadable[0])
	}
	sierra := make(map[string]bool, len(s.meshMaint.SierraNodes))
	for _, key := range s.meshMaint.SierraNodes {
		sierra[strings.ToLower(key)] = true
	}
	s.store.SetMeshHeardOrigin(HeardOriginNamer(events, unreadable, sierra, now))
}
