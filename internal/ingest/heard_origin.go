package ingest

import (
	"context"
	"strings"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Whose repeater a flooded packet first came through (the origin split of
// the heard-packet rollup; store mesh_heard_origin.go).
//
// The rollup asks one thing of this package: which node is a path's first
// hop, and is it SIERRA's. Both answers come from the stored mesh events,
// read once per maintenance tick:
//
//   - WHICH NODE is relay credit's rule 1, through the same code
//     (meshcore.RelayResolver): a hop of two or more bytes that exactly one
//     known relay-capable node carries. A 1-byte hop is never named. The
//     neighbour graph (rule 2) is not used: it lives in the registry's
//     memory and is anchored at an MQTT observer, which a gateway radio's
//     record does not have. The catalog is every stored meshcore node,
//     ACTIVE or EXPIRED, so a twin that has gone quiet still makes a prefix
//     ambiguous.
//
//   - SIERRA'S is not a name match. A node is SIERRA's when an operator
//     monitor reads it: its stored event carries a monitor's reading
//     (mesh.telemetry.admin) or a read path (readVia). Those are the
//     repeaters alanpi logs into and the repeaters and gateway radios the
//     relay was given (grid.ingest.reporters are all SIERRA's own or its
//     hosts'). grid.meshcore.sierraNodes adds nodes nobody monitors, by
//     full key. Every other node the hop names is "another known node".
//
// A node SIERRA runs that no monitor reads and nobody listed counts as
// another's: the split can understate SIERRA's part, never overstate it.

// HeardOriginNamer builds the rollup's hop namer from the stored mesh
// events and the configured extra SIERRA keys (lowercase full keys).
func HeardOriginNamer(events []*gridv1.Event, sierra map[string]bool) store.MeshHeardOriginFunc {
	known := make([]meshcore.KnownNode, 0, len(events))
	ours := make(map[string]bool, len(sierra))
	for key := range sierra {
		ours[key] = true
	}
	for _, ev := range events {
		key := strings.ToLower(strings.TrimPrefix(ev.GetId(), "meshcore:"))
		if len(key) != 64 {
			continue // a prefix-keyed event names no node for good
		}
		known = append(known, meshcore.KnownNode{PubKey: key, Role: ev.GetMesh().GetNodeType()})
		tel := ev.GetMesh().GetTelemetry()
		if tel.GetAdmin().GetReporterId() != "" || len(tel.GetReadVia()) > 0 {
			ours[key] = true
		}
	}
	resolver := meshcore.NewRelayResolver(known)
	return func(firstHop string) store.MeshHeardOrigin {
		key := resolver.Hop(firstHop)
		switch {
		case key == "":
			return store.MeshOriginUnknown
		case ours[key]:
			return store.MeshOriginViaSierra
		}
		return store.MeshOriginViaOther
	}
}

// setHeardOriginNamer gives the store this tick's namer. An error means the
// stored nodes could not be read: the caller skips the rollup, because an
// hour computed with no namer would be written as unknown and, once
// nothing new arrives for it, stay so.
func (s *Scheduler) setHeardOriginNamer(ctx context.Context) error {
	var events []*gridv1.Event
	for _, status := range []gridv1.EventStatus{gridv1.EventStatus_ACTIVE, gridv1.EventStatus_EXPIRED} {
		evs, err := s.store.EventsBySourceAndStatus(ctx, "meshcore", status)
		if err != nil {
			return err
		}
		events = append(events, evs...)
	}
	sierra := make(map[string]bool, len(s.meshMaint.SierraNodes))
	for _, key := range s.meshMaint.SierraNodes {
		sierra[strings.ToLower(key)] = true
	}
	s.store.SetMeshHeardOrigin(HeardOriginNamer(events, sierra))
	return nil
}
