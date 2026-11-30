package related

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Mesh relations are structural, not situational, and come from two things
// the Grid has on record.
//
// Links: two nodes are neighbours when the Grid observed a link between them
// in the last MeshNeighbourWindow: an advert's path named one right after the
// other, so one transmitted and the other received it, a single radio hop (the
// same links GET /api/v1/mesh/links serves; how a hop is pinned to a node is
// in internal/clients/meshcore/relay.go). This is the mesh as the radios see
// it, and any node can have neighbours.
//
// Reads: a monitor (a REPORTER source: the SIERRA relay, an operator's own
// Pi) is not a node, so it has no event of its own. The relay listens through
// many gateways (companion radios at hosts' houses) and says which of them it
// has read each repeater through (telemetry.readVia); a gateway and a node
// read through it are related. Two repeaters that merely share a gateway are
// not: that says where the monitor listens, not that the two have anything to
// do with each other, and if they do hear each other they are neighbours.
// Being read by the same monitor is not a relation either: the relay's
// gateways sit in parts of the mesh that cannot hear each other.
//
// They do not go through Rule: nothing here depends on a time window or a
// distance between events (a shared repeater may have no published position
// at all), which is all a Rule can express.
const (
	// Two nodes with a link observed between them.
	RuleMeshNeighbour = "mesh-neighbor"
	// A gateway and a node read through it.
	RuleMeshMonitorGateway = "mesh-monitor-gateway"
	// Two gateways that read the same repeater. Also the nodes of a monitor
	// that states no gateways (it reads everything from one place).
	RuleMeshMonitorPeer = "mesh-monitor-peer"

	// MeshNeighbourWindow is how far back a link counts: the default window
	// of GET /api/v1/mesh/links, so the two agree about a node's neighbours.
	MeshNeighbourWindow = 72 * time.Hour
)

// meshReporter is the monitor whose reading the node carries, "" when none.
func meshReporter(ev *gridv1.Event) string {
	return ev.GetMesh().GetTelemetry().GetAdmin().GetReporterId()
}

// meshCompanion reports whether the node is a companion radio, the kind a
// monitor listens through.
func meshCompanion(ev *gridv1.Event) bool {
	return strings.EqualFold(ev.GetMesh().GetNodeType(), "companion")
}

func meshKey(ev *gridv1.Event) string { return strings.ToLower(ev.GetMesh().GetPublicKey()) }

// meshRelated lists subject's gateways and the nodes read through it, then
// its neighbours with the most observed link first, then the gateways two
// reads away. What is claimed is only what is on record: a link was observed,
// this gateway read that node. Nothing is followed further.
func (e *Engine) meshRelated(ctx context.Context, subject *gridv1.Event) ([]Relation, error) {
	var nodes []*gridv1.Event
	q := store.EventQuery{Layers: []gridv1.Layer{gridv1.Layer_MESH}, PageSize: store.MaxPageSize, Lite: true}
	for {
		page, err := e.Store.QueryEventsPage(ctx, q)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, page.Items...)
		q.PageToken = page.Next(len(page.Items))
		if q.PageToken == "" {
			break
		}
	}
	byID := map[string]*gridv1.Event{subject.GetId(): subject}
	for _, n := range nodes {
		if n.GetId() != subject.GetId() {
			byID[n.GetId()] = n
		}
	}
	// gatewayID names the node a readVia entry means: the one node whose key
	// it is, or is a prefix of. An entry that fits no stored node (or several)
	// still links the nodes that share it, under its own text.
	gatewayID := func(via string) string {
		via = strings.ToLower(via)
		found := ""
		for id, n := range byID {
			if k := meshKey(n); k != "" && strings.HasPrefix(k, via) {
				if found != "" {
					return "?" + via
				}
				found = id
			}
		}
		if found == "" {
			return "?" + via
		}
		return found
	}
	gatewaysOf := map[string][]string{} // node id -> the gateways it is read through
	readBy := map[string][]string{}     // gateway -> the node ids read through it
	stated := map[string]bool{}         // monitors that have gateways
	for id, n := range byID {
		via := n.GetMesh().GetTelemetry().GetReadVia()
		if r := meshReporter(n); r != "" && (len(via) > 0 || meshCompanion(n)) {
			stated[r] = true
		}
		for _, v := range via {
			if gw := gatewayID(v); gw != id && !slices.Contains(gatewaysOf[id], gw) {
				gatewaysOf[id] = append(gatewaysOf[id], gw)
				readBy[gw] = append(readBy[gw], id)
			}
		}
	}

	best := map[string]Relation{}
	keep := func(id, rule string, c Confidence, reason string) {
		other := byID[id]
		if other == nil || id == subject.GetId() {
			return
		}
		cur, ok := best[id]
		if !ok || c > cur.Confidence || c == cur.Confidence && reason < cur.Reason {
			best[id] = Relation{Event: other, Rule: rule, Confidence: c, Reason: reason}
		}
	}
	sid := subject.GetId()
	// Neighbours first, so that a gateway relation to the same node (kept on
	// a tie of confidence only when its reason sorts lower) does not hide the
	// link: a pair that is both keeps the link's reason and gains nothing by
	// being listed twice.
	observed := map[string]int{} // neighbour id -> observations, for the order
	if key := meshKey(subject); key != "" {
		links, err := e.Store.MeshLinks(ctx, e.Now().Add(-MeshNeighbourWindow))
		if err != nil {
			return nil, err
		}
		idOf := map[string]string{}
		for id, n := range byID {
			if k := meshKey(n); k != "" {
				idOf[k] = id
			}
		}
		for _, l := range links {
			a, b := strings.ToLower(l.A), strings.ToLower(l.B)
			other := ""
			switch key {
			case a:
				other = b
			case b:
				other = a
			}
			id := idOf[other]
			if other == "" || id == "" || id == sid {
				continue // not ours, or a node the Grid has no record of
			}
			observed[id] = l.Observations
			best[id] = Relation{Event: byID[id], Rule: RuleMeshNeighbour, Confidence: Medium, Reason: neighbourReason(l)}
		}
	}
	gateway := func(id, reason string) {
		if _, neighbour := observed[id]; neighbour {
			// Both a neighbour and a gateway: one entry that says both.
			r := best[id]
			r.Rule, r.Reason = RuleMeshMonitorGateway, reason+". "+r.Reason
			best[id] = r
			return
		}
		keep(id, RuleMeshMonitorGateway, Medium, reason)
	}
	for _, gw := range gatewaysOf[sid] {
		gateway(gw, "A gateway this node is read through")
	}
	for _, node := range readBy[sid] {
		gateway(node, "Read through this gateway")
		for _, gw := range gatewaysOf[node] {
			reason := "Reads a node this gateway also reads"
			if name := meshName(byID[node]); name != "" {
				reason = fmt.Sprintf("Also reads %s", name)
			}
			keep(gw, RuleMeshMonitorPeer, Context, reason)
		}
	}
	// A monitor that states no gateways reads all its nodes from one place
	// (an operator's Pi): they are each other's peers.
	if reporter := meshReporter(subject); reporter != "" && !stated[reporter] {
		reason := fmt.Sprintf("Also read by %s", e.reporterName(reporter))
		for id, n := range byID {
			if meshReporter(n) == reporter {
				keep(id, RuleMeshMonitorPeer, Context, reason)
			}
		}
	}

	out := make([]Relation, 0, len(best))
	for _, r := range best {
		out = append(out, r)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Confidence != out[j].Confidence {
			return out[i].Confidence > out[j].Confidence
		}
		// Within a confidence: the gateway relations (there are few), then
		// neighbours by how much their link was observed, then by name, so
		// the card reads the same every time.
		if a, b := out[i].Rule == RuleMeshMonitorGateway, out[j].Rule == RuleMeshMonitorGateway; a != b {
			return a
		}
		if a, b := observed[out[i].Event.GetId()], observed[out[j].Event.GetId()]; a != b {
			return a > b
		}
		if a, b := meshName(out[i].Event), meshName(out[j].Event); a != b {
			return a < b
		}
		return out[i].Event.GetId() < out[j].Event.GetId()
	})
	return out, nil
}

// neighbourReason says what the link was: how often it was observed and over
// how many days of the window. No SNR: a link's bestSnr is the receiving
// gateway's reading of the packet's last hop, not of this link. No "ago": the
// answer is cached and read later; the link's times are in
// /api/v1/mesh/links?node=.
func neighbourReason(l store.MeshLink) string {
	n := "1 packet"
	if l.Observations != 1 {
		n = fmt.Sprintf("%d packets", l.Observations)
	}
	days := "1 day"
	if l.DaysActive > 1 {
		days = fmt.Sprintf("%d days", l.DaysActive)
	}
	// DaysActive counts UTC calendar days, and 72 hours can touch four of them,
	// so the days are not "of the last 3".
	return fmt.Sprintf("Neighbor: direct link observed carrying %s on %s in the last %d hours",
		n, days, int(MeshNeighbourWindow.Hours()))
}

func meshName(ev *gridv1.Event) string {
	if n := ev.GetMesh().GetName(); n != "" {
		return n
	}
	return ev.GetHeadline()
}

// reporterName is the monitor's display name ("SIERRA Mesh Relay"), or its id
// in quotes when the caller supplied no names or does not know this one.
func (e *Engine) reporterName(id string) string {
	if e.ReporterName != nil {
		if n := strings.TrimSpace(e.ReporterName(id)); n != "" {
			return n
		}
	}
	return fmt.Sprintf("the monitor %q", id)
}
