package related

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// meshNode is a mesh event; reporter is the monitor that reads it ("" = none)
// and via the gateways (keys) it is read through.
func meshNode(key, name, nodeType, reporter string, via ...string) *gridv1.Event {
	e := ev("meshcore:"+key, gridv1.Layer_MESH, "node", name, 0, nil)
	e.Severity = gridv1.Severity_INFO
	d := &gridv1.MeshDetail{PublicKey: key, Name: name, NodeType: nodeType}
	if reporter != "" {
		d.Telemetry = &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: reporter}, ReadVia: via}
	}
	e.Detail = &gridv1.Event_Mesh{Mesh: d}
	return e
}

type rel struct {
	rule   string
	conf   Confidence
	reason string
}

func rels(rs []Relation) map[string]rel {
	out := map[string]rel{}
	for _, r := range rs {
		out[r.Event.GetId()] = rel{r.Rule, r.Confidence, r.Reason}
	}
	return out
}

// Nodes are related along the reads a monitor states: a gateway and the
// repeaters read through it, and gateways of one repeater. Two repeaters that
// only share a gateway are not related, and two parts of the mesh the same
// monitor reads through different gateways share nothing.
func TestMeshNodesRelateThroughTheGatewaysThatReadThem(t *testing.T) {
	eagleGW := meshNode("aa01", "Eagle Gateway", "companion", "relay")
	eagleGW2 := meshNode("aa03", "Eagle Annex", "companion", "relay")
	pineGW := meshNode("aa02", "Pinebrook Gateway", "companion", "relay")
	idleGW := meshNode("aa04", "Idle Gateway", "companion", "relay")
	eagleHQ := meshNode("bb01", "Eagle HQ", "repeater", "relay", "aa01", "aa03")
	eagleOne := meshNode("bb02", "Eagle One", "repeater", "relay", "aa01")
	pineRpt := meshNode("bb03", "Pinebrook Rptr", "repeater", "relay", "aa02")
	// Read by the relay, but through a gateway it does not publish.
	hidden := meshNode("bb04", "Shadow", "repeater", "relay")
	other := meshNode("cc01", "Arnold Summit", "repeater", "alanpi")
	lone := meshNode("cc02", "Camp Connell", "repeater", "alanpi")
	unread := meshNode("dd01", "Somebody's node", "repeater", "")
	e, st := newEngine(t)
	ctx := context.Background()
	require.NoError(t, seedSource(ctx, st, "meshcore"))
	for _, n := range []*gridv1.Event{eagleGW, eagleGW2, pineGW, idleGW, eagleHQ, eagleOne, pineRpt, hidden, other, lone, unread} {
		_, err := st.UpsertEvent(ctx, n)
		require.NoError(t, err)
	}
	e.ReporterName = func(id string) string { return map[string]string{"relay": "SIERRA Mesh Relay"}[id] }

	// A gateway: the repeaters read through it, then the gateway that reads
	// one of them too. Nothing of Pinebrook's.
	rs, err := e.Related(ctx, eagleGW)
	require.NoError(t, err)
	assert.Equal(t, map[string]rel{
		"meshcore:bb01": {RuleMeshMonitorGateway, Medium, "Read through this gateway"},
		"meshcore:bb02": {RuleMeshMonitorGateway, Medium, "Read through this gateway"},
		"meshcore:aa03": {RuleMeshMonitorPeer, Context, "Also reads Eagle HQ"},
	}, rels(rs))
	assert.Equal(t, []string{"meshcore:bb01", "meshcore:bb02", "meshcore:aa03"},
		[]string{rs[0].Event.GetId(), rs[1].Event.GetId(), rs[2].Event.GetId()}, "strongest first, then by name")

	// A repeater: its gateways. Not the other repeaters read through them.
	rs, err = e.Related(ctx, eagleOne)
	require.NoError(t, err)
	assert.Equal(t, map[string]rel{
		"meshcore:aa01": {RuleMeshMonitorGateway, Medium, "A gateway this node is read through"},
	}, rels(rs))

	// Pinebrook is its own group.
	rs, err = e.Related(ctx, pineGW)
	require.NoError(t, err)
	assert.Equal(t, map[string]rel{"meshcore:bb03": {RuleMeshMonitorGateway, Medium, "Read through this gateway"}}, rels(rs))
	rs, err = e.Related(ctx, pineRpt)
	require.NoError(t, err)
	assert.Equal(t, map[string]rel{"meshcore:aa02": {RuleMeshMonitorGateway, Medium, "A gateway this node is read through"}}, rels(rs))

	// A gateway that has read nothing, and a repeater with no stated gateway,
	// of a monitor that has gateways: no relations, not the whole monitor.
	for _, n := range []*gridv1.Event{idleGW, hidden} {
		rs, err = e.Related(ctx, n)
		require.NoError(t, err)
		assert.Empty(t, rs, n.GetHeadline())
	}

	// A monitor with no radio of its own on the mesh reads everything from
	// one place: its repeaters are peers. Its name is unknown to the caller,
	// so the id is quoted.
	rs, err = e.Related(ctx, other)
	require.NoError(t, err)
	assert.Equal(t, map[string]rel{"meshcore:cc02": {RuleMeshMonitorPeer, Context, `Also read by the monitor "alanpi"`}}, rels(rs))

	// A node no monitor reads has no relations, and is never anyone's.
	rs, err = e.Related(ctx, unread)
	require.NoError(t, err)
	assert.Empty(t, rs)
}

// A readVia entry may be a key prefix, and the node carrying the freshest
// reading from another monitor is still linked through its gateways.
func TestMeshReadViaResolvesPrefixesAcrossMonitors(t *testing.T) {
	gw := meshNode("aa01ff", "Eagle Gateway", "companion", "relay")
	rpt := meshNode("bb01", "Eagle HQ", "repeater", "alanpi", "AA01")
	e, st := newEngine(t)
	ctx := context.Background()
	require.NoError(t, seedSource(ctx, st, "meshcore"))
	for _, n := range []*gridv1.Event{gw, rpt} {
		_, err := st.UpsertEvent(ctx, n)
		require.NoError(t, err)
	}
	rs, err := e.Related(ctx, gw)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"meshcore:bb01": RuleMeshMonitorGateway}, ids(rs))
}

// The mesh path does not leak into the situational rules, nor they into it.
func TestMeshRelationsStayInTheMeshLayer(t *testing.T) {
	gw := meshNode("aa01", "Eagle Gateway", "companion", "relay")
	gw.Geometry = point(38.12, -120.32)
	rpt := meshNode("bb01", "Eagle HQ", "repeater", "relay", "aa01")
	rpt.Geometry = point(38.12, -120.32)
	fire := ev("calfire:loma", gridv1.Layer_WILDFIRE, "wildfire", "Loma Fire — 19 ac", 0, box(38.12, -120.32, 0.01))
	e, st := newEngine(t, fire)
	ctx := context.Background()
	require.NoError(t, seedSource(ctx, st, "meshcore"))
	for _, n := range []*gridv1.Event{gw, rpt} {
		_, err := st.UpsertEvent(ctx, n)
		require.NoError(t, err)
	}
	rs, err := e.Related(ctx, gw)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"meshcore:bb01": RuleMeshMonitorGateway}, ids(rs))
	rs, err = e.Related(ctx, fire)
	require.NoError(t, err)
	assert.Empty(t, rs, "a node standing in a fire's footprint is not related to the fire")
}

// A node's neighbours are the nodes it has an observed link with in the
// window, whether or not any monitor reads them: its gateway first, then the
// most observed link. A link older than the window, a link between two other
// nodes and a link to a node the Grid has no record of are not relations.
func TestMeshNeighboursAreRelated(t *testing.T) {
	gw := meshNode("aa01", "Eagle Gateway", "companion", "relay")
	hq := meshNode("bb01", "Eagle HQ", "repeater", "relay", "aa01")
	busy := meshNode("cc01", "Arnold Summit", "repeater", "")
	faint := meshNode("cc02", "Bear Valley", "repeater", "")
	old := meshNode("cc03", "Old Friend", "repeater", "")
	far := meshNode("cc04", "Far Away", "repeater", "")
	e, st := newEngine(t)
	ctx := context.Background()
	require.NoError(t, seedSource(ctx, st, "meshcore"))
	for _, n := range []*gridv1.Event{gw, hq, busy, faint, old, far} {
		_, err := st.UpsertEvent(ctx, n)
		require.NoError(t, err)
	}
	now := e.Now()
	heard := func(from string, ago time.Duration, snr float64, via ...string) store.MeshObservation {
		return store.MeshObservation{PubKey: from, HeardAt: now.Add(-ago), SNR: snr, PathNodes: via}
	}
	require.NoError(t, st.InsertMeshObservations(ctx, []store.MeshObservation{
		// hq to Arnold Summit, three times over two days.
		heard("bb01", time.Hour, 4, "cc01"), heard("bb01", 2*time.Hour, 9.5, "cc01"), heard("bb01", 30*time.Hour, 6, "cc01"),
		// Bear Valley heard once through hq.
		heard("cc02", 3*time.Hour, -3, "bb01"),
		// hq and its own gateway hear each other.
		heard("bb01", 4*time.Hour, 11, "aa01"),
		// Outside the window.
		heard("cc03", 100*time.Hour, 5, "bb01"),
		// Not hq's: between two others; and to a node with no record.
		heard("cc04", time.Hour, 5, "cc01"), heard("bb01", time.Hour, 5, "ee99"),
	}))

	rs, err := e.Related(ctx, hq)
	require.NoError(t, err)
	var order []string
	for _, r := range rs {
		order = append(order, r.Event.GetId())
	}
	assert.Equal(t, []string{"meshcore:aa01", "meshcore:cc01", "meshcore:cc02"}, order, "gateway, then the busiest link")
	got := rels(rs)
	assert.Equal(t, rel{RuleMeshNeighbour, Medium, "Neighbor: link observed carrying 3 packets on 2 days of the last 3, best SNR 9.5 dB"}, got["meshcore:cc01"])
	assert.Equal(t, rel{RuleMeshNeighbour, Medium, "Neighbor: link observed carrying 1 packet on 1 day of the last 3, best SNR -3.0 dB"}, got["meshcore:cc02"])
	// A gateway that is also a neighbour is one entry that says both.
	assert.Equal(t, rel{RuleMeshMonitorGateway, Medium,
		"A gateway this node is read through. Neighbor: link observed carrying 1 packet on 1 day of the last 3, best SNR 11.0 dB"}, got["meshcore:aa01"])

	// The relation reads the same from the other end, for a node no monitor reads.
	rs, err = e.Related(ctx, busy)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"meshcore:bb01": RuleMeshNeighbour, "meshcore:cc04": RuleMeshNeighbour}, ids(rs))
}
