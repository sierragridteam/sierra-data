package ingest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/pushingest"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// A full public key and the 8-byte prefix a monitor would identify it by.
const (
	fullKey   = "de0715314cfa9b5e" + "0011223344556677" + "8899aabbccddeeff" + "0123456789abcdef"
	keyPrefix = "de0715314cfa9b5e"
)

var pollNow = time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)

// fakePush is a canned MeshPushSource.
type fakePush struct{ snap pushingest.MeshSnapshot }

func (f *fakePush) MeshReports() pushingest.MeshSnapshot { return f.snap }
func (f *fakePush) ReporterIDs(string) []string          { return []string{"alan-pi"} }
func (f *fakePush) ReporterConfig(id string) (config.Reporter, bool) {
	if id != "alan-pi" {
		return config.Reporter{}, false
	}
	return config.Reporter{ID: id, Name: "Alan's repeater monitor"}, true
}

// fakePrior is a canned Prior over a fixed event set.
type fakePrior struct{ events []*gridv1.Event }

func (p *fakePrior) ByID(id string) *gridv1.Event {
	for _, ev := range p.events {
		if ev.GetId() == id {
			return ev
		}
	}
	return nil
}

func (p *fakePrior) ForSource(src string) []*gridv1.Event {
	var out []*gridv1.Event
	for _, ev := range p.events {
		if ev.GetProvenance().GetSourceId() == src {
			out = append(out, ev)
		}
	}
	return out
}

func report(nodeID, name string, success time.Time, mutate ...func(*pushingest.MeshNodeReport)) pushingest.MeshNodeReport {
	r := pushingest.MeshNodeReport{
		ReporterID:  "alan-pi",
		NodeID:      nodeID,
		Name:        name,
		ReceivedAt:  pollNow,
		ReportedAt:  pollNow,
		LastAttempt: pollNow,
		LastSuccess: success,
	}
	if !success.IsZero() {
		r.Telemetry = &gridv1.MeshAdminTelemetry{
			ReporterId:    "alan-pi",
			ReportedAt:    tsProto(pollNow),
			LastSuccessAt: tsProto(success),
			LastAttemptAt: tsProto(pollNow),
			BatteryVolts:  wrapperspb.Double(4.14),
			PacketsSent:   150305,
		}
	}
	for _, m := range mutate {
		m(&r)
	}
	return r
}

func pushNormalizer(t *testing.T, reg MeshRegistry, snap pushingest.MeshSnapshot) *NetworkNormalizer {
	t.Helper()
	n := NewNetworkNormalizer(testConfig(), reg, &fakePush{snap: snap})
	n.now = func() time.Time { return pollNow }
	return n
}

// established is a store holding the node a signed advert once announced:
// the only kind of node a monitor's report may hold present on its own.
func established() *fakePrior {
	return &fakePrior{events: []*gridv1.Event{storedMeshEvent(fullKey, nil)}}
}

// A monitor is additional data. It never brings a node into existence: not by
// a prefix nobody has heard advertise, and not by a full key we hold no event
// for. Until 2026-11 it did, and a monitor's word alone defined nodes,
// identities and reachability.
func TestMonitorNeverCreatesANode(t *testing.T) {
	for _, id := range []string{keyPrefix, fullKey} {
		n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
			Live:    1,
			Reports: []pushingest.MeshNodeReport{report(id, "SIERRA Arnold Summit", pollNow)},
		})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		assert.Empty(t, res.Events, "report for %s", id)
	}
}

// A node the mesh established (a stored event) that no advert or relay is
// presenting this tick stays present while a monitor is reaching it NOW, with
// the monitor's readings on it.
func TestMonitorHoldsAnEstablishedNode(t *testing.T) {
	n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA Arnold Summit", pollNow)},
	})
	res, err := n.Poll(testCtx(), established())
	require.NoError(t, err)
	require.Len(t, res.Events, 1)

	ev := res.Events[0]
	assert.Equal(t, "meshcore:"+fullKey, ev.GetId(), "the prefix resolves to the stored event")
	// Every mesh event stays on the `meshcore` source whichever input heard it: a
	// source_id that flipped as inputs came and went would mint a revision and
	// confuse the per-source sweep.
	assert.Equal(t, "meshcore", ev.GetProvenance().GetSourceId())
	admin := ev.GetMesh().GetTelemetry().GetAdmin()
	require.NotNil(t, admin)
	assert.InDelta(t, 4.14, admin.GetBatteryVolts().GetValue(), 0.001)
	assert.Equal(t, int64(150305), admin.GetPacketsSent())
	assert.Equal(t, gridv1.MeshReachability_REACHABLE, ev.GetMesh().GetReachability())

	t.Run("not one it cannot reach", func(t *testing.T) {
		n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
			Live: 1,
			Reports: []pushingest.MeshNodeReport{
				report(keyPrefix, "SIERRA Arnold Summit", pollNow.Add(-2*config.DefaultIngestUnreachableAfter))},
		})
		res, err := n.Poll(testCtx(), established())
		require.NoError(t, err)
		assert.Empty(t, res.Events, "neither the mesh nor the monitor shows it: the sweep decides")
	})
}

// A silent monitor (a restart, or a STALE reporter) says nothing about a node,
// so its last readings ride forward rather than blanking. Blanking minted a
// revision on every monitored node at every deploy.
func TestSilentMonitorCarriesReadingsForward(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "SIERRA Arnold Summit",
		HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
	}}}
	stored := storedMeshEvent(fullKey, tsProto(pollNow.Add(-time.Hour)))
	stored.GetMesh().Reachability = gridv1.MeshReachability_UNREACHABLE
	prior := &fakePrior{events: []*gridv1.Event{stored}}

	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{MonitorSilent: true})
	res, err := n.Poll(testCtx(), prior)
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	mesh := res.Events[0].GetMesh()
	assert.Equal(t, gridv1.MeshReachability_UNREACHABLE, mesh.GetReachability())
	assert.True(t, proto.Equal(stored.GetMesh().GetTelemetry().GetAdmin(), mesh.GetTelemetry().GetAdmin()))

	t.Run("a live monitor that no longer lists the node clears them", func(t *testing.T) {
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1})
		res, err := n.Poll(testCtx(), prior)
		require.NoError(t, err)
		mesh := res.Events[0].GetMesh()
		assert.Equal(t, gridv1.MeshReachability_MESH_REACHABILITY_UNSPECIFIED, mesh.GetReachability())
		assert.Nil(t, mesh.GetTelemetry().GetAdmin())
	})
}

// Identity is the advert's. With no advert this tick the stored identity
// rides forward; the monitor's label is not allowed to rename the node (it
// did, on every restart: "SIERRA Eagle One" over the advert's "SIERRA Eagle One 🦅").
func TestMonitorLabelNeverRenamesANode(t *testing.T) {
	stored := storedMeshEvent(fullKey, nil)
	stored.GetMesh().Name = "SIERRA Eagle One 🦅"
	stored.GetMesh().NodeType = meshcore.RoleRepeater
	n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA Eagle One", pollNow)},
	})
	res, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.Equal(t, "SIERRA Eagle One 🦅", res.Events[0].GetMesh().GetName())
	assert.Equal(t, meshcore.RoleRepeater, res.Events[0].GetMesh().GetNodeType())
}

// TestPushOnlyTickKeepsStoredPosition pins the rule that a tick which learns
// nothing about WHERE a node is leaves its stored position alone.
//
// This shipped wrong from the day the push stream went live (2026-09-15) until
// 2026-10-09. The SIERRA backbone repeaters advertise about once a day and sit
// in the registry snapshot for 14h of it (graceFloor); for the rest of the day
// the monitor was the only input, and the event was rebuilt with NO geometry —
// which detached it from every place, dropped it from every place-scoped map
// and summary, and minted a revision, with another when the next advert put the
// position back. Lilac Park reached revision 40 that way and the Ebbetts Pass
// mesh map showed one of nine SIERRA repeaters, the one a distant gateway had
// happened to hear in the last 14 hours.
func TestPushOnlyTickKeepsStoredPosition(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "SIERRA Lilac Park",
		HasLocation: true, Lat: 38.2501, Lng: -120.3468,
		LastHeardAt: pollNow, Brokers: []string{"wss://mqtt.gomesh.dev:443/mqtt"},
	}}}
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA Lilac Park", pollNow)},
	})

	// Tick 1: a bridge heard the node, so its advert supplies the position.
	first, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, first.Events, 1)
	stored := first.Events[0]
	require.NotNil(t, stored.GetGeometry(), "the advert supplies the location")

	// Tick 2: the node has aged out of the registry's presence window (the
	// snapshot no longer carries it) while the monitor still reaches it.
	reg.nodes = nil
	second, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
	require.NoError(t, err)
	require.Len(t, second.Events, 1)
	ev := second.Events[0]
	require.Equal(t, stored.GetId(), ev.GetId(), "the prefix resolves to the stored event")

	assert.True(t, proto.Equal(stored.GetGeometry(), ev.GetGeometry()),
		"a report carries no coordinates; the stored position rides forward, not nil")
	assert.Equal(t, store.ContentHash(stored), store.ContentHash(ev),
		"a tick that learned nothing new about the node must not mint a revision")
}

// A node only an operator's monitor knows — one that has NEVER advertised a
// location — stays place-less: there is no stored position to carry.
func TestPushOnlyNodeNeverLocatedStaysPlaceless(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1}
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(fullKey, "SIERRA Snowshoe Lake", pollNow)},
	})
	stored := NewEvent("meshcore:"+fullKey, gridv1.Layer_MESH, gridv1.Severity_INFO,
		gridv1.EventStatus_ACTIVE, "SIERRA Snowshoe Lake (repeater)")
	res, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.Nil(t, res.Events[0].GetGeometry(), "nothing stored, nothing invented")
}

// A node only an operator's monitor knows publishes NO signal readings — not
// zeroed ones.
//
// This shipped wrong: the signal fields were bare scalars, so the gateway's
// EmitUnpopulated marshaler rendered an unheard node as `snr: 0, rssi: 0,
// hopCount: 0` — 0 dB, heard DIRECT, for a node no bridge has ever heard. Three
// of nine monitored repeaters were in exactly that state on 2026-09-15. The
// fields are wrapper types now, and this is the test that keeps them that way:
// the assertion is on NIL, not on zero.
func TestMonitorOnlyNodePublishesNoSignalReadings(t *testing.T) {
	// No MQTT state at all for this node: the registry is live but has not heard it.
	reg := &fakeMeshRegistry{connected: 1}
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA BigPratherMeadow", pollNow)},
	})

	res, err := n.Poll(testCtx(), established())
	require.NoError(t, err)
	require.Len(t, res.Events, 1)

	tel := res.Events[0].GetMesh().GetTelemetry()
	require.NotNil(t, tel)
	assert.Nil(t, tel.Snr, "no bridge heard it: SNR is unknown, not 0 dB")
	assert.Nil(t, tel.Rssi, "no bridge heard it: RSSI is unknown, not 0 dBm")
	assert.Nil(t, tel.HopCount, "no bridge heard it: hop count is unknown, not heard-direct")
	assert.Nil(t, tel.LastAdvertAt)
	assert.Empty(t, tel.GetGateways())
	// ...while what the monitor DID read is present and unaffected.
	assert.InDelta(t, 4.14, tel.GetAdmin().GetBatteryVolts().GetValue(), 0.001)
}

// TestPushAndMQTTDeduplicateToOneEvent is the headline requirement: the same
// node seen both ways must be ONE event, not two.
func TestPushAndMQTTDeduplicateToOneEvent(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "Arnold Summit",
		HasLocation: true, Lat: 38.137412, Lng: -120.457934,
		SNR: 4.5, RSSI: -93, LastHeardAt: pollNow.Add(-time.Minute), HasSignal: true,
	}}}
	// The monitor knows the node only by an 8-byte prefix of its public key.
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA Arnold Summit", pollNow)},
	})

	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, res.Events, 1, "prefix must resolve against the advert catalog, not mint a second event")

	ev := res.Events[0]
	assert.Equal(t, "meshcore:"+fullKey, ev.GetId())
	// Identity precedence is by input class: the signed advert wins the name.
	assert.Equal(t, "Arnold Summit", ev.GetMesh().GetName())
	assert.NotNil(t, ev.GetGeometry(), "the advert supplies the location the report lacks")
	// Both inputs' telemetry rides on the one event.
	assert.InDelta(t, 4.5, ev.GetMesh().GetTelemetry().GetSnr().GetValue(), 0.001)
	assert.InDelta(t, 4.14, ev.GetMesh().GetTelemetry().GetAdmin().GetBatteryVolts().GetValue(), 0.001)
}

func TestAmbiguousPrefixDoesNotMerge(t *testing.T) {
	// Two known nodes share the reported prefix. Attaching a repeater's battery
	// reading to the WRONG repeater is worse than leaving it unattached, so the
	// report attaches to neither (and, being no node of its own, mints none).
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{
		{PubKey: keyPrefix + "1111111111111111111111111111111111111111111111aa", Role: meshcore.RoleRepeater,
			HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow},
		{PubKey: keyPrefix + "2222222222222222222222222222222222222222222222bb", Role: meshcore.RoleRepeater,
			HasLocation: true, Lat: 38.2, Lng: -120.5, LastHeardAt: pollNow},
	}}
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Ambiguous", pollNow)},
	})
	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, res.Events, 2, "the two adverts, and no event for the unresolved report")
	for _, ev := range res.Events {
		assert.Nil(t, ev.GetMesh().GetTelemetry().GetAdmin(), "%s: attached to neither", ev.GetId())
	}
}

// TestPrefixResolvesAgainstStoredEvents covers the MQTT-down / MQTT-disabled
// case: a full key, once learned, stays known through the store.
func TestPrefixResolvesAgainstStoredEvents(t *testing.T) {
	prior := &fakePrior{events: []*gridv1.Event{storedMeshEvent(fullKey, nil)}}
	n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
	})
	res, err := n.Poll(testCtx(), prior)
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.Equal(t, "meshcore:"+fullKey, res.Events[0].GetId())
}

// TestPromotionSupersedesPrefixEvent covers the handover: a node known only by
// prefix acquires its proper id once a bridge finally hears it.
func TestPromotionSupersedesPrefixEvent(t *testing.T) {
	prior := &fakePrior{events: []*gridv1.Event{storedMeshEvent(keyPrefix, nil)}}
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "Arnold Summit",
		HasLocation: true, Lat: 38.137412, Lng: -120.457934, LastHeardAt: pollNow,
	}}}
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
	})

	res, err := n.Poll(testCtx(), prior)
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.Equal(t, "meshcore:"+fullKey, res.Events[0].GetId())
	// Positive evidence — we can name the successor — so the old id retires
	// immediately instead of drawing the same node twice for the whole grace.
	assert.Equal(t, []string{"meshcore:" + keyPrefix}, res.Superseded)
}

func TestReachabilityHysteresis(t *testing.T) {
	window := config.DefaultIngestUnreachableAfter
	cases := []struct {
		name    string
		success time.Time
		attempt time.Time
		want    gridv1.MeshReachability
	}{
		{"fresh success", pollNow.Add(-time.Minute), pollNow, gridv1.MeshReachability_REACHABLE},
		{"one missed poll", pollNow.Add(-window + time.Minute), pollNow, gridv1.MeshReachability_REACHABLE},
		{"sustained outage", pollNow.Add(-window - time.Minute), pollNow, gridv1.MeshReachability_UNREACHABLE},
		{"never reached", time.Time{}, pollNow, gridv1.MeshReachability_UNREACHABLE},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
				PubKey: fullKey, Role: meshcore.RoleRepeater,
				HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
			}}}
			n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
				Live: 1,
				Reports: []pushingest.MeshNodeReport{report(keyPrefix, "N", tc.success, func(r *pushingest.MeshNodeReport) {
					r.LastAttempt = tc.attempt
				})},
			})
			res, err := n.Poll(testCtx(), &fakePrior{})
			require.NoError(t, err)
			assert.Equal(t, tc.want, res.Events[0].GetMesh().GetReachability())
		})
	}

	t.Run("no monitor is not unreachable", func(t *testing.T) {
		// A node nobody checks must not render as one that is down.
		reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
			PubKey: fullKey, Role: meshcore.RoleRepeater,
			HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
		}}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		assert.Equal(t, gridv1.MeshReachability_MESH_REACHABILITY_UNSPECIFIED,
			res.Events[0].GetMesh().GetReachability())
	})
}

// TestTelemetryChurnMintsNoRevision is the property that makes a 5-minute
// reporting cadence affordable: moving counters must not change the content
// hash.
func TestTelemetryChurnMintsNoRevision(t *testing.T) {
	first := pushNormalizer(t, nil, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
	})
	res1, err := first.Poll(testCtx(), established())
	require.NoError(t, err)

	// Same node, a later report: every counter has moved and the battery drifted.
	second := pushNormalizer(t, nil, pushingest.MeshSnapshot{
		Live: 1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow, func(r *pushingest.MeshNodeReport) {
			r.Telemetry.BatteryVolts = wrapperspb.Double(3.97)
			r.Telemetry.PacketsSent = 150999
			r.ReportedAt = pollNow.Add(5 * time.Minute)
		})},
	})
	res2, err := second.Poll(testCtx(), established())
	require.NoError(t, err)

	assert.Equal(t, store.ContentHash(res1.Events[0]), store.ContentHash(res2.Events[0]),
		"telemetry is hash-excluded; a report that only moves counters must not mint a revision")
}

// TestReachabilityIsHashed is the deliberate exception to the rule above: a
// repeater going down IS history.
func TestReachabilityIsHashed(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater,
		HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
	}}}
	up := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
	})
	resUp, err := up.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)

	down := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live: 1,
		Reports: []pushingest.MeshNodeReport{
			report(keyPrefix, "Arnold", pollNow.Add(-2*config.DefaultIngestUnreachableAfter))},
	})
	resDown, err := down.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)

	assert.NotEqual(t, store.ContentHash(resUp.Events[0]), store.ContentHash(resDown.Events[0]),
		"a repeater going unreachable must be a revision, not silent state")
}

func TestForceWriteCoalescesTelemetryPersistence(t *testing.T) {
	interval := config.DefaultIngestTelemetryPersistInterval

	t.Run("new event is not forced", func(t *testing.T) {
		reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
			PubKey: fullKey, Role: meshcore.RoleRepeater,
			HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
		}}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
			Live:    1,
			Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
		})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		require.Len(t, res.Events, 1)
		assert.Empty(t, res.ForceWrite, "a new event takes the normal write path anyway")
	})

	t.Run("fresh stored sample is not rewritten", func(t *testing.T) {
		stored := storedMeshEvent(fullKey, tsProto(pollNow.Add(-interval/2)))
		n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
			Live:    1,
			Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
		})
		res, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
		require.NoError(t, err)
		assert.Empty(t, res.ForceWrite, "coalescing is what keeps this from being a write per tick")
	})

	t.Run("stale stored sample is rewritten", func(t *testing.T) {
		stored := storedMeshEvent(fullKey, tsProto(pollNow.Add(-interval-time.Minute)))
		n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
			Live:    1,
			Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
		})
		res, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
		require.NoError(t, err)
		// Without this the hash-equal event would be skipped by shouldUpsert and
		// the battery reading would never reach the store at all.
		assert.Equal(t, []string{"meshcore:" + fullKey}, res.ForceWrite)
	})

	t.Run("first sample for an existing node is rewritten", func(t *testing.T) {
		stored := storedMeshEvent(fullKey, nil)
		n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
			Live:    1,
			Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
		})
		res, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
		require.NoError(t, err)
		assert.Equal(t, []string{"meshcore:" + fullKey}, res.ForceWrite)
	})
}

// TestFailLoudAcrossInputs pins the generalized invariant: hard-fail only when
// EVERY input is gone; suppress the sweep when some are.
func TestFailLoudAcrossInputs(t *testing.T) {
	t.Run("no broker and no live reporter is a hard error", func(t *testing.T) {
		n := pushNormalizer(t, &fakeMeshRegistry{connected: 0}, pushingest.MeshSnapshot{Live: 0})
		_, err := n.Poll(testCtx(), &fakePrior{})
		require.Error(t, err, "an empty snapshot from OUR outage must never read as an empty mesh")
	})

	t.Run("MQTT down but a reporter live still reports", func(t *testing.T) {
		n := pushNormalizer(t, &fakeMeshRegistry{connected: 0}, pushingest.MeshSnapshot{
			Live:          1,
			SuppressSweep: true,
			Reports:       []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
		})
		res, err := n.Poll(testCtx(), established())
		require.NoError(t, err)
		assert.Len(t, res.Events, 1)
		// The nodes missing from this snapshot are missing for our reason.
		assert.Equal(t, []string{"meshcore"}, res.SweepSuppress)
	})

	t.Run("a stale forwarder suppresses the sweep", func(t *testing.T) {
		reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
			PubKey: fullKey, Role: meshcore.RoleRepeater,
			HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
		}}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1, SuppressSweep: true})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		assert.Equal(t, []string{"meshcore"}, res.SweepSuppress)
	})
}

// TestDeafBrokerFailsTheMeshSource pins the broker half of the fail-loud rule.
//
// Before it, a broker that had stopped delivering was invisible whenever a
// monitor was live: the registry counted a reconnecting client as connected,
// nothing read the message clock, and Poll's hard error needs EVERY input dead.
// So the poll succeeded with only the monitor's nodes, the sweep expired every
// node only the broker hears, and /api/v1/sources said OK — for six days from
// 2026-10-03, ~680 expirations. A configured broker that is not delivering is
// now a PerSource failure on `meshcore`, which keeps the sweep and the
// last-seen refresh off and shows on the source row.
func TestDeafBrokerFailsTheMeshSource(t *testing.T) {
	located := meshcore.NodeState{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "SIERRA Arnold Summit",
		HasLocation: true, Lat: 38.3016, Lng: -120.3203, LastHeardAt: pollNow,
	}

	t.Run("the only broker deaf, monitor live: the monitor still reports, the source fails", func(t *testing.T) {
		reg := &fakeMeshRegistry{down: 1, nodes: []meshcore.NodeState{located}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
			Live:      1,
			Reporters: []pushingest.ReporterHealth{{ID: "alan-pi", State: pushingest.ReporterOK}},
			Reports:   []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA Arnold Summit", pollNow)},
		})
		res, err := n.Poll(testCtx(), established())
		require.NoError(t, err, "a live monitor is still an input")

		require.Len(t, res.Events, 1)
		assert.Nil(t, res.Events[0].GetGeometry(),
			"no broker delivering: the registry snapshot is what we heard before going deaf, so it is left out")
		srcErr := res.PerSource["meshcore"]
		require.Error(t, srcErr, "the sweep must not run on a snapshot our outage emptied")
		assert.Contains(t, srcErr.Error(), "1 of 1 MQTT brokers not delivering")
		assert.Contains(t, srcErr.Error(), "wss://down-0.example not connected")
		assert.NoError(t, res.PerSource["alan-pi"], "the monitor's own row is healthy")
	})

	t.Run("one of two brokers deaf: the live one's nodes land, the source still fails", func(t *testing.T) {
		reg := &fakeMeshRegistry{connected: 1, down: 1, nodes: []meshcore.NodeState{located}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		require.Len(t, res.Events, 1)
		assert.NotNil(t, res.Events[0].GetGeometry())
		srcErr := res.PerSource["meshcore"]
		require.Error(t, srcErr, "nodes only the deaf broker hears are missing for our reason")
		assert.Contains(t, srcErr.Error(), "1 of 2 MQTT brokers not delivering")
	})

	t.Run("broker deaf, forwarder live: the snapshot is current, the source still fails", func(t *testing.T) {
		reg := &fakeMeshRegistry{down: 1, nodes: []meshcore.NodeState{located}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{PacketLive: 1})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		require.Len(t, res.Events, 1)
		assert.NotNil(t, res.Events[0].GetGeometry(), "a forwarder is a live door into the registry")
		assert.Error(t, res.PerSource["meshcore"])
	})

	t.Run("broker deaf and nothing else live is a hard error that names it", func(t *testing.T) {
		n := pushNormalizer(t, &fakeMeshRegistry{down: 1}, pushingest.MeshSnapshot{})
		_, err := n.Poll(testCtx(), &fakePrior{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "wss://down-0.example not connected")
	})

	t.Run("every broker delivering is clean", func(t *testing.T) {
		reg := &fakeMeshRegistry{connected: 2, nodes: []meshcore.NodeState{located}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		assert.NoError(t, res.PerSource["meshcore"])
		assert.Empty(t, res.SweepSuppress)
	})
}

func TestReporterHealthMapsToSourceRows(t *testing.T) {
	n := pushNormalizer(t, nil, pushingest.MeshSnapshot{
		Live: 1,
		Reporters: []pushingest.ReporterHealth{
			{ID: "ok-one", State: pushingest.ReporterOK},
			{ID: "never", State: pushingest.ReporterUnknown},
			{ID: "silent", State: pushingest.ReporterStale, LastAcceptedAt: pollNow.Add(-time.Hour)},
		},
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Arnold", pollNow)},
	})
	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)

	assert.NoError(t, res.PerSource["ok-one"])
	// A monitor that was never set up is not a healthy feed — RecordAttempt(nil)
	// would paint it green on /api/v1/sources.
	assert.Error(t, res.PerSource["never"])
	assert.Error(t, res.PerSource["silent"])
}

func TestSourceIDsIncludeReporters(t *testing.T) {
	n := pushNormalizer(t, nil, pushingest.MeshSnapshot{})
	assert.Equal(t, []string{"meshcore", "alan-pi"}, n.SourceIDs())
}

// storedMeshEvent fabricates what the store would hold for a node, optionally
// carrying a previously persisted admin sample stamped at reportedAt.
func storedMeshEvent(key string, reportedAt *timestamppb.Timestamp) *gridv1.Event {
	ev := NewEvent("meshcore:"+key, gridv1.Layer_MESH, gridv1.Severity_INFO,
		gridv1.EventStatus_ACTIVE, "stored")
	ev.Provenance = NewProvenance("meshcore", "MeshCore Mesh", "", "")
	mesh := &gridv1.MeshDetail{PublicKey: key, Telemetry: &gridv1.MeshTelemetry{}}
	if reportedAt != nil {
		mesh.Telemetry.Admin = &gridv1.MeshAdminTelemetry{ReporterId: "alan-pi", ReportedAt: reportedAt}
	}
	ev.Detail = &gridv1.Event_Mesh{Mesh: mesh}
	return ev
}

// The archive gets one row per REPORT, keyed to the monitor's own clock — the
// event keeps only the latest reading, and only the archive can be graphed.
func TestPollProjectsTelemetrySamples(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "Arnold Summit",
		HasLocation: true, Lat: 38.137412, Lng: -120.457934,
		SNR: 4.5, RSSI: -93, LastHeardAt: pollNow.Add(-time.Minute), HasSignal: true,
	}}}
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{
		Live:    1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "SIERRA Arnold Summit", pollNow)},
	})

	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, res.MeshTelemetry, 1)

	s := res.MeshTelemetry[0]
	// Filed under the node's FULL key even though the monitor reported a prefix:
	// the projection runs after resolution, so one node keeps one history.
	assert.Equal(t, fullKey, s.PubKey)
	assert.Equal(t, pollNow.Unix(), s.ReportedAt.Unix(), "the monitor's stamp is the dedupe key")
	// The monitor's read stamps reach the archive, so it can tell a new read
	// from a repeated one and the API can return them.
	assert.Equal(t, pollNow.Unix(), s.LastSuccessAt.Unix())
	assert.Equal(t, pollNow.Unix(), s.LastAttemptAt.Unix())
	require.NotNil(t, s.BatteryVolts)
	assert.InDelta(t, 4.14, *s.BatteryVolts, 0.001)
	assert.Equal(t, int64(150305), s.PacketsSent)
	// A gauge the monitor did not read stays nil all the way into the archive.
	assert.Nil(t, s.Humidity)

	// A report whose last success was not a read (the node sent telemetry by
	// itself, or only answered) offers the read its values come from, under
	// that read's time: the first report after a read may already say "push".
	// With no read time there is no sample. What the node sent goes to its
	// own archive, from the report's list.
	readAt := pollNow.Add(-40 * time.Minute)
	for _, how := range []string{pushingest.HowPush, pushingest.HowAlive} {
		for _, known := range []bool{true, false} {
			np := pushNormalizer(t, &fakeMeshRegistry{connected: 1, nodes: reg.nodes}, pushingest.MeshSnapshot{
				Live: 1,
				Reports: []pushingest.MeshNodeReport{report(fullKey, "SIERRA Arnold Summit", pollNow, func(r *pushingest.MeshNodeReport) {
					r.Telemetry.How = how
					if known {
						r.Telemetry.ReadAt = tsProto(readAt)
					}
					v := 3.9
					r.Pushed = []pushingest.PushedReading{{At: pollNow.Add(-3 * time.Minute), BatteryVolts: &v}}
				})},
			})
			resp, err := np.Poll(testCtx(), &fakePrior{})
			require.NoError(t, err)
			if known {
				require.Len(t, resp.MeshTelemetry, 1, how)
				assert.Equal(t, readAt.Unix(), resp.MeshTelemetry[0].LastSuccessAt.Unix())
				assert.Equal(t, int64(150305), resp.MeshTelemetry[0].PacketsSent)
			} else {
				assert.Empty(t, resp.MeshTelemetry, how)
			}
			require.Len(t, resp.MeshPushed, 1, how)
			assert.Equal(t, fullKey, resp.MeshPushed[0].PubKey)
			assert.Equal(t, "alan-pi", resp.MeshPushed[0].Reporter)
			assert.Equal(t, pollNow.Add(-3*time.Minute).Unix(), resp.MeshPushed[0].At.Unix())
			assert.InDelta(t, 3.9, *resp.MeshPushed[0].BatteryVolts, 1e-9)
			// The event keeps the whole reading, and says what the success was.
			assert.Equal(t, how, resp.Events[0].GetMesh().GetTelemetry().GetAdmin().GetHow())
		}
	}

	// Two monitors: the event shows, and the archive gets, the one whose
	// values were READ last, whichever reached the node last.
	two := func(alanRead, relayRead time.Time) *PollResult {
		both := pushNormalizer(t, &fakeMeshRegistry{connected: 1, nodes: reg.nodes}, pushingest.MeshSnapshot{
			Live: 2,
			Reports: []pushingest.MeshNodeReport{
				report(fullKey, "SIERRA Arnold Summit", alanRead),
				report(fullKey, "SIERRA Arnold Summit", pollNow, func(r *pushingest.MeshNodeReport) {
					r.ReporterID, r.Telemetry.ReporterId, r.Telemetry.How = "relay", "relay", pushingest.HowAlive
					r.Telemetry.ReadAt = tsProto(relayRead)
				}),
			},
		})
		res, err := both.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		require.Len(t, res.MeshTelemetry, 1)
		assert.Equal(t, gridv1.MeshReachability_REACHABLE, res.Events[0].GetMesh().GetReachability())
		return res
	}
	// The relay's answer a moment ago read nothing; the other monitor's read
	// is newer than the relay's.
	res1 := two(pollNow.Add(-time.Minute), pollNow.Add(-50*time.Minute))
	assert.Equal(t, "alan-pi", res1.MeshTelemetry[0].Reporter)
	// The other monitor has not read the node for three days; the relay did
	// 50 minutes ago.
	res3 := two(pollNow.Add(-72*time.Hour), pollNow.Add(-50*time.Minute))
	assert.Equal(t, "relay", res3.MeshTelemetry[0].Reporter)
	assert.Equal(t, pollNow.Add(-50*time.Minute).Unix(), res3.MeshTelemetry[0].LastSuccessAt.Unix())
	assert.Equal(t, "alive", res3.Events[0].GetMesh().GetTelemetry().GetAdmin().GetHow())

	// A node with no monitor contributes no row — an archive of nothing is not
	// a row of zeros.
	reg2 := &fakeMeshRegistry{connected: 1, nodes: reg.nodes}
	n2 := pushNormalizer(t, reg2, pushingest.MeshSnapshot{Live: 1})
	res2, err := n2.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	assert.Empty(t, res2.MeshTelemetry)
}

// TestPacketForwarderKeepsTheRegistryInPlay pins the mesh.packet half of the
// fail-loud rule: a live forwarder is a door into the registry, so its snapshot
// is current with every broker down — and with every door shut the poll still
// fails hard.
func TestPacketForwarderKeepsTheRegistryInPlay(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 0, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "SIERRA Camp Connell",
		HasLocation: true, Lat: 38.3101, Lng: -120.278, LastHeardAt: pollNow,
		Brokers: []string{"reporter:alan-pi"},
	}}}

	t.Run("brokers down, forwarder live: the snapshot is emitted", func(t *testing.T) {
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{PacketLive: 1})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		require.Len(t, res.Events, 1)
		ev := res.Events[0]
		assert.Equal(t, "meshcore:"+fullKey, ev.GetId())
		assert.NotNil(t, ev.GetGeometry(), "the forwarded advert carried the position")
		assert.Empty(t, res.SweepSuppress, "a live door is not a degraded one")
		// Provenance names the forwarder's operator the way it names a broker's.
		assert.Equal(t, "MeshCore community mesh via Alan's repeater monitor", ev.GetProvenance().GetAttribution())
	})

	t.Run("brokers down, forwarder stale: nothing current, sweep suppressed", func(t *testing.T) {
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1, SuppressSweep: true})
		res, err := n.Poll(testCtx(), &fakePrior{})
		require.NoError(t, err)
		assert.Empty(t, res.Events, "a snapshot nobody is feeding is only what was heard before we went deaf")
		assert.Equal(t, []string{"meshcore"}, res.SweepSuppress)
	})

	t.Run("every door shut is a hard error", func(t *testing.T) {
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{})
		_, err := n.Poll(testCtx(), &fakePrior{})
		require.Error(t, err)
	})
}

// A reporter on both streams is one reporter: one source row, one health entry.
func TestReporterOnBothStreamsIsOneSourceRow(t *testing.T) {
	n := pushNormalizer(t, &fakeMeshRegistry{connected: 1}, pushingest.MeshSnapshot{
		Reporters:       []pushingest.ReporterHealth{{ID: "alan-pi", State: pushingest.ReporterOK}},
		PacketReporters: []pushingest.ReporterHealth{{ID: "alan-pi", State: pushingest.ReporterOK}},
		Live:            1,
		PacketLive:      1,
	})
	assert.Equal(t, []string{"meshcore", "alan-pi"}, n.SourceIDs())
	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, res.PerSource, 1)
	assert.NoError(t, res.PerSource["alan-pi"])
}

// enumerated is a report from our relay, which lists the shared repeaters
// their hosts explicitly added.
func enumerated(r *pushingest.MeshNodeReport) { r.ReporterID, r.Enumerates = "relay", true }

// A shadow repeater: its advert has no location. Heard passively it is
// dropped (it can't be geofenced); listed by an enumerating reporter it is
// admitted, with no geometry: its position is never invented or published.
func TestEnumeratedLocationlessNodeIsAdmittedWithoutGeometry(t *testing.T) {
	shadow := meshcore.NodeState{PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "Shadow",
		LastHeardAt: pollNow.Add(-time.Minute)}
	reg := func() *fakeMeshRegistry {
		return &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{shadow}}
	}

	// Passive: dropped.
	n := pushNormalizer(t, reg(), pushingest.MeshSnapshot{Live: 1})
	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	assert.Empty(t, res.Events, "a locationless advert heard passively")

	// Listed by a monitor that doesn't enumerate: still dropped.
	n = pushNormalizer(t, reg(), pushingest.MeshSnapshot{Live: 1,
		Reports: []pushingest.MeshNodeReport{report(fullKey, "Shadow", pollNow)}})
	res, err = n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	assert.Empty(t, res.Events, "a non-enumerating monitor's list doesn't admit it")

	// Enumerated: admitted, placeless, with the monitor's readings.
	n = pushNormalizer(t, reg(), pushingest.MeshSnapshot{Live: 1,
		Reports: []pushingest.MeshNodeReport{report(fullKey, "Shadow", pollNow, enumerated)}})
	res, err = n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	ev := res.Events[0]
	assert.Equal(t, "meshcore:"+fullKey, ev.GetId())
	assert.Equal(t, "Shadow", ev.GetMesh().GetName(), "the signed advert names it")
	assert.Nil(t, ev.GetGeometry(), "no location is invented")
	assert.InDelta(t, 4.14, ev.GetMesh().GetTelemetry().GetAdmin().GetBatteryVolts().GetValue(), 0.001)

	// A prefix isn't an enumeration: only a full key admits a node.
	n = pushNormalizer(t, reg(), pushingest.MeshSnapshot{Live: 1,
		Reports: []pushingest.MeshNodeReport{report(keyPrefix, "Shadow", pollNow, enumerated)}})
	res, err = n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	assert.Empty(t, res.Events)
}

// An enumerated node outside the geofence (an island elsewhere) is admitted
// with the location its advert gives.
func TestEnumeratedNodeOutsideTheGeofence(t *testing.T) {
	far := meshcore.NodeState{PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "Far Island",
		HasLocation: true, Lat: 47.6, Lng: -122.3, LastHeardAt: pollNow.Add(-time.Minute)}
	n := pushNormalizer(t, &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{far}}, pushingest.MeshSnapshot{Live: 1})
	res, err := n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	assert.Empty(t, res.Events, "outside the fence, heard passively")

	n = pushNormalizer(t, &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{far}}, pushingest.MeshSnapshot{Live: 1,
		Reports: []pushingest.MeshNodeReport{report(fullKey, "Far Island", pollNow, enumerated)}})
	res, err = n.Poll(testCtx(), &fakePrior{})
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.NotNil(t, res.Events[0].GetGeometry())
}

// A shared repeater the relay can't reach keeps its event with its last
// readings, shown UNREACHABLE. On 2026-11-07 its gateway's node lost power
// and, 45 minutes later, SIERRA Mission Outpost's event went blank: no
// readings, no advert stamp.
func TestUnreachableMonitoredNodeKeepsItsLastReadings(t *testing.T) {
	lastOK := pollNow.Add(-2 * time.Hour)
	stored := storedMeshEvent(fullKey, tsProto(lastOK))
	stored.GetMesh().Telemetry.LastAdvertAt = tsProto(pollNow.Add(-3 * time.Hour))
	prior := &fakePrior{events: []*gridv1.Event{stored}}

	check := func(t *testing.T, ev *gridv1.Event) {
		t.Helper()
		mesh := ev.GetMesh()
		assert.Equal(t, gridv1.MeshReachability_UNREACHABLE, mesh.GetReachability())
		admin := mesh.GetTelemetry().GetAdmin()
		require.NotNil(t, admin, "the last readings stay")
		assert.Equal(t, lastOK, admin.GetLastSuccessAt().AsTime())
		assert.InDelta(t, 4.14, admin.GetBatteryVolts().GetValue(), 0.001)
		assert.Equal(t, pollNow.Add(-3*time.Hour), mesh.GetTelemetry().GetLastAdvertAt().AsTime(), "and so does the advert stamp")
	}

	t.Run("a shared repeater the relay still lists", func(t *testing.T) {
		n := pushNormalizer(t, nil, pushingest.MeshSnapshot{Live: 1, Reports: []pushingest.MeshNodeReport{
			report(fullKey, "SIERRA Mission Outpost", lastOK, func(r *pushingest.MeshNodeReport) { r.Enumerates = true })}})
		res, err := n.Poll(testCtx(), prior)
		require.NoError(t, err)
		require.Len(t, res.Events, 1, "held: a host asked us to watch it")
		check(t, res.Events[0])
	})

	t.Run("another monitor's node kept present by relays", func(t *testing.T) {
		reg := &fakeMeshRegistry{connected: 1, relays: map[string]time.Time{fullKey: pollNow.Add(-time.Minute)}}
		stored := proto.Clone(stored).(*gridv1.Event)
		stored.Geometry = &gridv1.Geometry{Centroid: &gridv1.LatLng{Lat: 38.1, Lng: -120.4}}
		n := pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1, Reports: []pushingest.MeshNodeReport{
			report(fullKey, "SIERRA Arnold Summit", lastOK)}})
		res, err := n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
		require.NoError(t, err)
		require.Len(t, res.Events, 1)
		check(t, res.Events[0])
	})
}

// The gateways a node is read through are every monitor's, not only the one
// with the freshest reading, and ride forward while a monitor is silent.
func TestReadViaIsTheUnionAndSurvivesASilentMonitor(t *testing.T) {
	reg := &fakeMeshRegistry{connected: 1, nodes: []meshcore.NodeState{{
		PubKey: fullKey, Role: meshcore.RoleRepeater, Name: "SIERRA Arnold Summit",
		HasLocation: true, Lat: 38.1, Lng: -120.4, LastHeardAt: pollNow,
	}}}
	relay := report(fullKey, "", pollNow.Add(-time.Minute), func(r *pushingest.MeshNodeReport) {
		r.ReporterID, r.ReadVia = "relay", []string{"bb02", "aa01"}
	})
	other := report(fullKey, "", pollNow, func(r *pushingest.MeshNodeReport) { r.ReadVia = []string{"aa01"} })
	n := pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 2, Reports: []pushingest.MeshNodeReport{relay, other}})
	res, err := n.Poll(testCtx(), established())
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.Equal(t, []string{"aa01", "bb02"}, res.Events[0].GetMesh().GetTelemetry().GetReadVia())

	// The relay goes quiet; the other monitor's report states no gateway.
	stored := res.Events[0]
	n = pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1, MonitorSilent: true,
		Reports: []pushingest.MeshNodeReport{report(fullKey, "", pollNow)}})
	res, err = n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
	require.NoError(t, err)
	assert.Equal(t, []string{"aa01", "bb02"}, res.Events[0].GetMesh().GetTelemetry().GetReadVia())

	// Every monitor live and none states a gateway: cleared.
	n = pushNormalizer(t, reg, pushingest.MeshSnapshot{Live: 1, Reports: []pushingest.MeshNodeReport{report(fullKey, "", pollNow)}})
	res, err = n.Poll(testCtx(), &fakePrior{events: []*gridv1.Event{stored}})
	require.NoError(t, err)
	assert.Empty(t, res.Events[0].GetMesh().GetTelemetry().GetReadVia())
}
