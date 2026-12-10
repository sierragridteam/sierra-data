package ingest

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
)

func originKey(prefix, fill string) string { return prefix + strings.Repeat(fill, 64-len(prefix)) }

func originNode(key, role string, status gridv1.EventStatus, tel *gridv1.MeshTelemetry) *gridv1.Event {
	at := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	return &gridv1.Event{
		Id: "meshcore:" + key, Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO, Status: status,
		Headline: "node " + key[:4], ObservedAt: timestamppb.New(at),
		Provenance: &gridv1.Provenance{SourceId: "meshcore", FetchedAt: timestamppb.New(at)},
		Detail:     &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{PublicKey: key, NodeType: role, Name: "node " + key[:4], Telemetry: tel}},
	}
}

// Which node a first hop is, and whether it is SIERRA's: a monitor's
// reading, a read path or the config list make a node SIERRA's; its name
// never does.
func TestHeardOriginNamer(t *testing.T) {
	monitored := originKey("51e2", "0")
	readVia := originKey("62f3", "0")
	listed := originKey("73a4", "0")
	stranger := originKey("07ab", "0")
	twinA, twinB := originKey("ccdd", "0"), originKey("ccdd", "1")
	companion := originKey("eeff", "0")
	events := []*gridv1.Event{
		originNode(monitored, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "alanpi"}}),
		originNode(readVia, "repeater", gridv1.EventStatus_EXPIRED, &gridv1.MeshTelemetry{ReadVia: []string{monitored}}),
		originNode(listed, "repeater", gridv1.EventStatus_ACTIVE, nil),
		originNode(stranger, "repeater", gridv1.EventStatus_ACTIVE, nil),
		originNode(twinA, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "relay"}}),
		originNode(twinB, "repeater", gridv1.EventStatus_EXPIRED, nil),
		originNode(companion, "companion", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "relay"}}),
		{Id: "meshcore:51e2", Detail: &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{NodeType: "repeater"}}}, // no full key: names nobody
	}
	name := HeardOriginNamer(events, map[string]bool{listed: true})
	for hop, want := range map[string]store.MeshHeardOrigin{
		"51e2":   store.MeshOriginViaSierra, // a monitor reads it
		"62f3":   store.MeshOriginViaSierra, // read through another repeater, expired
		"73a400": store.MeshOriginViaSierra, // grid.meshcore.sierraNodes, a 3-byte hop
		"07ab":   store.MeshOriginViaOther,
		"51":     store.MeshOriginUnknown, // a 1-byte hop, though only one node starts 51
		"ccdd":   store.MeshOriginUnknown, // two nodes carry it, one of them expired
		"eeff":   store.MeshOriginUnknown, // a companion repeats nothing
		"abcd":   store.MeshOriginUnknown, // nobody known
	} {
		assert.Equal(t, want, name(hop), "hop %s", hop)
	}
	// With no listed key the same node is another's.
	assert.Equal(t, store.MeshOriginViaOther, HeardOriginNamer(events, nil)("73a4"))
}

// The maintenance tick reads the stored nodes and the rollup classes with
// them: no caller has to set anything.
func TestMeshMaintenanceClassesHeardOrigins(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	seedSchedSources(t, st, "meshcore")
	ours, theirs, extra := originKey("51e2", "0"), originKey("07ab", "0"), originKey("73a4", "0")
	for _, ev := range []*gridv1.Event{
		originNode(ours, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "relay"}}),
		originNode(theirs, "repeater", gridv1.EventStatus_ACTIVE, nil),
		originNode(extra, "repeater", gridv1.EventStatus_ACTIVE, nil),
	} {
		_, err := st.UpsertEvent(ctx, ev)
		require.NoError(t, err)
	}
	const rx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	pkt := func(i int, path string) store.MeshHeardPacket {
		return store.MeshHeardPacket{Idx: i, HeardAt: h.Add(time.Duration(i+1) * time.Minute), Hash: strings.Repeat("0", 15) + string(rune('1'+i)),
			Route: 1, Kind: 5, Hops: len(path) / 4, HashSize: 2, Path: path, SNR: 5, RSSI: -90}
	}
	_, _, err := st.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: rx, Boot: "b", Seq: 1, From: h, To: h.Add(time.Hour),
		ReceivedAt: now.Add(-time.Minute), Packets: []store.MeshHeardPacket{pkt(0, "51e2"), pkt(1, "07ab"), pkt(2, "73a4"), pkt(3, "")}}})
	require.NoError(t, err)
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour,
		RollupRetention: time.Hour, TelemetryRetention: time.Hour, HeardRetention: 24 * time.Hour, SierraNodes: []string{strings.ToUpper(extra)}}})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(ctx)
	rows, err := st.MeshHeardOrigins(ctx, h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, store.MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 2, ViaOther: 1}, rows[0].Channel)
}
