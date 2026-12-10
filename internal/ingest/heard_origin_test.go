package ingest

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
	"github.com/sierragridteam/sierra-data/internal/storetest"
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

// monitored is a monitor's reading taken at the given time and reported
// just now: what counts is when the node was read.
func monitored(reporter string, read time.Time) *gridv1.MeshTelemetry {
	return &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: reporter,
		ReportedAt: timestamppb.New(time.Date(2026, 12, 10, 11, 59, 0, 0, time.UTC)), ReadAt: timestamppb.New(read), LastSuccessAt: timestamppb.New(read)}}
}

// Which node a first hop is, and whether it is SIERRA's: the config list,
// or an ACTIVE node a monitor reported within 7 days. Never its name, a
// read path alone, an old reading or an expired node.
func TestHeardOriginNamer(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	fresh, old := now.Add(-6*24*time.Hour), now.Add(-8*24*time.Hour)
	monitoredKey := originKey("51e2", "0")
	staleKey := originKey("52e2", "0")
	expiredKey := originKey("53e2", "0")
	readViaKey := originKey("62f3", "0")
	listed := originKey("73a4", "0")
	listedExpired := originKey("74a4", "0")
	stranger := originKey("07ab", "0")
	twinA, twinB := originKey("ccdd", "0"), originKey("ccdd", "1")
	companion := originKey("eeff", "0")
	blind := originKey("9911", "0")
	blindTwin, sighted := originKey("8822", "0"), originKey("8822", "1")
	listedNotRead, neverRead, legacy, pushed := originKey("a1a1", "0"), originKey("a2a2", "0"), originKey("a3a3", "0"), originKey("a4a4", "0")
	events := []*gridv1.Event{
		originNode(monitoredKey, "repeater", gridv1.EventStatus_ACTIVE, monitored("alanpi", fresh)),
		originNode(staleKey, "repeater", gridv1.EventStatus_ACTIVE, monitored("alanpi", old)),
		originNode(expiredKey, "repeater", gridv1.EventStatus_EXPIRED, monitored("relay", fresh)),
		originNode(readViaKey, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{ReadVia: []string{monitoredKey}}),
		originNode(listed, "repeater", gridv1.EventStatus_ACTIVE, nil),
		originNode(listedExpired, "repeater", gridv1.EventStatus_EXPIRED, nil),
		originNode(stranger, "repeater", gridv1.EventStatus_ACTIVE, nil),
		originNode(twinA, "repeater", gridv1.EventStatus_ACTIVE, monitored("relay", fresh)),
		originNode(twinB, "repeater", gridv1.EventStatus_EXPIRED, nil),
		originNode(companion, "companion", gridv1.EventStatus_ACTIVE, monitored("relay", fresh)),
		originNode(sighted, "repeater", gridv1.EventStatus_ACTIVE, monitored("relay", fresh)),
		// Listed in a report a minute ago, last read 8 days ago, and one
		// never read at all: reported is not read.
		originNode(listedNotRead, "repeater", gridv1.EventStatus_ACTIVE, monitored("relay", old)),
		originNode(neverRead, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "relay",
			ReportedAt: timestamppb.New(now.Add(-time.Minute)), LastAttemptAt: timestamppb.New(now.Add(-time.Minute))}}),
		// A reading stored before readAt existed: lastSuccessAt is the read.
		originNode(legacy, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "alanpi",
			ReportedAt: timestamppb.New(fresh), LastSuccessAt: timestamppb.New(fresh)}}),
		// A push since: reached yesterday, status read 8 days ago. The read time decides.
		originNode(pushed, "repeater", gridv1.EventStatus_ACTIVE, &gridv1.MeshTelemetry{Admin: &gridv1.MeshAdminTelemetry{ReporterId: "relay", How: "push",
			ReportedAt: timestamppb.New(now.Add(-time.Minute)), LastSuccessAt: timestamppb.New(now.Add(-24 * time.Hour)), ReadAt: timestamppb.New(old)}}),
		{Id: "meshcore:51e2", Detail: &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{NodeType: "repeater"}}}, // no full key: names nobody
	}
	unreadable := []string{"meshcore:" + blind, "meshcore:" + blindTwin, "meshcore:9911"}
	name := HeardOriginNamer(events, unreadable, map[string]bool{listed: true, listedExpired: true}, now)
	for hop, want := range map[string]store.MeshHeardOrigin{
		"51e2":   store.MeshOriginViaSierra, // a monitor read it 6 days ago
		"52e2":   store.MeshOriginViaOther,  // 8 days ago: not a node a monitor reads now
		"a1a1":   store.MeshOriginViaOther,  // still listed in every report, not read for 8 days
		"a2a2":   store.MeshOriginViaOther,  // listed and never read
		"a3a3":   store.MeshOriginViaSierra, // no readAt on the reading: lastSuccessAt, 6 days ago
		"a4a4":   store.MeshOriginViaOther,  // readAt 8 days ago, whatever lastSuccessAt says
		"53e2":   store.MeshOriginViaOther,  // expired: never SIERRA's on a reading
		"62f3":   store.MeshOriginViaOther,  // a read path is not a reading
		"73a400": store.MeshOriginViaSierra, // grid.meshcore.sierraNodes, a 3-byte hop
		"74a4":   store.MeshOriginViaSierra, // listed is listed, expired or not
		"07ab":   store.MeshOriginViaOther,
		"51":     store.MeshOriginUnknown, // a 1-byte hop, though only one node starts 51
		"ccdd":   store.MeshOriginUnknown, // two nodes carry it, one of them expired
		"eeff":   store.MeshOriginUnknown, // a companion repeats nothing
		"abcd":   store.MeshOriginUnknown, // nobody known
		"9911":   store.MeshOriginUnknown, // a node whose event cannot be read: there, and nobody's
		"8822":   store.MeshOriginUnknown, // it still makes a readable node's prefix ambiguous
	} {
		assert.Equal(t, want, name.FirstHop(hop), "hop %s", hop)
	}
	// With no listed key the same node is another's.
	assert.Equal(t, store.MeshOriginViaOther, HeardOriginNamer(events, nil, nil, now).FirstHop("73a4"))
	// Which paths are hops at all is relay credit's test.
	assert.True(t, name.PathIsHops(1, 5))
	assert.False(t, name.PathIsHops(1, 9), "a TRACE")
	assert.False(t, name.PathIsHops(2, 5), "a direct route")
}

func originTick(t *testing.T, st *store.Store, maint MeshMaintenance, now time.Time) {
	t.Helper()
	s := NewScheduler(st, SchedulerConfig{MeshMaintenance: maint})
	s.now = func() time.Time { return now }
	s.safeMeshMaintenance(testCtx())
}

func originMaint() MeshMaintenance {
	return MeshMaintenance{Interval: time.Hour, ObservationRetention: time.Hour, RollupRetention: time.Hour,
		TelemetryRetention: time.Hour, HeardRetention: 48 * time.Hour}
}

const originRx = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"

func originHeard(t *testing.T, st *store.Store, rx string, h, received time.Time, paths ...string) {
	t.Helper()
	w := store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: h.Unix(), From: h, To: h.Add(time.Hour), ReceivedAt: received}
	for i, path := range paths {
		w.Packets = append(w.Packets, store.MeshHeardPacket{Idx: i, HeardAt: h.Add(time.Duration(i+1) * time.Minute),
			Hash: fmt.Sprintf("%08x%08x", h.Unix(), i), Route: 1, Kind: 5, Hops: len(path) / 4, HashSize: 2, Path: path, SNR: 5, RSSI: -90})
	}
	_, _, err := st.InsertMeshHeard(testCtx(), []store.MeshHeardWindow{w})
	require.NoError(t, err)
}

// The maintenance tick reads the stored nodes and the rollup classes with
// them: no caller has to set anything.
func TestMeshMaintenanceClassesHeardOrigins(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	seedSchedSources(t, st, "meshcore")
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	ours, theirs, extra := originKey("51e2", "0"), originKey("07ab", "0"), originKey("73a4", "0")
	for _, ev := range []*gridv1.Event{
		originNode(ours, "repeater", gridv1.EventStatus_ACTIVE, monitored("relay", now.Add(-time.Hour))),
		originNode(theirs, "repeater", gridv1.EventStatus_ACTIVE, nil),
		originNode(extra, "repeater", gridv1.EventStatus_ACTIVE, nil),
	} {
		_, err := st.UpsertEvent(ctx, ev)
		require.NoError(t, err)
	}
	originHeard(t, st, originRx, h, now.Add(-time.Minute), "51e2", "07ab", "73a4", "")
	maint := originMaint()
	maint.SierraNodes = []string{strings.ToUpper(extra)}
	originTick(t, st, maint, now)
	rows, err := st.MeshHeardOrigins(ctx, h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, store.MeshHeardOriginCounts{FirstHand: 1, ViaSierra: 2, ViaOther: 1}, rows[0].Channel)
}

// A stored mesh event that cannot be read costs the origin of the paths
// that name it and nothing else: the forgotten radio's record still goes,
// the hours are still rolled up, the raw rows are still pruned, and the
// namer is built from the events that can be read.
func TestMeshMaintenanceSurvivesAnUnreadableMeshEvent(t *testing.T) {
	url := storetest.URL(t)
	st, err := store.Open(url)
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	ctx := testCtx()
	seedSchedSources(t, st, "meshcore")
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	broken, sound := originKey("51e2", "0"), originKey("07ab", "0")
	for _, key := range []string{broken, sound} {
		_, err = st.UpsertEvent(ctx, originNode(key, "repeater", gridv1.EventStatus_ACTIVE, monitored("relay", now.Add(-time.Hour))))
		require.NoError(t, err)
	}
	db, err := sql.Open("pgx", url)
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec(`UPDATE events SET proto = '\xffffffff' WHERE id = $1`, "meshcore:"+broken)
	require.NoError(t, err)

	const gone = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	old := h.Add(-72 * time.Hour) // past the 48 h retention
	originHeard(t, st, originRx, old, old.Add(time.Hour), "07ab")
	originHeard(t, st, originRx, h, now.Add(-time.Minute), "51e2", "07ab")
	originHeard(t, st, gone, h, now.Add(-time.Minute), "07ab")
	maint := originMaint()
	maint.HeardForget = []string{gone}
	originTick(t, st, maint, now)

	count := func(q string, args ...any) (n int) {
		t.Helper()
		require.NoError(t, db.QueryRow(q, args...).Scan(&n))
		return n
	}
	assert.Zero(t, count(`SELECT count(*) FROM mesh_heard WHERE receiver = $1`, gone), "the forgotten radio's rows")
	assert.Zero(t, count(`SELECT count(*) FROM mesh_heard_hourly WHERE receiver = $1`, gone))
	assert.Zero(t, count(`SELECT count(*) FROM mesh_heard WHERE heard_at < $1`, h.UnixMilli()), "rows past the retention are pruned")
	assert.Equal(t, 2, count(`SELECT count(*) FROM mesh_heard_hourly WHERE receiver = $1`, originRx), "both hours are rolled up")
	_, through, err := st.MeshHeardStream(ctx)
	require.NoError(t, err)
	assert.Equal(t, now.Truncate(time.Hour), through)
	rows, err := st.MeshHeardOrigins(ctx, h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, store.MeshHeardOriginCounts{ViaSierra: 1, Unknown: 1}, rows[0].Channel,
		"the readable node is named; the unreadable one's hop is unknown, not somebody else's")
}

// A Grid nobody reports heard packets to reads no mesh events on the tick:
// the namer is built only once there is a raw record to class.
func TestMeshMaintenanceBuildsNoNamerWithoutHeardRows(t *testing.T) {
	st := newSchedStore(t)
	ctx := testCtx()
	seedSchedSources(t, st, "meshcore")
	h := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	now := h.Add(90 * time.Minute)
	_, err := st.UpsertEvent(ctx, originNode(originKey("51e2", "0"), "repeater", gridv1.EventStatus_ACTIVE, monitored("relay", now.Add(-time.Hour))))
	require.NoError(t, err)
	originTick(t, st, originMaint(), now)
	// Had the tick built a namer, the store would class with it now.
	originHeard(t, st, originRx, h, now, "51e2")
	_, err = st.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now)
	require.NoError(t, err)
	rows, err := st.MeshHeardOrigins(ctx, h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Empty(t, rows, "no namer was set")
	// The next tick has rows to class, builds one, and classes the hour
	// the earlier rollup left.
	originTick(t, st, originMaint(), now.Add(time.Minute))
	rows, err = st.MeshHeardOrigins(ctx, h, h.Add(time.Hour))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, store.MeshHeardOriginCounts{ViaSierra: 1}, rows[0].Channel)

	// The radio is forgotten: that tick still has rows when it starts, the
	// one after has none, and the namer of the earlier ticks is not kept.
	maint := originMaint()
	maint.HeardForget = []string{originRx}
	originTick(t, st, maint, now.Add(2*time.Minute))
	originTick(t, st, maint, now.Add(3*time.Minute))
	const other = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	originHeard(t, st, other, h.Add(time.Hour), now.Add(4*time.Minute), "51e2")
	_, err = st.RollupMeshHeard(ctx, time.Time{}, time.Time{}, now.Add(2*time.Hour))
	require.NoError(t, err)
	rows, err = st.MeshHeardOrigins(ctx, h.Add(time.Hour), h.Add(2*time.Hour))
	require.NoError(t, err)
	require.Empty(t, rows, "the store's namer was cleared when no raw row was held")
}
