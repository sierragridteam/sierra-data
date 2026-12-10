package gridapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
)

const (
	pktD = "d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0" // listed, not listening at the time
	pktE = "e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0" // listed, listening, hears nothing
	pktG = "f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0" // listed, listening, lost records

	pktHashText  = "a100000000000000"
	pktHashDM    = "d100000000000000"
	pktHashAdv   = "ad00000000000000"
	pktHashCheck = "c400000000000000"
)

// pktRepeater stores a repeater's mesh event under a key with the prefix.
func pktRepeater(t *testing.T, s *Service, prefix, fill, name string) string {
	t.Helper()
	key := prefix + strings.Repeat(fill, 64-len(prefix))
	_, err := s.Store.UpsertEvent(context.Background(), &gridv1.Event{
		Id: "meshcore:" + key, Layer: gridv1.Layer_MESH, Severity: gridv1.Severity_INFO,
		Status: gridv1.EventStatus_ACTIVE, Headline: name + " (repeater)",
		ObservedAt: timestamppb.New(base.Add(-time.Hour)),
		Provenance: &gridv1.Provenance{SourceId: "meshcore", FetchedAt: timestamppb.New(base)},
		Detail:     &gridv1.Event_Mesh{Mesh: &gridv1.MeshDetail{PublicKey: key, NodeType: "repeater", Name: name}},
	})
	require.NoError(t, err)
	return key
}

func pktCopy(idx int, at time.Time, hash string, kind, route, hops, size int, path string) store.MeshHeardPacket {
	return store.MeshHeardPacket{Idx: idx, HeardAt: at, Hash: hash, Kind: kind, Route: route, Hops: hops, HashSize: size, Path: path, SNR: 6.5, RSSI: -88}
}

// The fixture, at t = 11:10 (base is 12:00):
//
//	the text   A via 51e2 then 8822 at t; A again via 07 (1 byte) at t+3s;
//	           B first-hand at t+1s; C (no mesh event), R (retired) and F
//	           (forgotten) at t.
//	a DM       same moment, flooded: A and B.
//	a trace, a request, an ack, a path: A.
//	an advert  not flooded, B alone at t+2min.
//	the text's hash again at t+10min: A alone.
//	a check    B sent it at t+20min, A heard it one hop out.
//
// A, B, E listen 11:00 to 12:00 whole; G too but lost a record; D listened
// 10:00 to 10:30 only.
func pktFixture(t *testing.T) (*Service, *GridServer, time.Time) {
	t.Helper()
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	s.Cfg.Grid.Meshcore.Retired = []config.MeshcoreRetiredNode{{Key: dlvR}}
	s.Cfg.Grid.Meshcore.HeardForget = []string{dlvF}
	dlvNode(t, s, dlvA, "Gateway A")
	dlvNodeAt(t, s, dlvB, "Gateway B", nil)
	dlvNode(t, s, dlvR, "Gateway R")
	dlvNode(t, s, dlvF, "Gateway F")
	dlvNode(t, s, pktD, "Gateway D")
	dlvNode(t, s, pktE, "Gateway E")
	dlvNode(t, s, pktG, "Gateway G")
	pktRepeater(t, s, "51e2", "1", "Ridge")
	pktRepeater(t, s, "8822", "2", "Twin One")
	pktRepeater(t, s, "8822", "3", "Twin Two")
	pktRepeater(t, s, "07", "4", "Lone Seven")

	h := base.Add(-time.Hour)
	at := h.Add(10 * time.Minute)
	win := func(rx string, from, to time.Time, lost int, p ...store.MeshHeardPacket) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: from.Unix(), From: from, To: to, Lost: lost, ReceivedAt: base, Packets: p}
	}
	dlvRoll(t, s, base.Add(time.Minute),
		win(dlvA, h, base, 0,
			pktCopy(0, at, pktHashText, 5, 1, 2, 2, "51e28822"),
			pktCopy(1, at.Add(3*time.Second), pktHashText, 5, 1, 1, 1, "07"),
			pktCopy(2, at, pktHashDM, 2, 1, 1, 2, "51e2"),
			pktCopy(3, at, "7100000000000000", 9, 1, 1, 2, "51e2"),
			pktCopy(4, at, "7200000000000000", 0, 1, 1, 2, "51e2"),
			pktCopy(5, at, "7300000000000000", 3, 1, 1, 2, "51e2"),
			pktCopy(6, at, "7400000000000000", 8, 1, 1, 2, "51e2"),
			pktCopy(7, at.Add(10*time.Minute), pktHashText, 5, 1, 0, 0, ""),
			pktCopy(8, at.Add(20*time.Minute+time.Second), pktHashCheck, 5, 1, 1, 2, "51e2")),
		win(dlvB, h, base, 0,
			pktCopy(0, at.Add(time.Second), pktHashText, 5, 1, 0, 0, ""),
			pktCopy(1, at, pktHashDM, 2, 1, 0, 0, ""),
			pktCopy(2, at.Add(2*time.Minute), pktHashAdv, 4, 2, 0, 0, "")),
		win(dlvC, h, base, 0, pktCopy(0, at, pktHashText, 5, 1, 0, 0, "")),
		win(dlvR, h, base, 0, pktCopy(0, at, pktHashText, 5, 1, 0, 0, "")),
		win(dlvF, h, base, 0, pktCopy(0, at, pktHashText, 5, 1, 0, 0, "")),
		win(pktD, h.Add(-time.Hour), h.Add(-30*time.Minute), 0),
		win(pktE, h, base, 0),
		win(pktG, h, base, 1),
	)
	_, err := s.Store.InsertMeshChecks(context.Background(), []store.MeshCheck{{ID: "7f3a9c21", Sender: dlvB, SentAt: at.Add(20 * time.Minute),
		Hash: pktHashCheck, Channel: "#sierra-test", ReceivedAt: base}})
	require.NoError(t, err)
	s.Now = func() time.Time { return base.Add(time.Minute) }
	return s, NewGridServer(s), at
}

func pktIDs(nodes []*gridv1.MeshPacketNode) []string {
	out := []string{}
	for _, n := range nodes {
		out = append(out, strings.TrimPrefix(n.GetId(), "meshcore:"))
	}
	return out
}

func TestListMeshPackets(t *testing.T) {
	_, g, at := pktFixture(t)
	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{})
	require.NoError(t, err)
	assert.False(t, list.GetTruncated())
	assert.Nil(t, list.GetKeptSince(), "nothing pruned yet")
	require.Len(t, list.GetPackets(), 4, "the check, the text's hash again, the advert, the text; nothing addressed to one node")

	check, again, advert, text := list.Packets[0], list.Packets[1], list.Packets[2], list.Packets[3]
	assert.Equal(t, gridv1.MeshPacketKind_RADIO_CHECK, check.GetKind())
	assert.Equal(t, pktHashCheck, check.GetHash())
	require.NotNil(t, check.GetCheck())
	assert.Equal(t, "7f3a9c21", check.GetCheck().GetId())
	assert.Equal(t, "meshcore:"+dlvB, check.GetCheck().GetSender().GetId())
	assert.Equal(t, "Gateway B", check.GetCheck().GetSender().GetName())
	assert.Equal(t, int32(1), check.GetMaxHops().GetValue())

	assert.Equal(t, pktHashText, again.GetHash(), "the same hash ten minutes on is another packet")
	assert.True(t, again.GetFirstHeardAt().AsTime().Equal(at.Add(10*time.Minute)))
	assert.Equal(t, int32(1), again.GetReceivers())
	assert.Nil(t, again.GetCheck())

	assert.Equal(t, gridv1.MeshPacketKind_ADVERT, advert.GetKind())
	assert.Equal(t, gridv1.MeshPacketRoute_NOT_FLOODED, advert.GetRoute())
	assert.Nil(t, advert.MaxHops, "not flooded: no hops to give, not zero")

	assert.Equal(t, pktHashText, text.GetHash())
	assert.Equal(t, gridv1.MeshPacketKind_CHANNEL_TEXT, text.GetKind())
	assert.Equal(t, gridv1.MeshPacketRoute_FLOOD, text.GetRoute())
	assert.True(t, text.GetFirstHeardAt().AsTime().Equal(at))
	assert.Equal(t, int32(2), text.GetReceivers(), "A and B: not the radio with no mesh event, the retired or the forgotten one")
	assert.Equal(t, int32(2), text.GetMaxHops().GetValue())

	for _, p := range list.GetPackets() {
		assert.NotEqual(t, pktHashDM, p.GetHash())
		assert.False(t, strings.HasPrefix(p.GetHash(), "7"), "a trace, a request, an ack and a path are addressed to one node")
	}

	// By kind: a check is not a channel text here, and the other way round.
	for kind, want := range map[gridv1.MeshPacketKind][]string{
		gridv1.MeshPacketKind_CHANNEL_TEXT: {pktHashText, pktHashText},
		gridv1.MeshPacketKind_RADIO_CHECK:  {pktHashCheck},
		gridv1.MeshPacketKind_ADVERT:       {pktHashAdv},
		gridv1.MeshPacketKind_CHANNEL_DATA: {},
	} {
		got, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Kind: kind})
		require.NoError(t, err)
		hashes := []string{}
		for _, p := range got.GetPackets() {
			hashes = append(hashes, p.GetHash())
		}
		assert.Equal(t, want, hashes, kind.String())
	}

	// A limit cuts at the newest and says so.
	two, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Limit: 2})
	require.NoError(t, err)
	require.Len(t, two.GetPackets(), 2)
	assert.True(t, two.GetTruncated())
	assert.Equal(t, pktHashCheck, two.Packets[0].GetHash())
	rest, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{To: two.Packets[1].GetFirstHeardAt()})
	require.NoError(t, err)
	require.Len(t, rest.GetPackets(), 2)
	assert.Equal(t, pktHashAdv, rest.Packets[0].GetHash())

	// A place keeps the packets one of its radios recorded: B shares no
	// position, so the advert only B heard is in no place; the count of
	// receivers stays the network's.
	here, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Place: "calaveras"})
	require.NoError(t, err)
	assert.Equal(t, gridv1.MeshDeliveryScopeKind_ATTACHED, here.GetScope().GetKind())
	require.Len(t, here.GetPackets(), 3)
	assert.Equal(t, int32(2), here.Packets[2].GetReceivers())

	// A window that starts after the text's first copy does not list it
	// from its later copies.
	late, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{From: timestamppb.New(at.Add(2 * time.Second)), To: timestamppb.New(at.Add(5 * time.Minute))})
	require.NoError(t, err)
	require.Len(t, late.GetPackets(), 1)
	assert.Equal(t, pktHashAdv, late.Packets[0].GetHash())

	for _, bad := range []*gridv1.ListMeshPacketsRequest{
		{From: timestamppb.New(base), To: timestamppb.New(base.Add(-time.Hour))}, {Kind: 9}, {Limit: -1}, {RadiusKm: 80},
	} {
		_, err := g.ListMeshPackets(rpcBG(), bad)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", bad)
	}
	_, err = g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Place: "nowhere"})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestGetMeshPacket(t *testing.T) {
	_, g, at := pktFixture(t)
	d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashText, At: timestamppb.New(at)})
	require.NoError(t, err)
	assert.Equal(t, int32(2), d.GetPacket().GetReceivers())
	assert.Equal(t, int32(2), d.GetPacket().GetMaxHops().GetValue())

	require.Len(t, d.GetCopies(), 2, "one per radio, earliest first")
	a, b := d.Copies[0], d.Copies[1]
	assert.Equal(t, "meshcore:"+dlvA, a.GetRadio().GetId())
	assert.Equal(t, "Gateway A", a.GetRadio().GetName())
	assert.NotEmpty(t, a.GetRadio().GetPlaceIds())
	assert.Equal(t, int32(2), a.GetHops().GetValue())
	assert.Equal(t, int32(2), a.GetTimesHeard())
	assert.InDelta(t, 6.5, a.GetSnr(), 1e-9)
	assert.Equal(t, int32(-88), a.GetRssi())
	require.Len(t, a.GetPath(), 2, "in travel order")
	assert.Equal(t, "51e2", a.Path[0].GetPrefix())
	assert.Equal(t, "Ridge", a.Path[0].GetNode().GetName(), "two bytes, one known repeater")
	assert.Equal(t, int32(1), a.Path[0].GetCandidates())
	assert.Equal(t, "8822", a.Path[1].GetPrefix())
	assert.Nil(t, a.Path[1].GetNode(), "two repeaters carry it: neither is named")
	assert.Equal(t, int32(2), a.Path[1].GetCandidates())

	assert.Equal(t, "meshcore:"+dlvB, b.GetRadio().GetId())
	require.NotNil(t, b.Hops)
	assert.Equal(t, int32(0), b.GetHops().GetValue())
	assert.Empty(t, b.GetPath())
	assert.Equal(t, int32(1), b.GetTimesHeard())

	// Listening and no copy is not heard; not listening, or a record with
	// a hole in it, is unknown. Never the unlisted radios.
	assert.Equal(t, []string{pktE}, pktIDs(d.GetNotHeard()))
	assert.Equal(t, []string{pktD, pktG}, pktIDs(d.GetUnknown()))

	// The hops: Ridge to the 8822 prefix, that prefix to A, and the 1-byte
	// 07 to A (never named, though one known node carries it). Nothing
	// from a sender, and nothing for B's first-hand copy.
	require.Len(t, d.GetLinks(), 3)
	seen := map[string]*gridv1.MeshPacketLink{}
	for _, l := range d.GetLinks() {
		from := l.GetFrom().GetPrefix()
		to := l.GetTo().GetPrefix()
		if l.GetToReceiver() {
			to = l.GetTo().GetNode().GetName()
		}
		seen[from+">"+to] = l
		assert.Equal(t, int32(1), l.GetCopies())
	}
	require.Contains(t, seen, "51e2>8822")
	require.Contains(t, seen, "8822>Gateway A")
	require.Contains(t, seen, "07>Gateway A")
	assert.Nil(t, seen["07>Gateway A"].GetFrom().GetNode())
	assert.Equal(t, int32(1), seen["07>Gateway A"].GetFrom().GetCandidates())
	assert.Equal(t, "Ridge", seen["51e2>8822"].GetFrom().GetNode().GetName())

	// The newest of a reused hash by default; `at` anywhere in the minute.
	newest, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashText})
	require.NoError(t, err)
	assert.True(t, newest.GetPacket().GetFirstHeardAt().AsTime().Equal(at.Add(10*time.Minute)))
	require.Len(t, newest.GetCopies(), 1)
	assert.Equal(t, []string{dlvB, pktE}, pktIDs(newest.GetNotHeard()), "B was listening and has no copy of this one")
	within, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: strings.ToUpper(pktHashText), At: timestamppb.New(at.Add(30 * time.Second))})
	require.NoError(t, err)
	assert.True(t, within.GetPacket().GetFirstHeardAt().AsTime().Equal(at))

	// The check names its sender, and the sender is not held to have
	// missed its own packet.
	chk, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashCheck})
	require.NoError(t, err)
	assert.Equal(t, gridv1.MeshPacketKind_RADIO_CHECK, chk.GetPacket().GetKind())
	assert.Equal(t, "meshcore:"+dlvB, chk.GetPacket().GetCheck().GetSender().GetId())
	assert.Equal(t, []string{pktE}, pktIDs(chk.GetNotHeard()))
	assert.Equal(t, []string{pktD, pktG}, pktIDs(chk.GetUnknown()))

	// An advert that was not flooded has no hops, not zero hops.
	adv, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashAdv})
	require.NoError(t, err)
	require.Len(t, adv.GetCopies(), 1)
	assert.Nil(t, adv.Copies[0].Hops)
	assert.Empty(t, adv.GetLinks())
}

// A packet addressed to one node, a hash nobody recorded, a hash at a time
// it was not heard and something that is not a hash get one answer.
func TestGetMeshPacketNeverReturnsADirectPacket(t *testing.T) {
	_, g, at := pktFixture(t)
	var want string
	for i, req := range []*gridv1.GetMeshPacketRequest{
		{Hash: "0000000000000000"},
		{Hash: pktHashDM},
		{Hash: pktHashDM, At: timestamppb.New(at)},
		{Hash: "7100000000000000"}, {Hash: "7200000000000000"}, {Hash: "7300000000000000"}, {Hash: "7400000000000000"},
		{Hash: pktHashText, At: timestamppb.New(at.Add(5 * time.Minute))},
		{Hash: "not-a-hash"},
	} {
		_, err := g.GetMeshPacket(rpcBG(), req)
		require.Equal(t, codes.NotFound, status.Code(err), "%v", req)
		if i == 0 {
			want = status.Convert(err).Message()
		}
		assert.Equal(t, want, status.Convert(err).Message(), "%v", req)
	}
	assert.False(t, store.MeshKindIsBroadcast(2))
	assert.False(t, store.MeshKindIsBroadcast(11), "a kind nobody has classed is private")
}

// A radio that is forgotten or retired is not read at all: a packet only
// it recorded does not exist here.
func TestMeshPacketsLeaveOutUnlistedRadios(t *testing.T) {
	s, g, at := pktFixture(t)
	_, _, err := s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{
		{Receiver: dlvF, Boot: "c", Seq: 1, From: at, To: at.Add(time.Minute), ReceivedAt: base,
			Packets: []store.MeshHeardPacket{pktCopy(0, at.Add(30*time.Second), "f500000000000000", 5, 1, 0, 0, "")}},
		{Receiver: dlvC, Boot: "c", Seq: 1, From: at, To: at.Add(time.Minute), ReceivedAt: base,
			Packets: []store.MeshHeardPacket{pktCopy(0, at.Add(30*time.Second), "f500000000000000", 5, 1, 0, 0, "")}},
	})
	require.NoError(t, err)
	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{})
	require.NoError(t, err)
	for _, p := range list.GetPackets() {
		assert.NotEqual(t, "f500000000000000", p.GetHash())
	}
	_, err = g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: "f500000000000000"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashText, At: timestamppb.New(at)})
	require.NoError(t, err)
	for _, n := range append(append(pktIDs(d.GetNotHeard()), pktIDs(d.GetUnknown())...), dlvA) {
		assert.NotContains(t, []string{dlvC, dlvR, dlvF}, n)
	}
}

// The list is clamped to what the prune has left, and says from when.
func TestListMeshPacketsStopsAtThePruneFloor(t *testing.T) {
	s, g, at := pktFixture(t)
	floor := at.Add(15 * time.Minute).Truncate(time.Hour).Add(time.Hour) // 12:00: everything is below it
	_, _, used, err := s.Store.PruneMeshHeard(context.Background(), floor)
	require.NoError(t, err)
	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{})
	require.NoError(t, err)
	assert.True(t, list.GetKeptSince().AsTime().Equal(used))
	assert.True(t, list.GetFrom().AsTime().Equal(used))
	assert.Empty(t, list.GetPackets())
}

// Through the gateway: the path parameter, the enum names, null hops.
func TestMeshPacketsOverHTTP(t *testing.T) {
	_, g, _ := pktFixture(t)
	url := serveGateway(t, g)
	var list struct {
		Packets []struct {
			Hash, Kind, Route, FirstHeardAt string
			MaxHops                         *int
		} `json:"packets"`
	}
	require.Equal(t, 200, getJSON(t, url+"/api/v1/mesh/packets?kind=ADVERT", &list))
	require.Len(t, list.Packets, 1)
	assert.Equal(t, "ADVERT", list.Packets[0].Kind)
	assert.Equal(t, "NOT_FLOODED", list.Packets[0].Route)
	assert.Nil(t, list.Packets[0].MaxHops)
	var detail struct {
		Copies []struct {
			Hops *int `json:"hops"`
			Path []struct {
				Prefix string `json:"prefix"`
				Node   *struct {
					Name string `json:"name"`
				} `json:"node"`
			} `json:"path"`
		} `json:"copies"`
		NotHeard []struct{ ID string } `json:"notHeard"`
	}
	require.Equal(t, 200, getJSON(t, url+"/api/v1/mesh/packets/"+pktHashText+"?at=2026-07-01T11:10:00Z", &detail))
	require.Len(t, detail.Copies, 2)
	require.Len(t, detail.Copies[0].Path, 2)
	assert.Equal(t, "Ridge", detail.Copies[0].Path[0].Node.Name)
	assert.Nil(t, detail.Copies[0].Path[1].Node)
	assert.Len(t, detail.NotHeard, 1)
	assert.Equal(t, 404, getJSON(t, url+"/api/v1/mesh/packets/"+pktHashDM, nil))
	assert.Equal(t, 400, getJSON(t, url+"/api/v1/mesh/packets?kind=direct", nil))
}
