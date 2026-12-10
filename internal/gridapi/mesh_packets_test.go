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
	"google.golang.org/protobuf/proto"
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
//	the text's hash again at t+15min: A alone.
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
			pktCopy(7, at.Add(15*time.Minute), pktHashText, 5, 1, 0, 0, ""),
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
	assert.Equal(t, int32(1), check.GetFirstHops().GetValue())

	assert.Equal(t, pktHashText, again.GetHash(), "the same hash more than ten minutes on is another packet")
	assert.True(t, again.GetFirstHeardAt().AsTime().Equal(at.Add(15*time.Minute)))
	assert.Equal(t, int32(1), again.GetReceivers())
	assert.Nil(t, again.GetCheck())
	require.NotNil(t, again.FirstHops, "flooded and heard from its sender: 0, not null")
	assert.Equal(t, int32(0), again.GetFirstHops().GetValue())

	assert.Equal(t, gridv1.MeshPacketKind_ADVERT, advert.GetKind())
	assert.Equal(t, gridv1.MeshPacketRoute_NOT_FLOODED, advert.GetRoute())
	assert.Nil(t, advert.MaxHops, "not flooded: no hops to give, not zero")
	assert.Nil(t, advert.FirstHops)

	assert.Equal(t, pktHashText, text.GetHash())
	assert.Equal(t, gridv1.MeshPacketKind_CHANNEL_TEXT, text.GetKind())
	assert.Equal(t, gridv1.MeshPacketRoute_FLOOD, text.GetRoute())
	assert.True(t, text.GetFirstHeardAt().AsTime().Equal(at))
	assert.Equal(t, int32(2), text.GetReceivers(), "A and B: not the radio with no mesh event, the retired or the forgotten one")
	assert.Equal(t, int32(2), text.GetMaxHops().GetValue())
	assert.Equal(t, int32(2), text.GetFirstHops().GetValue(), "the first copy's, A's at t; B's a second later had none")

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
	assert.False(t, two.GetScanLimited())
	assert.Equal(t, pktHashCheck, two.Packets[0].GetHash())
	rest, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Before: two.GetNextBefore()})
	require.NoError(t, err)
	require.Len(t, rest.GetPackets(), 2)
	assert.Equal(t, pktHashAdv, rest.Packets[0].GetHash())
	assert.False(t, rest.GetTruncated())
	assert.Empty(t, rest.GetNextBefore())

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
		{From: timestamppb.New(base), To: timestamppb.New(base.Add(-time.Hour))}, {Kind: 9}, {Limit: -1}, {RadiusKm: 80}, {Before: "yesterday"}, {Before: "12-zz"}, {Before: "-a100000000000000"},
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
	assert.True(t, newest.GetPacket().GetFirstHeardAt().AsTime().Equal(at.Add(15*time.Minute)))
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
		{Hash: pktHashText, At: timestamppb.New(at.Add(12 * time.Minute))},
		{Hash: pktHashText, At: timestamppb.New(at.Add(-time.Second))},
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
			MaxHops, FirstHops              *int
		} `json:"packets"`
	}
	require.Equal(t, 200, getJSON(t, url+"/api/v1/mesh/packets?kind=ADVERT", &list))
	require.Len(t, list.Packets, 1)
	assert.Equal(t, "ADVERT", list.Packets[0].Kind)
	assert.Equal(t, "NOT_FLOODED", list.Packets[0].Route)
	assert.Nil(t, list.Packets[0].MaxHops)
	assert.Nil(t, list.Packets[0].FirstHops, "not flooded: null, not 0")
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

// Reproduced in review: a copy 61 s after the first, or 91 s after a check
// (which reach counts as heard), made a second packet and named the late
// radio as not having heard the first. A copy within ten minutes is the
// packet arriving late: in copies, in receivers and maxHops, never in
// notHeard; and a check is one packet.
func TestMeshPacketLateCopiesAreThePacket(t *testing.T) {
	s, g, at := pktFixture(t)
	ctx := context.Background()
	sent := at.Add(20 * time.Minute)
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{
		{Receiver: pktE, Boot: "z", Seq: 1, From: at, To: at.Add(5 * time.Minute), ReceivedAt: base,
			Packets: []store.MeshHeardPacket{pktCopy(0, at.Add(61*time.Second), pktHashText, 5, 1, 4, 2, "51e251e251e251e2")}},
		{Receiver: pktE, Boot: "z", Seq: 2, From: sent, To: sent.Add(5 * time.Minute), ReceivedAt: base,
			Packets: []store.MeshHeardPacket{pktCopy(0, sent.Add(91*time.Second), pktHashCheck, 5, 1, 3, 2, "51e251e251e2")}},
	})
	require.NoError(t, err)

	d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashText, At: timestamppb.New(at)})
	require.NoError(t, err)
	assert.Equal(t, int32(3), d.GetPacket().GetReceivers())
	assert.Equal(t, int32(4), d.GetPacket().GetMaxHops().GetValue())
	require.Len(t, d.GetCopies(), 3)
	late := d.Copies[2]
	assert.Equal(t, "meshcore:"+pktE, late.GetRadio().GetId())
	assert.True(t, late.GetLate())
	assert.True(t, late.GetHeardAt().AsTime().Equal(at.Add(61*time.Second)), "with the time it really came")
	assert.False(t, d.Copies[0].GetLate())
	assert.False(t, d.Copies[1].GetLate())
	assert.Empty(t, d.GetNotHeard())
	// The late copy's own time opens the same packet, not another.
	same, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashText, At: late.GetHeardAt()})
	require.NoError(t, err)
	assert.True(t, same.GetPacket().GetFirstHeardAt().AsTime().Equal(at))
	// Four hops in a row with one prefix: the link from the prefix to
	// itself is kept, and marked.
	var self *gridv1.MeshPacketLink
	for _, l := range d.GetLinks() {
		if l.GetSamePrefix() {
			self = l
		}
	}
	require.NotNil(t, self)
	assert.Equal(t, "51e2", self.GetFrom().GetPrefix())
	assert.Equal(t, "51e2", self.GetTo().GetPrefix())
	assert.False(t, self.GetToReceiver())
	assert.Equal(t, int32(3), self.GetCopies(), "the three times that copy shows it")

	checks, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Kind: gridv1.MeshPacketKind_RADIO_CHECK})
	require.NoError(t, err)
	require.Len(t, checks.GetPackets(), 1, "a check is one packet")
	assert.Equal(t, int32(2), checks.Packets[0].GetReceivers())
	assert.Equal(t, int32(3), checks.Packets[0].GetMaxHops().GetValue())
	chk, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashCheck})
	require.NoError(t, err)
	assert.True(t, chk.GetPacket().GetFirstHeardAt().AsTime().Equal(sent.Add(time.Second)))
	assert.Empty(t, chk.GetNotHeard(), "E heard it 91 s on, as reach says")
	// And reach does say so: the two answers come from the same bounds.
	_, _, err = s.Store.ComputeMeshCheckResults(ctx, base.Add(time.Minute))
	require.NoError(t, err)
	res, err := s.Store.MeshCheckResultsBetween(ctx, sent.Add(-time.Minute), sent.Add(time.Minute))
	require.NoError(t, err)
	reach := map[string]store.MeshCheckOutcome{}
	for _, r := range res {
		reach[r.Receiver] = r.Outcome
	}
	assert.Equal(t, store.MeshCheckHeard, reach[pktE])
	assert.Equal(t, store.MeshCheckHeard, reach[dlvA])
}

// A check's sender is not a receiver of its own check, as in reach: its
// record of an echo is in no copy, count, link or first-heard time.
func TestMeshPacketCheckSenderEchoIsLeftOut(t *testing.T) {
	s, g, at := pktFixture(t)
	sent := at.Add(20 * time.Minute)
	_, _, err := s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{{Receiver: dlvB, Boot: "z", Seq: 1, From: sent, To: sent.Add(time.Minute), ReceivedAt: base,
		Packets: []store.MeshHeardPacket{pktCopy(0, sent.Add(500*time.Millisecond), pktHashCheck, 5, 1, 1, 2, "8822")}}})
	require.NoError(t, err)
	d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashCheck})
	require.NoError(t, err)
	assert.Equal(t, "meshcore:"+dlvB, d.GetPacket().GetCheck().GetSender().GetId())
	assert.Equal(t, int32(1), d.GetPacket().GetReceivers())
	assert.True(t, d.GetPacket().GetFirstHeardAt().AsTime().Equal(sent.Add(time.Second)), "A's copy, not the echo half a second in")
	require.Len(t, d.GetCopies(), 1)
	assert.Equal(t, "meshcore:"+dlvA, d.Copies[0].GetRadio().GetId())
	require.Len(t, d.GetLinks(), 1)
	assert.Equal(t, "51e2", d.Links[0].GetFrom().GetPrefix())
	for _, n := range append(pktIDs(d.GetNotHeard()), pktIDs(d.GetUnknown())...) {
		assert.NotEqual(t, dlvB, n)
	}
	// The echo's own time finds no packet of its own either.
	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Kind: gridv1.MeshPacketKind_RADIO_CHECK})
	require.NoError(t, err)
	require.Len(t, list.GetPackets(), 1)
	assert.Equal(t, int32(1), list.Packets[0].GetReceivers())
}

// A hop is named from what the public events route serves, no more and no
// fewer (decided in review, reversing an earlier exclusion): a radio in
// heardForget is left out as a RECEIVER only, and on other radios' paths
// is a catalogued repeater like any other, so it is named, and it makes a
// prefix it shares ambiguous. A node whose event is resolved (which is
// what retiring one does) is not served and is not a candidate.
func TestMeshPacketHopsAreNamedFromServedEvents(t *testing.T) {
	s, g, at := pktFixture(t)
	ctx := context.Background()
	forgotten := pktRepeater(t, s, "9911", "5", "Forgotten")
	twinA := pktRepeater(t, s, "9933", "5", "Forgotten Twin")
	pktRepeater(t, s, "9933", "6", "Public Twin")
	s.Cfg.Grid.Meshcore.HeardForget = append(s.Cfg.Grid.Meshcore.HeardForget, forgotten, twinA)
	gone := pktRepeater(t, s, "9922", "5", "Gone")
	require.NoError(t, s.Store.TransitionEventsAmending(ctx, []string{"meshcore:" + gone}, gridv1.EventStatus_RESOLVED, base, nil))
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: dlvA, Boot: "z", Seq: 1, From: at, To: at.Add(time.Minute), ReceivedAt: base,
		Packets: []store.MeshHeardPacket{pktCopy(0, at.Add(30*time.Second), "f600000000000000", 5, 1, 4, 2, "9911993399227777")}}})
	require.NoError(t, err)
	d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: "f600000000000000"})
	require.NoError(t, err)
	path := d.Copies[0].GetPath()
	require.Len(t, path, 4)
	assert.Equal(t, "Forgotten", path[0].GetNode().GetName(), "named as the events route names it")
	assert.Equal(t, int32(1), path[0].GetCandidates())
	assert.Nil(t, path[1].GetNode(), "two served nodes share 9933")
	assert.Equal(t, int32(2), path[1].GetCandidates())
	for _, h := range path[2:] {
		assert.Nil(t, h.GetNode(), h.GetPrefix())
		assert.Equal(t, int32(0), h.GetCandidates(), "%s: a resolved event is no candidate, like a prefix nobody carries", h.GetPrefix())
	}
	ev, err := g.GetEvent(rpcBG(), &gridv1.GetEventRequest{Id: "meshcore:" + forgotten})
	require.NoError(t, err)
	assert.Equal(t, gridv1.EventStatus_ACTIVE, ev.GetStatus(), "the count agrees with public data")
	// As a receiver the forgotten radio is still left out.
	for _, c := range d.GetCopies() {
		assert.NotEqual(t, "meshcore:"+forgotten, c.GetRadio().GetId())
	}
}

// Reproduced in review: with the scan limit reached by the read that also
// ends the record, the page said scanLimited with a cursor the route
// refuses. A complete page says neither.
func TestListMeshPacketsScanLimitAtTheEndOfTheRecord(t *testing.T) {
	_, g, at := pktFixture(t)
	old := store.MeshPacketScanLimit
	t.Cleanup(func() { store.MeshPacketScanLimit = old })
	for _, limit := range []int{1, 2, 5, 8} {
		store.MeshPacketScanLimit = limit
		for _, req := range []*gridv1.ListMeshPacketsRequest{
			{From: timestamppb.New(at.Add(-time.Second)), To: timestamppb.New(at.Add(time.Minute))},
			{Kind: gridv1.MeshPacketKind_RADIO_CHECK},
			{},
		} {
			seen := 0
			for i := 0; ; i++ {
				require.Less(t, i, 50)
				l, err := g.ListMeshPackets(rpcBG(), req)
				require.NoError(t, err, "limit %d before %q", limit, req.GetBefore())
				seen += len(l.GetPackets())
				if !l.GetTruncated() {
					assert.False(t, l.GetScanLimited(), "limit %d", limit)
					assert.Empty(t, l.GetNextBefore())
					break
				}
				require.NotEmpty(t, l.GetNextBefore())
				req = proto.Clone(req).(*gridv1.ListMeshPacketsRequest)
				req.Before = l.GetNextBefore()
			}
			assert.Positive(t, seen)
		}
	}
}

// A hash recorded more often than one request reads is listed in pieces
// that say so, and each opens.
func TestMeshPacketsSayWhenAHashIsCapped(t *testing.T) {
	s, g, at := pktFixture(t)
	old := store.MeshPacketHashCap
	store.MeshPacketHashCap = 20
	t.Cleanup(func() { store.MeshPacketHashCap = old })
	var ps []store.MeshHeardPacket
	t0 := at.Add(-3 * time.Hour).Truncate(10 * time.Minute)
	for i := 0; i < 90; i++ {
		ps = append(ps, pktCopy(i, t0.Add(time.Duration(i)*10*time.Second), "f900000000000000", 5, 1, 0, 0, ""))
	}
	_, _, err := s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{{Receiver: dlvA, Boot: "y", Seq: 1, From: t0, To: t0.Add(time.Hour), ReceivedAt: base, Packets: ps}})
	require.NoError(t, err)
	l, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{})
	require.NoError(t, err)
	pieces := 0
	for _, p := range l.GetPackets() {
		if p.GetHash() != "f900000000000000" {
			assert.False(t, p.GetCopiesCapped())
			continue
		}
		pieces++
		assert.True(t, p.GetCopiesCapped())
		d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: p.GetHash(), At: p.GetFirstHeardAt()})
		require.NoError(t, err)
		assert.True(t, d.GetPacket().GetCopiesCapped())
		assert.True(t, d.GetPacket().GetFirstHeardAt().AsTime().Equal(p.GetFirstHeardAt().AsTime()))
		require.Len(t, d.GetCopies(), 1)
		assert.LessOrEqual(t, d.Copies[0].GetTimesHeard(), int32(20))
	}
	assert.Equal(t, 2, pieces, "90 records over 15 minutes: two ten-minute pieces")
}

// A read that runs out of time is DEADLINE_EXCEEDED (504) on both routes,
// and a direct packet's hash gets no different answer.
func TestMeshPacketsDeadline(t *testing.T) {
	_, g, _ := pktFixture(t)
	ctx, cancel := context.WithDeadline(rpcBG(), time.Now().Add(-time.Second))
	defer cancel()
	_, err := g.ListMeshPackets(ctx, &gridv1.ListMeshPacketsRequest{})
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	for _, h := range []string{pktHashText, pktHashDM} {
		_, err = g.GetMeshPacket(ctx, &gridv1.GetMeshPacketRequest{Hash: h})
		assert.Equal(t, codes.DeadlineExceeded, status.Code(err), h)
	}
}

// Reproduced in review: two packets first heard in the same millisecond,
// cut by the limit, and the second was never seen. nextBefore carries the
// hash.
func TestListMeshPacketsPagesThroughATie(t *testing.T) {
	s, g, _ := pktFixture(t)
	t0 := base.Add(-30 * time.Second)
	_, _, err := s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{{Receiver: dlvA, Boot: "z", Seq: 1, From: t0.Add(-time.Second), To: t0.Add(time.Second), ReceivedAt: base,
		Packets: []store.MeshHeardPacket{pktCopy(0, t0, "f700000000000000", 5, 1, 0, 0, ""), pktCopy(1, t0, "f800000000000000", 5, 1, 0, 0, "")}}})
	require.NoError(t, err)
	var seen []string
	req := &gridv1.ListMeshPacketsRequest{Limit: 1}
	for i := 0; i < 20; i++ {
		l, err := g.ListMeshPackets(rpcBG(), req)
		require.NoError(t, err)
		for _, p := range l.GetPackets() {
			seen = append(seen, p.GetHash())
		}
		if !l.GetTruncated() {
			break
		}
		require.NotEmpty(t, l.GetNextBefore())
		req = &gridv1.ListMeshPacketsRequest{Limit: 1, Before: l.GetNextBefore()}
	}
	assert.Equal(t, []string{"f700000000000000", "f800000000000000", pktHashCheck, pktHashText, pktHashAdv, pktHashText}, seen)
}

// A radio that has had no hour on record for more than 7 days is not
// listed as unknown for ever; and with nothing pruned, `from` stops at the
// retention, not at the year 1.
func TestMeshPacketUnknownAndFromHaveALimit(t *testing.T) {
	s, g, at := pktFixture(t)
	const old = "0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d"
	dlvNode(t, s, old, "Gateway Long Gone")
	long := base.Add(-9 * 24 * time.Hour)
	dlvRoll(t, s, base.Add(time.Minute), store.MeshHeardWindow{Receiver: old, Boot: "b", Seq: 1, From: long, To: long.Add(time.Hour), ReceivedAt: long})
	d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: pktHashText, At: timestamppb.New(at)})
	require.NoError(t, err)
	assert.Equal(t, []string{pktD, pktG}, pktIDs(d.GetUnknown()))
	assert.Equal(t, []string{pktE}, pktIDs(d.GetNotHeard()))

	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{From: timestamppb.New(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)), Limit: 500})
	require.NoError(t, err)
	assert.True(t, list.GetFrom().AsTime().Equal(base.Add(time.Minute).Add(-7*24*time.Hour)))
	assert.Len(t, list.GetPackets(), 4)
}

// Two radios recorded a packet in the same millisecond: which copy is "the
// first" is defined (fewest hops, then the lower receiver key), so the
// list's firstHops and the detail's first copy are the same copy whatever
// order the rows were stored or read in.
func TestMeshPacketFirstCopyOnATie(t *testing.T) {
	s, g, at := pktFixture(t)
	t0 := at.Add(30 * time.Minute)
	_, _, err := s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{
		{Receiver: dlvA, Boot: "z", Seq: 1, From: at, To: base, ReceivedAt: base, Packets: []store.MeshHeardPacket{
			pktCopy(0, t0, "71e0000000000000", 5, 1, 3, 2, "51e28822aaaa"), // A by three hops, B from the sender
			pktCopy(1, t0, "71e0000000000001", 5, 1, 1, 2, "51e2"),         // both by one hop
		}},
		{Receiver: dlvB, Boot: "z", Seq: 1, From: at, To: base, ReceivedAt: base, Packets: []store.MeshHeardPacket{
			pktCopy(0, t0, "71e0000000000000", 5, 1, 0, 0, ""),
			pktCopy(1, t0, "71e0000000000001", 5, 1, 1, 2, "8822"),
		}},
	})
	require.NoError(t, err)
	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{From: timestamppb.New(t0), To: timestamppb.New(t0.Add(time.Minute))})
	require.NoError(t, err)
	require.Len(t, list.GetPackets(), 2)
	want := map[string]struct {
		radio string
		hops  int32
	}{"71e0000000000000": {dlvB, 0}, "71e0000000000001": {dlvA, 1}}
	for _, p := range list.GetPackets() {
		w := want[p.GetHash()]
		require.NotNil(t, p.FirstHops, p.GetHash())
		assert.Equal(t, w.hops, p.GetFirstHops().GetValue(), p.GetHash())
		d, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: p.GetHash(), At: p.GetFirstHeardAt()})
		require.NoError(t, err)
		require.Len(t, d.GetCopies(), 2)
		assert.Equal(t, "meshcore:"+w.radio, d.Copies[0].GetRadio().GetId(), p.GetHash())
		assert.Equal(t, w.hops, d.Copies[0].GetHops().GetValue())
		assert.Equal(t, w.hops, d.GetPacket().GetFirstHops().GetValue())
	}
}
