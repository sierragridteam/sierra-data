package gridapi

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
)

const (
	msgFire    = "e100000000000000" // #fire, A (2 hops) B (0) E (3, late)
	msgPublic  = "e200000000000000" // Public, B alone, markup and direction marks
	msgOther   = "e300000000000000" // a channel that is not published
	msgUnseen  = "e400000000000000" // #fire, heard by an unlisted radio only
	msgTom     = "e500000000000000" // #fire, the sender a takedown names
	advRidge1  = "ad10000000000000"
	advRidge2  = "ad11000000000000"
	advUnknown = "ad20000000000000" // announces a node the Grid does not serve
	advNoKey   = "ad30000000000000" // reported by a bridge that sends no sender

	// What a stranger can type: markup, and marks that reverse the text.
	msgNastyName = `<script>alert(1)</script>`
	msgNastyText = "‮gnp.exe ⁦<img src=x onerror=alert(1)>&\"'⁩ ‏"
)

// msgFixture, at t = 11:10 (base is 12:00). Radios A, B, E are listed; C
// has no mesh event; F is forgotten. Published channels: Public, #fire.
//
//	msgFire    t      A 2 hops (its bridge reports the text); t+1s B, no
//	                  hops (its host does not share messages); t+2min E, 3
//	                  hops; t+4min A again.
//	advRidge1  t+3m   Ridge's advert: A one hop, B direct.
//	msgPublic  t+5m   B alone.
//	msgOther   t+6m   A; a channel taken off the list since.
//	msgUnseen  t+7m   C alone.
//	msgTom     t+8m   A.
//	advUnknown t+9m   A, B: a node the Grid does not serve.
//	advNoKey   t+10m  A: no sender reported.
//	advRidge2  t+30m  A, two hops.
func msgFixture(t *testing.T) (*Service, *GridServer, time.Time, string) {
	t.Helper()
	s := newTestService(t)
	s.Cfg.Grid.Meshcore.Enabled = true
	s.Cfg.Grid.Meshcore.HeardForget = []string{dlvF}
	s.Cfg.Grid.Meshcore.MessageChannels = []string{"Public", "#fire"}
	dlvNode(t, s, dlvA, "Gateway A")
	dlvNodeAt(t, s, dlvB, "Gateway B", nil)
	dlvNode(t, s, dlvF, "Gateway F")
	dlvNodeAt(t, s, pktE, "Gateway E", nil)
	ridge := pktRepeater(t, s, "51e2", "1", "Ridge")
	pktRepeater(t, s, "8822", "2", "Twin One")

	h := base.Add(-time.Hour)
	at := h.Add(10 * time.Minute)
	win := func(rx string, p ...store.MeshHeardPacket) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: "b", Seq: 1, From: h, To: base, ReceivedAt: base, Packets: p}
	}
	say := func(p store.MeshHeardPacket, channel, sender, text string) store.MeshHeardPacket {
		p.Message = &store.MeshHeardMessage{Channel: channel, Sender: sender, Text: text, SentAt: p.HeardAt.Add(-5 * time.Second).Truncate(time.Second)}
		return p
	}
	from := func(p store.MeshHeardPacket, key string) store.MeshHeardPacket {
		p.Sender = key
		return p
	}
	dlvRoll(t, s, base.Add(time.Minute),
		win(dlvA,
			say(pktCopy(0, at, msgFire, 5, 1, 2, 2, "51e28822"), "#fire", "Ridge 2", "smoke seen to the north"),
			pktCopy(1, at.Add(4*time.Minute), msgFire, 5, 1, 1, 2, "8822"),
			from(pktCopy(2, at.Add(3*time.Minute), advRidge1, 4, 1, 1, 2, "8822"), ridge),
			say(pktCopy(3, at.Add(6*time.Minute), msgOther, 5, 1, 0, 0, ""), "#other", "Someone", "not for publishing"),
			say(pktCopy(4, at.Add(8*time.Minute), msgTom, 5, 1, 0, 0, ""), "#fire", "Takedown Tom", "please remove this"),
			from(pktCopy(5, at.Add(9*time.Minute), advUnknown, 4, 1, 0, 0, ""), strings.Repeat("9", 64)),
			pktCopy(6, at.Add(10*time.Minute), advNoKey, 4, 1, 0, 0, ""),
			from(pktCopy(7, at.Add(30*time.Minute), advRidge2, 4, 1, 2, 2, "88220707"), ridge)),
		win(dlvB,
			pktCopy(0, at.Add(time.Second), msgFire, 5, 1, 0, 0, ""),
			from(pktCopy(1, at.Add(3*time.Minute+time.Second), advRidge1, 4, 1, 0, 0, ""), ridge),
			say(pktCopy(2, at.Add(5*time.Minute), msgPublic, 5, 1, 0, 0, ""), "Public", msgNastyName, msgNastyText),
			from(pktCopy(3, at.Add(9*time.Minute), advUnknown, 4, 1, 0, 0, ""), strings.Repeat("9", 64))),
		win(pktE, pktCopy(0, at.Add(2*time.Minute), msgFire, 5, 1, 3, 2, "51e288228822")),
		win(dlvC, say(pktCopy(0, at.Add(7*time.Minute), msgUnseen, 5, 1, 0, 0, ""), "#fire", "Nobody listed", "heard by an unlisted radio")),
	)
	s.Now = func() time.Time { return base.Add(time.Minute) }
	return s, NewGridServer(s), at, ridge
}

func msgHashes(l *gridv1.MeshMessageList) []string {
	out := []string{}
	for _, m := range l.GetMessages() {
		out = append(out, m.GetHash())
	}
	return out
}

func TestListMeshMessages(t *testing.T) {
	_, g, at, _ := msgFixture(t)
	list, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{})
	require.NoError(t, err)
	assert.Equal(t, []string{"#fire", "Public"}, list.GetChannels())
	assert.False(t, list.GetTruncated())
	require.Equal(t, []string{msgTom, msgPublic, msgFire}, msgHashes(list),
		"newest first; not the unpublished channel's, not the one only an unlisted radio heard")

	fire := list.Messages[2]
	assert.Equal(t, "#fire", fire.GetChannel())
	assert.Equal(t, "Ridge 2", fire.GetSenderName())
	assert.Equal(t, "smoke seen to the north", fire.GetText())
	assert.True(t, fire.GetFirstHeardAt().AsTime().Equal(at))
	assert.True(t, fire.GetSentAt().AsTime().Equal(at.Add(-5*time.Second)))
	assert.Equal(t, int32(3), fire.GetMaxHops().GetValue())
	assert.Equal(t, int32(2), fire.GetFirstHops().GetValue())
	require.Len(t, fire.GetReceivers(), 3, "each radio once, by its first copy")
	a, b, e := fire.Receivers[0], fire.Receivers[1], fire.Receivers[2]
	assert.Equal(t, "meshcore:"+dlvA, a.GetRadio().GetId())
	assert.Equal(t, int32(2), a.GetHops().GetValue())
	assert.False(t, a.GetLate())
	assert.Equal(t, "meshcore:"+dlvB, b.GetRadio().GetId(), "a radio whose bridge reports no text still received the message")
	require.NotNil(t, b.Hops)
	assert.Equal(t, int32(0), b.GetHops().GetValue())
	assert.Equal(t, "meshcore:"+pktE, e.GetRadio().GetId())
	assert.Equal(t, int32(3), e.GetHops().GetValue())
	assert.True(t, e.GetLate(), "two minutes after the first copy")
	assert.True(t, e.GetHeardAt().AsTime().Equal(at.Add(2*time.Minute)))

	// The detail opens from the line, and says the same.
	one, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: fire.GetHash(), At: fire.GetFirstHeardAt()})
	require.NoError(t, err)
	assert.Equal(t, "smoke seen to the north", one.GetPacket().GetMessage().GetText())
	assert.Equal(t, "Ridge 2", one.GetPacket().GetMessage().GetSenderName())
	assert.Len(t, one.GetCopies(), 3)
}

func TestMeshMessagesByChannelAndPlace(t *testing.T) {
	_, g, _, _ := msgFixture(t)
	list, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Channel: "#fire"})
	require.NoError(t, err)
	assert.Equal(t, []string{msgTom, msgFire}, msgHashes(list))
	list, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Channel: "Public"})
	require.NoError(t, err)
	assert.Equal(t, []string{msgPublic}, msgHashes(list))

	for _, ch := range []string{"#other", "public", "#FIRE", "fire"} {
		_, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Channel: ch})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%q is not a published channel, exactly as listed", ch)
		_, err = g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{Channel: ch})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	}

	// A place: only what one of its radios recorded (A is in calaveras; B
	// and E share no position), every listed receiver still named.
	list, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Place: "calaveras"})
	require.NoError(t, err)
	require.Equal(t, []string{msgTom, msgFire}, msgHashes(list), "the Public message was heard by B alone")
	assert.Len(t, list.Messages[1].GetReceivers(), 3)
}

func TestMeshMessagesPaging(t *testing.T) {
	_, g, _, _ := msgFixture(t)
	var got []string
	before := ""
	for i := 0; i < 10; i++ {
		list, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Limit: 1, Before: before})
		require.NoError(t, err)
		got = append(got, msgHashes(list)...)
		if !list.GetTruncated() {
			break
		}
		before = list.GetNextBefore()
		require.NotEmpty(t, before)
	}
	assert.Equal(t, []string{msgTom, msgPublic, msgFire}, got, "each once, in order")
}

// What a stranger typed comes back as the same string, in a JSON string:
// not interpreted, not altered, not dropped.
func TestMeshMessageTextIsData(t *testing.T) {
	_, g, _, _ := msgFixture(t)
	root := serveGateway(t, g)
	var body struct {
		Messages []struct {
			Hash, SenderName, Text string
		}
	}
	require.Equal(t, 200, getJSON(t, root+"/api/v1/mesh/messages?channel=Public", &body))
	require.Len(t, body.Messages, 1)
	assert.Equal(t, msgNastyName, body.Messages[0].SenderName)
	assert.Equal(t, msgNastyText, body.Messages[0].Text)

	var pkts struct {
		Packets []struct {
			Hash    string
			Message *struct{ SenderName, Text, Channel string }
		}
	}
	require.Equal(t, 200, getJSON(t, root+"/api/v1/mesh/packets?channel="+url.QueryEscape("#fire"), &pkts))
	require.Len(t, pkts.Packets, 2)
	assert.Equal(t, "#fire", pkts.Packets[0].Message.Channel)
	require.Equal(t, 400, getJSON(t, root+"/api/v1/mesh/packets?channel="+url.QueryEscape("#other"), nil))
}

func TestMeshPacketsCarryMessagesAndAdvertSenders(t *testing.T) {
	_, g, _, ridge := msgFixture(t)
	list, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{})
	require.NoError(t, err)
	by := map[string]*gridv1.MeshPacket{}
	for _, p := range list.GetPackets() {
		by[p.GetHash()] = p
	}
	require.Contains(t, by, msgOther, "the packet is listed")
	assert.Nil(t, by[msgOther].GetMessage(), "without the text of a channel that is not published")
	assert.Nil(t, by[msgUnseen], "only an unlisted radio heard it")
	assert.Equal(t, "Ridge 2", by[msgFire].GetMessage().GetSenderName())
	assert.Nil(t, by[msgFire].GetSender(), "a message has a name, not a node")

	assert.Equal(t, "meshcore:"+ridge, by[advRidge1].GetSender().GetId())
	assert.Equal(t, "Ridge", by[advRidge1].GetSender().GetName())
	assert.Nil(t, by[advRidge1].GetMessage())
	require.Contains(t, by, advUnknown)
	assert.Nil(t, by[advUnknown].GetSender(), "a key the events route does not serve is not published here either")
	assert.Nil(t, by[advNoKey].GetSender())

	only, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{HasMessage: true})
	require.NoError(t, err)
	var hashes []string
	for _, p := range only.GetPackets() {
		hashes = append(hashes, p.GetHash())
		assert.NotNil(t, p.GetMessage())
	}
	assert.Equal(t, []string{msgTom, msgPublic, msgFire}, hashes)
	none, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{HasMessage: true, Kind: gridv1.MeshPacketKind_ADVERT})
	require.NoError(t, err)
	assert.Empty(t, none.GetPackets())
}

// Taking a channel off the list, or naming a message in messageForget,
// unpublishes at once: before the maintenance tick has deleted a row.
func TestMeshMessagesFollowTheConfiguration(t *testing.T) {
	s, g, _, _ := msgFixture(t)
	s.Cfg.Grid.Meshcore.MessageForget = []string{"sender:Takedown Tom"}
	list, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{})
	require.NoError(t, err)
	assert.Equal(t, []string{msgPublic, msgFire}, msgHashes(list))
	one, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: msgTom})
	require.NoError(t, err, "the packet's record stays")
	assert.Nil(t, one.GetPacket().GetMessage())

	s.Cfg.Grid.Meshcore.MessageForget = []string{"hash:" + strings.ToUpper(msgFire)}
	list, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{})
	require.NoError(t, err)
	assert.Equal(t, []string{msgTom, msgPublic}, msgHashes(list))

	s.Cfg.Grid.Meshcore.MessageForget = nil
	s.Cfg.Grid.Meshcore.MessageChannels = []string{"Public"}
	list, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{})
	require.NoError(t, err)
	assert.Equal(t, []string{"Public"}, list.GetChannels())
	assert.Equal(t, []string{msgPublic}, msgHashes(list))
	_, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Channel: "#fire"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	one, err = g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: msgFire})
	require.NoError(t, err)
	assert.Nil(t, one.GetPacket().GetMessage())

	s.Cfg.Grid.Meshcore.MessageChannels = nil
	list, err = g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{})
	require.NoError(t, err)
	assert.Empty(t, list.GetChannels())
	assert.Empty(t, list.GetMessages())
	pkts, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{})
	require.NoError(t, err)
	for _, p := range pkts.GetPackets() {
		assert.Nil(t, p.GetMessage())
	}
}

// A hash recorded more often than one request reads is shown in pieces;
// its message is still listed once, with its text, marked capped.
func TestMeshMessageOfACappedHash(t *testing.T) {
	_, g, at, _ := msgFixture(t)
	old := store.MeshPacketHashCap
	store.MeshPacketHashCap = 3 // msgFire has four records among the listed radios
	t.Cleanup(func() { store.MeshPacketHashCap = old })
	list, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{Channel: "#fire"})
	require.NoError(t, err)
	require.Equal(t, []string{msgTom, msgFire}, msgHashes(list))
	fire := list.Messages[1]
	assert.True(t, fire.GetCopiesCapped())
	assert.Equal(t, "smoke seen to the north", fire.GetText())
	assert.True(t, fire.GetFirstHeardAt().AsTime().Equal(at))
	assert.Len(t, fire.GetReceivers(), 3, "the piece's first three records: A, B, E")
	one, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: msgFire, At: fire.GetFirstHeardAt()})
	require.NoError(t, err)
	assert.True(t, one.GetPacket().GetCopiesCapped())
	assert.Equal(t, "smoke seen to the north", one.GetPacket().GetMessage().GetText())
}

func TestGetMeshAdvertReach(t *testing.T) {
	_, g, at, ridge := msgFixture(t)
	reach, err := g.GetMeshAdvertReach(rpcBG(), &gridv1.GetMeshAdvertReachRequest{})
	require.NoError(t, err)
	assert.True(t, reach.GetTo().AsTime().Equal(base), "whole hours")
	assert.Equal(t, int32(3), reach.GetRadiosAsked(), "A, B, E; not the forgotten one")
	require.Len(t, reach.GetNodes(), 1, "only a node the events route serves; not the unknown key, not the advert with no key")
	assert.Equal(t, int32(1), reach.GetTotalNodes())
	assert.False(t, reach.GetTruncated())
	n := reach.Nodes[0]
	assert.Equal(t, "meshcore:"+ridge, n.GetNode().GetId())
	assert.Equal(t, int32(2), n.GetRadios())
	assert.Equal(t, int32(2), n.GetAdverts())
	require.NotNil(t, n.HopsMin)
	assert.Equal(t, int32(0), n.GetHopsMin().GetValue(), "B heard it directly")
	assert.True(t, n.GetLastHeardAt().AsTime().Equal(at.Add(30*time.Minute)))

	scoped, err := g.GetMeshAdvertReach(rpcBG(), &gridv1.GetMeshAdvertReachRequest{Place: "calaveras"})
	require.NoError(t, err)
	assert.Equal(t, int32(1), scoped.GetRadiosAsked())
	require.Len(t, scoped.GetNodes(), 1)
	assert.Equal(t, int32(1), scoped.Nodes[0].GetRadios())
	assert.Equal(t, int32(1), scoped.Nodes[0].GetHopsMin().GetValue(), "A's nearest copy came one hop")
}

func TestGetMeshReachOf(t *testing.T) {
	_, g, at, ridge := msgFixture(t)
	for _, node := range []string{"meshcore:" + ridge, ridge, strings.ToUpper(ridge)} {
		of, err := g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: node})
		require.NoError(t, err)
		assert.Equal(t, "Ridge", of.GetNode().GetName())
		assert.Equal(t, int32(2), of.GetAdverts())
		assert.False(t, of.GetAdvertsCapped())
		require.Len(t, of.GetRadios(), 2)
		a, b := of.Radios[0], of.Radios[1]
		assert.Equal(t, "meshcore:"+dlvA, a.GetRadio().GetId(), "most adverts first")
		assert.Equal(t, int32(2), a.GetAdverts())
		assert.Equal(t, int32(2), a.GetCopies())
		assert.InDelta(t, 1.5, a.GetHopsMedian().GetValue(), 1e-9, "one hop and two")
		assert.Equal(t, int32(1), a.GetHopsMin().GetValue())
		assert.Equal(t, int32(2), a.GetHopsMax().GetValue())
		assert.True(t, a.GetFirstHeardAt().AsTime().Equal(at.Add(3*time.Minute)))
		assert.True(t, a.GetLastHeardAt().AsTime().Equal(at.Add(30*time.Minute)))
		assert.Equal(t, "meshcore:"+dlvB, b.GetRadio().GetId())
		assert.Equal(t, int32(1), b.GetAdverts())
		require.NotNil(t, b.HopsMin)
		assert.Equal(t, int32(0), b.GetHopsMin().GetValue())
	}

	// A served node nobody recorded an advert of: an empty answer.
	of, err := g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: dlvA})
	require.NoError(t, err)
	assert.Empty(t, of.GetRadios())
	assert.Equal(t, int32(0), of.GetAdverts())

	// A key the Grid does not serve, adverts on record or not: one 404.
	for _, node := range []string{strings.Repeat("9", 64), strings.Repeat("1", 64)} {
		_, err = g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: node})
		assert.Equal(t, codes.NotFound, status.Code(err))
	}
	for _, node := range []string{"", "ridge", "51e2", "meshcore:" + ridge[:62]} {
		_, err = g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: node})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%q", node)
	}
}

// The reach routes run under the heard-from slots: no slot is a 503, and an
// answer is kept and served again.
func TestMeshReachIsCachedAndRefusesWhenBusy(t *testing.T) {
	_, g, _, ridge := msgFixture(t)
	oldSlots, oldWait := store.MeshHeardFromSlots, store.MeshHeardFromSlotWait
	t.Cleanup(func() { store.MeshHeardFromSlots, store.MeshHeardFromSlotWait = oldSlots, oldWait })
	oldOf := store.MeshReachOfSlots
	t.Cleanup(func() { store.MeshReachOfSlots = oldOf })
	store.MeshHeardFromSlots, store.MeshHeardFromSlotWait = 0, 20*time.Millisecond
	_, err := g.GetMeshAdvertReach(rpcBG(), &gridv1.GetMeshAdvertReachRequest{})
	assert.Equal(t, codes.Unavailable, status.Code(err))
	// One node's reach does not wait behind the heavy summaries: with
	// every slot of theirs taken it still answers (another window than
	// below, so nothing kept serves it). It has a bound of its own.
	_, err = g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: ridge, From: timestamppb.New(base.Add(-30 * time.Hour))})
	require.NoError(t, err)
	store.MeshReachOfSlots = 0
	_, err = g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: ridge})
	assert.Equal(t, codes.Unavailable, status.Code(err))

	store.MeshHeardFromSlots, store.MeshReachOfSlots = oldSlots, oldOf
	first, err := g.GetMeshAdvertReach(rpcBG(), &gridv1.GetMeshAdvertReachRequest{})
	require.NoError(t, err)
	of, err := g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: ridge})
	require.NoError(t, err)
	// With no slot at all, the kept answers still serve.
	store.MeshHeardFromSlots, store.MeshReachOfSlots = 0, 0
	again, err := g.GetMeshAdvertReach(rpcBG(), &gridv1.GetMeshAdvertReachRequest{Limit: 1})
	require.NoError(t, err)
	assert.Equal(t, first.GetNodes()[0].GetNode().GetId(), again.GetNodes()[0].GetNode().GetId())
	ofAgain, err := g.GetMeshReachOf(rpcBG(), &gridv1.GetMeshReachOfRequest{Node: ridge})
	require.NoError(t, err)
	assert.Equal(t, of.GetAdverts(), ofAgain.GetAdverts())
}

// A "sender:" takedown at read time, for messages stored before it was
// configured: the seven ways a reviewer typed one name. Six are the name;
// the seventh has a Cyrillic letter and is another name, for which the
// tool is "hash:".
func TestMeshMessageTakedownMatchesTheNameHoweverTyped(t *testing.T) {
	s, g, at, _ := msgFixture(t)
	ctx := context.Background()
	names := []string{"Takedown Tom", "takedown tom", "Takedown  Tom", "Takedown Tom\u200b", "Takedown To\u043c", "Takedown Tom.", "Takedown\u00a0Tom"}
	var pk []store.MeshHeardPacket
	for i, n := range names {
		p := pktCopy(i, at.Add(41*time.Minute+time.Duration(i)*time.Second), fmt.Sprintf("70d000000000000%d", i), 5, 1, 0, 0, "")
		p.Message = &store.MeshHeardMessage{Channel: "#fire", Sender: n, Text: "the same person again", SentAt: p.HeardAt.Truncate(time.Second)}
		pk = append(pk, p)
	}
	_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{{Receiver: dlvA, Boot: "z", Seq: 1, From: at.Add(40 * time.Minute), To: base, ReceivedAt: base, Packets: pk}})
	require.NoError(t, err)
	served := func() []string {
		l, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{From: timestamppb.New(at.Add(40 * time.Minute))})
		require.NoError(t, err)
		var out []string
		for _, m := range l.GetMessages() {
			out = append(out, m.GetSenderName())
		}
		return out
	}
	require.Len(t, served(), len(names))
	s.Cfg.Grid.Meshcore.MessageForget = []string{"sender: takedown TOM "}
	assert.Equal(t, []string{"Takedown To\u043c"}, served())
	// The purge of the maintenance tick deletes the same six.
	rules, err := s.Cfg.Grid.Meshcore.MessageForgetRules()
	require.NoError(t, err)
	n, err := s.Store.PurgeMeshMessages(ctx, []string{"Public", "#fire"}, rules.Hashes, rules.Senders)
	require.NoError(t, err)
	assert.Equal(t, int64(8), n, "the six, the fixture's own message under that name, and its message on a channel that is not listed")
	s.Cfg.Grid.Meshcore.MessageForget = []string{"hash:70d0000000000004"}
	assert.Empty(t, served(), "the lookalike goes by its hash")
}

// corroboratedBy counts the listed radios whose own record carried the
// text; a radio that received the packet and reported no text (its host
// shares no messages) is a receiver and not a corroboration, and a radio
// that is not listed is not counted. And a message two different contents
// were verified for is disputed: its packet is listed, its text is not
// served by any route.
func TestMeshMessagesCorroborationAndDisputes(t *testing.T) {
	s, g, at, _ := msgFixture(t)
	ctx := context.Background()
	t0 := at.Add(40 * time.Minute)
	const two, lone, disputed = "c0c0000000000001", "c0c0000000000002", "c0c0000000000003"
	text := func(p store.MeshHeardPacket, text, proof string) store.MeshHeardPacket {
		p.Message = &store.MeshHeardMessage{Channel: "#fire", Sender: "Ridge 2", Text: text, SentAt: p.HeardAt.Truncate(time.Second), Proof: proof}
		return p
	}
	win := func(rx string, p ...store.MeshHeardPacket) store.MeshHeardWindow {
		return store.MeshHeardWindow{Receiver: rx, Boot: "c", Seq: 1, From: t0.Add(-time.Minute), To: base, ReceivedAt: base, Packets: p}
	}
	for _, w := range []store.MeshHeardWindow{
		win(dlvA, text(pktCopy(0, t0, two, 5, 1, 0, 0, ""), "seen by two", "p1"), text(pktCopy(1, t0.Add(time.Second), lone, 5, 1, 0, 0, ""), "one host's word", "p2"),
			text(pktCopy(2, t0.Add(2*time.Second), disputed, 5, 1, 0, 0, ""), "what A says it said", "p3")),
		win(dlvB, text(pktCopy(0, t0, two, 5, 1, 0, 0, ""), "seen by two", "p1"), pktCopy(1, t0.Add(time.Second), lone, 5, 1, 0, 0, ""),
			text(pktCopy(2, t0.Add(2*time.Second), disputed, 5, 1, 0, 0, ""), "what B says it said", "p4")),
		win(pktE, pktCopy(0, t0, two, 5, 1, 0, 0, "")),
		win(dlvC, text(pktCopy(0, t0, two, 5, 1, 0, 0, ""), "seen by two", "p1")), // not a listed radio
	} {
		_, _, err := s.Store.InsertMeshHeard(ctx, []store.MeshHeardWindow{w})
		require.NoError(t, err)
	}
	l, err := g.ListMeshMessages(rpcBG(), &gridv1.ListMeshMessagesRequest{From: timestamppb.New(t0.Add(-time.Minute))})
	require.NoError(t, err)
	got := map[string]*gridv1.MeshMessage{}
	for _, m := range l.GetMessages() {
		got[m.GetHash()] = m
	}
	require.Contains(t, got, two)
	assert.Equal(t, int32(2), got[two].GetCorroboratedBy(), "A and B; E reported no text, C is not listed")
	assert.Len(t, got[two].GetReceivers(), 3)
	require.Contains(t, got, lone)
	assert.Equal(t, int32(1), got[lone].GetCorroboratedBy())
	assert.Len(t, got[lone].GetReceivers(), 2)
	assert.NotContains(t, got, disputed)

	pkts, err := g.ListMeshPackets(rpcBG(), &gridv1.ListMeshPacketsRequest{From: timestamppb.New(t0.Add(-time.Minute))})
	require.NoError(t, err)
	found := false
	for _, p := range pkts.GetPackets() {
		if p.GetHash() == disputed {
			found = true
			assert.Nil(t, p.GetMessage(), "listed, without its text")
		}
		if p.GetHash() == two {
			assert.Equal(t, int32(2), p.GetMessage().GetCorroboratedBy())
		}
	}
	assert.True(t, found, "the packet's record is public as before")
	one, err := g.GetMeshPacket(rpcBG(), &gridv1.GetMeshPacketRequest{Hash: disputed})
	require.NoError(t, err)
	assert.Nil(t, one.GetPacket().GetMessage())
	assert.Equal(t, int32(2), one.GetPacket().GetReceivers())
}
