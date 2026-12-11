package gridapi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// What a packet says, in the two cases that are published, and the views
// built on them: public channel messages (GET /api/v1/mesh/messages, and
// `message` on a packet) and which radios hear a node's adverts
// (GET /api/v1/mesh/advert-reach, /mesh/reach-of, and `sender` on an
// advert).
//
// The rules, each of which a test holds:
//
//   - A message is served only for a channel in
//     grid.meshcore.messageChannels AS CONFIGURED NOW: the store is asked
//     for those channels only, so taking a channel off the list unpublishes
//     its messages with the next request, before the maintenance tick has
//     deleted them. The same for grid.meshcore.messageForget (a hash, a
//     sender name).
//   - Private channels and direct messages are not held: there is no key
//     to read one with (the relay names public channels only), and a
//     direct packet is not even listed (store.MeshKindIsBroadcast).
//   - A sender name and a text are a stranger's. They are data: never
//     logged, never put in an error, never interpreted. Escaping is the
//     JSON encoder's and then the client's.
//   - An advert's sender is given only when it is a node the public events
//     route serves (packetCatalog), like a hop's name: the Grid does not
//     publish a key here that it publishes nowhere else.
//   - Reach reads adverts only, through the heard-from slots, budget and
//     cache: its cost is bounded the same way.

// messageRules is what may be served of messages, from the configuration.
type messageRules struct {
	channels      []string // sorted names
	forgetHashes  map[string]bool
	forgetSenders map[string]bool
}

// listed names the channels for an error message (configuration, not
// content).
func (r messageRules) listed() string {
	if len(r.channels) == 0 {
		return "none are published"
	}
	return strings.Join(r.channels, ", ")
}

func (r messageRules) forgotten(hash string, m store.MeshHeardMessage) bool {
	return r.forgetHashes[hash] || r.forgetSenders[meshheard.SenderKey(m.Sender)]
}

// messageRules reads grid.meshcore.messageChannels and messageForget. Both
// were validated at load; an entry that does not parse is left out here,
// which can only publish less.
func (s *Service) messageRules() messageRules {
	r := messageRules{forgetHashes: map[string]bool{}, forgetSenders: map[string]bool{}}
	if s.Cfg == nil {
		return r
	}
	names, err := s.Cfg.Grid.Meshcore.MessageChannelNames()
	if err != nil {
		return r
	}
	for name := range names {
		r.channels = append(r.channels, name)
	}
	sort.Strings(r.channels)
	forget, err := s.Cfg.Grid.Meshcore.MessageForgetRules()
	if err != nil {
		// A takedown that cannot be read: serve no message at all rather
		// than one it may have named.
		r.channels = nil
		return r
	}
	for _, h := range forget.Hashes {
		r.forgetHashes[h] = true
	}
	for _, n := range forget.Senders {
		r.forgetSenders[n] = true
	}
	return r
}

// packetFacts sets `message` on the channel text packets and `sender` on
// the adverts among packets, from what is stored for their hashes.
func (s *Service) packetFacts(ctx context.Context, now time.Time, rules messageRules, radios map[string]deliveryNode, packets []*gridv1.MeshPacket) error {
	var hashes []string
	for _, p := range packets {
		switch p.GetKind() {
		case gridv1.MeshPacketKind_ADVERT, gridv1.MeshPacketKind_CHANNEL_TEXT, gridv1.MeshPacketKind_RADIO_CHECK:
			hashes = append(hashes, p.GetHash())
		}
	}
	if len(hashes) == 0 {
		return nil
	}
	messages, senders, err := s.Store.MeshPacketFacts(ctx, hashes, rules.channels)
	if err != nil {
		return err
	}
	var cat *packetCatalog
	for _, p := range packets {
		switch p.GetKind() {
		case gridv1.MeshPacketKind_ADVERT:
			key, ok := senders[p.GetHash()]
			if !ok {
				continue
			}
			if cat == nil {
				if cat, err = s.meshPacketCatalog(ctx, now); err != nil {
					return err
				}
			}
			p.Sender = cat.nodes[key] // nil for a node the events route does not serve
		case gridv1.MeshPacketKind_CHANNEL_TEXT, gridv1.MeshPacketKind_RADIO_CHECK:
			if m, ok := messages[p.GetHash()]; ok && !rules.forgotten(p.GetHash(), m) {
				// Only the listed radios are counted, as only they are
				// named as receivers.
				by := 0
				for _, r := range m.ProvedBy {
					if _, listed := radios[r]; listed {
						by++
					}
				}
				p.Message = &gridv1.MeshPacketMessage{Channel: m.Channel, SenderName: m.Sender, Text: m.Text,
					SentAt: timestamppb.New(m.SentAt), CorroboratedBy: int32(by)}
			}
		}
	}
	return nil
}

// ListMeshMessages lists public channel messages, newest first: the packet
// list under its message filter, each entry with its text and the radios
// that received it.
func (g *GridServer) ListMeshMessages(ctx context.Context, req *gridv1.ListMeshMessagesRequest) (*gridv1.MeshMessageList, error) {
	s := g.svc
	list, packets, radios, err := s.listMeshPackets(ctx, &gridv1.ListMeshPacketsRequest{
		From: req.GetFrom(), To: req.GetTo(), Place: req.GetPlace(), RadiusKm: req.GetRadiusKm(),
		Limit: req.GetLimit(), Before: req.GetBefore(), Channel: req.GetChannel(), HasMessage: true})
	if err != nil {
		return nil, err
	}
	out := &gridv1.MeshMessageList{From: list.GetFrom(), To: list.GetTo(), KeptSince: list.GetKeptSince(),
		Channels: s.messageRules().channels, Messages: []*gridv1.MeshMessage{},
		Truncated: list.GetTruncated(), Scope: list.GetScope(), NextBefore: list.GetNextBefore(), ScanLimited: list.GetScanLimited()}
	if out.Channels == nil {
		out.Channels = []string{}
	}
	for i, h := range list.GetPackets() {
		p, msg := packets[i], h.GetMessage()
		m := &gridv1.MeshMessage{Hash: h.GetHash(), FirstHeardAt: h.GetFirstHeardAt(), Channel: msg.GetChannel(),
			SenderName: msg.GetSenderName(), Text: msg.GetText(), SentAt: msg.GetSentAt(), CorroboratedBy: msg.GetCorroboratedBy(),
			MaxHops: h.GetMaxHops(), FirstHops: h.GetFirstHops(), CopiesCapped: h.GetCopiesCapped()}
		first := p.FirstHeardAt()
		seen := map[string]bool{}
		for _, c := range p.Copies { // oldest first: a radio's first copy
			n, listed := radios[c.Receiver]
			if seen[c.Receiver] || !listed {
				continue
			}
			seen[c.Receiver] = true
			rx := &gridv1.MeshMessageReceiver{Radio: packetNode(c.Receiver, n), HeardAt: timestamppb.New(c.HeardAt),
				Late: c.HeardAt.Sub(first) > packetLateAfter}
			if meshcore.PathIsRelayHops(c.Route, c.Kind) {
				rx.Hops = wrapperspb.Int32(int32(c.Hops))
			}
			m.Receivers = append(m.Receivers, rx)
		}
		out.Messages = append(out.Messages, m)
	}
	return out, nil
}

const (
	defaultReachLimit = 100
	maxReachLimit     = 500
)

// reachWindow is the window and radios of a reach request: whole hours of
// the raw record, and the listed radios (those of the place, when given).
// ok is false when there is nothing to read.
type reachWindow struct {
	now, from, to, floor time.Time
	radios               map[string]deliveryNode
	keys                 []string
	scope                *gridv1.MeshDeliveryScope
}

func (s *Service) reachWindow(ctx context.Context, fromTS, toTS *timestamppb.Timestamp, placeRef string, radius float64) (reachWindow, error) {
	w := reachWindow{now: s.Now()}
	to := w.now
	if toTS != nil {
		to = toTS.AsTime()
	}
	from := to.Add(-defaultPacketWindow)
	if fromTS != nil {
		from = fromTS.AsTime()
	}
	if !from.Before(to) {
		return w, invalidErr(errors.New("from must be before to"))
	}
	if math.IsNaN(radius) || radius < 0 || radius > maxDeliveryRadiusKm {
		return w, invalidErr(fmt.Errorf("radiusKm must be between 0 and %g", maxDeliveryRadiusKm))
	}
	if radius == 0 {
		radius = defaultDeliveryRadiusKm
	}
	var place *gridv1.Place
	if p := strings.TrimSpace(placeRef); p != "" {
		var err error
		place, err = s.Store.GetPlace(ctx, p)
		if errors.Is(err, store.ErrNotFound) {
			return w, notFoundErr("unknown place: %q", p)
		}
		if err != nil {
			return w, internalErr(ctx, err)
		}
	}
	floor, err := s.Store.MeshHeardFloor(ctx)
	if err != nil {
		return w, packetErr(ctx, err)
	}
	w.floor = floor
	from, to = s.rawWindow(w.now, floor, from, to)
	w.from, w.to = from.UTC().Truncate(time.Hour), to.UTC().Truncate(time.Hour)
	scope, inScope := deliveryScope(place, radius)
	w.scope = scope
	if w.radios, err = s.packetRadios(ctx, w.now); err != nil {
		return w, packetErr(ctx, err)
	}
	for k, n := range w.radios {
		if place == nil || inScope(n) {
			w.keys = append(w.keys, k)
		}
	}
	sort.Strings(w.keys)
	return w, nil
}

// GetMeshAdvertReach lists the served mesh nodes by how many listed radios
// recorded their adverts.
func (g *GridServer) GetMeshAdvertReach(ctx context.Context, req *gridv1.GetMeshAdvertReachRequest) (*gridv1.MeshAdvertReach, error) {
	s := g.svc
	limit := int(req.GetLimit())
	switch {
	case limit < 0:
		return nil, invalidErr(errors.New("limit must not be negative"))
	case limit == 0:
		limit = defaultReachLimit
	case limit > maxReachLimit:
		limit = maxReachLimit
	}
	ctx, cancel := context.WithTimeout(ctx, packetTimeout)
	defer cancel()
	w, err := s.reachWindow(ctx, req.GetFrom(), req.GetTo(), req.GetPlace(), req.GetRadiusKm())
	if err != nil {
		return nil, err
	}
	out := &gridv1.MeshAdvertReach{From: timestamppb.New(w.from), To: timestamppb.New(w.to), KeptSince: tsOrNil(w.floor),
		Scope: w.scope, RadiosAsked: int32(len(w.keys)), Nodes: []*gridv1.MeshAdvertReachNode{}}
	if !w.from.Before(w.to) || len(w.keys) == 0 {
		return out, nil
	}
	cat, err := s.meshPacketCatalog(ctx, w.now)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	// Only the nodes the events route serves are counted at all, so the
	// total says nothing of a node that is not public. Always the whole
	// list (maxReachLimit), cut to the request's limit below: one cached
	// answer serves every limit.
	served := make([]string, 0, len(cat.nodes))
	for key := range cat.nodes {
		served = append(served, key)
	}
	sort.Strings(served)
	key := fmt.Sprintf("reach-%d-%d-%s", w.from.Unix(), w.to.Unix(), strings.Join(w.keys, ","))
	res, err := cachedSummary(ctx, s.heardFrom, w.now, key, func(ctx context.Context) (store.MeshReach, error) {
		return s.Store.MeshReach(ctx, w.keys, served, w.from, w.to, maxReachLimit)
	})
	if err != nil {
		return nil, summaryErr(ctx, err)
	}
	out.From, out.WindowShortened = timestamppb.New(res.From.UTC()), res.Shortened
	for _, n := range res.Nodes {
		node := cat.nodes[n.Node]
		if node == nil {
			continue // left the catalogue since the answer was computed
		}
		if len(out.Nodes) == limit {
			break
		}
		row := &gridv1.MeshAdvertReachNode{Node: node, Radios: int32(n.Radios), Adverts: int32(n.Adverts),
			LastHeardAt: timestamppb.New(n.LastHeardAt)}
		if n.HasHops {
			row.HopsMin = wrapperspb.Int32(int32(n.HopsMin))
		}
		out.Nodes = append(out.Nodes, row)
	}
	out.TotalNodes = int32(res.Total)
	out.Truncated = res.Total > len(out.Nodes)
	return out, nil
}

// GetMeshReachOf says which listed radios recorded one node's adverts.
func (g *GridServer) GetMeshReachOf(ctx context.Context, req *gridv1.GetMeshReachOfRequest) (*gridv1.MeshReachOf, error) {
	s := g.svc
	nodeKey := packetEventKey(strings.TrimSpace(req.GetNode()))
	if nodeKey == "" {
		return nil, invalidErr(errors.New("node must be a mesh node's event id (meshcore:{public key}) or its 64-character public key"))
	}
	ctx, cancel := context.WithTimeout(ctx, packetTimeout)
	defer cancel()
	w, err := s.reachWindow(ctx, req.GetFrom(), req.GetTo(), "", 0)
	if err != nil {
		return nil, err
	}
	cat, err := s.meshPacketCatalog(ctx, w.now)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	node := cat.nodes[nodeKey]
	if node == nil {
		// Also the answer for a key that exists and is not served.
		return nil, notFoundErr("no mesh node with that key is served")
	}
	out := &gridv1.MeshReachOf{From: timestamppb.New(w.from), To: timestamppb.New(w.to), KeptSince: tsOrNil(w.floor),
		Node: node, RadiosAsked: int32(len(w.keys)), Radios: []*gridv1.MeshReachRadio{}}
	if !w.from.Before(w.to) || len(w.keys) == 0 {
		return out, nil
	}
	key := fmt.Sprintf("of-%s-%d-%d-%s", nodeKey, w.from.Unix(), w.to.Unix(), strings.Join(w.keys, ","))
	res, err := cachedSummary(ctx, s.heardFrom, w.now, key, func(ctx context.Context) (store.MeshReachOf, error) {
		return s.Store.MeshReachOf(ctx, nodeKey, w.keys, w.from, w.to)
	})
	if err != nil {
		return nil, summaryErr(ctx, err)
	}
	out.From, out.WindowShortened = timestamppb.New(res.From.UTC()), res.Shortened
	out.Adverts, out.AdvertsCapped = int32(res.Adverts), res.Capped
	for _, r := range res.Radios {
		n, ok := w.radios[r.Receiver]
		if !ok {
			continue
		}
		row := &gridv1.MeshReachRadio{Radio: packetNode(r.Receiver, n), Adverts: int32(r.Adverts), Copies: int32(r.Copies),
			FirstHeardAt: timestamppb.New(r.FirstHeardAt), LastHeardAt: timestamppb.New(r.LastAt)}
		if r.HopAdverts > 0 {
			row.HopsMedian = wrapperspb.Double(r.HopsMedian)
			row.HopsMin, row.HopsMax = wrapperspb.Int32(int32(r.HopsMin)), wrapperspb.Int32(int32(r.HopsMax))
		}
		out.Radios = append(out.Radios, row)
	}
	return out, nil
}
