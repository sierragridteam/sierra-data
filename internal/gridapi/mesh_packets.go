package gridapi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Mesh packets: single broadcast packets out of the raw heard record, and
// for one of them each gateway radio's copy. A diagnostic: pick a message,
// see which radios got it and through which repeaters.
//
// The rules, each of which a test holds:
//
//   - A packet addressed to one node is never listed and never returned by
//     hash, and the 404 for it is the 404 for a hash nobody recorded. The
//     store's reads filter on store.MeshKindIsBroadcast; nothing here can
//     widen it.
//   - Only listed radios (deliveryNodes: a mesh event, not retired, not
//     forgotten) are read at all, so no figure here counts a radio that
//     may not be named.
//   - The sender is never given or guessed. The one exception is a radio
//     check, whose sender is SIERRA's own gateway radio and already
//     published as `reach`.
//   - A radio with no copy is "not heard" only when its record covers the
//     minute and lost nothing; otherwise it is unknown.
//   - A hop is named by the rule relay credit and the origin split use
//     (meshcore.RelayResolver: 2+ bytes, exactly one known repeater), from
//     one read of the stored nodes.

const (
	defaultPacketWindow = 24 * time.Hour
	defaultPacketLimit  = 100
	maxPacketLimit      = 500
	// packetListen is how long after the first copy a radio must have
	// been listening to be said not to have heard the packet: the window
	// in which copies count as the same packet.
	packetListen = 60 * time.Second
	// packetCatalogTTL is how long the stored mesh nodes are reused for
	// naming hops.
	packetCatalogTTL = time.Minute
	// Radio checks' matching window, as store.ComputeMeshCheckResults has
	// it: a copy from 2 s before the send to 10 min after.
	packetCheckEarly = 2 * time.Second
	packetCheckLate  = 10 * time.Minute
)

// packetCatalog is the stored mesh nodes as of one read: what a hop's
// prefix is matched against, and the names to give.
type packetCatalog struct {
	resolver *meshcore.RelayResolver
	nodes    map[string]*gridv1.MeshPacketNode // by key; absent for an event that could not be read
}

type packetCatalogCache struct {
	mu sync.Mutex
	at time.Time
	c  *packetCatalog
}

// meshPacketCatalog reads every stored meshcore node, ACTIVE or EXPIRED (a
// twin that has gone quiet still makes a prefix ambiguous), reused for a
// minute. An event that cannot be read is a candidate with no name: it can
// make a prefix ambiguous or leave a hop unnamed, never name anybody.
func (s *Service) meshPacketCatalog(ctx context.Context, now time.Time) (*packetCatalog, error) {
	if c := s.catalog; c != nil {
		c.mu.Lock()
		got, at := c.c, c.at
		c.mu.Unlock()
		if got != nil && !now.Before(at) && now.Sub(at) < packetCatalogTTL {
			return got, nil
		}
	}
	events, unreadable, err := s.Store.EventsBySourceReadable(ctx, "meshcore", gridv1.EventStatus_ACTIVE, gridv1.EventStatus_EXPIRED)
	if err != nil {
		return nil, err
	}
	var retired, forgotten map[string]bool
	if s.Cfg != nil {
		retired, _ = s.Cfg.Grid.Meshcore.RetiredKeys()
		forgotten, _ = s.Cfg.Grid.Meshcore.HeardForgetKeys()
	}
	cat := &packetCatalog{nodes: map[string]*gridv1.MeshPacketNode{}}
	known := make([]meshcore.KnownNode, 0, len(events)+len(unreadable))
	for _, id := range unreadable {
		if key := packetEventKey(id); key != "" {
			known = append(known, meshcore.KnownNode{PubKey: key})
		}
	}
	for _, ev := range events {
		key := packetEventKey(ev.GetId())
		if key == "" {
			continue
		}
		known = append(known, meshcore.KnownNode{PubKey: key, Role: ev.GetMesh().GetNodeType()})
		if retired[key] || forgotten[key] {
			continue // still a candidate for its prefix, never named
		}
		ids := ev.GetPlaceIds()
		if ids == nil {
			ids = []string{}
		}
		cat.nodes[key] = &gridv1.MeshPacketNode{Id: meshcore.EventIDPrefix + key, Name: ev.GetMesh().GetName(), PlaceIds: ids}
	}
	cat.resolver = meshcore.NewRelayResolver(known)
	if c := s.catalog; c != nil {
		c.mu.Lock()
		c.c, c.at = cat, now
		c.mu.Unlock()
	}
	return cat, nil
}

// packetEventKey is the full public key in a mesh event's id, or "".
func packetEventKey(id string) string {
	key := strings.ToLower(strings.TrimPrefix(id, meshcore.EventIDPrefix))
	if len(key) != 64 || strings.Trim(key, "0123456789abcdef") != "" {
		return ""
	}
	return key
}

// hop names one path prefix.
func (c *packetCatalog) hop(prefix string) *gridv1.MeshPacketHop {
	prefix = strings.ToLower(prefix)
	h := &gridv1.MeshPacketHop{Prefix: prefix, Candidates: int32(c.resolver.Carriers(prefix))}
	if key := c.resolver.Hop(prefix); key != "" {
		h.Node = c.nodes[key] // nil for a node that may not be named
	}
	return h
}

// packetRadios is the listed radios, as nodes to publish.
func (s *Service) packetRadios(ctx context.Context, now time.Time) (map[string]deliveryNode, error) {
	// Every radio with an hour on record: the mark is the rollup's concern
	// (which hours may be named), and no hour is named here.
	return s.deliveryNodes(ctx, now.Add(24*time.Hour))
}

func packetNode(key string, n deliveryNode) *gridv1.MeshPacketNode {
	ids := n.placeIDs
	if ids == nil {
		ids = []string{}
	}
	return &gridv1.MeshPacketNode{Id: meshcore.EventIDPrefix + key, Name: n.name, PlaceIds: ids}
}

// packetChecks indexes the radio checks whose packet could have been first
// heard in [from, to), by hash.
func (s *Service) packetChecks(ctx context.Context, from, to time.Time) (map[string][]store.MeshCheck, error) {
	checks, err := s.Store.MeshChecksBetween(ctx, from.Add(-packetCheckLate), to.Add(packetCheckEarly+time.Millisecond))
	if err != nil {
		return nil, err
	}
	out := map[string][]store.MeshCheck{}
	for _, c := range checks {
		out[c.Hash] = append(out[c.Hash], c)
	}
	return out, nil
}

// checkOf is the radio check a packet is, or nil: same hash, first heard
// from 2 s before the send to 10 min after.
func checkOf(p store.MeshPacket, checks map[string][]store.MeshCheck) *store.MeshCheck {
	first := p.FirstHeardAt()
	for i, c := range checks[p.Hash] {
		if !first.Before(c.SentAt.Add(-packetCheckEarly)) && !first.After(c.SentAt.Add(packetCheckLate)) {
			return &checks[p.Hash][i]
		}
	}
	return nil
}

// packetKinds maps the published kind to the payload types to read.
func packetKinds(k gridv1.MeshPacketKind) ([]int, error) {
	switch k {
	case gridv1.MeshPacketKind_MESH_PACKET_KIND_UNSPECIFIED:
		return nil, nil
	case gridv1.MeshPacketKind_ADVERT:
		return []int{4}, nil
	case gridv1.MeshPacketKind_CHANNEL_TEXT, gridv1.MeshPacketKind_RADIO_CHECK:
		return []int{5}, nil
	case gridv1.MeshPacketKind_CHANNEL_DATA:
		return []int{6}, nil
	}
	return nil, fmt.Errorf("kind %d: want ADVERT, CHANNEL_TEXT, CHANNEL_DATA or RADIO_CHECK", int32(k))
}

// packetHeader builds the published packet. radios are the listed ones.
func packetHeader(p store.MeshPacket, check *store.MeshCheck, radios map[string]deliveryNode) *gridv1.MeshPacket {
	out := &gridv1.MeshPacket{Hash: p.Hash, FirstHeardAt: timestamppb.New(p.FirstHeardAt()), Route: gridv1.MeshPacketRoute_NOT_FLOODED}
	switch p.Kind() {
	case 4:
		out.Kind = gridv1.MeshPacketKind_ADVERT
	case 6:
		out.Kind = gridv1.MeshPacketKind_CHANNEL_DATA
	default:
		out.Kind = gridv1.MeshPacketKind_CHANNEL_TEXT
	}
	if check != nil {
		out.Kind = gridv1.MeshPacketKind_RADIO_CHECK
		out.Check = &gridv1.MeshPacketCheck{Id: check.ID, SentAt: timestamppb.New(check.SentAt)}
		if n, ok := radios[check.Sender]; ok {
			out.Check.Sender = packetNode(check.Sender, n)
		}
	}
	seen := map[string]bool{}
	maxHops := -1
	for _, c := range p.Copies {
		seen[c.Receiver] = true
		if meshcore.PathIsRelayHops(c.Route, c.Kind) {
			maxHops = max(maxHops, c.Hops)
		}
	}
	out.Receivers = int32(len(seen))
	if maxHops >= 0 {
		out.Route = gridv1.MeshPacketRoute_FLOOD
		out.MaxHops = wrapperspb.Int32(int32(maxHops))
	}
	return out
}

// ListMeshPackets lists broadcast packets, newest first.
func (g *GridServer) ListMeshPackets(ctx context.Context, req *gridv1.ListMeshPacketsRequest) (*gridv1.MeshPacketList, error) {
	s := g.svc
	now := s.Now()
	to := now
	if req.GetTo() != nil {
		to = req.GetTo().AsTime()
	}
	from := to.Add(-defaultPacketWindow)
	if req.GetFrom() != nil {
		from = req.GetFrom().AsTime()
	}
	if !from.Before(to) {
		return nil, invalidErr(errors.New("from must be before to"))
	}
	kinds, err := packetKinds(req.GetKind())
	if err != nil {
		return nil, invalidErr(err)
	}
	limit := int(req.GetLimit())
	switch {
	case limit < 0:
		return nil, invalidErr(errors.New("limit must not be negative"))
	case limit == 0:
		limit = defaultPacketLimit
	case limit > maxPacketLimit:
		limit = maxPacketLimit
	}
	radius := req.GetRadiusKm()
	if math.IsNaN(radius) || radius < 0 || radius > maxDeliveryRadiusKm {
		return nil, invalidErr(fmt.Errorf("radiusKm must be between 0 and %g", maxDeliveryRadiusKm))
	}
	if radius == 0 {
		radius = defaultDeliveryRadiusKm
	}
	var place *gridv1.Place
	if p := strings.TrimSpace(req.GetPlace()); p != "" {
		place, err = s.Store.GetPlace(ctx, p)
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFoundErr("unknown place: %q", p)
		}
		if err != nil {
			return nil, internalErr(ctx, err)
		}
	}
	floor, err := s.Store.MeshHeardFloor(ctx)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	if to.After(now) {
		to = now
	}
	if from.Before(floor) {
		from = floor
	}
	if to.Before(from) {
		to = from
	}
	scope, inScope := deliveryScope(place, radius)
	out := &gridv1.MeshPacketList{From: timestamppb.New(from.UTC()), To: timestamppb.New(to.UTC()), KeptSince: tsOrNil(floor),
		Packets: []*gridv1.MeshPacket{}, Scope: scope}
	if !from.Before(to) {
		return out, nil
	}
	radios, err := s.packetRadios(ctx, now)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	keys := make([]string, 0, len(radios))
	for k := range radios {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if place != nil {
		// A place none of whose radios is listed has no packets: say so
		// without walking the window to find that out.
		any := false
		for _, n := range radios {
			any = any || inScope(n)
		}
		if !any {
			return out, nil
		}
	}
	checks, err := s.packetChecks(ctx, from, to)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	var keep func(store.MeshPacket) bool
	if place != nil || req.GetKind() == gridv1.MeshPacketKind_CHANNEL_TEXT || req.GetKind() == gridv1.MeshPacketKind_RADIO_CHECK {
		keep = func(p store.MeshPacket) bool {
			switch isCheck := checkOf(p, checks) != nil; req.GetKind() {
			case gridv1.MeshPacketKind_CHANNEL_TEXT:
				if isCheck {
					return false
				}
			case gridv1.MeshPacketKind_RADIO_CHECK:
				if !isCheck {
					return false
				}
			}
			if place == nil {
				return true
			}
			for _, c := range p.Copies {
				if inScope(radios[c.Receiver]) {
					return true
				}
			}
			return false
		}
	}
	packets, truncated, err := s.Store.MeshPackets(ctx, from, to, kinds, keys, keep, limit)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	out.Truncated = truncated
	for _, p := range packets {
		out.Packets = append(out.Packets, packetHeader(p, checkOf(p, checks), radios))
	}
	return out, nil
}

// errNoPacket is the one answer for a hash nobody recorded, a hash that is
// not a hash, and the hash of a packet addressed to one node.
func errNoPacket() error { return notFoundErr("no broadcast packet with that hash is on record") }

// GetMeshPacket returns one broadcast packet and each radio's record of it.
func (g *GridServer) GetMeshPacket(ctx context.Context, req *gridv1.GetMeshPacketRequest) (*gridv1.MeshPacketDetail, error) {
	s := g.svc
	now := s.Now()
	hash := strings.ToLower(strings.TrimSpace(req.GetHash()))
	if len(hash) != 16 || strings.Trim(hash, "0123456789abcdef") != "" {
		return nil, errNoPacket()
	}
	var at time.Time
	if req.GetAt() != nil {
		at = req.GetAt().AsTime()
	}
	radios, err := s.packetRadios(ctx, now)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	keys := make([]string, 0, len(radios))
	for k := range radios {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	p, err := s.Store.MeshPacketByHash(ctx, hash, at, keys)
	if errors.Is(err, store.ErrNotFound) {
		return nil, errNoPacket()
	}
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	first := p.FirstHeardAt()
	checks, err := s.packetChecks(ctx, first, first.Add(time.Millisecond))
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	cat, err := s.meshPacketCatalog(ctx, now)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	listening, err := s.Store.MeshHeardListening(ctx, first, first.Add(packetListen))
	if err != nil {
		return nil, internalErr(ctx, err)
	}

	out := &gridv1.MeshPacketDetail{Packet: packetHeader(p, checkOf(p, checks), radios),
		Copies: []*gridv1.MeshPacketCopy{}, NotHeard: []*gridv1.MeshPacketNode{}, Unknown: []*gridv1.MeshPacketNode{},
		Links: []*gridv1.MeshPacketLink{}}
	type link struct {
		l    *gridv1.MeshPacketLink
		a, b string
	}
	links := map[[2]string]*link{}
	hopKey := func(h *gridv1.MeshPacketHop) string {
		if h.GetNode() != nil {
			return h.GetNode().GetId()
		}
		return "prefix:" + h.GetPrefix()
	}
	byRadio := map[string]*gridv1.MeshPacketCopy{}
	for _, c := range p.Copies { // oldest first
		var path []*gridv1.MeshPacketHop
		flooded := meshcore.PathIsRelayHops(c.Route, c.Kind)
		if flooded && c.HashSize > 0 {
			for i := 0; i < c.Hops && (i+1)*c.HashSize*2 <= len(c.Path); i++ {
				path = append(path, cat.hop(c.Path[i*c.HashSize*2:(i+1)*c.HashSize*2]))
			}
		}
		// The hops this copy shows: repeater to repeater, then the last
		// repeater to the radio. Nothing from the sender.
		chain := append(append([]*gridv1.MeshPacketHop{}, path...),
			&gridv1.MeshPacketHop{Node: packetNode(c.Receiver, radios[c.Receiver]), Candidates: 1})
		for i := 0; i+1 < len(chain); i++ {
			k := [2]string{hopKey(chain[i]), hopKey(chain[i+1])}
			if k[0] == k[1] {
				continue
			}
			if links[k] == nil {
				links[k] = &link{l: &gridv1.MeshPacketLink{From: chain[i], To: chain[i+1], ToReceiver: i+2 == len(chain)}, a: k[0], b: k[1]}
			}
			links[k].l.Copies++
		}
		if cp := byRadio[c.Receiver]; cp != nil {
			cp.TimesHeard++
			continue
		}
		cp := &gridv1.MeshPacketCopy{Radio: packetNode(c.Receiver, radios[c.Receiver]), HeardAt: timestamppb.New(c.HeardAt),
			Path: path, Snr: c.SNR, Rssi: int32(c.RSSI), TimesHeard: 1}
		if cp.Path == nil {
			cp.Path = []*gridv1.MeshPacketHop{}
		}
		if flooded {
			cp.Hops = wrapperspb.Int32(int32(c.Hops))
		}
		byRadio[c.Receiver] = cp
		out.Copies = append(out.Copies, cp)
	}
	sender := ""
	if c := checkOf(p, checks); c != nil {
		sender = c.Sender // not a receiver of its own check, as in reach
	}
	for _, k := range keys {
		if byRadio[k] != nil || k == sender {
			continue
		}
		if listening[k] {
			out.NotHeard = append(out.NotHeard, packetNode(k, radios[k]))
		} else {
			out.Unknown = append(out.Unknown, packetNode(k, radios[k]))
		}
	}
	ordered := make([]*link, 0, len(links))
	for _, l := range links {
		ordered = append(ordered, l)
	}
	sort.Slice(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if a.l.Copies != b.l.Copies {
			return a.l.Copies > b.l.Copies
		}
		if a.a != b.a {
			return a.a < b.a
		}
		return a.b < b.b
	})
	for _, l := range ordered {
		out.Links = append(out.Links, l.l)
	}
	return out, nil
}
