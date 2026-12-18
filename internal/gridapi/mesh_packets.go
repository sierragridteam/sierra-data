package gridapi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dpup/prefab/logging"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/lib/httperr"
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
//     published as `reach`; as in reach, that radio is not a receiver of
//     its own check (the store leaves its echo out of the packet).
//   - What a packet is, is the store's (store.groupPackets): the list and
//     the detail cannot disagree. A copy up to ten minutes after the first
//     is the packet arriving late, as reach has it for a check.
//   - A radio with no copy is "not heard" only when its record covers the
//     minute from the first copy and lost nothing; otherwise it is unknown.
//   - A hop is named by the rule relay credit and the origin split use
//     (meshcore.RelayResolver: 2+ bytes, exactly one repeater), over the
//     mesh nodes the public events route serves, no more and no fewer: a
//     node whose event is resolved (retired) or unreadable is not a
//     candidate; a node in heardForget is, like any other.
//   - A request reads a bounded number of records (the store's scan limit)
//     and runs under packetTimeout.

const (
	defaultPacketWindow = 24 * time.Hour
	defaultPacketLimit  = 100
	maxPacketLimit      = 500
	// packetRetention is how far back the raw record goes when the config
	// does not say (grid.meshcore.heardRetention's default).
	packetRetention = 7 * 24 * time.Hour
	// packetCatalogTTL is how long the stored mesh nodes are reused for
	// naming hops.
	packetCatalogTTL = time.Minute
	// packetTimeout bounds either route's reads.
	packetTimeout = 5 * time.Second
	// packetLateAfter is how long after the first copy a radio's copy is
	// called late: the hourly figures' copy window.
	packetLateAfter = 60 * time.Second
	// packetUnknownWithin: a radio with no hour on record for longer than
	// this is not listed as unknown for a packet.
	packetUnknownWithin = 7 * 24 * time.Hour
)

// packetCatalog is the stored mesh nodes as of one read: what a hop's
// prefix is matched against, and the names to give.
type packetCatalog struct {
	resolver *meshcore.RelayResolver
	nodes    map[string]*gridv1.MeshPacketNode // by key
}

type packetCatalogCache struct {
	mu sync.Mutex
	at time.Time
	c  *packetCatalog
}

// meshPacketCatalog reads the stored meshcore nodes a hop may be named
// from, reused for a minute: exactly the nodes the public events route
// serves as mesh nodes, ACTIVE or EXPIRED (a twin that has gone quiet
// still makes a prefix ambiguous), so a count here never contradicts what
// anyone can list. An event that is resolved (a retired node) or cannot be
// read is not served and is not here. grid.meshcore.heardForget is NOT a
// reason to leave a node out: it removes a radio's record as a RECEIVER;
// on other radios' paths it is a catalogued repeater like any other.
func (s *Service) meshPacketCatalog(ctx context.Context, now time.Time) (*packetCatalog, error) {
	if c := s.catalog; c != nil {
		c.mu.Lock()
		got, at := c.c, c.at
		c.mu.Unlock()
		if got != nil && !now.Before(at) && now.Sub(at) < packetCatalogTTL {
			return got, nil
		}
	}
	events, _, err := s.Store.EventsBySourceReadable(ctx, "meshcore", gridv1.EventStatus_ACTIVE, gridv1.EventStatus_EXPIRED)
	if err != nil {
		return nil, err
	}
	cat := &packetCatalog{nodes: map[string]*gridv1.MeshPacketNode{}}
	known := make([]meshcore.KnownNode, 0, len(events))
	for _, ev := range events {
		key := packetEventKey(ev.GetId())
		if key == "" {
			continue
		}
		known = append(known, meshcore.KnownNode{PubKey: key, Role: ev.GetMesh().GetNodeType()})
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
		h.Node = c.nodes[key]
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
func packetHeader(p store.MeshPacket, radios map[string]deliveryNode) *gridv1.MeshPacket {
	check := p.Check
	out := &gridv1.MeshPacket{Hash: p.Hash, FirstHeardAt: timestamppb.New(p.FirstHeardAt()), Route: gridv1.MeshPacketRoute_NOT_FLOODED,
		CopiesCapped: p.Capped}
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
	// The first copy's own hops: what the detail's first entry says.
	if len(p.Copies) > 0 && meshcore.PathIsRelayHops(p.Copies[0].Route, p.Copies[0].Kind) {
		out.FirstHops = wrapperspb.Int32(int32(p.Copies[0].Hops))
	}
	return out
}

// ListMeshPackets lists broadcast packets, newest first.
func (g *GridServer) ListMeshPackets(ctx context.Context, req *gridv1.ListMeshPacketsRequest) (*gridv1.MeshPacketList, error) {
	out, _, _, err := g.svc.listMeshPackets(ctx, req)
	return out, err
}

// listMeshPackets is ListMeshPackets, and also hands back what the
// messages route builds its lines from: the page's packets with their
// copies, each beside its published entry (out.Packets[i] is of
// packets[i]), and the listed radios.
func (s *Service) listMeshPackets(ctx context.Context, req *gridv1.ListMeshPacketsRequest) (*gridv1.MeshPacketList, []store.MeshPacket, map[string]deliveryNode, error) {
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
		return nil, nil, nil, invalidErr(errors.New("from must be before to"))
	}
	kinds, err := packetKinds(req.GetKind())
	if err != nil {
		return nil, nil, nil, invalidErr(err)
	}
	limit := int(req.GetLimit())
	switch {
	case limit < 0:
		return nil, nil, nil, invalidErr(errors.New("limit must not be negative"))
	case limit == 0:
		limit = defaultPacketLimit
	case limit > maxPacketLimit:
		limit = maxPacketLimit
	}
	radius := req.GetRadiusKm()
	if math.IsNaN(radius) || radius < 0 || radius > maxDeliveryRadiusKm {
		return nil, nil, nil, invalidErr(fmt.Errorf("radiusKm must be between 0 and %g", maxDeliveryRadiusKm))
	}
	if radius == 0 {
		radius = defaultDeliveryRadiusKm
	}
	var place *gridv1.Place
	if p := strings.TrimSpace(req.GetPlace()); p != "" {
		place, err = s.Store.GetPlace(ctx, p)
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, nil, notFoundErr("unknown place: %q", p)
		}
		if err != nil {
			return nil, nil, nil, internalErr(ctx, err)
		}
	}
	q := store.MeshPacketQuery{Kinds: kinds, Limit: limit,
		ChecksOnly: req.GetKind() == gridv1.MeshPacketKind_RADIO_CHECK, NoChecks: req.GetKind() == gridv1.MeshPacketKind_CHANNEL_TEXT}
	rules := s.messageRules()
	if ch := req.GetChannel(); ch != "" {
		// Exactly as listed: a channel's key derives from its name's bytes.
		if !slices.Contains(rules.channels, ch) {
			return nil, nil, nil, invalidErr(fmt.Errorf("channel must be one of the public channels this server publishes: %s", rules.listed()))
		}
		q.Messages, q.MessageChannels = true, []string{ch}
	} else if req.GetHasMessage() {
		q.Messages, q.MessageChannels = true, rules.channels
	}
	if b := req.GetBefore(); b != "" {
		if q.BeforeMs, q.BeforeHash, err = parsePacketCursor(b); err != nil {
			return nil, nil, nil, invalidErr(err)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, packetTimeout)
	defer cancel()
	floor, err := s.Store.MeshHeardFloor(ctx)
	if err != nil {
		return nil, nil, nil, packetErr(ctx, err)
	}
	from, to = s.rawWindow(now, floor, from, to)
	scope, inScope := deliveryScope(place, radius)
	out := &gridv1.MeshPacketList{From: timestamppb.New(from.UTC()), To: timestamppb.New(to.UTC()), KeptSince: tsOrNil(floor),
		Packets: []*gridv1.MeshPacket{}, Scope: scope}
	if !from.Before(to) {
		return out, nil, nil, nil
	}
	radios, err := s.packetRadios(ctx, now)
	if err != nil {
		return nil, nil, nil, packetErr(ctx, err)
	}
	for k, n := range radios {
		q.Receivers = append(q.Receivers, k)
		if place != nil && inScope(n) {
			q.Scope = append(q.Scope, k)
		}
	}
	sort.Strings(q.Receivers)
	sort.Strings(q.Scope)
	if place != nil && q.Scope == nil {
		return out, nil, nil, nil // no listed radio in the place: nothing to read
	}
	q.From, q.To = from, to
	page, err := s.Store.MeshPackets(ctx, q)
	if err != nil {
		return nil, nil, nil, packetErr(ctx, err)
	}
	out.Truncated, out.ScanLimited = page.More, page.ScanLimited
	if page.More {
		out.NextBefore = fmt.Sprintf("%d-%s", page.NextMs, page.NextHash)
	}
	kept := make([]store.MeshPacket, 0, len(page.Packets))
	for _, p := range page.Packets {
		out.Packets = append(out.Packets, packetHeader(p, radios))
		kept = append(kept, p)
	}
	if err := s.packetFacts(ctx, now, rules, radios, out.Packets); err != nil {
		return nil, nil, nil, packetErr(ctx, err)
	}
	if q.Messages {
		// A message taken down since the walk read it (a takedown the
		// maintenance tick has not applied yet) is not listed.
		n := 0
		for i, p := range out.Packets {
			if p.GetMessage() != nil {
				out.Packets[n], kept[n] = p, kept[i]
				n++
			}
		}
		out.Packets, kept = out.Packets[:n], kept[:n]
	}
	return out, kept, radios, nil
}

// rawWindow clamps a requested window to the raw heard record: not after
// now, and nothing older than the prune's floor, or before anything was
// pruned the retention itself, so no request walks back to the year 1.
// from == to when nothing is left.
func (s *Service) rawWindow(now, floor, from, to time.Time) (time.Time, time.Time) {
	if to.After(now) {
		to = now
	}
	oldest := now.Add(-packetRetention)
	if s.Cfg != nil && s.Cfg.Grid.Meshcore.HeardRetention > 0 {
		oldest = now.Add(-s.Cfg.Grid.Meshcore.HeardRetention)
	}
	if floor.After(oldest) {
		oldest = floor
	}
	if from.Before(oldest) {
		from = oldest
	}
	if to.Before(from) {
		to = from
	}
	return from, to
}

// parsePacketCursor reads a nextBefore: "{unix ms}-{hash, or nothing}".
func parsePacketCursor(v string) (int64, string, error) {
	msPart, hash, ok := strings.Cut(v, "-")
	ms, err := strconv.ParseInt(msPart, 10, 64)
	if !ok || err != nil || ms <= 0 || strings.Trim(hash, "0123456789abcdef") != "" || (hash != "" && len(hash) != 16) {
		return 0, "", errors.New("before must be a nextBefore value from this route")
	}
	return ms, hash, nil
}

// packetErr is internalErr, except that the route's own deadline is said
// to be that: the caller can ask for less.
func packetErr(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		logging.Infow(logging.EnsureLogger(ctx), "gridapi: a mesh packets read passed its deadline", "error", err)
		return httperr.Presentable(codes.DeadlineExceeded, "reading the packet record took too long; ask for a shorter window")
	}
	return internalErr(ctx, err)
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
	ctx, cancel := context.WithTimeout(ctx, packetTimeout)
	defer cancel()
	radios, err := s.packetRadios(ctx, now)
	if err != nil {
		return nil, packetErr(ctx, err)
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
		return nil, packetErr(ctx, err)
	}
	first := p.FirstHeardAt()
	cat, err := s.meshPacketCatalog(ctx, now)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	listening, err := s.Store.MeshPacketListening(ctx, first)
	if err != nil {
		return nil, packetErr(ctx, err)
	}

	header := packetHeader(p, radios)
	if err := s.packetFacts(ctx, now, s.messageRules(), radios, []*gridv1.MeshPacket{header}); err != nil {
		return nil, packetErr(ctx, err)
	}
	out := &gridv1.MeshPacketDetail{Packet: header,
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
			if links[k] == nil {
				// Two hops in a row with one prefix are two repeaters
				// that share it: the link stays, marked.
				links[k] = &link{l: &gridv1.MeshPacketLink{From: chain[i], To: chain[i+1], ToReceiver: i+2 == len(chain),
					SamePrefix: k[0] == k[1]}, a: k[0], b: k[1]}
			}
			links[k].l.Copies++
		}
		if cp := byRadio[c.Receiver]; cp != nil {
			cp.TimesHeard++
			continue
		}
		cp := &gridv1.MeshPacketCopy{Radio: packetNode(c.Receiver, radios[c.Receiver]), HeardAt: timestamppb.New(c.HeardAt),
			Path: path, Snr: c.SNR, Rssi: int32(c.RSSI), TimesHeard: 1, Late: c.HeardAt.Sub(first) > packetLateAfter}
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
	if p.Check != nil {
		sender = p.Check.Sender // not a receiver of its own check, as in reach
	}
	for _, k := range keys {
		if byRadio[k] != nil || k == sender {
			continue
		}
		switch {
		case listening[k]:
			out.NotHeard = append(out.NotHeard, packetNode(k, radios[k]))
		case !radios[k].last.Before(now.Add(-packetUnknownWithin)):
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
