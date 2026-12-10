package gridapi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Mesh heard-from: per gateway radio, the transmitters its copies of
// broadcast packets came from (GET /api/v1/mesh/heard-from). "Which nodes
// are connected", as far as a receiver can say it: the last hop of a
// flooded copy is the repeater the radio just received.
//
// Its own route rather than a block on /mesh/delivery or /mesh/packets:
// delivery answers from the hourly rollup over months and is cached and
// polled, and this is an aggregate over raw rows with its own cost and
// its own bound (store.MeshHeardFromRowBudget); the packets list is paged
// and this is not.
//
// The rules:
//
//   - The same rows the packets route lists (broadcast kinds, listed
//     radios), so nothing here says more than that route does, summed: a
//     row names a repeater by the packet route's own rule (packetCatalog),
//     or nobody. Never a sender, never a recipient.
//   - The counting is the store's, one SQL aggregate: no row of the record
//     is held here.
//   - A radio with nothing counted is absent, never a row of zeros: it may
//     not have been listening.

// heardFromTop is the most transmitters listed for one radio.
const heardFromTop = 50

// GetMeshHeardFrom summarises who each listed radio heard directly.
func (g *GridServer) GetMeshHeardFrom(ctx context.Context, req *gridv1.GetMeshHeardFromRequest) (*gridv1.MeshHeardFrom, error) {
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
	radius := req.GetRadiusKm()
	if math.IsNaN(radius) || radius < 0 || radius > maxDeliveryRadiusKm {
		return nil, invalidErr(fmt.Errorf("radiusKm must be between 0 and %g", maxDeliveryRadiusKm))
	}
	if radius == 0 {
		radius = defaultDeliveryRadiusKm
	}
	var place *gridv1.Place
	if p := strings.TrimSpace(req.GetPlace()); p != "" {
		var err error
		place, err = s.Store.GetPlace(ctx, p)
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFoundErr("unknown place: %q", p)
		}
		if err != nil {
			return nil, internalErr(ctx, err)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, packetTimeout)
	defer cancel()
	floor, err := s.Store.MeshHeardFloor(ctx)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	from, to = s.rawWindow(now, floor, from, to)
	scope, inScope := deliveryScope(place, radius)
	out := &gridv1.MeshHeardFrom{From: timestamppb.New(from.UTC()), To: timestamppb.New(to.UTC()), KeptSince: tsOrNil(floor),
		Scope: scope, Radios: []*gridv1.MeshHeardFromRadio{}}
	if !from.Before(to) {
		return out, nil
	}
	radios, err := s.packetRadios(ctx, now)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	var keys []string
	for k, n := range radios {
		if place == nil || inScope(n) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return out, nil
	}
	sort.Strings(keys)
	from, out.WindowShortened, err = s.Store.MeshHeardFromWindow(ctx, keys, from, to)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	out.From = timestamppb.New(from.UTC())
	got, err := s.Store.MeshHeardFrom(ctx, keys, from, to, heardFromTop)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	cat, err := s.meshPacketCatalog(ctx, now)
	if err != nil {
		return nil, packetErr(ctx, err)
	}
	sort.SliceStable(got, func(i, j int) bool {
		if got[i].Packets != got[j].Packets {
			return got[i].Packets > got[j].Packets
		}
		return got[i].Receiver < got[j].Receiver
	})
	for _, r := range got {
		n, ok := radios[r.Receiver]
		if !ok {
			continue
		}
		radio := &gridv1.MeshHeardFromRadio{Radio: packetNode(r.Receiver, n), Packets: int32(r.Packets), Copies: int32(r.Copies),
			Transmitters: int32(r.Transmitters), Truncated: r.Transmitters > len(r.Hops),
			HeardFrom: make([]*gridv1.MeshHeardFromTransmitter, 0, len(r.Hops))}
		for _, h := range r.Hops {
			row := &gridv1.MeshHeardFromTransmitter{Prefix: h.Prefix, FromSender: h.Prefix == "",
				Packets: int32(h.Packets), Copies: int32(h.Copies), SnrMedian: h.SNRMedian, RssiMedian: h.RSSIMedian,
				LastHeardAt: timestamppb.New(h.LastHeardAt)}
			if h.Prefix != "" {
				hop := cat.hop(h.Prefix)
				row.Node, row.Candidates = hop.GetNode(), hop.GetCandidates()
			}
			radio.HeardFrom = append(radio.HeardFrom, row)
		}
		out.Radios = append(out.Radios, radio)
	}
	return out, nil
}
