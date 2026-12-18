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

	"github.com/dpup/prefab/serverutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/lib/httperr"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Mesh heard-from: per gateway radio, the key prefixes its copies of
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
//   - It cannot starve the process. The aggregate reads every row of its
//     window, so: the window is whole hours (few distinct questions); an
//     answer is kept for heardFromTTL and identical requests in flight
//     share one computation (heardFromCache); the store runs at most
//     store.MeshHeardFromSlots at a time and refuses the rest, which is
//     answered 503 with Retry-After and never waits holding a connection.

const (
	// heardFromTop is the most rows listed for one radio.
	heardFromTop = 50
	// heardFromTTL is how long a computed summary is served again.
	heardFromTTL = 60 * time.Second
	// heardFromRetryAfter is the Retry-After (seconds) of a 503.
	heardFromRetryAfter = "5"
	// heardFromKept bounds the cache: distinct scope-and-window keys.
	heardFromKept = 64
)

// heardFromCache holds computed summaries by key (the radios in scope and
// the rounded window) and the computations in flight, so that one key is
// computed once at a time and at most once per heardFromTTL however many
// requests ask.
type heardFromCache struct {
	mu      sync.Mutex
	done    map[string]*heardFromEntry
	flights map[string]*heardFromFlight
}

type heardFromEntry struct {
	at  time.Time // by the service clock
	res any
}

type heardFromFlight struct {
	ready chan struct{}
	res   any
	err   error
}

// cachedSummary is heardFromCache.get for one kind of summary: the routes
// that run an aggregate under the heard-from slots (heard-from, advert
// reach, reach of a node) share the cache, each under its own key prefix.
// A nil cache computes.
func cachedSummary[T any](ctx context.Context, c *heardFromCache, now time.Time, key string, compute func(context.Context) (T, error)) (T, error) {
	if c == nil {
		return compute(ctx)
	}
	res, err := c.get(ctx, now, key, func(ctx context.Context) (any, error) { return compute(ctx) })
	if err != nil {
		var zero T
		return zero, err
	}
	return res.(T), nil
}

// summaryErr maps a summary's failure: no slot is a 503 with Retry-After,
// the route's deadline a 504.
func summaryErr(ctx context.Context, err error) error {
	if errors.Is(err, store.ErrMeshHeardFromBusy) {
		_ = serverutil.SendHeader(ctx, "retry-after", heardFromRetryAfter)
		return httperr.Presentable(codes.Unavailable, "too many summaries of the packet record are being computed; retry in a few seconds")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return httperr.Presentable(codes.DeadlineExceeded, "reading the packet record took too long; ask for a shorter window")
	}
	return packetErr(ctx, err)
}

func newHeardFromCache() *heardFromCache {
	return &heardFromCache{done: map[string]*heardFromEntry{}, flights: map[string]*heardFromFlight{}}
}

// get returns the summary for key: a kept one, the one in flight, or a new
// computation. The computation does not belong to the request that started
// it (that request going away must not fail the others): it runs under its
// own packetTimeout, and each caller waits no longer than its own context.
func (c *heardFromCache) get(ctx context.Context, now time.Time, key string, compute func(context.Context) (any, error)) (any, error) {
	c.mu.Lock()
	if e := c.done[key]; e != nil && !now.Before(e.at) && now.Sub(e.at) < heardFromTTL {
		c.mu.Unlock()
		return e.res, nil
	}
	f := c.flights[key]
	if f == nil {
		f = &heardFromFlight{ready: make(chan struct{})}
		c.flights[key] = f
		go func() {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), packetTimeout)
			defer cancel()
			f.res, f.err = compute(cctx)
			c.mu.Lock()
			delete(c.flights, key)
			if f.err == nil {
				for k, e := range c.done { // drop what has expired, then anything, to stay small
					if now.Sub(e.at) >= heardFromTTL || len(c.done) >= heardFromKept {
						delete(c.done, k)
					}
				}
				c.done[key] = &heardFromEntry{at: now, res: f.res}
			}
			c.mu.Unlock()
			close(f.ready)
		}()
	}
	c.mu.Unlock()
	select {
	case <-f.ready:
		return f.res, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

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
	// Whole hours, as on /mesh/delivery: from down, to down. The current
	// hour is not answered until it has ended, and every request in an
	// hour for the same span is the same question.
	from, to = s.rawWindow(now, floor, from, to)
	from, to = from.UTC().Truncate(time.Hour), to.UTC().Truncate(time.Hour)
	scope, inScope := deliveryScope(place, radius)
	out := &gridv1.MeshHeardFrom{From: timestamppb.New(from), To: timestamppb.New(to), KeptSince: tsOrNil(floor),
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
	compute := func(ctx context.Context) (store.MeshHeardFromResult, error) {
		return s.Store.MeshHeardFrom(ctx, keys, from, to, heardFromTop)
	}
	key := fmt.Sprintf("from-%d-%d-%s", from.Unix(), to.Unix(), strings.Join(keys, ","))
	res, err := cachedSummary(ctx, s.heardFrom, now, key, compute)
	if err != nil {
		return nil, summaryErr(ctx, err)
	}
	out.From, out.WindowShortened = timestamppb.New(res.From.UTC()), res.Shortened
	got := append([]store.MeshHeardFromRadio(nil), res.Radios...) // the cached slice is shared: sort a copy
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
			Rows: int32(r.Rows), Truncated: r.Rows > len(r.Hops),
			HeardFrom: make([]*gridv1.MeshHeardFromRow, 0, len(r.Hops))}
		for _, h := range r.Hops {
			row := &gridv1.MeshHeardFromRow{Prefix: h.Prefix, FromSender: h.Prefix == "",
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
