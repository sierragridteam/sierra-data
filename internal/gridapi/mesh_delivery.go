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

	"github.com/dpup/prefab/logging"
	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/lib/geojson"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Mesh delivery: what SIERRA's gateway radios heard (mesh_heard_hourly), as
// the share each receiver heard of what the OTHER receivers heard while it
// was listening.
//
// Two rules shape everything here.
//
// A receiver that was not listening is UNKNOWN, never zero. The store keeps
// it (an hour nobody listened in has no row), and nothing below may undo
// it: a bucket exists only where a row does, and a share is nil unless
// another receiver heard something while this one listened. A share of 0
// is a statement: it listened and heard none of what the others heard
// meanwhile. A receiver that listened alone has no share: not 1.
//
// A record that is behind is ABSENT, never low. Only whole hours the rollup
// has passed are read (mesh_heard_state.rolled_up_through), so the hour in
// progress and the hours of a rollup that has stopped do not read as hours
// in which little was heard.

const (
	// defaultDeliveryWindow is the window with no from/to.
	defaultDeliveryWindow = 24 * time.Hour
	// maxDeliveryWindow clamps a request.
	maxDeliveryWindow = 31 * 24 * time.Hour
	// deliveryHourlyUpTo is the longest window answered in hours by default.
	deliveryHourlyUpTo = 72 * time.Hour
	// maxDeliveryHourly is the longest window answered in hours at all.
	maxDeliveryHourly = 7 * 24 * time.Hour
	// deliveryMinListening is how much of an hour a receiver must have
	// listened for the hour to count toward a share. The comparison is
	// already limited to what others heard WHILE it listened, so this is
	// not a correction for partial hours: it keeps a share from being made
	// of the handful of packets of a few minutes.
	deliveryMinListening = 20 * 60
	// defaultDeliveryRadiusKm and maxDeliveryRadiusKm bound the radius
	// around a point place (a town), which no mesh node attaches to.
	defaultDeliveryRadiusKm = 10.0
	maxDeliveryRadiusKm     = 50.0
	// deliveryMinCompared is the least evidence a share is given on: the
	// packets other receivers heard while the radio listened, over the
	// bucket. One shared packet of one is not "hears everything".
	deliveryMinCompared = 20
	// summaryHeardTTL is how long a place's summary figures are reused.
	summaryHeardTTL = time.Minute
)

// GetMeshDelivery returns what gateway radios heard over a window.
func (g *GridServer) GetMeshDelivery(ctx context.Context, req *gridv1.GetMeshDeliveryRequest) (*gridv1.MeshDelivery, error) {
	now := g.svc.Now()
	to := now
	if req.GetTo() != nil {
		to = req.GetTo().AsTime()
	}
	from := to.Add(-defaultDeliveryWindow)
	if req.GetFrom() != nil {
		from = req.GetFrom().AsTime()
	}
	if !from.Before(to) {
		return nil, invalidErr(errors.New("from must be before to"))
	}
	if to.Sub(from) > maxDeliveryWindow {
		from = to.Add(-maxDeliveryWindow)
	}
	// The bucket follows the window that was asked for, before any hour is
	// rounded away: 72 hours ending at half past is still 72 hours.
	bucket := req.GetBucket()
	switch bucket {
	case gridv1.MeshDeliveryBucketSize_MESH_DELIVERY_BUCKET_SIZE_UNSPECIFIED:
		bucket = gridv1.MeshDeliveryBucketSize_HOUR
		if to.Sub(from) > deliveryHourlyUpTo {
			bucket = gridv1.MeshDeliveryBucketSize_DAY
		}
	case gridv1.MeshDeliveryBucketSize_HOUR:
		if to.Sub(from) > maxDeliveryHourly {
			return nil, invalidErr(errors.New("bucket HOUR answers at most 7 days: ask for DAY or a shorter window"))
		}
	case gridv1.MeshDeliveryBucketSize_DAY, gridv1.MeshDeliveryBucketSize_WINDOW:
	default:
		return nil, invalidErr(fmt.Errorf("bucket %d: want HOUR, DAY or WINDOW", int32(bucket)))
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
		place, err = g.svc.Store.GetPlace(ctx, p)
		if errors.Is(err, store.ErrNotFound) {
			return nil, notFoundErr("unknown place: %q", p)
		}
		if err != nil {
			return nil, internalErr(ctx, err)
		}
	}
	d, _, err := g.svc.meshDelivery(ctx, from, to, now, bucket, place, radius)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	return d, nil
}

// deliveryNode is what the Grid knows of a receiving radio.
type deliveryNode struct {
	name     string
	placeIDs []string
	lat, lng float64
	located  bool
	last     time.Time // the newest published hour on record, any time
}

// meshDelivery builds the answer for the whole hours of [from, to) that the
// rollup has passed. With place set, receivers and places are that place's;
// activity stays the network's. The second result is, per place id, the end
// of the newest compared hour of a receiver that has a share there.
func (s *Service) meshDelivery(ctx context.Context, from, to, now time.Time, bucket gridv1.MeshDeliveryBucketSize, place *gridv1.Place, radiusKm float64) (*gridv1.MeshDelivery, map[string]time.Time, error) {
	lastReceived, through, err := s.Store.MeshHeardStream(ctx)
	if err != nil {
		return nil, nil, err
	}
	// Whole hours: the start moves back to its hour, the end back to its
	// hour and never past the hour in progress, then to what the rollup
	// has passed. A window with nothing left covers nothing: from == to.
	from = from.UTC().Truncate(time.Hour)
	if to.After(now) {
		to = now
	}
	to = to.UTC().Truncate(time.Hour)
	if through.Before(to) {
		to = through
	}
	if to.Before(from) {
		to = from
	}

	// The hours and their origin classes in one snapshot: a rollup that
	// commits between two reads would pair one run's count with another's
	// classes.
	var rows []store.MeshHeardHour
	var origins []store.MeshHeardOriginHour
	truncated := false
	if from.Before(to) {
		rows, origins, truncated, err = s.Store.MeshHeardHourlyWithOrigins(ctx, "", from, to)
		if err != nil {
			return nil, nil, err
		}
		if truncated {
			// The store cut on an hour's edge: the answer ends there.
			to = from
			if len(rows) > 0 {
				to = rows[len(rows)-1].Hour.Add(time.Hour)
			}
		}
	}
	// Nothing names an hour the answer may not carry: the hour in progress
	// or one the rollup has not passed.
	mark := now.UTC().Truncate(time.Hour)
	if through.Before(mark) {
		mark = through
	}
	nodes, err := s.deliveryNodes(ctx, mark)
	if err != nil {
		return nil, nil, err
	}
	start := bucketStarts(bucket, from)

	scope, inScope := deliveryScope(place, radiusKm)

	out := &gridv1.MeshDelivery{
		From: timestamppb.New(from), To: timestamppb.New(to), Bucket: bucket,
		MinListeningSeconds: deliveryMinListening, MinComparedPackets: deliveryMinCompared, Truncated: truncated, Scope: scope,
		MinReachChecks: deliveryMinReachChecks,
		Receivers:      []*gridv1.MeshDeliveryReceiver{}, Places: []*gridv1.MeshDeliveryPlace{},
		// Every row, listed receiver or not: the network's figures on a
		// row already include what every receiver heard.
		Activity: deliveryActivity(ctx, rows, origins, start),
		Stream:   &gridv1.MeshDeliveryStream{LastReceivedAt: tsOrNil(lastReceived), RolledUpThrough: tsOrNil(through)},
	}

	// Radio checks, over the same whole hours: every listed radio can be a
	// receiver, and a pair is kept when either end is in scope.
	if out.Reach, err = s.meshReach(ctx, from, to, nodes, inScope, place != nil); err != nil {
		return nil, nil, err
	}

	byReceiver := map[string][]store.MeshHeardHour{}
	for _, r := range rows {
		if n, ok := nodes[r.Receiver]; ok && inScope(n) {
			byReceiver[r.Receiver] = append(byReceiver[r.Receiver], r)
		}
	}
	receivers := make([]string, 0, len(nodes))
	for k, n := range nodes {
		if inScope(n) {
			receivers = append(receivers, k)
		}
	}
	sort.Strings(receivers)
	buckets := map[string][]*gridv1.MeshDeliveryBucket{}
	for _, k := range receivers {
		n := nodes[k]
		ids := n.placeIDs
		if ids == nil {
			ids = []string{}
		}
		buckets[k] = receiverBuckets(byReceiver[k], start)
		out.Receivers = append(out.Receivers, &gridv1.MeshDeliveryReceiver{
			Id: meshcore.EventIDPrefix + k, Name: n.name, PlaceIds: ids,
			Buckets: buckets[k], LastHeardHour: tsOrNil(n.last),
		})
	}

	// Places: the requested one (listed even with no receiver, so "nothing
	// here listens" is an answer), or every place a listed receiver
	// attaches to.
	byPlace := map[string][]string{}
	if place != nil {
		byPlace[place.GetId()] = receivers
	} else {
		for _, k := range receivers {
			for _, id := range nodes[k].placeIDs {
				byPlace[id] = append(byPlace[id], k)
			}
		}
	}
	placeIDs := make([]string, 0, len(byPlace))
	for id := range byPlace {
		placeIDs = append(placeIDs, id)
	}
	sort.Strings(placeIDs)
	newest := map[string]time.Time{}
	for _, id := range placeIDs {
		p := place
		if p == nil {
			p, err = s.Store.GetPlace(ctx, id)
			if errors.Is(err, store.ErrNotFound) {
				continue // an attachment to a place since removed
			}
			if err != nil {
				return nil, nil, err
			}
		}
		pb, last := placeBuckets(byPlace[id], byReceiver, buckets, start)
		if !last.IsZero() {
			newest[p.GetId()] = last
		}
		out.Places = append(out.Places, &gridv1.MeshDeliveryPlace{
			PlaceId: p.GetId(), Place: p.GetSlug(), PlaceName: p.GetName(), Buckets: pb,
		})
	}
	return out, newest, nil
}

// deliveryScope is how a place chooses radios: every one with no place, the
// radios attached to an area, county or highway, and for a point (a town,
// which no node attaches to) the radios that say they are within radiusKm.
func deliveryScope(place *gridv1.Place, radiusKm float64) (*gridv1.MeshDeliveryScope, func(deliveryNode) bool) {
	if place == nil {
		return &gridv1.MeshDeliveryScope{Kind: gridv1.MeshDeliveryScopeKind_ALL}, func(deliveryNode) bool { return true }
	}
	geom, _ := geojson.Parse(place.GetGeometry().GetGeojson())
	if geom != nil && geom.Type == "Point" {
		return &gridv1.MeshDeliveryScope{Kind: gridv1.MeshDeliveryScopeKind_RADIUS, RadiusKm: wrapperspb.Double(radiusKm)},
			func(n deliveryNode) bool {
				return n.located && geojson.MetersBetween(n.lat, n.lng, geom.Point.Lat(), geom.Point.Lng()) <= radiusKm*1000
			}
	}
	return &gridv1.MeshDeliveryScope{Kind: gridv1.MeshDeliveryScopeKind_ATTACHED}, func(n deliveryNode) bool {
		for _, id := range n.placeIDs {
			if id == place.GetId() {
				return true
			}
		}
		return false
	}
}

// heardSummary is one place's cached summary figures.
type heardSummary struct {
	at time.Time
	v  *gridv1.SummaryMeshHeard
}

// heardSummaries caches placeMeshHeard per place id: the summary is the
// most read endpoint, and the figures behind this change once an hour. It
// is bounded by the places asked for within one TTL: every write drops the
// entries that have expired. Times are the Service's clock throughout.
// Nothing clears it when grid.meshcore.heardForget changes: an entry lives
// a minute, and the purge itself runs on a slower tick.
type heardSummaries struct {
	mu sync.Mutex
	m  map[string]heardSummary
}

func (c *heardSummaries) get(place string, now time.Time) (*gridv1.SummaryMeshHeard, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[place]
	if !ok || now.Before(e.at) || now.Sub(e.at) >= summaryHeardTTL {
		return nil, false
	}
	return e.v, true
}

func (c *heardSummaries) put(place string, now time.Time, v *gridv1.SummaryMeshHeard) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]heardSummary{}
	}
	for k, e := range c.m {
		if now.Before(e.at) || now.Sub(e.at) >= summaryHeardTTL {
			delete(c.m, k)
		}
	}
	c.m[place] = heardSummary{at: now, v: v}
}

// placeMeshHeard is how a place's receivers heard over the last 24 whole
// hours, for the place summary: nil when no receiver of the place has a
// share (unknown, not zero). Reused for a minute per place.
func (s *Service) placeMeshHeard(ctx context.Context, place *gridv1.Place, now time.Time) (*gridv1.SummaryMeshHeard, error) {
	if v, ok := s.heard.get(place.GetId(), now); ok {
		return v, nil
	}
	d, newest, err := s.meshDelivery(ctx, now.Add(-defaultDeliveryWindow), now, now,
		gridv1.MeshDeliveryBucketSize_WINDOW, place, defaultDeliveryRadiusKm)
	if err != nil {
		return nil, err
	}
	var v *gridv1.SummaryMeshHeard
	if len(d.Places) == 1 && len(d.Places[0].Buckets) == 1 {
		if b := d.Places[0].Buckets[0]; b.GetReceivers() > 0 && b.ShareHeardBest != nil && b.ShareHeardWorst != nil {
			v = &gridv1.SummaryMeshHeard{
				Best: b.ShareHeardBest.GetValue(), Worst: b.ShareHeardWorst.GetValue(),
				Receivers: b.GetReceivers(), HoursCounted: b.GetHoursCounted(), ComparedWith: b.GetOtherReceivers(),
				HoursCompared: b.GetHoursCompared(), PacketsCompared: b.GetPacketsCompared(),
				AsOf: tsOrNil(newest[place.GetId()]),
			}
		}
	}
	s.heard.put(place.GetId(), now, v)
	return v, nil
}

// deliveryNodes returns the receivers that may be listed: every radio with
// an hour on record before mark, less those in grid.meshcore.retired and
// grid.meshcore.heardForget (ingest refuses both and the forget list
// purges, but a row can predate the config entry), less those the Grid
// holds no mesh event for. The last are left out because nothing else
// publishes them: a bare public key here would be the only place it shows.
// What an unlisted radio heard still counts in the others' figures.
func (s *Service) deliveryNodes(ctx context.Context, mark time.Time) (map[string]deliveryNode, error) {
	known, err := s.Store.MeshHeardReceivers(ctx, mark)
	if err != nil {
		return nil, err
	}
	var retired, forgotten map[string]bool
	if s.Cfg != nil {
		retired, _ = s.Cfg.Grid.Meshcore.RetiredKeys()
		forgotten, _ = s.Cfg.Grid.Meshcore.HeardForgetKeys()
	}
	ids := make([]string, 0, len(known))
	for k := range known {
		if !retired[k] && !forgotten[k] {
			ids = append(ids, meshcore.EventIDPrefix+k)
		}
	}
	events, err := s.Store.EventsByID(ctx, ids)
	if err != nil {
		return nil, err
	}
	nodes := map[string]deliveryNode{}
	for id, ev := range events {
		k := strings.TrimPrefix(id, meshcore.EventIDPrefix)
		n := deliveryNode{name: ev.GetMesh().GetName(), placeIDs: ev.GetPlaceIds(), last: known[k]}
		if c := ev.GetGeometry().GetCentroid(); c != nil && (c.GetLat() != 0 || c.GetLng() != 0) {
			n.lat, n.lng, n.located = c.GetLat(), c.GetLng(), true
		}
		nodes[k] = n
	}
	return nodes, nil
}

// bucketStarts returns the function from an hour to its bucket's start.
// Days are UTC days, but none starts before from; the window bucket starts
// at from.
func bucketStarts(bucket gridv1.MeshDeliveryBucketSize, from time.Time) func(time.Time) time.Time {
	from = from.UTC()
	switch bucket {
	case gridv1.MeshDeliveryBucketSize_DAY:
		return func(h time.Time) time.Time {
			if d := h.UTC().Truncate(24 * time.Hour); d.After(from) {
				return d
			}
			return from
		}
	case gridv1.MeshDeliveryBucketSize_WINDOW:
		return func(time.Time) time.Time { return from }
	}
	return func(h time.Time) time.Time { return h.UTC() }
}

// share is num/den as a wrapper, nil when den is under the least evidence a
// share is given on: unknown, not zero.
func share(num, den int32) *wrapperspb.DoubleValue {
	if den < deliveryMinCompared {
		return nil
	}
	return wrapperspb.Double(float64(num) / float64(den))
}

// counted says whether an hour counts toward a share.
func counted(r store.MeshHeardHour) bool { return r.ListeningSeconds >= deliveryMinListening }

// compared says whether a counted hour has anything to compare with:
// another receiver heard something while this one listened.
func compared(r store.MeshHeardHour) bool { return counted(r) && r.OthersPackets > 0 }

// receiverBuckets sums one receiver's hours into buckets. Counts are over
// every hour on record; the comparison over the counted hours only.
func receiverBuckets(rows []store.MeshHeardHour, start func(time.Time) time.Time) []*gridv1.MeshDeliveryBucket {
	byStart := map[int64]*gridv1.MeshDeliveryBucket{}
	var order []int64
	for _, r := range rows {
		at := start(r.Hour)
		b := byStart[at.Unix()]
		if b == nil {
			b = &gridv1.MeshDeliveryBucket{Start: timestamppb.New(at)}
			byStart[at.Unix()] = b
			order = append(order, at.Unix())
		}
		b.Hours++
		b.Packets += int32(r.Packets)
		b.DistinctPackets += int32(r.Messages)
		b.FloodPackets += int32(r.FloodMessages)
		b.Lost += int32(r.Lost)
		if !counted(r) {
			continue
		}
		b.HoursCounted++
		if compared(r) {
			b.HoursCompared++
		}
		b.OtherPackets += int32(r.OthersPackets)
		b.SharedPackets += int32(r.SharedPackets)
		if n := int32(r.OtherReceivers); n > 0 && (b.OtherReceivers == 0 || n < b.OtherReceivers) {
			b.OtherReceivers = n
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]*gridv1.MeshDeliveryBucket, 0, len(order))
	for _, k := range order {
		b := byStart[k]
		b.ShareHeard = share(b.SharedPackets, b.OtherPackets)
		out = append(out, b)
	}
	return out
}

// placeBuckets is the range of a place's receivers' shares per bucket: the
// best, the worst, how many there were, the fewest receivers and the fewest
// packets any was compared with. No single share is made of them: the
// hourly rows hold counts, not which packets, so what two receivers heard
// between them cannot be added up; taking the best per hour (the first
// design) hid a place whose good radio was off half the time, and pooling
// reads a place with one good and one poor radio as a poor place. The
// second result is the end of the newest compared hour of a receiver that
// has a share: a radio that goes on listening after the others stop adds
// nothing to how recent the comparison is.
func placeBuckets(receivers []string, rows map[string][]store.MeshHeardHour, buckets map[string][]*gridv1.MeshDeliveryBucket, start func(time.Time) time.Time) ([]*gridv1.MeshDeliveryPlaceBucket, time.Time) {
	type agg struct {
		b     *gridv1.MeshDeliveryPlaceBucket
		hours map[int64]bool
	}
	byStart := map[int64]*agg{}
	var order []int64
	get := func(at time.Time) *agg {
		a := byStart[at.Unix()]
		if a == nil {
			a = &agg{b: &gridv1.MeshDeliveryPlaceBucket{Start: timestamppb.New(at)}, hours: map[int64]bool{}}
			byStart[at.Unix()] = a
			order = append(order, at.Unix())
		}
		return a
	}
	var newest time.Time
	for _, k := range receivers {
		shared := map[int64]bool{} // bucket starts in which k has a share
		for _, rb := range buckets[k] {
			a := get(rb.GetStart().AsTime())
			if rb.ShareHeard == nil {
				continue
			}
			shared[rb.GetStart().AsTime().Unix()] = true
			v := rb.ShareHeard.GetValue()
			if a.b.Receivers == 0 || v > a.b.ShareHeardBest.GetValue() {
				a.b.ShareHeardBest = wrapperspb.Double(v)
			}
			if a.b.Receivers == 0 || v < a.b.ShareHeardWorst.GetValue() {
				a.b.ShareHeardWorst = wrapperspb.Double(v)
			}
			if a.b.Receivers == 0 || rb.GetOtherReceivers() < a.b.OtherReceivers {
				a.b.OtherReceivers = rb.GetOtherReceivers()
			}
			if a.b.Receivers == 0 || rb.GetOtherPackets() < a.b.PacketsCompared {
				a.b.PacketsCompared = rb.GetOtherPackets()
			}
			// The fewest, like the two above: the hours the thinnest share
			// rests on, not the hours any of them was compared in.
			if a.b.Receivers == 0 || rb.GetHoursCompared() < a.b.HoursCompared {
				a.b.HoursCompared = rb.GetHoursCompared()
			}
			a.b.Receivers++
		}
		for _, r := range rows[k] {
			if !counted(r) {
				continue
			}
			at := start(r.Hour)
			a := get(at)
			a.hours[r.Hour.Unix()] = true
			if !shared[at.Unix()] || !compared(r) {
				continue
			}
			if end := r.Hour.Add(time.Hour); end.After(newest) {
				newest = end
			}
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]*gridv1.MeshDeliveryPlaceBucket, 0, len(order))
	for _, k := range order {
		a := byStart[k]
		a.b.HoursCounted = int32(len(a.hours))
		out = append(out, a.b)
	}
	return out, newest.UTC()
}

// deliveryActivity is the network's counts per bucket: each hour's
// network-wide figures taken once (they are the same on every receiver's
// row of the hour) and summed, with the hour's flood packets by origin.
//
// An hour's classes are used only when they add up to its flood packets.
// An hour with flood packets and no origin row has not been classed yet;
// one whose classes do not add up should not exist (the two are written
// in one transaction and read in one snapshot) and is logged. Either way
// its packets go to notClassed, never into a class.
func deliveryActivity(ctx context.Context, rows []store.MeshHeardHour, origins []store.MeshHeardOriginHour, start func(time.Time) time.Time) []*gridv1.MeshDeliveryActivity {
	type hour struct{ flood, channel, direct int }
	type agg struct {
		a         *gridv1.MeshDeliveryActivity
		hours     map[int64]*hour
		receivers map[string]bool
	}
	originOf := make(map[int64]store.MeshHeardOriginHour, len(origins))
	for _, o := range origins {
		originOf[o.Hour.Unix()] = o
	}
	byStart := map[int64]*agg{}
	var order []int64
	for _, r := range rows {
		st := start(r.Hour)
		a := byStart[st.Unix()]
		if a == nil {
			a = &agg{a: &gridv1.MeshDeliveryActivity{Start: timestamppb.New(st)}, hours: map[int64]*hour{}, receivers: map[string]bool{}}
			byStart[st.Unix()] = a
			order = append(order, st.Unix())
		}
		h := a.hours[r.Hour.Unix()]
		if h == nil {
			h = &hour{}
			a.hours[r.Hour.Unix()] = h
		}
		// The same on every row of the hour; max guards a row written by
		// an earlier rollup of the hour.
		h.flood = max(h.flood, r.NetworkMessages)
		h.channel = max(h.channel, r.NetworkChannelMessages)
		h.direct = max(h.direct, r.NetworkDirectMessages)
		if counted(r) {
			a.receivers[r.Receiver] = true
			a.a.ReceiverHours++
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]*gridv1.MeshDeliveryActivity, 0, len(order))
	for _, k := range order {
		a := byStart[k]
		a.a.Hours = int32(len(a.hours))
		a.a.Receivers = int32(len(a.receivers))
		var channel, direct, other store.MeshHeardOriginCounts
		notClassed, classedHours, floodHours := 0, 0, 0
		for at, h := range a.hours {
			a.a.FloodPackets += int32(h.flood)
			a.a.ChannelPackets += int32(h.channel)
			a.a.DirectPackets += int32(h.direct)
			if h.flood == 0 {
				continue
			}
			floodHours++
			o, ok := originOf[at]
			if total := o.Channel.Total() + o.Direct.Total() + o.Other.Total(); !ok || total != h.flood {
				if ok {
					logging.Errorw(logging.EnsureLogger(ctx), "Mesh delivery: an hour's origin classes do not add up to its flood packets; the hour is published as not classed",
						"hour", time.Unix(at, 0).UTC().Format(time.RFC3339), "floodPackets", h.flood, "classed", total)
				}
				notClassed += h.flood
				continue
			}
			classedHours++
			addOrigin(&channel, o.Channel)
			addOrigin(&direct, o.Direct)
			addOrigin(&other, o.Other)
		}
		if floodHours == 0 || classedHours > 0 {
			a.a.Origin = &gridv1.MeshDeliveryOrigin{Channel: originCounts(channel), Direct: originCounts(direct), Other: originCounts(other),
				NotClassed: int32(notClassed)}
		}
		out = append(out, a.a)
	}
	return out
}

func addOrigin(to *store.MeshHeardOriginCounts, c store.MeshHeardOriginCounts) {
	to.FirstHand += c.FirstHand
	to.ViaSierra += c.ViaSierra
	to.ViaOther += c.ViaOther
	to.Unknown += c.Unknown
}

func originCounts(c store.MeshHeardOriginCounts) *gridv1.MeshDeliveryOriginCounts {
	return &gridv1.MeshDeliveryOriginCounts{FirstHand: int32(c.FirstHand), ViaSierra: int32(c.ViaSierra),
		ViaOther: int32(c.ViaOther), Unknown: int32(c.Unknown)}
}
