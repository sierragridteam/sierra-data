package gridapi

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// Mesh delivery: what SIERRA's gateway radios heard (mesh_heard_hourly), as
// the share of the network's traffic each receiver and each place heard.
//
// One rule shapes everything here: a receiver that was not listening is
// UNKNOWN, never zero. The store keeps it (an hour nobody listened in has no
// row), and nothing below may undo it: a bucket exists only where a row
// does, and a share is nil unless an hour was counted and the network heard
// something in it. A share of 0 is a statement: it listened and heard none
// of what the others heard.

const (
	// defaultDeliveryWindow is the window with no from/to.
	defaultDeliveryWindow = 24 * time.Hour
	// maxDeliveryWindow clamps a request.
	maxDeliveryWindow = 31 * 24 * time.Hour
	// deliveryHourlyUpTo is the longest window answered in hours by default.
	deliveryHourlyUpTo = 72 * time.Hour
	// deliveryMinListening is how much of an hour a receiver must have
	// listened for the hour to count toward a share. Under it, what it
	// heard is a sample of part of the hour set against the network's whole
	// hour, and the share would read low for a reason that is not radio.
	// (Above it the same bias remains, smaller: a receiver that listened 40
	// minutes is still measured against 60. Scaling by listening time was
	// the alternative; it assumes traffic is even across the hour.)
	deliveryMinListening = 20 * 60
)

const (
	bucketHour   = "HOUR"
	bucketDay    = "DAY"
	bucketWindow = "WINDOW"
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
	from = from.UTC().Truncate(time.Hour)
	bucket := strings.ToUpper(strings.TrimSpace(req.GetBucket()))
	switch bucket {
	case "":
		bucket = bucketHour
		if to.Sub(from) > deliveryHourlyUpTo {
			bucket = bucketDay
		}
	case bucketHour, bucketDay, bucketWindow:
	default:
		return nil, invalidErr(fmt.Errorf("bucket %q: want hour, day or window", req.GetBucket()))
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

	d, err := g.svc.meshDelivery(ctx, from, to, bucket, place)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	lastReceived, lastRollup, err := g.svc.Store.MeshHeardStream(ctx)
	if err != nil {
		return nil, internalErr(ctx, err)
	}
	d.Stream = &gridv1.MeshDeliveryStream{LastReceivedAt: tsOrNil(lastReceived), LastRollupAt: tsOrNil(lastRollup)}
	return d, nil
}

// deliveryNode is what the Grid knows of a receiving radio.
type deliveryNode struct {
	name     string
	placeIDs []string
}

// meshDelivery builds the answer but for its stream block. With place set,
// receivers and places are that place's; activity stays the network's.
func (s *Service) meshDelivery(ctx context.Context, from, to time.Time, bucket string, place *gridv1.Place) (*gridv1.MeshDelivery, error) {
	rows, truncated, err := s.Store.MeshHeardHourly(ctx, "", from, to)
	if err != nil {
		return nil, err
	}
	rows = s.withoutUnlisted(rows)
	nodes, err := s.deliveryNodes(ctx, rows)
	if err != nil {
		return nil, err
	}
	start := bucketStarts(bucket, from)

	out := &gridv1.MeshDelivery{
		From: timestamppb.New(from.UTC()), To: timestamppb.New(to.UTC()), Bucket: bucket,
		MinListeningSeconds: deliveryMinListening, Truncated: truncated,
		Receivers: []*gridv1.MeshDeliveryReceiver{}, Places: []*gridv1.MeshDeliveryPlace{},
		Activity: deliveryActivity(rows, start),
	}

	inPlace := func(receiver string) bool {
		if place == nil {
			return true
		}
		for _, id := range nodes[receiver].placeIDs {
			if id == place.GetId() {
				return true
			}
		}
		return false
	}
	byReceiver := map[string][]store.MeshHeardHour{}
	for _, r := range rows {
		if inPlace(r.Receiver) {
			byReceiver[r.Receiver] = append(byReceiver[r.Receiver], r)
		}
	}
	receivers := make([]string, 0, len(byReceiver))
	for k := range byReceiver {
		receivers = append(receivers, k)
	}
	sort.Strings(receivers)
	for _, k := range receivers {
		n := nodes[k]
		ids := n.placeIDs
		if ids == nil {
			ids = []string{}
		}
		out.Receivers = append(out.Receivers, &gridv1.MeshDeliveryReceiver{
			Id: meshcore.EventIDPrefix + k, Name: n.name, PlaceIds: ids,
			Buckets: receiverBuckets(byReceiver[k], start),
		})
	}

	// Places: the requested one (listed even with no receiver, so "nothing
	// here listens" is an answer), or every place a listed receiver is in.
	byPlace := map[string][]store.MeshHeardHour{}
	if place != nil {
		byPlace[place.GetId()] = nil
	}
	for _, k := range receivers {
		for _, id := range nodes[k].placeIDs {
			if place == nil || id == place.GetId() {
				byPlace[id] = append(byPlace[id], byReceiver[k]...)
			}
		}
	}
	placeIDs := make([]string, 0, len(byPlace))
	for id := range byPlace {
		placeIDs = append(placeIDs, id)
	}
	sort.Strings(placeIDs)
	for _, id := range placeIDs {
		p := place
		if p == nil || p.GetId() != id {
			p, err = s.Store.GetPlace(ctx, id)
			if errors.Is(err, store.ErrNotFound) {
				continue // an attachment to a place since removed
			}
			if err != nil {
				return nil, err
			}
		}
		out.Places = append(out.Places, &gridv1.MeshDeliveryPlace{
			PlaceId: p.GetId(), Place: p.GetSlug(), PlaceName: p.GetName(),
			Buckets: placeBuckets(byPlace[id], start),
		})
	}
	return out, nil
}

// placeShareHeard is the share heard at a place over the 24 hours to now,
// as one bucket: nil when no receiver of the place had a counted hour or
// the network heard nothing in them (unknown, not zero).
func (s *Service) placeShareHeard(ctx context.Context, place *gridv1.Place, now time.Time) (*wrapperspb.DoubleValue, error) {
	from := now.Add(-defaultDeliveryWindow).UTC().Truncate(time.Hour)
	d, err := s.meshDelivery(ctx, from, now, bucketWindow, place)
	if err != nil {
		return nil, err
	}
	if len(d.Places) != 1 || len(d.Places[0].Buckets) != 1 {
		return nil, nil
	}
	return d.Places[0].Buckets[0].ShareHeard, nil
}

// withoutUnlisted drops the rows of radios that are never listed: those in
// grid.meshcore.retired and grid.meshcore.heardForget. (Ingest refuses both
// and the forget list purges, but a row can predate the config entry.)
func (s *Service) withoutUnlisted(rows []store.MeshHeardHour) []store.MeshHeardHour {
	if s.Cfg == nil {
		return rows
	}
	retired, _ := s.Cfg.Grid.Meshcore.RetiredKeys()
	forgotten, _ := s.Cfg.Grid.Meshcore.HeardForgetKeys()
	if len(retired)+len(forgotten) == 0 {
		return rows
	}
	out := rows[:0:0]
	for _, r := range rows {
		if !retired[r.Receiver] && !forgotten[r.Receiver] {
			out = append(out, r)
		}
	}
	return out
}

// deliveryNodes looks up each receiver's mesh event for its name and
// places. A receiver the Grid holds no event for is listed by id alone.
func (s *Service) deliveryNodes(ctx context.Context, rows []store.MeshHeardHour) (map[string]deliveryNode, error) {
	nodes := map[string]deliveryNode{}
	for _, r := range rows {
		if _, ok := nodes[r.Receiver]; ok {
			continue
		}
		ev, err := s.Store.GetEvent(ctx, meshcore.EventIDPrefix+r.Receiver)
		if errors.Is(err, store.ErrNotFound) {
			nodes[r.Receiver] = deliveryNode{}
			continue
		}
		if err != nil {
			return nil, err
		}
		nodes[r.Receiver] = deliveryNode{name: ev.GetMesh().GetName(), placeIDs: ev.GetPlaceIds()}
	}
	return nodes, nil
}

// bucketStarts returns the function from an hour to its bucket's start.
// Days are UTC days; the window bucket starts at from.
func bucketStarts(bucket string, from time.Time) func(time.Time) time.Time {
	switch bucket {
	case bucketDay:
		return func(h time.Time) time.Time { return h.UTC().Truncate(24 * time.Hour) }
	case bucketWindow:
		return func(time.Time) time.Time { return from.UTC() }
	}
	return func(h time.Time) time.Time { return h.UTC() }
}

// share is num/den as a wrapper, nil when den is 0: unknown, not zero.
func share(num, den int) *wrapperspb.DoubleValue {
	if den <= 0 {
		return nil
	}
	return wrapperspb.Double(float64(num) / float64(den))
}

// receiverBuckets sums one receiver's hours into buckets. Counts are over
// every hour on record; the share over the counted hours only.
func receiverBuckets(rows []store.MeshHeardHour, start func(time.Time) time.Time) []*gridv1.MeshDeliveryBucket {
	type agg struct {
		b           *gridv1.MeshDeliveryBucket
		flood, netw int
	}
	byStart := map[int64]*agg{}
	var order []int64
	for _, r := range rows {
		at := start(r.Hour)
		a := byStart[at.Unix()]
		if a == nil {
			a = &agg{b: &gridv1.MeshDeliveryBucket{Start: timestamppb.New(at)}}
			byStart[at.Unix()] = a
			order = append(order, at.Unix())
		}
		a.b.Hours++
		a.b.ListeningSeconds += int32(r.ListeningSeconds)
		a.b.Packets += int32(r.Packets)
		a.b.Messages += int32(r.Messages)
		a.b.FloodMessages += int32(r.FloodMessages)
		a.b.ChannelMessages += int32(r.ChannelMessages)
		a.b.DirectMessages += int32(r.DirectMessages)
		a.b.Lost += int32(r.Lost)
		a.b.NetworkMessages += int32(r.NetworkMessages)
		if r.ListeningSeconds >= deliveryMinListening {
			a.b.HoursCounted++
			a.flood += r.FloodMessages
			a.netw += r.NetworkMessages
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]*gridv1.MeshDeliveryBucket, 0, len(order))
	for _, k := range order {
		a := byStart[k]
		a.b.ShareHeard = share(a.flood, a.netw)
		out = append(out, a.b)
	}
	return out
}

// placeBuckets is a place's share from its receivers' rows. Per hour the
// place gets its best-hearing counted receiver: the rollup holds counts,
// not which messages, so what two receivers of a place heard between them
// cannot be added up, only bounded from below by the better of the two.
// (The alternative, pooling every receiver's counts, answers "how well does
// the average radio here hear", and reads a place with one good and one
// poor radio as a poor place.)
func placeBuckets(rows []store.MeshHeardHour, start func(time.Time) time.Time) []*gridv1.MeshDeliveryPlaceBucket {
	type hour struct {
		counted     bool
		flood, netw int
	}
	type agg struct {
		b         *gridv1.MeshDeliveryPlaceBucket
		receivers map[string]bool
		hours     map[int64]*hour
	}
	byStart := map[int64]*agg{}
	var order []int64
	for _, r := range rows {
		at := start(r.Hour)
		a := byStart[at.Unix()]
		if a == nil {
			a = &agg{b: &gridv1.MeshDeliveryPlaceBucket{Start: timestamppb.New(at)},
				receivers: map[string]bool{}, hours: map[int64]*hour{}}
			byStart[at.Unix()] = a
			order = append(order, at.Unix())
		}
		a.receivers[r.Receiver] = true
		if r.ListeningSeconds < deliveryMinListening {
			continue
		}
		h := a.hours[r.Hour.Unix()]
		if h == nil {
			h = &hour{}
			a.hours[r.Hour.Unix()] = h
		}
		h.counted = true
		h.flood = max(h.flood, r.FloodMessages)
		// The same on every row of the hour; max guards a row written by
		// an earlier rollup of the hour.
		h.netw = max(h.netw, r.NetworkMessages)
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]*gridv1.MeshDeliveryPlaceBucket, 0, len(order))
	for _, k := range order {
		a := byStart[k]
		a.b.Receivers = int32(len(a.receivers))
		flood, netw := 0, 0
		for _, h := range a.hours {
			a.b.HoursCounted++
			flood += h.flood
			netw += h.netw
		}
		a.b.FloodMessages, a.b.NetworkMessages = int32(flood), int32(netw)
		a.b.ShareHeard = share(flood, netw)
		out = append(out, a.b)
	}
	return out
}

// deliveryActivity is the network's counts per bucket: each hour's
// network-wide figures taken once (they are the same on every receiver's
// row of the hour) and summed.
func deliveryActivity(rows []store.MeshHeardHour, start func(time.Time) time.Time) []*gridv1.MeshDeliveryActivity {
	type hour struct {
		receivers              int
		flood, channel, direct int
	}
	hours := map[int64]*hour{}
	for _, r := range rows {
		h := hours[r.Hour.Unix()]
		if h == nil {
			h = &hour{}
			hours[r.Hour.Unix()] = h
		}
		h.receivers++
		h.flood = max(h.flood, r.NetworkMessages)
		h.channel = max(h.channel, r.NetworkChannelMessages)
		h.direct = max(h.direct, r.NetworkDirectMessages)
	}
	byStart := map[int64]*gridv1.MeshDeliveryActivity{}
	var order []int64
	for at, h := range hours {
		st := start(time.Unix(at, 0))
		a := byStart[st.Unix()]
		if a == nil {
			a = &gridv1.MeshDeliveryActivity{Start: timestamppb.New(st)}
			byStart[st.Unix()] = a
			order = append(order, st.Unix())
		}
		a.Hours++
		a.Receivers = max(a.Receivers, int32(h.receivers))
		a.FloodMessages += int32(h.flood)
		a.ChannelMessages += int32(h.channel)
		a.DirectMessages += int32(h.direct)
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]*gridv1.MeshDeliveryActivity, 0, len(order))
	for _, k := range order {
		out = append(out, byStart[k])
	}
	return out
}
