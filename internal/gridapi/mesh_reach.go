package gridapi

import (
	"context"
	"math"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// deliveryMinReachChecks is how many of a pair's checks must have a known
// outcome (heard or missed) before a share delivered is given. Published
// as minReachChecks.
const deliveryMinReachChecks = 3

// meshReach is GET /api/v1/mesh/delivery's reach: per ordered pair of
// listed radios, what the receiver recorded of the radio checks the sender
// sent in [from, to). receivers are the listed receiving radios (every one,
// in scope or not); a sender is listed by the same rules (a mesh event, not
// retired, not forgotten) and need not be a receiver. With scoped set, a
// pair is kept when either radio is inScope.
//
// Every row carries its sender's evidence as of the window's end
// (store.MeshCheckSenderEvidence at to, not the server's clock). A sender
// none of whose checks was ever recorded by any radio, its own included,
// has no share from its first check on: its counts stand, but 0 of N heard
// is not offered as a measurement. A sender recorded before and not in the
// last 30 days keeps its share and is flagged stale: a link that worked
// and stopped must read as missed.
func (s *Service) meshReach(ctx context.Context, from, to time.Time, receivers map[string]deliveryNode, inScope func(deliveryNode) bool, scoped bool) ([]*gridv1.MeshDeliveryReach, error) {
	out := []*gridv1.MeshDeliveryReach{}
	if !from.Before(to) {
		return out, nil
	}
	checks, err := s.Store.MeshChecksBetween(ctx, from, to)
	if err != nil {
		return nil, err
	}
	if len(checks) == 0 {
		return out, nil
	}
	results, err := s.Store.MeshCheckResultsBetween(ctx, from, to)
	if err != nil {
		return nil, err
	}
	// What says each sender's checks are the packets looked for, as of the
	// window's end (see MeshSenderEvidence).
	evidence, err := s.Store.MeshCheckSenderEvidence(ctx, to)
	if err != nil {
		return nil, err
	}

	// The senders, by the receivers' listing rules.
	var retired, forgotten map[string]bool
	if s.Cfg != nil {
		retired, _ = s.Cfg.Grid.Meshcore.RetiredKeys()
		forgotten, _ = s.Cfg.Grid.Meshcore.HeardForgetKeys()
	}
	sent := map[string]int{}
	last := map[string]time.Time{}
	var lookup []string
	for _, c := range checks {
		if retired[c.Sender] || forgotten[c.Sender] {
			continue
		}
		if sent[c.Sender] == 0 {
			if _, ok := receivers[c.Sender]; !ok {
				lookup = append(lookup, meshcore.EventIDPrefix+c.Sender)
			}
		}
		sent[c.Sender]++
		if c.SentAt.After(last[c.Sender]) {
			last[c.Sender] = c.SentAt
		}
	}
	senders := map[string]deliveryNode{}
	for k := range sent {
		if n, ok := receivers[k]; ok {
			senders[k] = n
		}
	}
	if len(lookup) > 0 {
		events, err := s.Store.EventsByID(ctx, lookup)
		if err != nil {
			return nil, err
		}
		for id, ev := range events {
			n := deliveryNode{name: ev.GetMesh().GetName(), placeIDs: ev.GetPlaceIds()}
			if c := ev.GetGeometry().GetCentroid(); c != nil && (c.GetLat() != 0 || c.GetLng() != 0) {
				n.lat, n.lng, n.located = c.GetLat(), c.GetLng(), true
			}
			senders[strings.TrimPrefix(id, meshcore.EventIDPrefix)] = n
		}
	}

	type pair struct{ sender, receiver string }
	type tally struct {
		heard, missed int
		hops          []float64
		delays        []float64
	}
	tallies := map[pair]*tally{}
	for _, r := range results {
		if _, ok := senders[r.Sender]; !ok {
			continue
		}
		if _, ok := receivers[r.Receiver]; !ok {
			continue
		}
		k := pair{r.Sender, r.Receiver}
		t := tallies[k]
		if t == nil {
			t = &tally{}
			tallies[k] = t
		}
		switch r.Outcome {
		case store.MeshCheckHeard:
			t.heard++
			t.hops = append(t.hops, float64(r.Hops))
			t.delays = append(t.delays, float64(r.DelayMs))
		case store.MeshCheckMissed:
			t.missed++
		}
	}

	senderKeys := make([]string, 0, len(senders))
	for k := range senders {
		senderKeys = append(senderKeys, k)
	}
	sort.Strings(senderKeys)
	receiverKeys := make([]string, 0, len(receivers))
	for k := range receivers {
		receiverKeys = append(receiverKeys, k)
	}
	sort.Strings(receiverKeys)
	for _, sk := range senderKeys {
		sn := senders[sk]
		sIn := !scoped || inScope(sn)
		for _, rk := range receiverKeys {
			if rk == sk {
				continue // a radio is not a receiver of its own check
			}
			rn := receivers[rk]
			rIn := !scoped || inScope(rn)
			if !sIn && !rIn {
				continue
			}
			t := tallies[pair{sk, rk}]
			if t == nil {
				t = &tally{}
			}
			row := &gridv1.MeshDeliveryReach{
				Sender: meshcore.EventIDPrefix + sk, SenderName: sn.name,
				Receiver: meshcore.EventIDPrefix + rk, ReceiverName: rn.name,
				Checks: int32(sent[sk]), Heard: int32(t.heard), Missed: int32(t.missed),
				Unknown:    int32(sent[sk] - t.heard - t.missed),
				LastSentAt: timestamppb.New(last[sk]), SenderInScope: sIn, ReceiverInScope: rIn,
			}
			switch evidence[sk] {
			case store.MeshCheckEvidenceCurrent:
				row.SenderEvidence = gridv1.MeshSenderEvidence_EVIDENCE_CURRENT
			case store.MeshCheckEvidenceStale:
				row.SenderEvidence = gridv1.MeshSenderEvidence_EVIDENCE_STALE
			default:
				row.SenderEvidence = gridv1.MeshSenderEvidence_EVIDENCE_NEVER
			}
			// Never: "nobody hears it" and "the packet is not the one
			// looked for" read the same, so no share, and the row says why.
			if known := t.heard + t.missed; known >= deliveryMinReachChecks && row.SenderEvidence != gridv1.MeshSenderEvidence_EVIDENCE_NEVER {
				row.ShareDelivered = wrapperspb.Double(float64(t.heard) / float64(known))
			}
			if t.heard > 0 {
				row.MedianHops = wrapperspb.Double(median(t.hops))
				row.MedianDelayMs = wrapperspb.Int32(int32(math.Round(median(t.delays))))
			}
			out = append(out, row)
		}
	}
	return out, nil
}

// median of a non-empty list; the mean of the middle two when even.
func median(v []float64) float64 {
	sort.Float64s(v)
	n := len(v)
	if n%2 == 1 {
		return v[n/2]
	}
	return (v[n/2-1] + v[n/2]) / 2
}
