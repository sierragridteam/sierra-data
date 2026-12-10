package gridapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/store"
)

// The packet fixture, summed by who each radio heard from. Radio A
// recorded the text by 8822 (its last hop), by 07 and from its sender,
// and the check by 51e2; B the text and an advert from their senders. The
// direct text, trace, request, ack and path A also recorded count for
// nothing, and C (no event), R (retired) and F (forgotten) are not radios.
func TestGetMeshHeardFrom(t *testing.T) {
	_, g, _ := pktFixture(t)
	d, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{})
	require.NoError(t, err)
	assert.False(t, d.GetWindowShortened())
	// Whole hours: now is 12:01, so the answer ends at 12:00 and starts a
	// day before it.
	assert.True(t, d.GetTo().AsTime().Equal(base), "%s", d.GetTo().AsTime())
	assert.True(t, d.GetFrom().AsTime().Equal(base.Add(-24*time.Hour)), "%s", d.GetFrom().AsTime())
	require.Len(t, d.GetRadios(), 2)
	a, b := d.Radios[0], d.Radios[1]
	assert.Equal(t, "meshcore:"+dlvA, a.GetRadio().GetId())
	assert.Equal(t, "Gateway A", a.GetRadio().GetName())
	assert.Equal(t, int32(2), a.GetPackets(), "the text (heard three times, and again later: one hash) and the check")
	assert.Equal(t, int32(4), a.GetCopies())
	assert.Equal(t, int32(4), a.GetRows())
	assert.False(t, a.GetTruncated())
	type row struct {
		prefix, name    string
		candidates      int32
		fromSender      bool
		packets, copies int32
	}
	var rows []row
	for _, r := range a.GetHeardFrom() {
		rows = append(rows, row{r.GetPrefix(), r.GetNode().GetName(), r.GetCandidates(), r.GetFromSender(), r.GetPackets(), r.GetCopies()})
		assert.NotNil(t, r.GetLastHeardAt())
	}
	assert.Equal(t, []row{
		{"51e2", "Ridge", 1, false, 1, 1}, // named: 2 bytes, one node
		{"8822", "", 2, false, 1, 1},      // two nodes share it: nobody is named
		{"", "", 0, true, 0, 1},           // the text again, from its sender: a copy, not a new packet
		{"07", "", 1, false, 0, 1},        // 1 byte is never named
	}, rows)
	assert.Equal(t, 6.5, a.HeardFrom[0].GetSnrMedian())
	assert.Equal(t, -88.0, a.HeardFrom[0].GetRssiMedian())

	assert.Equal(t, "meshcore:"+dlvB, b.GetRadio().GetId())
	require.Len(t, b.GetHeardFrom(), 1)
	assert.True(t, b.HeardFrom[0].GetFromSender())
	assert.Equal(t, int32(2), b.HeardFrom[0].GetPackets(), "the text, and a zero-hop advert (routed direct, no path)")
	assert.Nil(t, b.HeardFrom[0].GetNode())

	// A place takes its radios only; an empty one answers with none.
	d, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{Place: "calaveras"})
	require.NoError(t, err)
	assert.NotEmpty(t, d.GetRadios())
	for _, r := range d.GetRadios() {
		assert.Contains(t, []string{"meshcore:" + dlvA, "meshcore:" + dlvB}, r.GetRadio().GetId())
	}
	_, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{Place: "nowhere"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	_, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{RadiusKm: 51})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{From: timestamppb.New(base), To: timestamppb.New(base.Add(-time.Hour))})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	// A window before the record answers with nothing, clamped.
	d, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{From: timestamppb.New(base.AddDate(-1, 0, 0)), To: timestamppb.New(base.AddDate(0, -6, 0))})
	require.NoError(t, err)
	assert.Empty(t, d.GetRadios())
	assert.False(t, d.GetFrom().AsTime().Before(base.Add(-8*24*time.Hour)))

	// A window is moved down to the hour at both ends; one inside an hour
	// is empty, and says what it covered.
	d, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{From: timestamppb.New(base.Add(-70 * time.Minute)), To: timestamppb.New(base.Add(-10 * time.Minute))})
	require.NoError(t, err)
	assert.True(t, d.GetFrom().AsTime().Equal(base.Add(-2*time.Hour)) && d.GetTo().AsTime().Equal(base.Add(-time.Hour)))
	assert.Empty(t, d.GetRadios(), "the records are in the hour after")
	d, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{From: timestamppb.New(base.Add(-50 * time.Minute)), To: timestamppb.New(base.Add(-40 * time.Minute))})
	require.NoError(t, err)
	assert.True(t, d.GetFrom().AsTime().Equal(d.GetTo().AsTime()))
	assert.Empty(t, d.GetRadios())

	ctx, cancel := context.WithDeadline(rpcBG(), time.Now().Add(-time.Second))
	defer cancel()
	_, err = g.GetMeshHeardFrom(ctx, &gridv1.GetMeshHeardFromRequest{})
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

// When the radios recorded more than one request reads, the window starts
// later, on an hour, and says so.
func TestGetMeshHeardFromShortensTheWindow(t *testing.T) {
	_, g, _ := pktFixture(t)
	old := store.MeshHeardFromRowBudget
	store.MeshHeardFromRowBudget = 1
	t.Cleanup(func() { store.MeshHeardFromRowBudget = old })
	d, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{From: timestamppb.New(base.Add(-3 * time.Hour))})
	require.NoError(t, err)
	// The newest hour on record is always read, and it holds every copy.
	assert.True(t, d.GetWindowShortened())
	assert.True(t, d.GetFrom().AsTime().Equal(base.Add(-time.Hour)), "%s", d.GetFrom().AsTime())
	assert.Len(t, d.GetRadios(), 2)
}

// The sender of a radio check does not hear itself: its own echo of the
// check is left out here as the packets route leaves it out.
func TestGetMeshHeardFromLeavesOutACheckSendersEcho(t *testing.T) {
	s, g, at := pktFixture(t)
	_, _, err := s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{{Receiver: dlvB, Boot: "z", Seq: 1, From: at, To: base, ReceivedAt: base,
		Packets: []store.MeshHeardPacket{pktCopy(0, at.Add(20*time.Minute+200*time.Millisecond), pktHashCheck, 5, 1, 1, 2, "51e2")}}})
	require.NoError(t, err)
	d, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{})
	require.NoError(t, err)
	require.Len(t, d.GetRadios(), 2)
	b := d.Radios[1]
	require.Equal(t, "meshcore:"+dlvB, b.GetRadio().GetId())
	assert.Equal(t, int32(2), b.GetCopies(), "the text and the advert; not its own check coming back")
	require.Len(t, b.GetHeardFrom(), 1)
	assert.True(t, b.HeardFrom[0].GetFromSender())
}

// The route cannot starve the process: an answer is computed once for a
// scope and window and served again for a minute; and when every slot is
// taken a request is answered 503 with Retry-After instead of waiting.
func TestGetMeshHeardFromIsCachedAndRefusesWhenBusy(t *testing.T) {
	s, g, at := pktFixture(t)
	// The gateway as production configures it: response headers an RPC
	// sends reach the client, on an error too.
	mux := runtime.NewServeMux()
	ConfigureGatewayMux(mux)
	require.NoError(t, gridv1.RegisterGridServiceHandlerServer(context.Background(), mux, g))
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	url := hs.URL
	first, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{})
	require.NoError(t, err)
	// New records in the window do not change the answer inside the minute...
	_, _, err = s.Store.InsertMeshHeard(context.Background(), []store.MeshHeardWindow{{Receiver: dlvA, Boot: "z", Seq: 1, From: at, To: base, ReceivedAt: base,
		Packets: []store.MeshHeardPacket{pktCopy(0, at.Add(25*time.Minute), "f500000000000000", 5, 1, 1, 2, "51e2")}}})
	require.NoError(t, err)
	oldSlots, oldWait := store.MeshHeardFromSlots, store.MeshHeardFromSlotWait
	t.Cleanup(func() { store.MeshHeardFromSlots, store.MeshHeardFromSlotWait = oldSlots, oldWait })
	store.MeshHeardFromSlots, store.MeshHeardFromSlotWait = 0, 20*time.Millisecond // nothing may be computed
	again, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{})
	require.NoError(t, err, "served from the kept answer: no slot needed")
	assert.Equal(t, first.Radios[0].GetCopies(), again.Radios[0].GetCopies())
	// ...another scope or window is another question, and with no slot it
	// is refused, over HTTP as a 503 a client can act on.
	_, err = g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{Place: "calaveras"})
	assert.Equal(t, codes.Unavailable, status.Code(err))
	resp, err := http.Get(url + "/api/v1/mesh/heard-from?from=" + base.Add(-3*time.Hour).Format(time.RFC3339))
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Equal(t, "5", resp.Header.Get("Retry-After"))
	// A refusal is not kept: with a slot the same question is answered.
	store.MeshHeardFromSlots = 2
	d, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{Place: "calaveras"})
	require.NoError(t, err)
	assert.NotEmpty(t, d.GetRadios())
	// After the minute the kept answer is computed again.
	s.Now = func() time.Time { return base.Add(2*time.Minute + time.Second) }
	later, err := g.GetMeshHeardFrom(rpcBG(), &gridv1.GetMeshHeardFromRequest{})
	require.NoError(t, err)
	assert.Equal(t, first.Radios[0].GetCopies()+1, later.Radios[0].GetCopies())
}

// Identical requests at the same moment share one computation.
func TestGetMeshHeardFromSharesOneComputation(t *testing.T) {
	c := newHeardFromCache()
	var mu sync.Mutex
	runs := 0
	release := make(chan struct{})
	compute := func(context.Context) (store.MeshHeardFromResult, error) {
		mu.Lock()
		runs++
		mu.Unlock()
		<-release
		return store.MeshHeardFromResult{From: base}, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := c.get(context.Background(), base, "k", compute)
			assert.NoError(t, err)
			assert.True(t, res.From.Equal(base))
		}()
	}
	// One that gives up does not end the computation for the others.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err := c.get(ctx, base, "k", compute)
	cancel()
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	close(release)
	wg.Wait()
	assert.Equal(t, 1, runs)
	_, err = c.get(context.Background(), base.Add(30*time.Second), "k", func(context.Context) (store.MeshHeardFromResult, error) {
		t.Error("computed again inside the minute")
		return store.MeshHeardFromResult{}, nil
	})
	assert.NoError(t, err)
}

func TestMeshHeardFromOverHTTP(t *testing.T) {
	_, g, _ := pktFixture(t)
	url := serveGateway(t, g)
	var body struct {
		From, To string
		Radios   []struct {
			Radio     struct{ ID, Name string }
			Packets   int
			HeardFrom []struct {
				Prefix      string
				FromSender  bool
				SnrMedian   float64
				LastHeardAt string
				Node        *struct{ Name string }
			} `json:"heardFrom"`
		}
		WindowShortened bool
	}
	require.Equal(t, 200, getJSON(t, url+"/api/v1/mesh/heard-from", &body))
	require.Len(t, body.Radios, 2)
	assert.Equal(t, "Ridge", body.Radios[0].HeardFrom[0].Node.Name)
	assert.Nil(t, body.Radios[0].HeardFrom[1].Node)
	assert.NotEmpty(t, body.Radios[0].HeardFrom[0].LastHeardAt)
	require.Equal(t, 404, getJSON(t, url+"/api/v1/mesh/heard-from?place=nowhere", &struct{}{}))
}
