package gridapi

import (
	"context"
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
	require.Len(t, d.GetRadios(), 2)
	a, b := d.Radios[0], d.Radios[1]
	assert.Equal(t, "meshcore:"+dlvA, a.GetRadio().GetId())
	assert.Equal(t, "Gateway A", a.GetRadio().GetName())
	assert.Equal(t, int32(2), a.GetPackets(), "the text (heard three times, and again later: one hash) and the check")
	assert.Equal(t, int32(4), a.GetCopies())
	assert.Equal(t, int32(4), a.GetTransmitters())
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
