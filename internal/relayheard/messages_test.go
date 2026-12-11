package relayheard

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
	"github.com/sierragridteam/sierra-data/internal/pushingest"

	"github.com/sierragridteam/sierra-meshrelay/meshproto"
	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

// advertOnAir is an advert a node really sent: its payload, the packet's
// hash and the key it announces.
func advertOnAir() (payload []byte, hash, key string) {
	priv := ed25519.NewKeyFromSeed([]byte(strings.Repeat("k", ed25519.SeedSize)))
	payload = meshproto.AdvertPayload(priv, 1765369000, []byte{0x81, 'n'})
	return payload, meshproto.PacketHash(meshproto.PayloadAdvert, payload), hex.EncodeToString(priv.Public().(ed25519.PublicKey))
}

const factText = `smoke <b>north</b> & "east"`

// withFacts is a message whose records say something of their payload, as
// the relay library hands them over: a public channel message with its
// plaintext, an advert with its payload, and a direct message that
// (wrongly) carries both. The fields beside the proofs are wrong on
// purpose: the Grid must read the proofs.
func withFacts(t *testing.T, fireHash string) meshrelay.Heard {
	t.Helper()
	h := recent(1, 3)
	sent := h.From.Add(-3 * time.Second).Truncate(time.Second)
	key, ok := meshproto.PublicChannel("#fire")
	require.True(t, ok)
	hash, err := meshproto.GroupTextHash(key, uint32(sent.Unix()), "Ridge 2", factText)
	require.NoError(t, err)
	plain := append(append(binary.LittleEndian.AppendUint32(nil, uint32(sent.Unix())), 0), "Ridge 2: "+factText...)
	h.Packets[0].Kind, h.Packets[0].Channel, h.Packets[0].Hash = 5, fireHash, hash
	h.Packets[0].Message = &meshrelay.HeardMessage{Channel: "#fire", Plain: plain, Sender: "not read", Text: "not read", SentAt: sent.Add(time.Hour)}
	payload, advHash, _ := advertOnAir()
	h.Packets[1].Kind, h.Packets[1].Hash = 4, advHash
	h.Packets[1].Sender, h.Packets[1].Advert = strings.Repeat("EE", 32), payload
	h.Packets[2].Kind, h.Packets[2].Hash = 2, "d100000000000000"
	h.Packets[2].Message = &meshrelay.HeardMessage{Channel: "#fire", Plain: plain, Sender: "x", Text: "never", SentAt: sent}
	h.Packets[2].Sender, h.Packets[2].Advert = strings.Repeat("ee", 32), payload
	return h
}

func fireChannel(t *testing.T) map[string]string {
	t.Helper()
	ch, err := config.MeshcoreConfig{MessageChannels: []string{"#fire"}}.MessageChannelNames()
	require.NoError(t, err)
	return ch
}

// The forwarder's real body through the Grid's real handler: the proofs
// go through untouched, the Grid verifies them and reads the message and
// the advert's sender from them, and a record of a kind that has neither
// never carries one out of the relay.
func TestMessagesAndAdvertSendersReachTheGrid(t *testing.T) {
	ch := fireChannel(t)
	st, url, _ := realGrid(t, time.Nanosecond, pushingest.WithMeshMessages(ch, nil, nil))
	f := against(t, url)
	h := withFacts(t, ch["#fire"])
	require.NoError(t, f.Heard(h))
	require.True(t, f.step(context.Background(), time.Second).ok)
	assert.Zero(t, f.Queued())
	require.Len(t, st.packets, 3)
	text := st.packets[radioA+"/boot-1/1/0"]
	require.NotNil(t, text.Message)
	assert.Equal(t, "#fire", text.Message.Channel)
	assert.Equal(t, "Ridge 2", text.Message.Sender)
	assert.Equal(t, factText, text.Message.Text)
	assert.True(t, text.Message.SentAt.Equal(h.Packets[0].Message.SentAt.Add(-time.Hour)), "the time in the plaintext")
	_, _, advertKey := advertOnAir()
	assert.Equal(t, advertKey, st.packets[radioA+"/boot-1/1/1"].Sender)
	direct := st.packets[radioA+"/boot-1/1/2"]
	assert.Nil(t, direct.Message)
	assert.Empty(t, direct.Sender)
	for _, w := range st.windows {
		assert.Zero(t, w.Lost)
	}

}

// previousGridPacket is a record as the Grid release BEFORE messages
// decoded it (internal/pushingest heardPacketIn at 2b80b88): no sender, no
// message, and a decoder that ignores what it does not know. During a
// deploy a new relay posts to such a Grid.
type previousGridPacket struct {
	Idx      *int     `json:"idx"`
	At       int64    `json:"at"`
	Hash     string   `json:"hash"`
	Route    *int     `json:"route"`
	Kind     *int     `json:"kind"`
	Hops     int      `json:"hops"`
	HashSize int      `json:"hash_size"`
	Path     string   `json:"path"`
	SNR      *float64 `json:"snr"`
	RSSI     *int     `json:"rssi"`
	Scoped   bool     `json:"scoped"`
	Channel  string   `json:"channel"`
}

// A relay ahead of its Grid: the report is taken whole (the fields the old
// Grid does not know are ignored, so the two facts are lost and no record
// is), and it leaves the queue. Blue/green in the other order needs no
// test of its own: an older relay sends neither field, which is every
// other test of this stream.
func TestAGridBeforeMessagesTakesTheNewRelaysReport(t *testing.T) {
	var got []previousGridPacket
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var in struct {
			SchemaVersion int `json:"schema_version"`
			Messages      []struct {
				Packets []previousGridPacket `json:"packets"`
			} `json:"messages"`
		}
		// The previous release's decodeJSON: no DisallowUnknownFields.
		if err := json.Unmarshal(body, &in); err != nil || in.SchemaVersion != meshheard.SchemaVersion {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		for _, m := range in.Messages {
			got = append(got, m.Packets...)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1}`))
	}))
	t.Cleanup(srv.Close)
	f := against(t, srv.URL)
	require.NoError(t, f.Heard(withFacts(t, "7f")))
	require.True(t, f.step(context.Background(), time.Second).ok)
	assert.Zero(t, f.Queued())
	require.Len(t, got, 3, "every record, as before")
	assert.Len(t, got[0].Hash, 16)
	assert.Equal(t, 5, *got[0].Kind)
}

// A bridge's message holds at most 24 records. With every one a message of
// the longest text and name, each byte the kind JSON writes six bytes for,
// it is still within the size both ends call ordinary: a 413 can never
// drop it for being a message.
func TestAMessageOfLongTextsIsOrdinary(t *testing.T) {
	m := message{Receiver: radioA, Boot: strings.Repeat("Z", meshheard.MaxBoot), Seq: meshheard.MaxSeq, From: 1765369800000, To: 1765369900000}
	for i := 0; i < 24; i++ {
		m.Packets = append(m.Packets, packet{Idx: i, At: 1765369800000, Hash: "0123456789abcdef", Route: 1, Kind: 5, Hops: 64, HashSize: 1,
			Path: strings.Repeat("ab", 64), SNR: -12.25, RSSI: -120, Scoped: true, Channel: "7f",
			Message: &heardText{Channel: "#" + strings.Repeat("c", 31), Sender: strings.Repeat("<", meshheard.MaxSenderBytes),
				Text: strings.Repeat("<", meshheard.MaxTextBytes), SentAt: 1765369800,
				Plain: make([]byte, meshproto.MaxGroupPlain)},
			// More than any one record has: an advert's whole payload too.
			Sender: strings.Repeat("a", 64), Advert: make([]byte, meshproto.MaxPacketPayload)})
	}
	b, err := json.Marshal(m)
	require.NoError(t, err)
	assert.Less(t, len(b), meshheard.MaxMessageBytes, "%d bytes", len(b))
	assert.True(t, ordinary(m))
}
