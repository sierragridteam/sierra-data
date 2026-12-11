package pushingest

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sierragridteam/sierra-meshrelay/meshproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/store"
	"github.com/sierragridteam/sierra-data/internal/storetest"
)

// msgRegistry keeps the messages of #fire and Public, with the sender name
// "Takedown Tom" taken down and whatever forget entries are given.
func msgRegistry(t *testing.T, st HeardStore, forget ...string) (*Registry, map[string]string) {
	t.Helper()
	channels, err := config.MeshcoreConfig{MessageChannels: []string{"Public", "#fire"}}.MessageChannelNames()
	require.NoError(t, err)
	r := heardRegistry(t, st)
	rules, err := config.MeshcoreConfig{MessageForget: append([]string{"sender:Takedown Tom"}, forget...)}.MessageForgetRules()
	require.NoError(t, err)
	WithMeshMessages(channels, rules.Hashes, rules.Senders)(r)
	return r, channels
}

// airPlain is a channel message's plaintext as a radio sends it: the
// timestamp, the type byte, "name: text".
func airPlain(sender, text string) []byte {
	p := binary.LittleEndian.AppendUint32(nil, uint32(heardAt(1).Unix()))
	return append(append(p, 0), sender+": "+text...)
}

// onAir is a record's fields for a message that was really sent on the
// public channel: the packet's own hash, the channel's hash byte, and the
// message with its proof. The convenience fields beside the proof LIE in
// every test: nothing may be read from them.
func onAir(t *testing.T, channel, sender, text string) hp {
	t.Helper()
	key, ok := meshproto.PublicChannel(channel)
	require.True(t, ok, channel)
	hash, err := meshproto.GroupTextHash(key, uint32(heardAt(1).Unix()), sender, text)
	require.NoError(t, err)
	plain := airPlain(sender, text)
	if _, ok = meshproto.VerifyHeardMessage(channel, plain, hash); !ok && !strings.HasPrefix(text, unreadable) {
		t.Fatal("the test's own message must verify")
	}
	return hp{"hash": hash, "kind": 5, "channel": fmt.Sprintf("%02x", meshproto.ChannelHash(key)),
		"message": hp{"channel": channel, "plain": plain, "sender": "A LIE", "text": "the relay's word, never read", "sent_at": 1}}
}

// with returns a copy of p with fields set over it.
func with(p hp, over hp) hp {
	out := hp{}
	for k, v := range p {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// unreadable starts a text of a packet that was really sent and that
// nothing may keep: the library or the Grid's own cleaning refuses it.
const unreadable = "\x01"

// claim is onAir's message block with another plaintext put in.
func claim(channel string, plain []byte) hp {
	return hp{"channel": channel, "plain": plain, "sender": "x", "text": "x", "sent_at": 1}
}

// testNode is a node's key pair, the same for a seed.
func testNode(seed byte) (ed25519.PrivateKey, string) {
	priv := ed25519.NewKeyFromSeed([]byte(strings.Repeat(string([]byte{seed}), ed25519.SeedSize)))
	return priv, hex.EncodeToString(priv.Public().(ed25519.PublicKey))
}

// advertOnAir is a record's fields for an advert the node really sent.
func advertOnAir(seed byte, timestamp uint32) (fields hp, key string) {
	priv, key := testNode(seed)
	payload := meshproto.AdvertPayload(priv, timestamp, []byte{0x81, 'n'})
	return hp{"hash": meshproto.PacketHash(meshproto.PayloadAdvert, payload), "kind": 4, "channel": "",
		"advert": payload, "sender": strings.Repeat("ee", 32)}, key
}

func TestHeardKeepsWhatItCanVerify(t *testing.T) {
	st := &memHeard{}
	r, _ := msgRegistry(t, st)
	// A direction override and a zero-width space are taken out, as the
	// relay takes them out; markup is data and stays as it is.
	const nasty, kept = "\u202egnp.exe <img src=x onerror=alert(1)>&\"'\u200b", "gnp.exe <img src=x onerror=alert(1)>&\"'"
	adv, key := advertOnAir(7, 1765369000)
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil,
		// Control characters go, a tab or a line break is a space.
		heardPacket(0, heardAt(1), onAir(t, "#fire", " Ridge\t2 ", "smoke\nto the\x07 north")),
		heardPacket(1, heardAt(2), onAir(t, "Public", "<b>M\u200de</b>", nasty)),
		heardPacket(2, heardAt(3), adv),
		// A field this version does not know is ignored.
		heardPacket(3, heardAt(4), hp{"hash": "3333333333333333", "from_the_future": hp{"x": 1}}))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.NotContains(t, w.Body.String(), "warnings")
	require.Len(t, st.packets, 4)
	p := st.packets[heardRx+"/b-1765369800/1/0"]
	require.NotNil(t, p.Message)
	assert.Equal(t, "#fire", p.Message.Channel)
	assert.Equal(t, "Ridge 2", p.Message.Sender, "from the plaintext, not from the field beside it")
	assert.Equal(t, "smoke to the north", p.Message.Text)
	assert.True(t, p.Message.SentAt.Equal(heardAt(1).Truncate(time.Second)))
	sum := sha256.Sum256(airPlain(" Ridge\t2 ", "smoke\nto the\x07 north"))
	assert.Equal(t, hex.EncodeToString(sum[:]), p.Message.Proof, "the proof names the plaintext as sent, not as cleaned")
	assert.Empty(t, p.Sender)
	p = st.packets[heardRx+"/b-1765369800/1/1"]
	require.NotNil(t, p.Message)
	assert.Equal(t, "<b>Me</b>", p.Message.Sender)
	assert.Equal(t, kept, p.Message.Text)
	p = st.packets[heardRx+"/b-1765369800/1/2"]
	assert.Equal(t, key, p.Sender, "the key the advert itself announces, not the field beside it")
	assert.NotEmpty(t, p.SenderProof)
	assert.Nil(t, p.Message)
	p = st.packets[heardRx+"/b-1765369800/1/3"]
	assert.Nil(t, p.Message)
	assert.Empty(t, p.Sender)

	hh := r.HeardHealth()
	require.Len(t, hh, 1)
	assert.Equal(t, int64(3), hh[0].Facts)
	assert.Zero(t, hh[0].FactsUnproven+hh[0].FactsRefused)
}

// A fact that is not proved, or that this server does not keep, costs the
// fact and never the record; it is counted; and nothing a stranger typed
// comes back in the answer.
func TestHeardDropsAFactAndKeepsTheRecord(t *testing.T) {
	const secret = "TEXT-NOBODY-MAY-ECHO"
	real := onAir(t, "#fire", "n", secret)
	other := onAir(t, "#fire", "n", "something else that was said")
	onPublic := onAir(t, "Public", "n", secret)
	adv, _ := advertOnAir(7, 1765369000)
	adv2, _ := advertOnAir(8, 1765369000)
	// The first advert's payload with the second node's key put in front:
	// a key the signature is not of.
	forged := append([]byte{}, adv["advert"].([]byte)...)
	copy(forged, adv2["advert"].([]byte)[:ed25519.PublicKeySize])
	type outcome int
	const (
		quiet outcome = iota // configured not to keep: no warning, not counted
		unproven
		refused
	)
	cases := map[string]struct {
		over hp
		want outcome
		warn string
	}{
		"a message on an advert":           {with(real, hp{"kind": 4, "channel": ""}), refused, "message is only for a channel text packet"},
		"a message on a direct message":    {with(real, hp{"kind": 2, "channel": ""}), refused, "message is only for a channel text packet"},
		"a sender on a channel text":       {hp{"sender": strings.Repeat("ab", 32)}, refused, "only for an advert"},
		"an advert on a channel text":      {hp{"advert": adv["advert"]}, refused, "only for an advert"},
		"an advert's sender with no proof": {with(adv, hp{"advert": nil}), unproven, "without its proof"},
		"an advert under another hash":     {with(adv, hp{"hash": adv2["hash"]}), refused, "advert does not verify"},
		"an advert with another's key":     {with(adv, hp{"advert": forged, "hash": meshproto.PacketHash(meshproto.PayloadAdvert, forged)}), refused, "advert does not verify"},
		"an advert cut short":              {with(adv, hp{"advert": adv["advert"].([]byte)[:40]}), refused, "advert does not verify"},
		"an advert too long":               {with(adv, hp{"advert": make([]byte, meshproto.MaxPacketPayload+1)}), refused, "advert is over"},
		"a message with no proof":          {with(real, hp{"message": hp{"channel": "#fire", "sender": "n", "text": secret, "sent_at": heardAt(1).Unix()}}), unproven, "without its proof"},
		"another text for a real hash":     {with(other, hp{"message": claim("#fire", airPlain("CAL FIRE", secret))}), refused, "message does not verify"},
		"a real text under another hash":   {with(real, hp{"hash": other["hash"]}), refused, "message does not verify"},
		"a plaintext too long":             {with(real, hp{"message": claim("#fire", append(airPlain("n", secret), make([]byte, meshproto.MaxGroupPlain)...))}), refused, "message plain is over"},
		"a plaintext cut short":            {with(real, hp{"message": claim("#fire", []byte{1, 2, 3})}), refused, "message does not verify"},
		"the message of another channel":   {with(onPublic, hp{"message": claim("#fire", airPlain("n", secret))}), refused, "channel whose hash is not the record's"},
		"a channel that is not published":  {with(onAir(t, "#other", "n", secret), nil), quiet, ""},
		"a private channel's name":         {with(real, hp{"message": claim("Family", airPlain("n", secret))}), quiet, ""},
		"the hash of another channel":      {with(real, hp{"channel": "00"}), refused, "channel whose hash is not the record's"},
		"a name too long":                  {onAir(t, "#fire", secret+strings.Repeat("x", 64), unreadable+"t"), refused, "message "},
		"a text of control characters":     {onAir(t, "#fire", "n", unreadable+"\x02 \n"), refused, "message "},
		"a name of unseen characters":      {onAir(t, "#fire", "\u200b\u202e\u2028", unreadable+secret), refused, "message "},
		"a text of unseen characters":      {onAir(t, "#fire", "n", unreadable+"\u200b\u2066\u2069\ufeff"), refused, "message "},
		"a hash taken down":                {onAir(t, "#fire", "n", "taken down by its hash "+secret), quiet, ""},
		"a sender name taken down":         {onAir(t, "#fire", " takedown  TOM.", secret), quiet, ""},
	}
	down := onAir(t, "#fire", "n", "taken down by its hash "+secret)["hash"].(string)
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			st := &memHeard{}
			r, _ := msgRegistry(t, st, "hash:"+down)
			w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, hp{"lost": 2}, heardPacket(0, heardAt(1), c.over))))
			require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
			require.Len(t, st.packets, 1, "the record is kept")
			p := st.packets[heardRx+"/b-1765369800/1/0"]
			assert.Nil(t, p.Message)
			assert.Empty(t, p.Sender)
			assert.Equal(t, 2, st.windows[heardRx+"/b-1765369800/1"].Lost, "not counted lost: the record is there")
			assert.NotContains(t, w.Body.String(), secret)
			assert.NotContains(t, w.Body.String(), "A LIE")
			h := r.HeardHealth()[0]
			assert.Zero(t, h.Facts)
			switch c.want {
			case quiet:
				assert.NotContains(t, w.Body.String(), "warnings")
				assert.Zero(t, h.FactsUnproven+h.FactsRefused)
			case unproven:
				assert.Contains(t, w.Body.String(), c.warn)
				assert.Equal(t, [2]int64{1, 0}, [2]int64{h.FactsUnproven, h.FactsRefused})
			case refused:
				assert.Contains(t, w.Body.String(), "messages[0].packets[0]: ")
				assert.Contains(t, w.Body.String(), c.warn)
				assert.Contains(t, w.Body.String(), "the record is kept without it")
				assert.Equal(t, [2]int64{0, 1}, [2]int64{h.FactsUnproven, h.FactsRefused})
			}
		})
	}
}

// A relay that predates proofs sends a sender and a message with neither
// proof: every record is kept, no fact is, and the answer says so once.
func TestHeardFromARelayWithoutProofs(t *testing.T) {
	st := &memHeard{}
	r, ch := msgRegistry(t, st)
	var pk []hp
	for i := 0; i < 40; i++ {
		pk = append(pk, heardPacket(i, heardAt(1), hp{"hash": fmt.Sprintf("%016x", i+1), "channel": ch["#fire"],
			"message": hp{"channel": "#fire", "sender": "n", "text": "t", "sent_at": heardAt(1).Unix()}}))
	}
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil, pk...)))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Len(t, st.packets, 40)
	for _, p := range st.packets {
		assert.Nil(t, p.Message)
	}
	assert.Equal(t, 1, strings.Count(w.Body.String(), "without its proof"), w.Body.String())
	assert.Contains(t, w.Body.String(), "40 records")
	assert.Equal(t, int64(40), r.HeardHealth()[0].FactsUnproven)
}

// Without the option (a server with no messageChannels) nothing is kept of
// any message; advert senders are.
func TestHeardKeepsNoMessageUnlessConfigured(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	adv, key := advertOnAir(7, 1765369000)
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil,
		heardPacket(0, heardAt(1), onAir(t, "#fire", "n", "t")),
		heardPacket(1, heardAt(2), adv))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.NotContains(t, w.Body.String(), "warnings")
	assert.Nil(t, st.packets[heardRx+"/b-1765369800/1/0"].Message)
	assert.Equal(t, key, st.packets[heardRx+"/b-1765369800/1/1"].Sender)
}

// A "sender:" takedown is by the name's key: the same name in another case,
// with other spacing, a zero-width character or a full stop is not kept
// either. A lookalike letter from another script is another name, which
// only a "hash:" entry takes down.
func TestHeardTakedownMatchesTheNameHoweverTyped(t *testing.T) {
	st := &memHeard{}
	r, _ := msgRegistry(t, st)
	names := []string{"Takedown Tom", "takedown tom", "Takedown  Tom", "Takedown Tom\u200b", "Takedown Tom.", "Takedown\u00a0Tom", "Takedown To\u043c"}
	var pk []hp
	for i, n := range names {
		pk = append(pk, heardPacket(i, heardAt(1), onAir(t, "#fire", n, "t")))
	}
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil, pk...)))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Len(t, st.packets, len(names), "every record is kept")
	for i, n := range names {
		p := st.packets[fmt.Sprintf("%s/b-1765369800/1/%d", heardRx, i)]
		if i == len(names)-1 {
			require.NotNil(t, p.Message, "the Cyrillic lookalike is another name")
			continue
		}
		assert.Nil(t, p.Message, "%+q", n)
	}
}

// storeRegistry is msgRegistry on a real store, for what only the store
// decides: one fact a hash, and who proved it.
func storeRegistry(t *testing.T) (*Registry, *store.Store) {
	t.Helper()
	st, err := store.Open(storetest.URL(t))
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	r, _ := msgRegistry(t, st)
	return r, st
}

const (
	heardRxB = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	heardRxE = "ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55ee55"
)

// A gateway host cannot publish a text under the hash of a packet that said
// something else, though its report arrives first (review finding 1): its
// claim does not verify and is not stored, and the text the other radios
// prove is. The same for an advert: the key of another node is not stored
// for it. What a host CAN do is report a packet nobody else heard; that
// one stands on its word, and says so (proved by one radio).
func TestHeardForgedFactsForARealHashAreNotStored(t *testing.T) {
	r, st := storeRegistry(t)
	ctx := context.Background()
	real := onAir(t, "#fire", "Ridge 2", "all quiet here")
	adv, key := advertOnAir(7, 1765369000)
	wrong, _ := advertOnAir(8, 1765369000)
	lone := onAir(t, "Public", "Sheriff", "road closed at the bridge")
	// E posts first: a forged text and another node's advert under the
	// real hashes, and a message only it reports.
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, hp{"receiver": heardRxE},
		heardPacket(0, heardAt(2), with(real, hp{"message": claim("#fire", airPlain("CAL FIRE", "EVACUATE Murphys NOW"))})),
		heardPacket(1, heardAt(2), with(adv, hp{"advert": wrong["advert"]})),
		heardPacket(2, heardAt(3), lone))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Equal(t, 2, strings.Count(w.Body.String(), "does not verify"), w.Body.String())
	assert.NotContains(t, w.Body.String(), "EVACUATE")
	for i, rx := range []string{heardRx, heardRxB} {
		w = post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(i+2, hp{"receiver": rx},
			heardPacket(0, heardAt(1), real), heardPacket(1, heardAt(1), adv))))
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		assert.NotContains(t, w.Body.String(), "warnings")
	}
	hashes := []string{real["hash"].(string), adv["hash"].(string), lone["hash"].(string)}
	messages, senders, err := st.MeshPacketFacts(ctx, hashes, []string{"Public", "#fire"})
	require.NoError(t, err)
	m := messages[hashes[0]]
	assert.Equal(t, "Ridge 2", m.Sender)
	assert.Equal(t, "all quiet here", m.Text)
	assert.Equal(t, []string{heardRx, heardRxB}, m.ProvedBy, "not E: its record did not carry this text")
	assert.Equal(t, key, senders[hashes[1]])
	assert.Equal(t, "road closed at the bridge", messages[hashes[2]].Text)
	assert.Equal(t, []string{heardRxE}, messages[hashes[2]].ProvedBy, "one host's word")
	dm, da, err := st.MeshHeardDisputed(ctx)
	require.NoError(t, err)
	assert.Zero(t, dm+da, "a claim that does not verify disputes nothing")
	h := r.HeardHealth()[0]
	assert.Equal(t, [2]int64{5, 2}, [2]int64{h.Facts, h.FactsRefused})
}

// A packet two radios recorded as a direct message cannot gain a message
// because a third reports its hash as a channel text (review finding 6):
// no plaintext verifies for it, so nothing is stored for the hash.
func TestHeardADirectPacketsHashCannotGainAMessage(t *testing.T) {
	r, st := storeRegistry(t)
	const h = "d1d1000000000001"
	key, _ := meshproto.PublicChannel("#fire")
	fire := fmt.Sprintf("%02x", meshproto.ChannelHash(key))
	for i, rx := range []string{heardRx, heardRxB} {
		w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(i+1, hp{"receiver": rx},
			heardPacket(0, heardAt(1), hp{"hash": h, "kind": 2, "channel": "", "route": 2}))))
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	}
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(3, hp{"receiver": heardRxE},
		heardPacket(0, heardAt(2), hp{"hash": h, "kind": 5, "channel": fire, "message": claim("#fire", airPlain("x", "claimed text"))}))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), "message does not verify")
	assert.NotContains(t, w.Body.String(), "claimed text")
	messages, _, err := st.MeshPacketFacts(context.Background(), []string{h}, []string{"Public", "#fire"})
	require.NoError(t, err)
	assert.Empty(t, messages)
}
