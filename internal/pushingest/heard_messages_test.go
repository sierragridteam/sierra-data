package pushingest

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
)

const heardAdvertKey = "51e2111111111111111111111111111111111111111111111111111111111111"

// msgRegistry keeps the messages of #fire and Public, with one hash and
// one sender name taken down.
func msgRegistry(t *testing.T, st HeardStore) (*Registry, map[string]string) {
	t.Helper()
	channels, err := config.MeshcoreConfig{MessageChannels: []string{"Public", "#fire"}}.MessageChannelNames()
	require.NoError(t, err)
	r := heardRegistry(t, st)
	rules, err := config.MeshcoreConfig{MessageForget: []string{"hash:FEEDFEEDFEEDFEED", "sender:Takedown Tom"}}.MessageForgetRules()
	require.NoError(t, err)
	WithMeshMessages(channels, rules.Hashes, rules.Senders)(r)
	return r, channels
}

func heardText(channel, sender, text string) hp {
	return hp{"channel": channel, "sender": sender, "text": text, "sent_at": heardAt(1).Unix()}
}

func TestHeardKeepsPublicMessagesAndAdvertSenders(t *testing.T) {
	st := &memHeard{}
	r, ch := msgRegistry(t, st)
	// A direction override and a zero-width space are taken out, as the
	// relay takes them out; markup is data and stays as it is.
	const nasty, kept = "\u202egnp.exe <img src=x onerror=alert(1)>&\"'\u200b", "gnp.exe <img src=x onerror=alert(1)>&\"'"
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil,
		// Control characters go, a tab or a line break is a space.
		heardPacket(0, heardAt(1), hp{"channel": ch["#fire"], "message": heardText("#fire", " Ridge\t2 ", "smoke\nto the\x07 north")}),
		heardPacket(1, heardAt(2), hp{"hash": "1111111111111111", "channel": ch["Public"], "message": heardText("Public", "<b>M\u200de</b>", nasty)}),
		heardPacket(2, heardAt(3), hp{"hash": "2222222222222222", "kind": 4, "channel": "", "sender": strings.ToUpper(heardAdvertKey)}),
		// A field this version does not know is ignored, as the fields
		// above are by the version before it.
		heardPacket(3, heardAt(4), hp{"hash": "3333333333333333", "from_the_future": hp{"x": 1}}))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.NotContains(t, w.Body.String(), "warnings")
	require.Len(t, st.packets, 4)
	p := st.packets[heardRx+"/b-1765369800/1/0"]
	require.NotNil(t, p.Message)
	assert.Equal(t, "#fire", p.Message.Channel)
	assert.Equal(t, "Ridge 2", p.Message.Sender)
	assert.Equal(t, "smoke to the north", p.Message.Text)
	assert.True(t, p.Message.SentAt.Equal(heardAt(1).Truncate(time.Second)))
	assert.Empty(t, p.Sender)
	p = st.packets[heardRx+"/b-1765369800/1/1"]
	require.NotNil(t, p.Message)
	assert.Equal(t, "<b>Me</b>", p.Message.Sender)
	assert.Equal(t, kept, p.Message.Text)
	p = st.packets[heardRx+"/b-1765369800/1/2"]
	assert.Equal(t, heardAdvertKey, p.Sender)
	assert.Nil(t, p.Message)
	p = st.packets[heardRx+"/b-1765369800/1/3"]
	assert.Nil(t, p.Message)
	assert.Empty(t, p.Sender)
}

// A fact that is refused, or that this server does not keep, costs the
// fact and never the record; and nothing a stranger typed comes back in
// the answer.
func TestHeardDropsAFactAndKeepsTheRecord(t *testing.T) {
	_, ch := msgRegistry(t, &memHeard{})
	fire := ch["#fire"]
	const secret = "TEXT-NOBODY-MAY-ECHO"
	cases := map[string]struct {
		over hp
		warn string // "" for something the server is configured not to keep
	}{
		"a message on an advert":          {hp{"kind": 4, "channel": "", "message": heardText("#fire", "n", secret)}, "message is only for a channel text packet"},
		"a message on a direct message":   {hp{"kind": 2, "channel": "", "message": heardText("#fire", "n", secret)}, "message is only for a channel text packet"},
		"a sender on a channel text":      {hp{"channel": fire, "sender": heardAdvertKey}, "sender is only for an advert"},
		"a sender that is not a key":      {hp{"kind": 4, "channel": "", "sender": "51e2"}, "sender must be the announced public key"},
		"a channel that is not published": {hp{"channel": fire, "message": heardText("#other", "n", secret)}, ""},
		"a private channel's name":        {hp{"channel": fire, "message": heardText("Family", "n", secret)}, ""},
		"the hash of another channel":     {hp{"channel": "00", "message": heardText("#fire", "n", secret)}, "channel whose hash is not the record's"},
		"a text too long":                 {hp{"channel": fire, "message": heardText("#fire", "n", secret+strings.Repeat("x", 160))}, "message text must be"},
		"a name too long":                 {hp{"channel": fire, "message": heardText("#fire", secret+strings.Repeat("x", 64), "t")}, "message sender must be"},
		"a text of control characters":    {hp{"channel": fire, "message": heardText("#fire", "n", "\x01\x02 \n")}, "message text must be"},
		"no name":                         {hp{"channel": fire, "message": heardText("#fire", "  ", secret)}, "message sender must be"},
		"a name of unseen characters":     {hp{"channel": fire, "message": heardText("#fire", "\u200b\u202e\u2028", secret)}, "message sender must be"},
		"a text of unseen characters":     {hp{"channel": fire, "message": heardText("#fire", "n", "\u200b\u2066\u2069\ufeff")}, "message text must be"},
		"a time that is not one":          {hp{"channel": fire, "message": hp{"channel": "#fire", "sender": "n", "text": secret, "sent_at": -5}}, "sent_at"},
		"a hash taken down":               {hp{"hash": "feedfeedfeedfeed", "channel": fire, "message": heardText("#fire", "n", secret)}, ""},
		"a sender name taken down":        {hp{"channel": fire, "message": heardText("#fire", " Takedown Tom ", secret)}, ""},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			st := &memHeard{}
			r, _ := msgRegistry(t, st)
			w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, hp{"lost": 2}, heardPacket(0, heardAt(1), c.over))))
			require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
			require.Len(t, st.packets, 1, "the record is kept")
			p := st.packets[heardRx+"/b-1765369800/1/0"]
			assert.Nil(t, p.Message)
			assert.Empty(t, p.Sender)
			assert.Equal(t, 2, st.windows[heardRx+"/b-1765369800/1"].Lost, "not counted lost: the record is there")
			assert.NotContains(t, w.Body.String(), secret)
			if c.warn == "" {
				assert.NotContains(t, w.Body.String(), "warnings")
				return
			}
			assert.Contains(t, w.Body.String(), "messages[0].packets[0]: ")
			assert.Contains(t, w.Body.String(), c.warn)
			assert.Contains(t, w.Body.String(), "the record is kept without it")
		})
	}
}

// Bytes that are not UTF-8 never reach the store.
func TestHeardRefusesTextThatIsNotUTF8(t *testing.T) {
	st := &memHeard{}
	r, ch := msgRegistry(t, st)
	body := heardBody(t, heardMessage(1, nil, heardPacket(0, heardAt(1), hp{"channel": ch["#fire"], "message": heardText("#fire", "n", "PLACEHOLDER")})))
	body = strings.Replace(body, "PLACEHOLDER", "caf\xe9 \xff", 1)
	w := post(r, testToken, MeshHeardStream, body)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Len(t, st.packets, 1)
	p := st.packets[heardRx+"/b-1765369800/1/0"]
	if p.Message != nil {
		// encoding/json replaces invalid bytes before the handler sees
		// them; what is kept is then valid UTF-8 either way.
		assert.True(t, strings.ToValidUTF8(p.Message.Text, "") == p.Message.Text)
		assert.NotContains(t, p.Message.Text, "\xff")
	}
}

// Without the option (a server with no messageChannels) nothing is kept of
// any message; advert senders are.
func TestHeardKeepsNoMessageUnlessConfigured(t *testing.T) {
	st := &memHeard{}
	r := heardRegistry(t, st)
	channels, err := config.MeshcoreConfig{MessageChannels: []string{"#fire"}}.MessageChannelNames()
	require.NoError(t, err)
	w := post(r, testToken, MeshHeardStream, heardBody(t, heardMessage(1, nil,
		heardPacket(0, heardAt(1), hp{"channel": channels["#fire"], "message": heardText("#fire", "n", "t")}),
		heardPacket(1, heardAt(2), hp{"hash": "2222222222222222", "kind": 4, "channel": "", "sender": heardAdvertKey}))))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.NotContains(t, w.Body.String(), "warnings")
	assert.Nil(t, st.packets[heardRx+"/b-1765369800/1/0"].Message)
	assert.Equal(t, heardAdvertKey, st.packets[heardRx+"/b-1765369800/1/1"].Sender)
}

// A "sender:" takedown is by the name's key: the same name in another case,
// with other spacing, a zero-width character or a full stop is not kept
// either. A lookalike letter from another script is another name, which
// only a "hash:" entry takes down.
func TestHeardTakedownMatchesTheNameHoweverTyped(t *testing.T) {
	st := &memHeard{}
	r, ch := msgRegistry(t, st)
	names := []string{"Takedown Tom", "takedown tom", "Takedown  Tom", "Takedown Tom\u200b", "Takedown Tom.", "Takedown\u00a0Tom", "Takedown To\u043c"}
	var pk []hp
	for i, n := range names {
		pk = append(pk, heardPacket(i, heardAt(1), hp{"hash": fmt.Sprintf("70d000000000000%d", i), "channel": ch["#fire"], "message": heardText("#fire", n, "t")}))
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
