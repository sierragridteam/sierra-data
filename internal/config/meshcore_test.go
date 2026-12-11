package config

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// An omitted key must not drop the safety check; a negative one is an explicit
// opt-out and must survive verbatim (clamping it to the default would silently
// re-enable a check an operator turned off).
func TestMeshcoreSilence(t *testing.T) {
	assert.Equal(t, DefaultMeshcoreSilenceAfter, MeshcoreConfig{}.Silence())
	assert.Equal(t, 5*time.Minute, MeshcoreConfig{SilenceAfter: 5 * time.Minute}.Silence())
	assert.Equal(t, -time.Second, MeshcoreConfig{SilenceAfter: -time.Second}.Silence())
}

// A retired entry must be a full public key: a prefix could name a second
// node, and a skipped entry would leave the node on the map while the config
// says it is retired.
func TestMeshcoreRetiredKeys(t *testing.T) {
	full := "CA57B9577EE6EE8444FFAA632C1BCAAB62CD1CB3F8C0D0090B55C9DED65BBB25"
	keys, err := MeshcoreConfig{Retired: []MeshcoreRetiredNode{{Key: " " + full + " ", Name: "SIERRA Eagle One"}}}.RetiredKeys()
	if err != nil {
		t.Fatal(err)
	}
	if !keys[strings.ToLower(full)] || len(keys) != 1 {
		t.Fatalf("keys = %v", keys)
	}
	if keys, err := (MeshcoreConfig{}).RetiredKeys(); err != nil || keys != nil {
		t.Fatalf("no entries: %v, %v", keys, err)
	}
	for _, bad := range []string{"", "ca57b9577ee6ee84", full[:63] + "g", full + "00"} {
		if _, err := (MeshcoreConfig{Retired: []MeshcoreRetiredNode{{Key: bad, Name: "x"}}}).RetiredKeys(); err == nil {
			t.Errorf("key %q was accepted", bad)
		}
	}
}

func TestMeshcoreHeardForgetKeys(t *testing.T) {
	const full = "ca57b9577ee6ee8444ffaa632c1bcaab62cd1cb3f8c0d0090b55c9ded65bbb25"
	keys, err := MeshcoreConfig{HeardForget: []string{" " + full[:32] + "62CD1CB3F8C0D0090B55C9DED65BBB25 "}}.HeardForgetKeys()
	if err != nil || len(keys) != 1 || !keys[full] {
		t.Fatalf("a full key, trimmed and lowercased: got %v, %v", keys, err)
	}
	if keys, err := (MeshcoreConfig{}).HeardForgetKeys(); err != nil || keys != nil {
		t.Fatalf("no entries: got %v, %v", keys, err)
	}
	for _, bad := range []string{"", "ca57b957", full[:63], full + "0", full[:63] + "g"} {
		if _, err := (MeshcoreConfig{HeardForget: []string{full, bad}}).HeardForgetKeys(); err == nil {
			t.Errorf("%q must be refused: a prefix could name a second radio", bad)
		}
	}
}

func TestMeshcoreSierraNodeKeys(t *testing.T) {
	const full = "ca57b9577ee6ee8444ffaa632c1bcaab62cd1cb3f8c0d0090b55c9ded65bbb25"
	keys, err := MeshcoreConfig{SierraNodes: []string{" " + full[:32] + "62CD1CB3F8C0D0090B55C9DED65BBB25 "}}.SierraNodeKeys()
	if err != nil || len(keys) != 1 || !keys[full] {
		t.Fatalf("a full key, trimmed and lowercased: got %v, %v", keys, err)
	}
	if keys, err := (MeshcoreConfig{}).SierraNodeKeys(); err != nil || keys != nil {
		t.Fatalf("no entries: got %v, %v", keys, err)
	}
	for _, bad := range []string{"", "ca57b957", full[:63], full + "0", full[:63] + "g"} {
		if _, err := (MeshcoreConfig{SierraNodes: []string{full, bad}}).SierraNodeKeys(); err == nil {
			t.Errorf("%q must be refused: a prefix could make another's repeater SIERRA's", bad)
		}
	}
}

func TestMeshcoreHeardRetentionChecked(t *testing.T) {
	for d, ok := range map[time.Duration]bool{
		0:                  true, // unset: the default
		-time.Hour:         true, // unset too
		48 * time.Hour:     true,
		7 * 24 * time.Hour: true,
		48*time.Hour - 1:   false,
		24 * time.Hour:     false,
		time.Minute:        false,
	} {
		if err := (MeshcoreConfig{HeardRetention: d}).HeardRetentionChecked(); (err == nil) != ok {
			t.Errorf("heardRetention %s: err = %v, want ok %v", d, err, ok)
		}
	}
}

func TestMeshcoreMessageChannelNames(t *testing.T) {
	names, err := MeshcoreConfig{MessageChannels: []string{"Public", "#sierrahwy4", "#sierras", "#motherlode", "#fire"}}.MessageChannelNames()
	if err != nil || len(names) != 5 {
		t.Fatalf("the five public channels: got %v, %v", names, err)
	}
	for name, hash := range names {
		if len(hash) != 2 || strings.Trim(hash, "0123456789abcdef") != "" {
			t.Errorf("%s: channel hash %q is not one byte of hex", name, hash)
		}
	}
	if names, err := (MeshcoreConfig{}).MessageChannelNames(); err != nil || names != nil {
		t.Fatalf("no entries keeps no channel: got %v, %v", names, err)
	}
	// Not a public channel's name: a private channel cannot be listed.
	// "public" is not "Public": a key derives from the name's bytes.
	for _, bad := range []string{"", "Family", "public", "fire", "8b3387e9c5cdea6ac9e5edbaa115cd72", "#fire\n", " #fire"} {
		if _, err := (MeshcoreConfig{MessageChannels: []string{"#fire", bad}}).MessageChannelNames(); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
	if _, err := (MeshcoreConfig{MessageChannels: []string{"#fire", "#fire"}}).MessageChannelNames(); err == nil {
		t.Error("a name listed twice must be refused")
	}
	var many []string
	for i := 0; i < 17; i++ {
		many = append(many, "#c"+strings.Repeat("x", i))
	}
	if _, err := (MeshcoreConfig{MessageChannels: many}).MessageChannelNames(); err == nil {
		t.Error("more than 16 names must be refused: the relay would ask for 16")
	}
	if _, err := (MeshRelayTelemetryConfig{HeardChannels: []string{"Public", "Family"}}).HeardChannelNames(); err == nil {
		t.Error("the relay's list takes the same names only")
	}
	if got, err := (MeshRelayTelemetryConfig{HeardChannels: []string{"Public", "#fire"}}).HeardChannelNames(); err != nil || len(got) != 2 {
		t.Errorf("got %v, %v", got, err)
	}
}

func TestMeshcoreMessageForgetRules(t *testing.T) {
	rules, err := MeshcoreConfig{MessageForget: []string{"hash: D8A02454762C254B ", "sender: Ridge\t2 ", "sender:a:b"}}.MessageForgetRules()
	if err != nil {
		t.Fatal(err)
	}
	if len(rules.Hashes) != 1 || rules.Hashes[0] != "d8a02454762c254b" {
		t.Errorf("hashes: %v", rules.Hashes)
	}
	// A name is compared by its key (meshheard.SenderKey): case, spacing
	// and unseen characters do not make another name; a colon in a name is
	// part of the name.
	if len(rules.Senders) != 2 || rules.Senders[0] != "ridge 2" || rules.Senders[1] != "a:b" {
		t.Errorf("senders: %q", rules.Senders)
	}
	if r, err := (MeshcoreConfig{}).MessageForgetRules(); err != nil || !r.Empty() {
		t.Fatalf("no entries: got %v, %v", r, err)
	}
	for _, bad := range []string{"", "Ridge 2", "hash:d8a0", "hash:zzzzzzzzzzzzzzzz", "sender:", "sender: \t ", "name:x", "sender:" + strings.Repeat("x", 65)} {
		_, err := (MeshcoreConfig{MessageForget: []string{"hash:d8a02454762c254b", bad}}).MessageForgetRules()
		if err == nil {
			t.Errorf("%q must be refused", bad)
		} else if bad != "" && len(bad) > 8 && strings.Contains(err.Error(), bad) {
			t.Errorf("the error quotes the entry, which can hold a name: %v", err)
		}
	}
}
