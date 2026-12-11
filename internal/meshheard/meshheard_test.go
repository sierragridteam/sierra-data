package meshheard

import (
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/assert"
)

func TestValidBoot(t *testing.T) {
	for _, ok := range []string{"b", "boot-1", "B.2_x", strings.Repeat("z", MaxBoot)} {
		if !ValidBoot(ok) {
			t.Errorf("ValidBoot(%q) = false", ok)
		}
	}
	for _, bad := range []string{"", "a b", "a/b", "é", "a\n", strings.Repeat("z", MaxBoot+1)} {
		if ValidBoot(bad) {
			t.Errorf("ValidBoot(%q) = true", bad)
		}
	}
}

func TestValidReceiver(t *testing.T) {
	if !ValidReceiver(strings.Repeat("0a", 32)) {
		t.Error("a 64-hex key is valid")
	}
	for _, bad := range []string{"", strings.Repeat("0a", 31), strings.Repeat("0A", 32), strings.Repeat("0g", 32), strings.Repeat("0a", 33)} {
		if ValidReceiver(bad) {
			t.Errorf("ValidReceiver(%q) = true", bad)
		}
	}
}

// The relay posts less often than the Grid's limit allows, with room for a
// second report inside its stop.
func TestThePostIntervalClearsTheRateLimit(t *testing.T) {
	if PostInterval <= MinInterval {
		t.Fatalf("PostInterval %s must be longer than MinInterval %s", PostInterval, MinInterval)
	}
}

// The Grid takes out what the relay takes out (meshproto's unseen: Cc, Cf,
// Zl, Zp), so nothing one end lets through is published by the other.
// Everything a reader can see stays: markup is data.
func TestCleanText(t *testing.T) {
	for in, want := range map[string]string{
		" Ridge\t2 ":                         "Ridge 2",
		"smoke\nto the\x07 north":            "smoke to the north",
		"\u202egnp.exe":                      "gnp.exe",      // a direction override (Cf)
		"a\u200bb\u200d\ufeffc\u2066d\u2069": "abcd",         // zero-width space, joiner, BOM, isolates
		"line\u2028one\u2029two":             "line one two", // Zl, Zp
		"soft\u00adhyphen":                   "softhyphen",   // Cf
		"<img src=x onerror=alert(1)>&\"'":   "<img src=x onerror=alert(1)>&\"'",
		"caf\u00e9 \u706b\u4e8b \U0001f525":  "caf\u00e9 \u706b\u4e8b \U0001f525",
		"no\u00a0break":                      "no\u00a0break", // a visible space of its own kind: kept
	} {
		got, ok := CleanText(in, MaxTextBytes)
		if !ok || got != want {
			t.Errorf("CleanText(%+q) = %+q, %v; want %+q", in, got, ok, want)
		}
	}
	for _, bad := range []string{"", "  \t\n", "\u200b\u202e\u2028", "\x00\x1b", "caf\xe9", strings.Repeat("x", MaxTextBytes+1)} {
		if got, ok := CleanText(bad, MaxTextBytes); ok {
			t.Errorf("CleanText(%+q) = %+q, true; want nothing kept", bad, got)
		}
	}
}

func TestSenderKey(t *testing.T) {
	const want = "takedown tom"
	for _, same := range []string{"Takedown Tom", "takedown tom", "TAKEDOWN TOM", "Takedown  Tom", " Takedown\tTom ", "Takedown Tom\u200b",
		"Take\u200bdown Tom", "Takedown Tom.", "Takedown Tom!!", "Takedown Tom .", "Takedown\u00a0Tom", "Takedown\u2003Tom",
		"\uff34akedown \uff34om", "\u202eTakedown Tom"} {
		if got := SenderKey(same); got != want {
			t.Errorf("SenderKey(%+q) = %+q, want %+q", same, got, want)
		}
	}
	// Another script's lookalike is another name: only a hash takes it down.
	for _, other := range []string{"Takedown To\u043c", "Takedown T\u043em", "Takedown Tim", "TakedownTom", "Takedown.Tom"} {
		if SenderKey(other) == want {
			t.Errorf("SenderKey(%+q) must not be %q", other, want)
		}
	}
	if got := SenderKey("stra\u00dfe"); got != SenderKey("STRASSE") {
		t.Errorf("case folding: %q", got)
	}
	if got := SenderKey("!!!"); got != "!!!" {
		t.Errorf("a name of punctuation keeps it: %q", got)
	}
	if got := SenderKey(SenderKey("Dr. Tom, Jr.")); got != SenderKey("Dr. Tom, Jr.") || got != "dr. tom, jr" {
		t.Errorf("only the end is trimmed, and a key is its own key: %q", got)
	}
}

// Every code point, alone and beside a name: what CleanText keeps has
// nothing unseen left in it, and its takedown key is stable (the key of a
// key is the key) and is not empty, or a "sender:" entry could not name it.
func TestSenderKeyIsStable(t *testing.T) {
	for r := rune(0x20); r <= unicode.MaxRune; r++ {
		if r >= 0xd800 && r <= 0xdfff {
			continue
		}
		for _, name := range []string{string(r), "Tom" + string(r), string(r) + "Tom", "To" + string(r) + "m."} {
			c, ok := CleanText(name, MaxSenderBytes)
			if !ok {
				continue
			}
			k := SenderKey(c)
			if k == "" {
				t.Fatalf("%+q is kept as %+q and has no key", name, c)
			}
			if again := SenderKey(k); again != k {
				t.Fatalf("%+q: key %+q becomes %+q", name, k, again)
			}
			if c2, _ := CleanText(c, MaxSenderBytes); c2 != c {
				t.Fatalf("%+q: cleaned %+q cleans again to %+q", name, c, c2)
			}
		}
	}
}

func TestUnseenIncludesDefaultIgnorables(t *testing.T) {
	for _, r := range []rune{0x034f, 0x115f, 0x1160, 0x3164, 0xffa0, 0x2800, 0xfe00, 0xfe0f, 0xe0100, 0xe01ef, 0x180b, 0x17b4, 0x200b, 0x202e, 0xe0001} {
		c, ok := CleanText("To"+string(r)+"m", MaxSenderBytes)
		assert.True(t, ok)
		assert.Equal(t, "Tom", c, "%U", r)
		assert.Equal(t, "tom", SenderKey("To"+string(r)+"m"), "%U", r)
		_, ok = CleanText(string(r), MaxSenderBytes)
		assert.False(t, ok, "%U alone is nothing", r)
	}
}
