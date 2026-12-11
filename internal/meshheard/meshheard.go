// Package meshheard holds the contract of the mesh.heard ingest stream that
// its two ends must agree on: the Grid's handler (internal/pushingest) and
// the relay's forwarder (internal/relayheard).
//
// The handler never refuses a report because of a message in it (a bad one
// is skipped with a warning), and the forwarder does not queue a message
// that breaks one of the rules below, which both ends read from here. The
// package imports nothing of either side, so the relay binary does not link
// the Grid's store and the Grid does not link the relay.
//
// What is NOT shared, because only the Grid can judge it: whether a stretch
// is too old or in the future (its clock, and its raw retention), every
// check on a single record (hash, route, path, signal), and which radios it
// does not take (retired, forgotten). Those end as a skipped message or
// record in a 202, never as a refusal. And one number is a copy: MaxStretch
// mirrors sierra-meshrelay's relay.maxHeardStretch, which is unexported.
package meshheard

import (
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"

	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Stream is the ingest stream's name: POST /api/v1/ingest/mesh.heard.
const Stream = "mesh.heard"

// SchemaVersion is the payload contract both ends speak.
const SchemaVersion = 1

const (
	// MaxMessages, MaxPacketsPerMessage and MaxPackets bound one report. A
	// bridge's message holds at most 24 records (meshproto.MaxHeardPackets).
	MaxMessages          = 200
	MaxPacketsPerMessage = 64
	MaxPackets           = 2400
	// MaxSeq is the largest message number taken: the store's column is a
	// signed 64-bit integer, the bridge's counter an unsigned one.
	MaxSeq = math.MaxInt64
	// MaxBoot is the longest boot name.
	MaxBoot = 64
	// MaxStretch is the longest stretch one message may claim. It mirrors
	// the relay's own cap (sierra-meshrelay relay.maxHeardStretch, 7 days),
	// by hand: change them together.
	MaxStretch = 7 * 24 * time.Hour
	// MaxLost is the largest lost count a message may carry.
	MaxLost = 1_000_000
	// MaxMessageBytes bounds one message as the relay encodes it (JSON). A
	// message within the rules above is far smaller (64 records come to
	// about 20 kB), so a report of ONE message under this that is answered
	// 413 was not refused for the message: something between the relay and
	// the Grid has a body limit below a single message, and dropping the
	// message would drop every one after it the same way.
	MaxMessageBytes = 64 << 10
	// MinInterval is the stream's own rate limit, whatever the reporter's
	// minInterval says (the lower of the two applies). The relay posts
	// every PostInterval, and when it stops it has a few seconds to send
	// what it holds: under the reporter's 30 s it could send nothing then,
	// under this it sends one report, or two.
	MinInterval = 5 * time.Second
	// PostInterval is how often the relay posts.
	PostInterval = 10 * time.Second
	// AtSlack is how far outside its message's from..to a record's time may
	// fall and still be taken (moved to the nearer end): the stretch and
	// its records can be rounded a millisecond apart.
	AtSlack = time.Second
)

// ValidBoot reports whether s can name a bridge run: 1 to MaxBoot
// characters of [A-Za-z0-9._-].
func ValidBoot(s string) bool {
	if s == "" || len(s) > MaxBoot {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// ValidReceiver reports whether s is a radio's full public key: 64
// lowercase hex characters.
func ValidReceiver(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// A public channel message, as both ends take it (sierra-meshrelay
// PROTOCOL.md, "Public channel messages"). The sizes are the relay
// library's (meshproto.MaxHeardSender, MaxGroupText), in bytes.
const (
	MaxSenderBytes = 64
	MaxTextBytes   = 160
	// KindChannelText and KindAdvert are the only payload types that carry
	// one of the two published facts: a channel text packet its message,
	// an advert the key it announces.
	KindAdvert      = 4
	KindChannelText = 5
)

// unseen says whether a rune is one a reader cannot see for what it is: a
// control character (Unicode Cc), a format character (Cf: the marks that
// reverse a text's direction, zero-width spaces and joiners), a line or
// paragraph separator (Zl, Zp), and the rest of Unicode's
// Default_Ignorable_Code_Point: variation selectors (U+FE00..FE0F,
// U+E0100..E01EF), the combining grapheme joiner (U+034F), the Hangul
// fillers (U+115F, U+1160, U+3164, U+FFA0) and the like, which show as
// nothing; and the braille blank (U+2800), which shows as a space and is
// none.
//
// This is MORE than the relay library takes out (meshproto's printable:
// Cc, Cf, Zl, Zp), on purpose: the relay's cleaner is released and what it
// lets through the Grid still must not publish or compare. So a name here
// can be shorter than the one a bridge shows its host.
func unseen(r rune) bool {
	return r == 0x2800 || unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp,
		unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}

// CleanText is a sender name or a message text as the Grid keeps it: s
// without the characters a reader cannot see for what they are (unseen),
// a tab, a line break or a line or paragraph separator turned into a
// space, and trimmed. ok is false when s is over most bytes, is not UTF-8
// or has nothing left: then nothing is kept of it. Markup, quotes and
// every visible character stay as they are: the text is data, and escaping
// it is for whoever shows it. Taking out a zero-width joiner splits an
// emoji made of several into its parts.
func CleanText(s string, most int) (clean string, ok bool) {
	if len(s) > most || !utf8.ValidString(s) {
		return "", false
	}
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '\t' || r == '\n' || r == '\r' || unicode.In(r, unicode.Zl, unicode.Zp):
			return ' '
		case unseen(r):
			return -1
		}
		return r
	}, s)
	s = strings.TrimSpace(s)
	return s, s != ""
}

// SenderKey is the form of a sender name that takedowns compare
// (grid.meshcore.messageForget "sender:"), so that the same name typed a
// little differently is the same name: compatibility-normalised (NFKC:
// full-width letters, ligatures, a no-break space), case-folded, without
// unseen characters, every run of white space one space, trimmed, and
// without punctuation at its end ("Tom." and "Tom!!" are "tom"). A name
// that is nothing but punctuation keeps it.
//
// What it cannot do: letters of another script that look the same (a
// Cyrillic "м" for a Latin "m") are different letters, and no folding makes
// them one without also joining names that are different. For those the
// exact tool is a takedown by hash.
//
// The key of a key is itself (TestSenderKeyIsStable): one pass can leave
// something a second would change (a fold that normalises further, a space
// the trimmed punctuation stood after), so it is taken to its fixed point.
func SenderKey(name string) string {
	for i := 0; i < 8; i++ {
		next := senderKeyOnce(name)
		if next == name {
			break
		}
		name = next
	}
	return name
}

func senderKeyOnce(name string) string {
	s := norm.NFKC.String(cases.Fold().String(norm.NFKC.String(name)))
	var b strings.Builder
	space := false
	for _, r := range s {
		switch {
		case unicode.IsSpace(r):
			space = true
		case unseen(r):
		default:
			if space && b.Len() > 0 {
				b.WriteByte(' ')
			}
			space = false
			b.WriteRune(r)
		}
	}
	s = b.String()
	if t := strings.TrimRightFunc(s, func(r rune) bool { return unicode.IsPunct(r) || unicode.IsSpace(r) }); t != "" {
		return t
	}
	return s
}

// ValidSender reports whether s is a node's full public key: 64 lowercase
// hex characters (an advert's sender).
func ValidSender(s string) bool { return ValidReceiver(s) }
