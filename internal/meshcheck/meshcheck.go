// Package meshcheck holds the contract of the mesh.check ingest stream that
// both of its ends read: the relay's radio-check scheduler
// (internal/relaychecks) and the Grid's handler (internal/pushingest). A
// check the Grid would refuse must never be built by the relay, so the
// rules live in one place.
//
// A leaf package: it imports nothing of either end.
package meshcheck

import "strings"

// Stream is the ingest stream's name: POST /api/v1/ingest/mesh.check.
const Stream = "mesh.check"

// SchemaVersion is the payload contract both ends speak.
const SchemaVersion = 1

const (
	// MaxChecks bounds one report.
	MaxChecks = 200
	// IDBytes is how many random bytes the relay makes a check id of (64
	// bits: an id met twice by chance is then not a thing to plan for); on
	// the wire and in the message it is their lowercase hex.
	IDBytes = 8
	// TextPrefix starts every check message; the check id follows it. The
	// text names no host, gateway or place.
	TextPrefix = "sierra check "
	// MaxChannel is the longest channel name.
	MaxChannel = 31
)

// Text is the message a check sends.
func Text(id string) string { return TextPrefix + id }

// ValidID reports whether s can be a check id: 8 to 32 lowercase hex
// characters.
func ValidID(s string) bool { return len(s) >= 8 && len(s) <= 32 && isHex(s) }

// ValidHash reports whether s is a packet hash: 16 lowercase hex characters.
func ValidHash(s string) bool { return len(s) == 16 && isHex(s) }

// ValidChannel reports whether s names a hashtag channel: "#" and at least
// one more character, at most MaxChannel bytes, no space or control
// character.
func ValidChannel(s string) bool {
	if len(s) < 2 || len(s) > MaxChannel || !strings.HasPrefix(s, "#") {
		return false
	}
	for _, c := range s {
		if c <= ' ' || c == 0x7f {
			return false
		}
	}
	return true
}

func isHex(s string) bool {
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return s != ""
}
