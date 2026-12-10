// Package meshheard holds the contract of the mesh.heard ingest stream that
// its two ends must agree on: the Grid's handler (internal/pushingest) and
// the relay's forwarder (internal/relayheard).
//
// A report the Grid refuses is refused whole, so the forwarder must never
// queue a message the handler would not take. Both read the limits from
// here; neither copies a number. The package imports nothing of either
// side, so the relay binary does not link the Grid's store and the Grid
// does not link the relay.
package meshheard

import (
	"math"
	"time"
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
	// MaxStretch is the longest stretch one message may claim: the relay's
	// own cap (sierra-meshrelay relay.maxHeardStretch).
	MaxStretch = 7 * 24 * time.Hour
	// MinInterval is the stream's own rate limit, whatever the reporter's
	// minInterval says (the lower of the two applies). The relay posts
	// every PostInterval and must be able to empty its queue when it
	// stops, which the reporter's 30 s would defeat.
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
