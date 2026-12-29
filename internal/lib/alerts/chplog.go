package alerts

import (
	"regexp"
	"slices"
	"strings"
	"time"
)

// CHP publishes an incident's log as one run-on line, newest entry first, with
// dispatch bookkeeping between the entries. Models read down the page: on real
// logs every one tried reported a lane that had since reopened as blocked, and
// one took the patrol unit "44-R1" for chain requirement R1. So the log is put
// in time order, one entry a line, before a model sees it. Nothing an entry says
// is dropped, only the bookkeeping around it.

const chpTimeLayout = "Jan 2 2006 3:04PM"

var (
	chpEntryRE   = regexp.MustCompile(`([A-Z][a-z]{2} \d{1,2} \d{4}\s+\d{1,2}:\d{2}[AP]M) \[\d+\] `)
	chpTrailerRE = regexp.MustCompile(`\s*Information courtesy of CHP\b.*$`)
	chpNoiseRE   = regexp.MustCompile(`\[Shared\]|\[Appended, [\d:]+\](?: \[\d+\])?|\[Notification\] \[CHP\]-\^?|\[Rotation Request Comment\]`)
	// Patrol units: B44-120, A61-002B, VA-C210, 44-R1, 94-S20. A bare 61-3 is one
	// only at the start of an entry; elsewhere it can be a range ("20-30 MIN").
	chpUnitRE      = regexp.MustCompile(`\b(?:[A-Z]\d{2,3}-\d{2,3}[A-Z]?|VA-C\d{3}|\d{2,3}-[MRSTZ]\d{1,3})\b`)
	chpStartUnitRE = regexp.MustCompile(`^\d{2,3}-\d{1,3}[A-Z]?\b`)
)

// readableCHPLog returns a CHP description with its log in time order, or the
// text unchanged when it holds no log.
func readableCHPLog(s string) string {
	at := chpEntryRE.FindAllStringSubmatchIndex(s, -1)
	if len(at) == 0 || !strings.HasPrefix(s, "CHP Incident ") {
		return s
	}
	body, trailer := s, ""
	if loc := chpTrailerRE.FindStringIndex(s); loc != nil && loc[0] >= at[len(at)-1][1]-1 {
		body, trailer = s[:loc[0]], strings.TrimSpace(s[loc[0]:])
	}

	type entry struct {
		when time.Time
		line string
	}
	entries := make([]entry, 0, len(at))
	for i, m := range at {
		end := len(body)
		if i+1 < len(at) {
			end = at[i+1][0]
		}
		stamp := strings.Join(strings.Fields(s[m[2]:m[3]]), " ")
		when, err := time.Parse(chpTimeLayout, stamp)
		if err != nil {
			return s
		}
		text := ""
		if m[1] < end {
			text = strings.Join(strings.Fields(chpNoiseRE.ReplaceAllString(body[m[1]:end], " ")), " ")
		}
		text = chpStartUnitRE.ReplaceAllString(text, "(CHP officer)")
		text = chpUnitRE.ReplaceAllString(text, "(CHP officer)")
		entries = append(entries, entry{when, stamp + ": " + text})
	}
	// Reversed first, so entries of one minute keep their order.
	slices.Reverse(entries)
	slices.SortStableFunc(entries, func(a, b entry) int { return a.when.Compare(b.when) })

	var b strings.Builder
	b.WriteString(strings.TrimSpace(s[:at[0][0]]))
	b.WriteString("\nLog, oldest entry first; the LAST line is the newest:")
	for _, e := range entries {
		b.WriteString("\n" + e.line)
	}
	if trailer != "" {
		b.WriteString("\n" + trailer)
	}
	return b.String()
}

// chainControlRE matches the ways a CHP log speaks of a chain control: by name,
// as a requirement, or by level.
var chainControlRE = regexp.MustCompile(`(?i)\bchains?[- ]*(?:controls?|ctrl|cntrl|requirements?|req|reqd|required|mandatory|in effect|are required|is required)\b|\bCHAINS-|\bR-?[123]\b`)

// chainStatusFor drops a chain control a CHP log never mentions. Models take a
// truck's own chains for one ("DRIVER PUTTING CHAINS ON", "ON SPOT CHAINS"): of
// 51 published answers with a control, the 7 whose log named none were all
// wrong. sent is the description as the model saw it, call signs replaced, so
// the unit "13-R2" is not a level.
func chainStatusFor(sent, status string) string {
	if status != "none" && strings.HasPrefix(sent, "CHP Incident ") && !chainControlRE.MatchString(sent) {
		return "none"
	}
	return status
}

// impactFor makes the impact agree with the road status, as the prompt defines
// both: impact sets an incident's severity, and a chain control on an open road
// once came back "severe".
func impactFor(roadStatus, impact string) string {
	switch {
	case roadStatus == "closed":
		return "severe"
	case roadStatus == "restricted" && impact == "severe":
		return "moderate"
	case roadStatus == "open" && (impact == "moderate" || impact == "severe"):
		return "light"
	}
	return impact
}
