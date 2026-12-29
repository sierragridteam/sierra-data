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
	// What only looks like a unit: a highway with its chain level ("88-R2"), and
	// a range or junction that opens an entry ("20-30 FT TREE", "49-88 JCT").
	hwyLevelRE   = regexp.MustCompile(`^(?:12|26|49|50|80|88|89|99|108|120|395)-R[123]$`)
	startRangeRE = regexp.MustCompile(`^\d{2,3}-\d{1,3} ?(?:FT|FEET|FOOT|INCH|INCHES|MINS?|MINUTES|HRS?|MPH|VEHS|VEHICLES|CARS|PEOPLE|PPL|YDS?|YARDS?|MILES?|MI|LBS|COWS|IN OF|JCT|CLOSED|X)\b`)
)

// reopenedNote ends an entry that says the whole road is passable again, so that
// a model does not carry an older blockage past it.
const reopenedNote = " [the road is open again here: blockages logged above are over]"

var (
	reopenedRE = regexp.MustCompile(`(?i)\b(?:RDWA?Y|RADWY|ROADWAY) (?:IS |NOW |IS NOW )?(?:CLR|CLEAR|CLEARED|OPEN|REOPENED)\b|\b(?:ALL|BOTH) (?:LNS|LANES) (?:ARE |NOW |ARE NOW )?(?:CLR|CLEAR|OPEN)\b|\b(?:EB|NB) (?:AND|&) (?:WB|SB) (?:ARE |NOW )?OPEN\b`)
	// What makes it a plan, a question, or only part of the road.
	notReopenedRE = regexp.MustCompile(`(?i)\b(?:NOT|UNK|IF|WHEN|UNTIL|TILL?|ONCE|BEFORE|WAIT\w*|TRY\w*|ATTEMPT\w*|NEED\w*|WILL|ETA|ETO|SHOULDER|FROM|FRM|THRU|HOLDING|HELD|EXCEPT|BUT|BLKD|BLKG|BLKNG|BLOCKED|BLOCKING|CLOSED|1125)\b|\bNEG (?:RDWA?Y|ROADWAY|ALL|BOTH)\b|\b(?:CLR|CLEAR|OPEN) TO\b|\?`)
)

// reopened reports whether a log entry says, without conditions, that the whole
// road is passable. A miss costs little; a false one could hide a closure.
func reopened(entry string) bool {
	return reopenedRE.MatchString(entry) && !notReopenedRE.MatchString(entry)
}

// roadStatusFor corrects a road called closed when the last word of its CHP log,
// as sent, is that it reopened: "restricted" if a chain control remains, else
// "open".
func roadStatusFor(sent, status, chain string) string {
	log, _, _ := strings.Cut(sent, "\nInformation courtesy of CHP")
	if status != "closed" || !strings.HasSuffix(log, reopenedNote) {
		return status
	}
	if chain != "none" {
		return "restricted"
	}
	return "open"
}

// stillBlocked matches what may be blocked beside an open road.
var stillBlocked = regexp.MustCompile(`(?i)shoulder|ramp|turn|median|divider`)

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
		if !startRangeRE.MatchString(text) {
			text = chpStartUnitRE.ReplaceAllString(text, "(CHP officer)")
		}
		text = chpUnitRE.ReplaceAllStringFunc(text, func(unit string) string {
			if hwyLevelRE.MatchString(unit) {
				return unit
			}
			return "(CHP officer)"
		})
		if reopened(text) {
			text += reopenedNote
		}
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

var (
	// chainControlRE matches a chain control named, required or given a level.
	chainControlRE = regexp.MustCompile(`(?i)\bchains?[- ]*(?:controls?|ctrl|cntrl|requirements?|req|reqd|required|mandatory|in effect|are required|is required)\b|\bCHAINS-|\bR[- ]?[123]S?\b`)
	// chainDeviceRE matches chains that are only an object: a tool, a truck's own
	// device, or a set being fitted or missing.
	chainDeviceRE = regexp.MustCompile(`(?i)\bon[- ]?(?:demand|spot) chains?\b|\b(?:putting|put|installing) (?:on )?chains?\b|\b(?:neg|w/o|without) chains?\b|\bchain ?saws?\b|\bchained (?:vehs?|vehicles|cars|trucks)\b`)
	// chainOrderRE matches chains asked of drivers, however it is put.
	chainOrderRE = regexp.MustCompile(`(?i)\b(?:all|no) (?:vehs?|vehicles|cars|trucks)\b|\bmust\b|\brequir|\bturn(?:ing|ed)? (?:around|back)\b`)
	chainWordRE  = regexp.MustCompile(`(?i)\b(?:chain|chns?\b)`)
)

// chainStatusFor drops a chain control a CHP log says nothing of: no level, and
// no chains but those that are an object. Models take a truck's own chains for a
// control ("DRIVER PUTTING CHAINS ON", "ON SPOT CHAINS"). Any other wording is
// left to the model, since a hidden control is worse than a needless one. sent
// is the description as the model saw it, call signs replaced, so the unit
// "13-R2" is not a level.
func chainStatusFor(sent, status string) string {
	if status == "none" || !strings.HasPrefix(sent, "CHP Incident ") || chainControlRE.MatchString(sent) {
		return status
	}
	if chainWordRE.MatchString(sent) && chainOrderRE.MatchString(sent) {
		return status
	}
	if chainWordRE.MatchString(chainDeviceRE.ReplaceAllString(sent, " ")) {
		return status
	}
	return "none"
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
