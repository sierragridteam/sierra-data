package mcp

import (
	"fmt"
	"strings"
	"time"
)

// deliveryMaxReach is how many reach pairs one answer lists.
const deliveryMaxReach = 30

// reachBasis is said with every reach answer. The figures are the API's;
// this is how to read them.
func reachBasis(minChecks int) string {
	return fmt.Sprintf("Radio checks: a gateway radio sends a short test message on a channel a few times a day, through the mesh "+
		"like any channel message, and the Grid looks for that packet in what each OTHER gateway radio recorded. So this, unlike "+
		"share heard, is a share of what was sent. Read it narrowly: a check is ONE message on whatever path the mesh gave it at "+
		"ONE moment, and a missed check is that message not arriving, not a broken link; with a few checks a day a pair has few to "+
		"go on, and one more check can move the share a lot. A check is 'missed' only when the receiver was listening through it "+
		"and lost no record; otherwise it is 'unknown' (the gateway was in use or offline, its record is incomplete or has not "+
		"arrived yet), which is never 'not delivered'. share_delivered is heard / (heard + missed) and is null under %d checks "+
		"with a known outcome: unknown, not 0. Direction matters: A reaching B says nothing of B reaching A. Radios, not towns: "+
		"a pair's result does not describe the places the radios are in.", minChecks)
}

// reachRows turns the API's reach list into rows a model can read: names
// beside short ids, the share as text, why a share is missing.
func reachRows(body map[string]interface{}, now time.Time) (rows []interface{}, withShare int) {
	minChecks := int(num(body["minReachChecks"]))
	rows = []interface{}{}
	node := func(r map[string]interface{}, idField, nameField string) (string, string) {
		key := strings.TrimPrefix(argStr(r, idField), "meshcore:")
		name := argStr(r, nameField)
		if name == "" {
			name = "unnamed node " + shortID(key)
		}
		return name, shortID(key)
	}
	for _, v := range asArray(body["reach"]) {
		r, _ := v.(map[string]interface{})
		from, fromID := node(r, "sender", "senderName")
		to, toID := node(r, "receiver", "receiverName")
		heard, missed := int(num(r["heard"])), int(num(r["missed"]))
		row := map[string]interface{}{
			"from": from, "from_short_id": fromID, "to": to, "to_short_id": toID,
			"checks_sent": int(num(r["checks"])), "heard": heard, "missed": missed, "unknown": int(num(r["unknown"])),
		}
		if sh, ok := r["shareDelivered"].(float64); ok {
			withShare++
			row["share_delivered"] = round(sh, 3)
			row["share_delivered_text"] = fmt.Sprintf("%s (%d of %d checks with a known outcome)", shareText(sh), heard, heard+missed)
		} else {
			row["share_delivered"] = nil
			switch {
			case heard+missed == 0:
				row["share_unknown_because"] = "no check has a known outcome: the receiver was not listening when they were sent, or its record has not arrived"
			default:
				row["share_unknown_because"] = fmt.Sprintf("only %d of the checks have a known outcome (%d heard, %d missed), under the %d a share is given on",
					heard+missed, heard, missed, minChecks)
			}
		}
		if h, ok := r["medianHops"].(float64); ok {
			row["median_hops"] = round(h, 1)
		} else {
			row["median_hops"] = nil
		}
		if d, ok := r["medianDelayMs"].(float64); ok {
			row["median_delay_seconds"] = round(d/1000, 0)
		} else {
			row["median_delay_seconds"] = nil
		}
		if at := parseTime(r["lastSentAt"]); !at.IsZero() {
			row["last_check_sent"] = stamp(at)
			row["last_check_ago"] = ageText(now.Sub(at))
		}
		sIn, _ := r["senderInScope"].(bool)
		rIn, _ := r["receiverInScope"].(bool)
		switch {
		case sIn && !rIn:
			row["in_scope"] = "sender only"
		case rIn && !sIn:
			row["in_scope"] = "receiver only"
		}
		rows = append(rows, row)
	}
	return rows, withShare
}

// reachAnswer is the one-line reading of the rows.
func reachAnswer(pairs, withShare int) string {
	const caveat = "Each is a handful of single messages between two radios, not a measure of the link or of the places."
	switch {
	case pairs == 0:
		return "UNKNOWN: no radio check was sent in the window by a listed gateway radio in scope. Checks may be switched off " +
			"(they are until hosts agree to their radios transmitting). This says nothing about whether messages get through."
	case withShare == 0:
		return fmt.Sprintf("UNKNOWN: %d pairs of radios have checks in the window but none has enough with a known outcome for a share. %s", pairs, caveat)
	}
	return fmt.Sprintf("%d of %d pairs of radios have a share delivered. %s", withShare, pairs, caveat)
}
