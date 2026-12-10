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
		"with a known outcome: unknown, not 0. It is also null, with sender_evidence 'never', for a sender none of whose checks any "+
		"radio has ever recorded (its own included), from its first check on: that reads the same whether nobody hears it or its "+
		"checks are not the packets being looked for, so it is not reported as 0%%. sender_evidence 'stale' means its checks were "+
		"recorded before but none sent in the 30 days up to the window's end: the share is given and the misses count (a radio "+
		"that stopped being heard looks like this), with the caution that a firmware change since would look the same. Direction matters: A reaching B says nothing of B reaching A. Radios, not towns: "+
		"a pair's result does not describe the places the radios are in.", minChecks)
}

// reachRows turns the API's reach list into rows a model can read: names
// beside short ids, the share as text, why a share is missing.
func reachRows(body map[string]interface{}, now time.Time) (rows []interface{}, withShare, unverified int) {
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
		evidence := map[string]string{"EVIDENCE_NEVER": "never", "EVIDENCE_STALE": "stale", "EVIDENCE_CURRENT": "current"}[argStr(r, "senderEvidence")]
		if evidence != "" {
			row["sender_evidence"] = evidence
		}
		if evidence == "stale" {
			row["sender_evidence_note"] = "this sender's checks were recorded by some radio before, but none sent in the 30 days up to the " +
				"window's end. Its misses are counted: that is what a radio that stopped being heard looks like. A firmware change " +
				"since (its checks no longer being the packets looked for) would look the same and cannot be ruled out."
		}
		if evidence == "never" {
			unverified++
			row["share_delivered"] = nil
			row["share_unknown_because"] = "no radio has ever recorded any of this sender's checks, its own radio included. " +
				"Either nobody can hear it, or its checks are not the packets being looked for (the hash is worked out, and a " +
				"firmware that builds the packet differently reads exactly like this). The two cannot be told apart, so the " +
				"misses are NOT evidence that its messages do not arrive."
		} else if sh, ok := r["shareDelivered"].(float64); ok {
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
	return rows, withShare, unverified
}

// reachAnswer is the one-line reading of the rows.
func reachAnswer(pairs, withShare, unverified int) string {
	const caveat = "Each is a handful of single messages between two radios, not a measure of the link or of the places."
	note := ""
	if unverified > 0 {
		note = fmt.Sprintf(" %d pairs have a sender none of whose checks any radio has ever recorded (sender_evidence 'never'): "+
			"unknown, not undelivered.", unverified)
	}
	switch {
	case pairs == 0:
		return "UNKNOWN: no radio check was sent in the window by a listed gateway radio in scope. Checks may be switched off " +
			"(they are until hosts agree to their radios transmitting). This says nothing about whether messages get through."
	case withShare == 0:
		return fmt.Sprintf("UNKNOWN: %d pairs of radios have checks in the window but none has enough with a known outcome for a share. %s%s", pairs, caveat, note)
	}
	return fmt.Sprintf("%d of %d pairs of radios have a share delivered. %s%s", withShare, pairs, caveat, note)
}
