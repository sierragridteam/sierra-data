package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// grid_mesh_delivery: how well SIERRA's gateway radios hear the mesh. A
// view of GET /api/v1/mesh/delivery (one WINDOW bucket), with the reading a
// model would otherwise get wrong said in the data: unknown is not zero, a
// share is measured against the other receivers only, a place has a range
// and no single number, and against one or two receivers a share says
// little.

const (
	deliveryMaxHours     = 744
	deliveryMaxReceivers = 20
	deliveryMaxPlaces    = 12
	// deliveryStaleAfter is how far behind the record may be before the
	// result marks it stale. It is this tool's presentation, not the
	// API's: the API gives the two times (stream.lastReceivedAt,
	// stream.rolledUpThrough) and draws no line. The relay posts every few
	// seconds and the figures are computed about hourly, so two hours is
	// one missed run with room.
	deliveryStaleAfter = 2 * time.Hour
	// deliveryMaxWider is how many containing places are tried when the
	// place asked for has no gateway radio in scope.
	deliveryMaxWider = 3
	// deliveryThin is the number of other receivers at or under which a
	// share is called a thin comparison.
	deliveryThin = 2
)

func (s *Server) deliveryTool() tool {
	return tool{
		Name: "grid_mesh_delivery",
		Description: "How well SIERRA's gateway radios hear the mesh over a window (default the last 24 h). For each receiving radio, the " +
			"SHARE HEARD: of the distinct flooded packets that some OTHER receiver heard while this radio was listening, the part it " +
			"heard too. These are packets, mostly adverts and routine traffic, not chat messages. The share is relative to the other " +
			"receivers, not to what was sent (a packet none of them heard is in no count), and compared_with_receivers says how many " +
			"that was: against one or two it says little. UNKNOWN is never 0: a radio that was not listening, or listened alone, has a " +
			"null share with the reason; 0 is only said of a radio that listened and heard none of what the others did. A low share with " +
			"few others can mean they hear traffic this radio is not placed to hear, not a fault. A place has no " +
			"single share: it gets the best and the worst of its radios. A town takes the radios within 10 km; when a place has no " +
			"gateway radio a wider place that includes its centre is read instead, and location_widened, answer and scope say so. Also the network's " +
			"distinct packet counts (flooded, channel text, direct text; direct is a count only). view=reach gives radio checks " +
			"instead: for pairs of gateway radios, how many of the few test messages one sent a day the other received (heard, missed, " +
			"unknown); a missed check is one message on one path at one moment, never a broken link, and the list is empty while " +
			"checks are off. network_heard.flood_packets_by_where_they_came_in splits the flooded packets by where they entered what " +
			"the receivers hear: heard first-hand by a gateway radio, first repeated by a node SIERRA monitors, first repeated by " +
			"another known node, or unknown (often the largest). That is an inference from each packet's path that can be wrong " +
			"either way; it never says who sent a packet, and it is not a share of local traffic. SIERRA's own radio checks are " +
			"left out of the network counts; adverts and SIERRA's monitoring requests are in them. " +
			"Nothing says whether a message sent from one PLACE reaches another. Use grid_mesh_status for " +
			"which nodes were heard from and grid_mesh_path for an observed route.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"location":{"type":"string","description":"optional place slug/id or name: an area, county or corridor takes the radios attached to it, a town the radios within 10 km of it. Omit for every receiver"},"hours":{"type":"integer","description":"window ending now. Default 24, max 744 (31 days)"},"view":{"type":"string","enum":["heard","reach"],"description":"heard (default): the share each radio heard. reach: radio checks between pairs of gateway radios, what one received of the test messages another sent"}}}`),
		Handler:     s.handleMeshDelivery,
	}
}

func (s *Server) handleMeshDelivery(ctx context.Context, args map[string]interface{}) (map[string]interface{}, error) {
	view := strings.ToLower(strings.TrimSpace(argStr(args, "view")))
	if view != "" && view != "heard" && view != "reach" {
		return nil, fmt.Errorf("view %q: want heard or reach", view)
	}
	hours := argInt(args, "hours")
	if hours <= 0 {
		hours = 24
	}
	if hours > deliveryMaxHours {
		hours = deliveryMaxHours
	}
	now := s.now()
	q := url.Values{"bucket": {"WINDOW"}, "from": {stamp(now.Add(-time.Duration(hours) * time.Hour))}, "to": {stamp(now)}}
	loc := strings.TrimSpace(argStr(args, "location"))
	if loc != "" {
		slug, _, err := s.resolvePlace(ctx, loc)
		if err != nil {
			return nil, err
		}
		if slug == "" {
			return unresolved(loc), nil
		}
		q.Set("place", slug)
	}
	body, err := s.callAPIJSON(ctx, "/api/v1/mesh/delivery?"+q.Encode())
	if err != nil {
		return nil, fmt.Errorf("mesh delivery unavailable: %w", err)
	}
	// No gateway radio in the place asked for: the places that contain it
	// may have some. Which one was read is said in the answer. The reach
	// view lists pairs with either end in scope, so there a place is empty
	// only when it has no pair either: a place whose one radio sends checks
	// and does not listen is answered as asked, not widened away.
	nothing := func(b map[string]interface{}) bool {
		return len(asArray(b["receivers"])) == 0 && (view != "reach" || len(asArray(b["reach"])) == 0)
	}
	var widened, readName, readSlug string
	q0 := q.Get("place")
	if asked := q0; asked != "" && nothing(body) {
		for _, p := range s.containingPlaces(ctx, asked) {
			q.Set("place", argStr(p, "slug"))
			wider, err := s.callAPIJSON(ctx, "/api/v1/mesh/delivery?"+q.Encode())
			if err != nil || nothing(wider) {
				continue
			}
			body = wider
			name := argStr(p, "name")
			if name == "" {
				name = argStr(p, "slug")
			}
			readName, readSlug = name, argStr(p, "slug")
			widened = fmt.Sprintf("No gateway radio is in scope for %q, so this is %s (%s), a wider place that includes its centre. The figures describe the wider place, not %q itself.",
				asked, name, readSlug, asked)
			break
		}
	}
	minListen := int(num(body["minListeningSeconds"]))
	minCompared := int(num(body["minComparedPackets"]))
	// The window is the API's: whole hours, ending where its record does.
	from, to := parseTime(body["from"]), parseTime(body["to"])
	covered := 0
	if to.After(from) {
		covered = int(to.Sub(from) / time.Hour)
	}
	out := map[string]interface{}{
		"resolved": true, "as_of": stamp(now),
		"window": map[string]interface{}{"from": stamp(from), "to": stamp(to), "hours_covered": covered, "hours_asked": hours,
			"note": "Whole hours only; the hour in progress and hours the record has not been computed for are left out."},
		"basis": fmt.Sprintf("Share heard is relative to the other receivers: of the distinct flooded packets that another of SIERRA's "+
			"receivers heard while this radio was listening, the part it heard too, over the hours it listened at least %d minutes. "+
			"It is a share of what OTHER receivers heard, so a low share with few others (compared_with_receivers) can mean they "+
			"hear traffic this radio is not placed to hear, not a fault. "+
			"These are packets (mostly adverts), not chat messages, and it is not a share of what was sent. null means unknown "+
			"(not listening, or the others heard fewer than %d packets meanwhile), never 0 and never 100%%. "+
			"This is one figure for the whole window; the API's hourly series (bucket=HOUR) applies the same minimum to each hour, "+
			"so on a quiet mesh it can be all null while the window has a share (sum sharedPackets and otherPackets to combine buckets).",
			minListen/60, minCompared),
		"not_published": "Whether a message sent from one place reaches another (view=reach gives radio checks between pairs of gateway radios, " +
			"which is less than that), and who sent any packet: network_heard.flood_packets_by_where_they_came_in says where a flooded " +
			"packet was first repeated or heard, which is an inference and not its sender.",
	}
	if widened != "" {
		out["location_widened"] = widened
	}
	scope, _ := body["scope"].(map[string]interface{})
	switch argStr(scope, "kind") {
	case "RADIUS":
		out["scope"] = fmt.Sprintf("gateway radios that share a position within %g km of the place", num(scope["radiusKm"]))
	case "ATTACHED":
		out["scope"] = "gateway radios whose shared position is inside the place"
	default:
		out["scope"] = "every listed gateway radio"
	}
	if widened != "" {
		// The place read, in the scope itself: a quoted scope must not pass
		// the wider place's radios off as the asked place's.
		out["scope"] = fmt.Sprintf("%s of %s (%s), read in place of %q", strings.Replace(out["scope"].(string), "the place", "the place read", 1), readName, readSlug, q0)
	}
	if t, _ := body["truncated"].(bool); t {
		out["truncated"] = fmt.Sprintf("The window held more than one answer carries: this one stops at %s. Ask for fewer hours.", stamp(to))
	}

	// How current the record is: a quiet mesh and a stale record look alike
	// without it.
	stream, _ := body["stream"].(map[string]interface{})
	record := map[string]interface{}{"last_received_at": nil, "computed_through": nil, "stale": false,
		"stale_rule": fmt.Sprintf("this tool calls the record stale when either time is more than %s behind", ageText(deliveryStaleAfter))}
	last := parseTime(stream["lastReceivedAt"])
	through := parseTime(stream["rolledUpThrough"])
	if !last.IsZero() {
		record["last_received_at"] = stamp(last)
		record["last_received_ago"] = ageText(now.Sub(last))
	}
	if !through.IsZero() {
		record["computed_through"] = stamp(through)
	}
	switch {
	case last.IsZero():
		record["stale"] = true
		record["note"] = "The Grid holds no recent record from any gateway radio: reporting may be switched off, or nothing has reported for days. " +
			"Nothing below describes the mesh as it is now."
	case now.Sub(last) > deliveryStaleAfter:
		record["stale"] = true
		record["note"] = "No gateway radio has reported for " + ageText(now.Sub(last)) + ": the recent hours are missing, which is unknown, not quiet."
	case through.IsZero() || now.Sub(through) > deliveryStaleAfter:
		record["stale"] = true
		record["note"] = "Radios are reporting but the hourly figures have not been computed for the recent hours: they are missing here, which is unknown, not quiet."
	default:
		record["note"] = "The hourly figures are computed about once an hour, for whole hours."
	}
	out["record"] = record

	rows := []interface{}{}
	withShare, onRecord := 0, 0
	thinnest := -1
	for _, v := range asArray(body["receivers"]) {
		r, _ := v.(map[string]interface{})
		key := strings.TrimPrefix(argStr(r, "id"), "meshcore:")
		name := argStr(r, "name")
		if name == "" {
			name = "unnamed node " + shortID(key)
		}
		row := map[string]interface{}{"name": name, "short_id": shortID(key)}
		b := firstBucket(r)
		if b == nil {
			row["hours_on_record"] = 0
			row["share_heard"] = nil
			row["share_unknown_because"] = "it has no listening on record in the window" + lastOnRecord(r, now)
			rows = append(rows, row)
			continue
		}
		onRecord++
		row["hours_on_record"] = int(num(b["hours"]))
		row["hours_counted"] = int(num(b["hoursCounted"]))
		row["hours_compared"] = int(num(b["hoursCompared"]))
		row["heard"] = map[string]interface{}{"packets": int(num(b["packets"])), "distinct_packets": int(num(b["distinctPackets"])),
			"flood_packets": int(num(b["floodPackets"])), "not_recorded": int(num(b["lost"]))}
		if sh, ok := b["shareHeard"].(float64); ok {
			others := int(num(b["otherReceivers"]))
			row["share_heard"] = round(sh, 3)
			row["share_heard_text"] = shareText(sh)
			row["of_other_receivers_packets"] = int(num(b["otherPackets"]))
			row["compared_with_receivers"] = others
			withShare++
			if thinnest < 0 || others < thinnest {
				thinnest = others
			}
		} else {
			row["share_heard"] = nil
			row["share_unknown_because"] = shareUnknown(b, minListen, minCompared)
		}
		rows = append(rows, row)
	}
	out["receivers_listed"] = len(rows)
	if len(rows) > deliveryMaxReceivers {
		out["more"] = fmt.Sprintf("%d more receivers not shown", len(rows)-deliveryMaxReceivers)
		rows = rows[:deliveryMaxReceivers]
	}
	out["receivers"] = rows

	places := []interface{}{}
	for _, v := range asArray(body["places"]) {
		p, _ := v.(map[string]interface{})
		row := map[string]interface{}{"place": argStr(p, "placeName"), "slug": argStr(p, "place")}
		b := firstBucket(p)
		best, ok := b["shareHeardBest"].(float64)
		worst, _ := b["shareHeardWorst"].(float64)
		switch {
		case b == nil:
			row["receivers_with_a_share"] = 0
			row["share_heard_best"], row["share_heard_worst"] = nil, nil
			row["share_unknown_because"] = "no gateway radio of this place listened in the window"
		case !ok:
			row["receivers_with_a_share"] = 0
			row["hours_counted"] = int(num(b["hoursCounted"]))
			row["share_heard_best"], row["share_heard_worst"] = nil, nil
			row["share_unknown_because"] = "no radio here could be compared with another: none listened long enough while other receivers heard enough"
		default:
			row["receivers_with_a_share"] = int(num(b["receivers"]))
			row["hours_counted"] = int(num(b["hoursCounted"]))
			row["share_heard_best"], row["share_heard_best_text"] = round(best, 3), shareText(best)
			row["share_heard_worst"], row["share_heard_worst_text"] = round(worst, 3), shareText(worst)
			row["compared_with_receivers"] = int(num(b["otherReceivers"]))
			row["hours_compared"] = int(num(b["hoursCompared"]))
			row["fewest_packets_compared"] = int(num(b["packetsCompared"]))
		}
		places = append(places, row)
	}
	if len(places) > deliveryMaxPlaces {
		out["more_places"] = fmt.Sprintf("%d more places not shown: ask for one by location", len(places)-deliveryMaxPlaces)
		places = places[:deliveryMaxPlaces]
	}
	out["places"] = places

	if act := asArray(body["activity"]); len(act) > 0 {
		a, _ := act[0].(map[string]interface{})
		out["network_heard"] = map[string]interface{}{
			"hours_with_a_listener": int(num(a["hours"])), "of_hours": covered,
			"receivers": int(num(a["receivers"])), "receiver_hours": int(num(a["receiverHours"])),
			"flood_packets": int(num(a["floodPackets"])), "channel_text_packets": int(num(a["channelPackets"])),
			"direct_text_packets":                 int(num(a["directPackets"])),
			"flood_packets_by_where_they_came_in": deliveryOrigin(a["origin"]),
			"note": "Distinct packets all receivers heard together, network-wide whatever the location, counted per hour and summed; " +
				"receivers not listed above are in these counts. Direct text is a count only, and most crosses too few radios to be heard at all. " +
				"SIERRA's radio checks (its own test messages) are left out; adverts and the requests SIERRA's monitors send are counted.",
		}
	} else {
		out["network_heard"] = nil
	}

	switch {
	case len(rows) == 0 && loc != "":
		out["answer"] = "UNKNOWN: no gateway radio of this place has ever reported listening. This says nothing about how well the mesh works there."
	case len(rows) == 0:
		out["answer"] = "UNKNOWN: no gateway radio has a listening record. That is a missing record, not a silent mesh."
	case onRecord == 0:
		out["answer"] = fmt.Sprintf("UNKNOWN: %d gateway radios are known here but none has listening on record in the window. That is a missing record, not a silent mesh.", len(rows))
	case withShare == 0:
		out["answer"] = fmt.Sprintf("UNKNOWN: %d gateway radios listened in the window but none could be compared with another receiver.", onRecord)
	default:
		out["answer"] = fmt.Sprintf("%d of %d gateway radios that listened in the window have a share heard. Read each as relative to the other "+
			"receivers; %s", withShare, onRecord, sampleCaveat(thinnest))
	}
	reach, reachShares, reachUnverified := reachRows(body, now)
	if view == "reach" {
		// The reach view: the pairs, and none of the share-heard figures a
		// reader could take for them.
		for _, k := range []string{"receivers", "places", "network_heard", "more", "more_places"} {
			delete(out, k)
		}
		out["view"] = "reach"
		out["basis"] = reachBasis(int(num(body["minReachChecks"])))
		if len(reach) > deliveryMaxReach {
			out["more"] = fmt.Sprintf("%d more pairs not shown: ask for one location", len(reach)-deliveryMaxReach)
			reach = reach[:deliveryMaxReach]
		}
		out["reach"] = reach
		if q0 != "" {
			out["scope"] = fmt.Sprintf("pairs with at least one radio among: %s. in_scope marks a pair with only one end there.", out["scope"])
		}
		out["answer"] = reachAnswer(len(asArray(body["reach"])), reachShares, reachUnverified)
	} else {
		out["radio_checks"] = fmt.Sprintf("%d pairs of gateway radios have radio checks in the window (test messages one sent, and whether the other "+
			"received them); ask with view=reach. 0 can mean checks are switched off.", len(reach))
	}
	if widened != "" {
		out["answer"] = fmt.Sprintf("For %s (%s), NOT for %q, which has no gateway radio of its own in scope: %s", readName, readSlug, q0, out["answer"])
	}
	return out, nil
}

func firstBucket(m map[string]interface{}) map[string]interface{} {
	if bs := asArray(m["buckets"]); len(bs) > 0 {
		b, _ := bs[0].(map[string]interface{})
		return b
	}
	return nil
}

func num(v interface{}) float64 {
	f, _ := v.(float64)
	return f
}

// shareText is a share as a percentage a reader cannot take for an exact 0
// or 100: 0.004 is "under 1%", not "0%".
func shareText(sh float64) string {
	switch {
	case sh <= 0:
		return "0%"
	case sh < 0.01:
		return "under 1%"
	case sh >= 1:
		return "100%"
	case sh > 0.99:
		return "over 99%"
	}
	return fmt.Sprintf("%d%%", int(round(sh*100, 0)))
}

// lastOnRecord says when a receiver with nothing in the window last had an
// hour on record.
func lastOnRecord(r map[string]interface{}, now time.Time) string {
	at := parseTime(r["lastHeardHour"])
	if at.IsZero() {
		return ""
	}
	return fmt.Sprintf(" (last on record in the hour from %s, %s ago)", stamp(at), ageText(now.Sub(at)))
}

// shareUnknown says why a receiver on record has no share.
func shareUnknown(b map[string]interface{}, minListen, minCompared int) string {
	switch {
	case num(b["hoursCounted"]) == 0:
		return fmt.Sprintf("it listened less than %d minutes in every hour on record", minListen/60)
	case num(b["otherReceivers"]) == 0:
		return "no other receiver was listening while it was: there is nothing to compare it with"
	case num(b["otherPackets"]) == 0:
		return "no other receiver heard a flooded packet while it was listening"
	}
	return fmt.Sprintf("the other receivers heard only %d packets while it was listening, under the %d a share is given on",
		int(num(b["otherPackets"])), minCompared)
}

// containingPlaces lists up to deliveryMaxWider areas, counties and corridors
// that include the given place's centre (they may only overlap the place), in
// the order /places:resolve gives them, without the place itself. A failed
// lookup is no places: the caller keeps the answer it has.
func (s *Server) containingPlaces(ctx context.Context, slug string) []map[string]interface{} {
	place, code, err := s.callAPI(ctx, "/api/v1/places/"+url.PathEscape(slug))
	if err != nil || code != 200 {
		return nil
	}
	geom, _ := place["geometry"].(map[string]interface{})
	c, ok := geom["centroid"].(map[string]interface{})
	if !ok {
		return nil
	}
	lat, lng := fmt.Sprintf("%g", num(c["lat"])), fmt.Sprintf("%g", num(c["lng"]))
	body, code, err := s.callAPI(ctx, "/api/v1/places:resolve?"+url.Values{"lat": {lat}, "lng": {lng}}.Encode())
	if err != nil || code != 200 {
		return nil
	}
	var out []map[string]interface{}
	for _, v := range asArray(body["places"]) {
		p, _ := v.(map[string]interface{})
		// Only places a radio attaches to by position: a town, a site or
		// an evacuation zone would use up a try and answer nothing new.
		switch argStr(p, "kind") {
		case "AREA", "COUNTY", "CORRIDOR":
		default:
			continue
		}
		if sl := argStr(p, "slug"); sl != "" && sl != slug && len(out) < deliveryMaxWider {
			out = append(out, p)
		}
	}
	return out
}

// sampleCaveat words the comparison's size from the fewest other receivers
// any listed share was measured against (the API's otherReceivers).
func sampleCaveat(others int) string {
	if others <= deliveryThin {
		return fmt.Sprintf("at least one was compared with only %d other receiver(s), which is thin: a high share can mean the other heard little.", others)
	}
	return fmt.Sprintf("each was compared with at least %d other receivers, still a small sample of the mesh.", others)
}

// deliveryOrigin words the API's origin split of a bucket's flood packets.
// The counts are the API's; the tool adds what they may be read as. When
// the API has no classes for the bucket (null) it says so, never zeros.
func deliveryOrigin(v interface{}) interface{} {
	const basis = "An inference from each flooded packet's path that can be wrong either way, never who wrote it: nothing names a packet's author, " +
		"and a direct text's two ends are not on record. " +
		"Heard first-hand: a gateway radio received it with no hops, so it started within radio range of one. " +
		"First repeated by a node SIERRA monitors: the first repeater on its path is one an operator monitor has read in the last 7 days " +
		"or that SIERRA lists as its own. That includes a host's own repeater shared with SIERRA and leaves out a SIERRA repeater nobody monitors, " +
		"so it is not exactly SIERRA's repeaters. By another node: the first repeater is a known node SIERRA does not monitor. " +
		"A repeater can also be misnamed: one the Grid has never catalogued that shares 2 bytes with one it has is counted as that one. " +
		"Unknown is not a kind of traffic: the first repeater could not be named (a 1-byte path hash, a node the Grid does not know, " +
		"two receivers disagreeing), and those packets belong to the other three in unknown proportion. " +
		"Do not turn these counts into a share of local traffic. " +
		"Other includes adverts and the requests SIERRA's own monitors send, so it does not measure people using the mesh. " +
		"The classes, over the three kinds, and not_classed add up to flood_packets."
	o, ok := v.(map[string]interface{})
	if !ok {
		return map[string]interface{}{
			"known": false,
			"note": "UNKNOWN: the flooded packets of this window have not been classed by where they came in (the classes are computed after the counts). " +
				"That is a missing figure, not zero of anything.",
		}
	}
	kind := func(k string) map[string]interface{} {
		c, _ := o[k].(map[string]interface{})
		return map[string]interface{}{
			"heard_first_hand_by_a_receiver":           int(num(c["firstHand"])),
			"first_repeated_by_a_node_sierra_monitors": int(num(c["viaSierra"])),
			"first_repeated_by_another_node":           int(num(c["viaOther"])),
			"first_repeater_unknown":                   int(num(c["unknown"])),
		}
	}
	return map[string]interface{}{
		"known":               true,
		"channel_text":        kind("channel"),
		"direct_text_flooded": kind("direct"),
		"other":               kind("other"),
		"not_classed":         int(num(o["notClassed"])),
		"note":                basis,
	}
}
