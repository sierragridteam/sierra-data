package mcp

import (
	"context"
	"fmt"
	"net/url"
	"time"
)

// grid_mesh_packets with view "heard_from": per gateway radio, who it
// received broadcast packets from directly. A view of
// GET /api/v1/mesh/heard-from: every figure is the API's, and what is
// added is the reading. The misreadings it is written against: a row is
// what a radio received, not a link that works both ways; a node that is
// not listed was not heard as a last hop, which is not "cannot be heard";
// the "from the sender" row is many unknown senders, not one node; and a
// prefix the API did not name is nobody.

const heardFromRows = 15

const heardFromBasis = "Each row is a key prefix this gateway radio RECEIVED broadcast packets by: the last repeater on the path " +
	"of each recorded copy, or for copies that came through no repeater the packet's own sender (one row for all such senders: who " +
	"they are is not known). A row is a prefix, not a node: packets carry 1 to 3 bytes of a repeater's key, so one repeater can " +
	"be several rows and a 1-byte row can be several repeaters; do not count rows as nodes. packets counts the packets whose FIRST copy at the radio came that way, so a radio's rows add up to " +
	"its packets; copies counts every copy, repeats included. It shows a radio link that worked, in that direction, at the median " +
	"signal given. It does not show the other direction, and a node that is not listed was not heard as a last hop in the window: " +
	"its packets may have arrived through another repeater first, or the radio may not have been listening " +
	"(grid_mesh_delivery says when it was). A repeater is named only when its key prefix is 2 bytes or more and exactly one known " +
	"node carries it, and that name is an inference. Broadcast packets only (adverts, channel messages), as in the packets list."

func (s *Server) meshHeardFrom(ctx context.Context, args map[string]interface{}, now time.Time) (map[string]interface{}, error) {
	hours := argInt(args, "hours")
	if hours <= 0 {
		hours = 24
	}
	if hours > packetsMaxHours {
		hours = packetsMaxHours
	}
	q := url.Values{"from": {stamp(now.Add(-time.Duration(hours) * time.Hour))}, "to": {stamp(now)}}
	if loc := argStr(args, "location"); loc != "" {
		slug, _, err := s.resolvePlace(ctx, loc)
		if err != nil {
			return nil, err
		}
		if slug == "" {
			return unresolved(loc), nil
		}
		q.Set("place", slug)
	}
	body, err := s.callAPIJSON(ctx, "/api/v1/mesh/heard-from?"+q.Encode())
	if err != nil {
		return nil, fmt.Errorf("mesh heard-from unavailable: %w", err)
	}
	radios := []interface{}{}
	for _, v := range asArray(body["radios"]) {
		r, ok := v.(map[string]interface{})
		if !ok {
			continue
		}
		node, _ := r["radio"].(map[string]interface{})
		rows := []interface{}{}
		all := asArray(r["heardFrom"])
		for i, hv := range all {
			h, ok := hv.(map[string]interface{})
			if !ok || i >= heardFromRows {
				continue
			}
			row := map[string]interface{}{"packets_first_heard_this_way": int(num(h["packets"])), "copies": int(num(h["copies"])),
				"median_snr_db": h["snrMedian"], "median_rssi_dbm": h["rssiMedian"], "last_heard_at": argStr(h, "lastHeardAt")}
			if sender, _ := h["fromSender"].(bool); sender {
				row["from"] = "the packets' own senders, heard with no repeater in between (not one node: the senders are not known)"
			} else {
				row["from"] = packetHopWords(h)
			}
			rows = append(rows, row)
		}
		radio := map[string]interface{}{"gateway_radio": packetNodeName(node), "id": argStr(node, "id"),
			"packets": int(num(r["packets"])), "copies": int(num(r["copies"])), "rows_in_all": int(num(r["rows"])), "heard_from": rows}
		if t, _ := r["truncated"].(bool); t || len(all) > len(rows) {
			radio["more"] = fmt.Sprintf("%d rows in all; the %d with most packets are shown. The totals count all of them.",
				int(num(r["rows"])), len(rows))
		}
		radios = append(radios, radio)
	}
	window := map[string]interface{}{"from": argStr(body, "from"), "to": argStr(body, "to"), "hours_asked": hours, "kept_since": body["keptSince"],
		"note": "Whole hours: the hour in progress is not included, and from and to say what the figures cover."}
	if short, _ := body["windowShortened"].(bool); short {
		window["shortened"] = "The radios recorded more in the hours asked for than one request reads: the answer covers from the 'from' given " +
			"here, later than asked. Ask for a place or fewer hours."
	}
	out := map[string]interface{}{"resolved": true, "as_of": stamp(now), "view": "heard_from", "window": window, "radios": radios,
		"count": len(radios), "basis": heardFromBasis, "not_published": packetsNotPublished}
	scope, _ := body["scope"].(map[string]interface{})
	switch argStr(scope, "kind") {
	case "RADIUS":
		out["scope"] = fmt.Sprintf("gateway radios that share a position within %g km of the place", num(scope["radiusKm"]))
	case "ATTACHED":
		out["scope"] = "gateway radios whose shared position is inside the place"
	default:
		out["scope"] = "every listed gateway radio"
	}
	if len(radios) == 0 {
		out["note"] = "UNKNOWN: no gateway radio in scope recorded a broadcast packet in this window. That is what a place with no " +
			"gateway radio, radios that were not reporting and a quiet mesh all look like here; it does not say any radio hears nobody. " +
			"grid_mesh_delivery says which radios were listening."
	}
	return out, nil
}
