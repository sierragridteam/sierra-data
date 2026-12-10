package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// grid_mesh_delivery: how much of the mesh's traffic SIERRA's gateway radios
// heard. A view of GET /api/v1/mesh/delivery (one `window` bucket), with the
// reading a model would otherwise get wrong said in the data: unknown is not
// zero, the share is relative to what the receivers heard together, and with
// few receivers that is a small sample.

const (
	deliveryMaxHours     = 744
	deliveryMaxReceivers = 20
	deliveryMaxPlaces    = 12
	// deliveryStaleAfter is how old the newest stored stretch may be before
	// the result says the record may be behind: the relay posts every few
	// seconds and the figures are recomputed about hourly.
	deliveryStaleAfter = 2 * time.Hour
)

func (s *Server) deliveryTool() tool {
	return tool{
		Name: "grid_mesh_delivery",
		Description: "How well SIERRA's gateway radios hear the mesh: for each receiving radio and each place, the SHARE HEARD " +
			"over a window (default the last 24 h), plus how many distinct messages the network of receivers heard (flooded, channel, " +
			"direct). The share is relative: of the flooded messages that ANY of SIERRA's receivers heard, the part this radio or place " +
			"heard. It is not a share of what was sent (a message none of them heard is in no count), and with only a few receivers it " +
			"is a small sample. A radio that was not listening is UNKNOWN, never 0: its share is null with the reason, and 0% is only " +
			"said of a radio that listened and heard none of what the others did. Records hold which packet, its path and signal, " +
			"never message content; direct messages are counted only. Whether a message sent from one place reaches another, and " +
			"whether traffic started in the area or passed through, are not published yet. Use grid_mesh_status for which nodes were " +
			"heard from and grid_mesh_path for an observed route.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"location":{"type":"string","description":"optional place slug/id or name (an area, county or corridor; a town is a point and no radio attaches to it). Omit for every receiver"},"hours":{"type":"integer","description":"window ending now. Default 24, max 744 (31 days)"}}}`),
		Handler:     s.handleMeshDelivery,
	}
}

func (s *Server) handleMeshDelivery(ctx context.Context, args map[string]interface{}) (map[string]interface{}, error) {
	hours := argInt(args, "hours")
	if hours <= 0 {
		hours = 24
	}
	if hours > deliveryMaxHours {
		hours = deliveryMaxHours
	}
	now := s.now()
	from := now.Add(-time.Duration(hours) * time.Hour)
	q := url.Values{"bucket": {"window"}, "from": {stamp(from)}, "to": {stamp(now)}}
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
	minListen, _ := body["minListeningSeconds"].(float64)
	out := map[string]interface{}{
		"resolved": true, "as_of": stamp(now),
		"window": map[string]interface{}{"from": stamp(parseTime(body["from"])), "to": stamp(now), "hours": hours},
		"basis": fmt.Sprintf("Share heard is relative: of the distinct flooded messages that any of SIERRA's receivers heard in an hour, "+
			"the part this radio (or, for a place, its best-hearing radio that hour) heard, over the hours it listened at least %d minutes. "+
			"It is not a share of what was sent. null means unknown (not listening, or not long enough), never 0.", int(minListen)/60),
		"not_published_yet": "Whether a message sent from one place reaches another, and whether traffic started in the area or passed through.",
	}

	// How current the record is: a quiet mesh and a stale record look alike
	// without it.
	stream, _ := body["stream"].(map[string]interface{})
	record := map[string]interface{}{"last_received_at": nil, "last_rollup_at": nil}
	last := parseTime(stream["lastReceivedAt"])
	if !last.IsZero() {
		record["last_received_at"] = stamp(last)
		record["last_received_ago"] = ageText(now.Sub(last))
	}
	if at := parseTime(stream["lastRollupAt"]); !at.IsZero() {
		record["last_rollup_at"] = stamp(at)
		record["last_rollup_ago"] = ageText(now.Sub(at))
	}
	switch {
	case last.IsZero():
		record["note"] = "The Grid holds no recent record from any gateway radio: reporting may be switched off, or nothing has reported for days. " +
			"Nothing below describes the mesh as it is now."
	case now.Sub(last) > deliveryStaleAfter:
		record["note"] = "No gateway radio has reported for " + ageText(now.Sub(last)) + ": the recent hours are missing, which is unknown, not quiet."
	default:
		record["note"] = "The hourly figures are recomputed about once an hour, so the last hour or so can be missing."
	}
	out["record"] = record

	receivers := asArray(body["receivers"])
	rows := []interface{}{}
	withShare := 0
	for _, v := range receivers {
		r, _ := v.(map[string]interface{})
		b := firstBucket(r)
		if b == nil {
			continue
		}
		key := strings.TrimPrefix(argStr(r, "id"), "meshcore:")
		name := argStr(r, "name")
		if name == "" {
			name = "uncatalogued node " + shortID(key)
		}
		row := map[string]interface{}{
			"name": name, "short_id": shortID(key),
			"listened_hours":  round(num(b["listeningSeconds"])/3600, 1),
			"hours_on_record": int(num(b["hours"])), "hours_counted": int(num(b["hoursCounted"])),
			"heard": map[string]interface{}{"flood_messages": int(num(b["floodMessages"])), "channel_messages": int(num(b["channelMessages"])),
				"direct_messages": int(num(b["directMessages"])), "packets": int(num(b["packets"])), "not_recorded": int(num(b["lost"]))},
		}
		if sh, ok := b["shareHeard"].(float64); ok {
			row["share_heard_percent"] = round(sh*100, 0)
			withShare++
		} else {
			row["share_heard_percent"] = nil
			row["share_unknown_because"] = shareUnknown(b, int(minListen))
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
		if b := firstBucket(p); b != nil {
			row["receivers"] = int(num(b["receivers"]))
			row["hours_counted"] = int(num(b["hoursCounted"]))
			if sh, ok := b["shareHeard"].(float64); ok {
				row["share_heard_percent"] = round(sh*100, 0)
			} else {
				row["share_heard_percent"] = nil
				row["share_unknown_because"] = "no radio here listened long enough in an hour the network heard something"
			}
		} else {
			row["receivers"] = 0
			row["share_heard_percent"] = nil
			row["share_unknown_because"] = "no gateway radio attached to this place listened in the window"
		}
		places = append(places, row)
	}
	if len(places) > deliveryMaxPlaces {
		places = places[:deliveryMaxPlaces]
	}
	out["places"] = places

	if act := asArray(body["activity"]); len(act) > 0 {
		a, _ := act[0].(map[string]interface{})
		out["network_heard"] = map[string]interface{}{
			"hours_with_a_listener": int(num(a["hours"])), "of_hours": hours,
			"most_receivers_in_an_hour": int(num(a["receivers"])),
			"flood_messages":            int(num(a["floodMessages"])), "channel_messages": int(num(a["channelMessages"])),
			"direct_messages": int(num(a["directMessages"])),
			"note": "Distinct messages all receivers heard together, counted per hour and summed. Direct messages are a count only, " +
				"and most cross too few radios to be heard at all.",
		}
	} else {
		out["network_heard"] = nil
	}

	switch {
	case len(rows) == 0 && loc != "":
		out["answer"] = "UNKNOWN: no gateway radio attached to this place listened in the window. A town is a point and no radio attaches to it: " +
			"ask for its area or county, or omit location for every receiver. This says nothing about how well the mesh works there."
	case len(rows) == 0:
		out["answer"] = "UNKNOWN: no gateway radio has a listening record in the window. That is a missing record, not a silent mesh."
	case withShare == 0:
		out["answer"] = fmt.Sprintf("UNKNOWN: %d gateway radios are on record but none listened long enough, in an hour the network heard something, to give a share.", len(rows))
	default:
		out["answer"] = fmt.Sprintf("%d of %d gateway radios on record have a share heard for the window. Read each as relative to what these "+
			"receivers heard together; %s", withShare, len(rows), sampleCaveat(len(receivers)))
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

// shareUnknown says why a receiver on record has no share.
func shareUnknown(b map[string]interface{}, minListen int) string {
	if num(b["hoursCounted"]) == 0 {
		return fmt.Sprintf("it listened less than %d minutes in every hour on record", minListen/60)
	}
	return "the network of receivers heard no flooded message in the hours it listened"
}

func sampleCaveat(receivers int) string {
	if receivers <= 3 {
		return fmt.Sprintf("with only %d receiving, the comparison is thin: a high share can mean the others heard little.", receivers)
	}
	return fmt.Sprintf("%d receivers is still a small sample of the mesh.", receivers)
}
