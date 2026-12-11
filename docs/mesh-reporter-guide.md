# Reporting mesh telemetry to The Grid

A guide for operators running a monitor that reads MeshCore repeater admin
interfaces and reports what it finds.

The Grid is the S.I.E.R.R.A data service at `data.sierragridteam.org`. Almost all
of it is public and read-only. This is the one endpoint that accepts data, and it
needs a token — you should have been given one out of band. If you have not, ask
whoever maintains the service; tokens are issued per reporter.

It carries two kinds of report, as two *streams* on the same endpoint. Most of
this guide is about the first:

| Stream | What you send | Where it goes |
|---|---|---|
| `mesh.repeater` | What your monitor read by logging into each repeater: battery, airtime, counters, and whether it could log in at all | The repeater's record on the Grid, as telemetry and reachability |
| `mesh.packet` | The raw advert packets a companion radio near you hears, forwarded as-is | The same place the community MQTT bridges feed, so the Grid hears your backbone directly — see [Forwarding packets](#forwarding-packets-the-meshpacket-stream) |

A token can be authorized for either or both.

(Two more streams are the SIERRA mesh relay's own, and no operator token is
granted either: `mesh.heard`, a record of each packet its gateways' radios
receive (never a payload, except the text of messages on public channels
the operator lists and the key an advert announces), and `mesh.check`, the short test messages those radios send when
radio checks are on.)

**What your reports add.** The Grid otherwise learns about mesh nodes from
community MQTT bridges, which only ever see what a node broadcasts. Your monitor
logs into the node, so it can report things nothing broadcasts — battery,
temperature, airtime, packet counters — and, uniquely, it can report that it
*tried* to reach a node and could not. A mesh has no goodbye packet, so silence
is ambiguous and everything downstream has to treat it that way. A failed login
attempt is not ambiguous. That is the most valuable thing you send.

**What your reports do not do.** They add to a node the mesh itself has
established: one whose signed advert the Grid has heard. They never create a
node, never rename one (the name is the node's own advert), and never decide on
their own that a node is gone. While your monitor reaches a known node, that
keeps it on the map between its adverts; a node the Grid has never heard
advertise is not published from your reports alone.

---

## The request

```
POST https://data.sierragridteam.org/api/v1/ingest/mesh.repeater
```

| | |
|---|---|
| **Method** | `POST` (anything else gets `405`) |
| **Scheme** | HTTPS only. The token is a bearer credential — plain HTTP hands it to anyone on the path. |
| **`Authorization`** | `Bearer <your token>` — **required** |
| **`Content-Type`** | `application/json` — send it. The server does not currently reject a missing one, but don't build on that. |
| **Body** | One JSON document, described below |
| **Max body** | 1 MB |
| **Max repeaters per report** | 1000 |

A minimal working call:

```bash
curl -X POST https://data.sierragridteam.org/api/v1/ingest/mesh.repeater \
  -H "Authorization: Bearer $GRID_TOKEN" \
  -H 'Content-Type: application/json' \
  --data @report.json
```

Your token identifies you. Nothing in the body says who you are, and anything
that claimed to would be ignored.

---

## The payload

```json
{
  "schema_version": 1,
  "generated_at": "2026-09-15T00:23:32+00:00",
  "repeaters": [
    {
      "id": "de0715314cfa9b5e",
      "name": "SIERRA Arnold Summit",
      "last_attempt": 1789431672,
      "last_success": 1789431672,

      "battery_voltage": 4.14,
      "battery_percent": 97.0,
      "battery_percent_source": "estimated",
      "temperature_c": 37.0,
      "humidity": null,
      "pressure": null,

      "uptime_s": 2615083,
      "airtime_ms": 49646,
      "rx_airtime_ms": 211238,
      "noise_floor_dbm": -116,
      "last_rssi_dbm": -88,
      "last_snr_db": 12.5,
      "tx_queue_len": 0,

      "nb_sent": 150305,
      "nb_recv": 649331,
      "sent_flood": 149984,
      "sent_direct": 321,
      "recv_flood": 642043,
      "recv_direct": 6702,
      "direct_dups": 53,
      "flood_dups": 30331,
      "full_evts": 0,
      "recv_errors": 240197,

      "online": true
    },
    {
      "id": "6781a18b2b47cb4e",
      "name": "SIERRA Lilac Park",
      "last_attempt": 1789421128,
      "last_success": null,
      "battery_voltage": null,
      "battery_percent": null,
      "temperature_c": null,
      "uptime_s": null,
      "nb_sent": null,
      "online": false
    }
  ]
}
```

The second entry is the important shape to get right: a node your monitor tried
and could not reach. Everything it could not read is `null`, including
`last_success`. Send it anyway — see [the four rules](#four-rules-that-matter).

### Envelope

| Field | Type | Notes |
|---|---|---|
| `schema_version` | integer | Must be `1`. Anything else is rejected with `400`. |
| `generated_at` | RFC 3339 string | When you built this report. |
| `repeaters` | array | Your complete current set. May be empty, but see rule 1. |

### Per repeater

**Identity and liveness**

| Field | Type | Notes |
|---|---|---|
| `id` | hex string | The node's public key, **or a prefix of it**. 8–64 hex characters, even length, case-insensitive. Prefer the full 64-character key if you have it — see [node ids](#node-ids). |
| `name` | string | Whatever the node calls itself. Optional. |
| `last_attempt` | unix seconds \| `null` | When you last *tried* this node, successfully or not. |
| `last_success` | unix seconds \| `null` | When you last *succeeded*. `null` means never. |
| `read_via` | array of hex strings | Optional. If your monitor listens through more than one radio, the ids (public keys or prefixes, like `id`) of your radios that have read this node. The Grid uses it to relate a repeater to the gateways it is read through. Leave it out if you read everything from one place. At most 16. |
| `via` | hex string | Optional. The one of your radios that took *this* reading (the read at `last_success`). The Grid archives it with the reading, which is how a change of path shows up in a node's history. |
| `how` | string | Optional. Leave it out when `last_success` was a read of the node's status. `"push"`: the node sent telemetry by itself (MeshCore 1.19 telemetry push). `"alive"`: the node answered you and nothing was read. Either way `last_success` moves, so the node reads as reachable, and the entry's other values are the latest you have. Any other value is taken as a read, with a warning. |
| `read_at` | integer | With `how`: unix seconds of the read the entry's values come from. The Grid archives that read once, and when several monitors report a node it shows the one whose read is newest. Without it an entry with `how` is never archived as a sample. |
| `pushes` | array of objects | Optional. What the node sent you by itself lately: `{"at": <unix seconds, when you received it>, "battery_voltage": 3.97, "temperature_c": 13.5}`, at least one of the two values. The Grid archives each once, by node, time and reporter, so repeat your recent ones in every report (the relay repeats an hour's worth): a report that does not get through is then made up for by the next. One with an `at` ahead of the Grid's clock is ignored until that time has passed, and one over a day old is ignored. At most 32. The Grid must know the node by its full public key (an `id` prefix that resolves to one is fine). If your clock runs ahead of the Grid's by more than you keep repeating a push for, that push is never stored: keep the clock right. |

**Gauges** — current readings. Send `null` for anything the node did not report.

| Field | Type | Unit |
|---|---|---|
| `battery_voltage` | number | volts |
| `battery_percent` | number | 0–100 |
| `battery_percent_source` | string | `"measured"` or `"estimated"` — say which, so a UI can too |
| `temperature_c` | number | °C |
| `humidity` | number | % |
| `pressure` | number | hPa |
| `noise_floor_dbm` | integer | dBm |
| `last_rssi_dbm` | integer | dBm, as the node measured it |
| `last_snr_db` | number | dB, as the node measured it |
| `tx_queue_len` | integer | packets queued |

**Counters** — lifetime since the node booted.

| Field | Type |
|---|---|
| `uptime_s` | integer (seconds) |
| `airtime_ms`, `rx_airtime_ms` | integer (ms) |
| `nb_sent`, `nb_recv` | integer |
| `sent_flood`, `sent_direct` | integer |
| `recv_flood`, `recv_direct` | integer |
| `direct_dups`, `flood_dups` | integer |
| `full_evts` | integer (queue overflows) |
| `recv_errors` | integer |

**`online`** — your own boolean. Accepted, but **not** what determines whether
the Grid calls a node reachable; `last_success` is. See
[reachability](#how-reachability-is-decided).

Fields we don't recognize are ignored, so you can add your own without
coordinating a release.

---

## Four rules that matter

### 1. Every report is your complete current set

Send every node you monitor, every time. A node missing from a report is read as
*no longer monitored*, and after a grace period its record is retired.

This is not a quirk — it is the only way absence can mean anything. If reports
were merged instead of replaced, a node would become immortal the moment your
monitor stopped listing it, and nobody could ever tell the difference between
"still there" and "we stopped looking."

If your monitor can only report a subset — say it batches by site — talk to us
before sending partial reports. Don't send them and hope.

### 2. Unread values are `null`, never `0`

A `null` is published as "unknown". A `0` is published as a measurement.

A repeater reporting `0%` battery and a repeater whose battery could not be read
must not look the same to someone deciding whether to drive up a mountain in
February. If your client library defaults missing numbers to zero, override it.

### 3. A node you have never reached carries no readings

Set `last_success: null` and leave the metrics `null`. The Grid will publish the
node with **no telemetry block at all**, rather than a row of zeroed counters
claiming it has sent and received nothing.

Keep reporting it. "I am watching this node and cannot reach it" is information;
dropping it from the report throws that information away.

### 4. Timestamps are unix seconds, and clocks are not trusted

`last_attempt` and `last_success` are integer unix seconds (UTC).
`generated_at` is RFC 3339.

Any timestamp in the future is clamped to server time on arrival. Mesh
deployments have a long history of clock skew, and a future timestamp that
survived would keep a node looking alive past any grace period. Keep your
monitor's clock synced (NTP) and this never comes up.

---

## Node ids

Your monitor probably knows a node by a prefix of its public key — 16 hex
characters is common. That works: the Grid matches the prefix against the nodes
it knows about, and a match merges your report into that node's existing record
so it stays one node, not two.

Two things follow:

- **Send the full 64-character public key if you can get it.** A prefix only
  resolves when exactly one known node carries it. If two do, it resolves to
  neither — attaching your battery reading to the wrong repeater is worse than
  leaving it unattached.
- **A prefix nobody has heard advertise matches nothing**, and your report for
  it is not published until a bridge (or a `mesh.packet` forwarder) hears the
  node's advert and supplies its full key.

Ids are case-insensitive; we lowercase them.

---

## How reachability is decided

The Grid publishes each monitored node as `REACHABLE` or `UNREACHABLE`. It
derives that from **how old `last_success` is**, not from your `online` flag.

- Last success within 45 minutes → `REACHABLE`
- Older than that, or never → `UNREACHABLE`
- No monitor watching the node at all → neither (`MESH_REACHABILITY_UNSPECIFIED`
  on the events API, omitted on the map layer)

A per-poll boolean flips constantly on a marginal repeater, and this field is
part of the node's permanent record — every flip would be a history entry, and
the real signal ("Lilac Park has been down since Tuesday") would be buried in
noise. An age threshold has hysteresis built in: one missed poll changes nothing,
a sustained outage registers exactly once.

**What this asks of you:** keep attempting every node on every cycle and report
`last_attempt` and `last_success` accurately. That is the whole input.

---

## How often to report

**Every 5 minutes is a good default.** The constraints:

| | |
|---|---|
| **Minimum gap** | 30 seconds between accepted reports (may differ for your token — ask). Faster gets `429`. |
| **Go-quiet threshold** | 30 minutes. Past this your reporter is flagged degraded on the public sources board. |
| **Reachability window** | 45 minutes, so a cadence slower than that can't distinguish a down node from a slow monitor. |

The rate limit is measured from your last **accepted** report, so a rejected
request never locks you out of retrying.

**If you stop reporting**, your last readings stay on each node (with their
own timestamps) rather than being blanked, and whether a node is on the map
goes back to what the mesh itself shows. Your silence is never read as nodes
leaving, and never holds them either. After about two hours of silence at the
default settings your readings are dropped, because by then we no longer know.

---

## Responses

Success is **`202 Accepted`**, not `200`:

```json
{
  "reporterId": "your-id",
  "stream": "mesh.repeater",
  "accepted": 9,
  "receivedAt": "2026-09-15T00:23:35Z"
}
```

`202` means validated and queued, not yet stored. The data lands on the next
ingest cycle, within about a minute.

If some entries were skipped, the response carries `warnings`:

```json
{
  "reporterId": "your-id", "stream": "mesh.repeater", "accepted": 8,
  "warnings": ["repeaters[3]: id \"nothex!!\" is not 8-64 hex characters; skipped"],
  "receivedAt": "2026-09-15T00:23:35Z"
}
```

**A bad entry does not sink the report** — one repeater with a malformed id
should not cost you the other eight. But warnings mean something is wrong in your
output, so log them.

### Errors

Errors are `{"code": <number>, "message": "..."}`.

| Status | Meaning | What to do |
|---|---|---|
| `400` | Malformed JSON, wrong `schema_version`, or too many repeaters | Fix the output. Retrying unchanged won't help. |
| `401` | Missing or unrecognized token | Check the `Authorization` header format. If it looks right, the token may have been rotated — ask. |
| `403` | Token is valid but not authorized for this stream | Ask; it's a config fix on our end. |
| `404` | Unknown stream in the URL | Check the path spelling: `mesh.repeater` or `mesh.packet`, singular. |
| `413` | Body over 1 MB | Reduce the report. |
| `429` | Reporting too fast | Honour the `Retry-After` header (seconds). |
| `5xx` | Our problem | Retry with backoff. |

**Retries are safe.** Entries are keyed by node, so resending a report overwrites
rather than duplicates. If a request times out and you aren't sure it landed,
send it again.

Recommended: retry `429` and `5xx` with exponential backoff; do not retry `400`,
`401`, `403`, `404`, or `413` without changing something.

---

## Checking it worked

**Before you report: is my token accepted?** Add `?preflight=true` to the
POST. You get `204` when the token is good and granted the stream, or the
usual `401`/`403`/`404` when it isn't. Nothing is recorded: it is not a
report and does not count against the minimum gap.

```bash
curl -s -o /dev/null -w '%{http_code}\n' -X POST \
  -H "Authorization: Bearer $GRID_INGEST_TOKEN" \
  'https://data.sierragridteam.org/api/v1/ingest/mesh.repeater?preflight=true'
```

The two checks below are public — no token needed.

**Your reporter's health:**

```bash
curl -s https://data.sierragridteam.org/api/v1/sources | jq '.sources[] | select(.id=="your-id")'
```

```json
{
  "id": "your-id",
  "name": "Your monitor",
  "lastSuccessAt": "2026-09-15T00:23:35Z",
  "status": "OK"
}
```

`OK` means we heard from you recently. `STALE` or `UNAVAILABLE` means we haven't.

**Your nodes:**

```bash
curl -s 'https://data.sierragridteam.org/api/v1/events?layer=mesh' \
  | jq '.events[] | {name: .mesh.name, reachability: .mesh.reachability,
                     battery: .mesh.telemetry.admin.batteryPercent}'
```

Give it a minute after posting — `202` means queued, not stored.

---

## Forwarding packets: the `mesh.packet` stream

**Why it exists.** The Grid learns where a node is, and that it is alive, from
the node's own *advert* — the signed packet every MeshCore node broadcasts with
its name, role and position. The Grid hears adverts through community MQTT
bridges, and the SIERRA backbone reaches those only when a distant gateway
happens to relay it: measured in October 2026, every few days per repeater. A
companion radio in Arnold or Dorrington hears the same adverts every day. This
stream lets that radio hand them to the Grid directly.

The Grid treats a forwarded packet exactly like one from a bridge: it decodes
the advert, **checks the node's Ed25519 signature**, and updates the node's
presence, position and relay path. You are the courier, not the author — a
packet you forward unchanged can only ever say what the node itself signed, so
nothing you send can move a node or rename it. A tampered or corrupt advert is
dropped and named in the response.

### What to send

```
POST https://data.sierragridteam.org/api/v1/ingest/mesh.packet
```

Same headers, same token (if it is authorized for this stream — ask), same
limits: 1 MB, 1000 packets per report.

```json
{
  "schema_version": 1,
  "generated_at": "2026-10-09T05:00:00Z",
  "observer": "e3635c65dcd443e7982d2f2ddbd02853d02c195dd2c9be071b7ec3ab01b0d609",
  "packets": [
    {
      "packet_type": 4,
      "raw": "11001148edae55676cd38008283a6236e9452f48ab074a85…",
      "SNR": 8.5,
      "RSSI": -95,
      "timestamp": "2026-10-09T04:58:12Z"
    }
  ]
}
```

| Field | | |
|---|---|---|
| `schema_version` | required | `1` |
| `generated_at` | optional | When you built the report, RFC 3339 |
| `observer` | optional | The public key (hex, full or a prefix of 4+ bytes) of the radio that heard these packets. It becomes the *gateway* on every packet that does not name its own `origin_id`. Leave it out and your reporter id stands in. |
| `packets[]` | required | One object per received packet, below |

Each packet is the per-packet document the MeshCore MQTT bridges publish, so
if you already run a bridge you can forward its messages unchanged:

| Field | | |
|---|---|---|
| `packet_type` | required | The MeshCore payload type. Only `4` (ADVERT) updates a node. Every other type is accepted, and a FLOOD-routed one also credits the repeaters in its path with a relay (`telemetry.lastRelayedAt`), so forwarding your whole RX log is useful, not just harmless. |
| `raw` | required | The full over-the-air frame as hex — header, path and payload, exactly as the radio received it. A `meshcore://<hex>` link (what the map's uploader builds from the same bytes) is accepted too. |
| `SNR`, `RSSI` | optional | Your radio's reading for this reception, dB and dBm. Numbers or strings, as the bridges send them. |
| `origin_id` | optional | The receiving radio's public key, if it differs from `observer`. |
| `timestamp` | optional | Ignored for presence: the Grid stamps every packet with its own receive time, because node and gateway clocks are not trusted. |

**Getting the bytes.** A companion radio exposes every packet it receives
through its RX-log push (`LogRxData` in `@liamcottle/meshcore.js`; the
[map.meshcore.io uploader](https://github.com/recrof/map.meshcore.io-uploader)
is a 100-line example that listens to exactly this and keeps the ADVERTs). The
`raw` bytes that event hands you are what goes in the field — do not strip the
header or path; the Grid needs both. A serial companion serves one host
process at a time, so a forwarder and a telemetry monitor on one Pi either
share a connection or use two radios.

### Responses

`202` as for the other stream. `accepted` counts **adverts applied**, not
packets received — a report of fifty text messages and no adverts is accepted
with `accepted: 0`. Those messages still credit relays if they were
flood-routed, but an `accepted` that stays at 0 for a day means no advert is
getting through, which is usually a sign you are forwarding the wrong thing. A packet the Grid could not use is a warning naming its index and why
(`malformed`: not hex, or not a decodable advert frame; `rejected`: the node's
signature did not verify). Up to 25 are listed, then a count.

### Cadence

Batch and send every minute or so; the Grid merges presence on a one-minute
cycle anyway. The rate limit is **per stream**, so a forwarder and a telemetry
monitor on the same token do not throttle each other. The same go-quiet
threshold applies: silence past it degrades your reporter row and, as with the
other stream, holds rather than expires the nodes you alone were hearing — for
a bounded time.

### Checking it worked

The nodes you forward show up on the mesh map and in
`/api/v1/events?layer=mesh` with your reporter named in `provenance.attribution`
(`MeshCore community mesh via <your reporter name>`), and the relay paths you
hear feed `/api/v1/places/{place}/map/mesh_link.geojson`.

---

## Looking after the token

- **Treat it like a password.** It is the only thing proving a report is yours.
- **Keep it out of your repository**, out of shell history, and out of logs. An
  environment variable from a `0600` file, or a systemd credential, is plenty.
- **We cannot recover it.** Only a hash of it is stored on our side — that's what
  lets the service configuration live in a public repository. If you lose it, we
  rotate; we can't look it up.
- **If it leaks, say so.** Rotation takes a minute and costs nothing. A leaked
  token lets someone publish false readings about your equipment.

Rotating issues a new token and stops the old one at the next restart, so collect
the new one before the changeover.

---

## A worked example

A monitor that reads your repeaters and posts once every 5 minutes:

```python
#!/usr/bin/env python3
"""Post a MeshCore repeater report to The Grid."""
import json, os, sys, time, urllib.error, urllib.request

ENDPOINT = "https://data.sierragridteam.org/api/v1/ingest/mesh.repeater"
TOKEN = os.environ["GRID_TOKEN"]          # never hard-code this


def read_repeater(node):
    """Return one repeater entry. Every unread value MUST be None, not 0."""
    entry = {
        "id": node.pubkey,                 # full key preferred, prefix accepted
        "name": node.name,
        "last_attempt": int(time.time()),
        "last_success": None,
        "battery_voltage": None, "battery_percent": None,
        "battery_percent_source": None, "temperature_c": None,
        "uptime_s": None, "airtime_ms": None, "nb_sent": None, "nb_recv": None,
        "online": False,
    }
    try:
        s = node.admin_status()            # your transport
    except Exception:
        return entry                       # unreachable: nulls, and that is the point
    entry.update({
        "last_success": int(time.time()),
        "battery_voltage": s.battery_v,
        "battery_percent": s.battery_pct,
        "battery_percent_source": "estimated",
        "temperature_c": s.temp_c,
        "uptime_s": s.uptime_s,
        "airtime_ms": s.airtime_ms,
        "nb_sent": s.sent, "nb_recv": s.recv,
        "online": True,
    })
    return entry


def post(report):
    req = urllib.request.Request(
        ENDPOINT,
        data=json.dumps(report).encode(),
        headers={"Authorization": f"Bearer {TOKEN}",
                 "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            body = json.load(r)
            for w in body.get("warnings", []):
                print(f"warning: {w}", file=sys.stderr)
            print(f"accepted {body['accepted']} repeaters")
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")
        print(f"rejected: HTTP {e.code} {detail}", file=sys.stderr)
        if e.code == 429:
            print(f"retry after {e.headers.get('Retry-After')}s", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    post({
        "schema_version": 1,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        # EVERY node you monitor, every time — reachable or not.
        "repeaters": [read_repeater(n) for n in my_repeaters()],
    })
```

Run it from cron or a systemd timer:

```
*/5 * * * * GRID_TOKEN=$(cat /etc/grid/token) /usr/local/bin/grid-report.py
```

---

## Questions

The API contract is the OpenAPI spec at
<https://data.sierragridteam.org/api/openapi.json>; the endpoint is
`POST /api/v1/ingest/{stream}` there. For anything about your
token, your reporting cadence, or reporting something other than MeshCore
repeaters and packets, ask the service maintainer — new kinds of report are a
small configuration change on our side.
