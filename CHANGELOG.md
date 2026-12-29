# Changelog

All notable **API-facing** changes to The Grid, the S.I.E.R.R.A data service at
`https://data.sierragridteam.org`. Read it before updating a consuming site (for
example ersn.net or sierragridteam.org). It is published at
<https://data.sierragridteam.org/changelog>; the API reference is the OpenAPI
spec at <https://data.sierragridteam.org/api/openapi.json>.

**Format.** There are no versioned releases: the service deploys from `main`, so
each entry is a dated `##` section, newest first (several on one day are marked
"(later)"). Each `###` heading under it is one change. A heading that starts
with **`BREAKING:`** changes an existing URL, field, value or behaviour that a
consumer may depend on, and the entry says how to migrate. Every other entry is
additive or internal and needs no client change.

**Current surface.** One API, `/api/v1/...`, served by gRPC + gRPC-Gateway:
field names are camelCase, timestamps RFC 3339, errors gRPC-standard
`{code, codeName, message, details}`. The `.geojson` map layers are served by a
hand-built handler and are camelCase too. Older entries describe surfaces that no
longer exist: `/api/v1` originally hosted a different hand-built REST surface,
replaced by a snake_case `/v1` surface on 2026-07-05, which was folded back onto
the proto-defined `/api/v1` gateway on 2026-07-09.

## 2026-12-29

### Changed: AI-written text comes from another model

CHP incident descriptions (`road_incident`) and weather-alert summaries
(`weather_alert`) are now written by a model on Amazon Bedrock instead of
OpenAI. `enhancement.model` names it (`deepseek.v3.2`; was `gpt-5-mini`). No
field or shape changes, and `enhancement` keeps its meaning: events written
between 2026-12-11 and this change mostly have none, because the previous
provider had stopped answering. An event without it carries its source's own
text, as before.

### Changed: AI text can arrive after an event has ended

CHP incidents and weather alerts stored without AI text since 2026-12-11 are
being filled in. `headline`, `summary`, `areaLabel`, `severity`, `enhancement` and
`roadIncident.impact` can change on such an event while its `revision`,
`observedAt` and `ingestedAt` stay the same, and its history keeps what was
published at the time. The `ETag` changes.

## 2026-12-18 (later)

### Changed: a pass's winter closure is `INFO`

A Caltrans lane closure whose work type is "Winter Closure" (the seasonal
closures of Ebbetts, Sonora, Monitor and Tioga passes, e.g.
`caltrans:d10-T108GA-0002-2026-12-15-104500`) now has severity `INFO`
instead of `SEVERE`, the same as the Ebbetts Pass gate on the
`chain_control` layer and `road.beyond[]` on `road_segment`. They stay
`ACTIVE` in `/api/v1/events?layer=road_incident` and on the map, and each
gets one new revision for the change. The place summary leaves them out of
`totalActive`, `severityCounts`, `topEvents` and the roads domain, as it
does planned (SCHEDULED) roadwork. No field or shape changes.

## 2026-12-18

### Changed: stricter request handling from the framework (prefab 0.7.0)

The service moved to prefab 0.7.0, a security-hardening release. Status
codes, error codes, the messages that say what to do ("retry shortly",
"ask for a shorter window"), caching and CORS headers are unchanged. Four
things a client could observe did change; none is used by a known
consumer:

- **`X-HTTP-Method-Override` is ignored.** A form `POST` to a read-only
  path carrying `X-HTTP-Method-Override: GET` used to be answered as the
  `GET`; it is now a `POST` and gets `400 FAILED_PRECONDITION`. Send `GET`.
- **`GET /api/meta/config`** no longer sets a `pf-ct` cookie, returns
  `"csrfToken": ""` and is `Cache-Control: no-store`. The API has no
  sessions and never used the token.
- **An internal failure never carries its own text.** A `500` says
  `internal error`; a request that ran out of time says
  `deadline exceeded` (it said `context deadline exceeded`). Match on
  `code` / `codeName`, not on `message`.
- **Error responses that are `Cache-Control: no-store`** also send
  `Pragma: no-cache`.

## 2026-12-10 (latest: public channel messages, advert senders, reach)

### Added: the text of messages on listed PUBLIC channels

A product decision that reverses "no content" for one narrow case. The
Grid can now keep and serve the text messages of the public MeshCore
channels the operator lists (`grid.meshcore.messageChannels`; the list is
EMPTY by default, and with it empty nothing below is kept or served and
every response is as before).

- **What is read.** Only public channels: the firmware's built-in `Public`
  channel and hashtag channels (`#fire`), which anyone with a radio can
  read. A private channel or a direct message cannot be listed, and nothing
  of either is read, held or served: the server itself only accepts a
  plaintext that, sealed with a listed public channel's key, is the packet
  its record is of.
- **What is proved.** A gateway reports a message's decrypted plaintext
  and the server checks it against the packet's hash before keeping
  anything, and reads the name, the text and the time from that plaintext
  alone. So a served text is what a packet with that hash says. It is not
  proof the packet was on the air (a public channel's key is public: a
  gateway host can make a packet up, as anyone with a radio can send one),
  and a packet hash is 8 bytes (two texts with one hash take about 2^32
  work; a chosen text under one of N recorded hashes about 2^64/N).
  `corroboratedBy` (on `message` and on each entry of `/mesh/messages`) is
  the number of listed gateway radios whose own record carried that same
  text: 1 means one host's word plus the hash check, and 0 that the radio
  that reported it is no longer listed. `receivers` is another count:
  copies of the packet hash, not confirmations of the wording. When two different
  texts are verified for one hash the message is withheld everywhere and
  its packet stays listed without `message`. Hops, path, signal and which
  radio received a packet remain each gateway's own report.
- **Sender names are not verified.** `senderName` is the name the sending
  radio put in front of the message: whatever its owner typed. Anyone can
  use any name; it identifies no node and no person. Show it as written
  and say so.
- **Text is untrusted input.** It comes from the public over the air and
  may hold markup. Characters a reader cannot see are removed from the
  name and the text before a message is kept (Unicode control and format
  characters: direction overrides, zero-width spaces and joiners; line
  and paragraph separators), the same set the relay refuses; a name or
  text with nothing else is not kept. Everything visible is served as
  sent: a consumer MUST escape it when rendering.
- **Retention and removal.** A message is kept as long as the raw record of
  its packet (about 7 days). Taking a channel off the list unpublishes its
  messages once that configuration is deployed (a response already served
  may be cached for 30 seconds, and a task of the previous release answers
  from the old list until it has drained) and deletes them at the next
  maintenance tick; `grid.meshcore.messageForget` takes down single
  messages (`hash:`) or a sender name (`sender:`). A name is matched
  however it was typed: case, spacing, invisible characters, compatibility
  forms (NFKC) and punctuation at its end make no difference. A lookalike
  letter from another script (a Cyrillic "м" for "m") is a different
  name: take such a message down by its hash. A gateway host can decline to share messages,
  so the record is what the sharing radios received.

### Added: `message` and `sender` on `MeshPacket`

On `GET /api/v1/mesh/packets` and `/mesh/packets/{hash}`. Additive; both
are `null` on every packet unless the following holds.

- `message` `{channel, senderName, text, sentAt, corroboratedBy}`: on a `CHANNEL_TEXT`
  packet of a listed public channel whose text a gateway shared. `sentAt`
  is the sending radio's own clock (often wrong); `firstHeardAt` is when it
  was received.
- `sender` `{id, name, ...}` (a node, as on a path hop): on an `ADVERT`,
  the node the advert announces: the gateway reports the advert's whole
  payload and the server checks that it is the packet of the record's
  hash and carries that key's own signature (only the node can make its
  advert; anyone who heard it can replay it). Served when the public
  events route serves that node; `null` for a node the Grid does not
  list, for records from bridges that send no payload, and for a hash two
  different payloads were verified for.
- The route's description used to say "no content, no sender". That still
  holds for every other packet: a path starts at the first repeater.
- New filters on the list: `channel` (a listed public channel's exact
  name; an unlisted one is a `400`) and `hasMessage=true`. Under either,
  the list is the messages, each once at its first hearing.

### Added: `GET /api/v1/mesh/messages`

The same messages as a conversation, newest first, with how far each went.

- Request: `from`, `to`, `place`, `radiusKm`, `channel`, `limit` (100, at
  most 500), `before`: as on the packets route, same cursor paging
  (`truncated`, `nextBefore`, `scanLimited`).
- Response: `channels` (the published list; empty when no channel is kept),
  and per message `hash`, `firstHeardAt`, `channel`, `senderName`, `text`,
  `sentAt`, `receivers[]` `{radio, heardAt, hops, late}` (each listed
  gateway radio's first copy; `late` past 60 s), `maxHops`, `firstHops`,
  `copiesCapped`.
- A radio that is not among `receivers` has no copy on record. That is not
  a miss: the packet detail says which radios were listening.

### Added: `GET /api/v1/mesh/advert-reach` and `GET /api/v1/mesh/reach-of`

Which nodes the gateway radios hear, from adverts: the one kind of packet
whose sender is known.

- `advert-reach` (`from`, `to`, `place`, `radiusKm`, `limit` 100, at most
  500): listed nodes by how many gateway radios recorded an advert of
  theirs in a window of whole hours: `nodes[]` `{node, radios, adverts,
  hopsMin, lastHeardAt}`, `totalNodes`, `truncated`, `radiosAsked`,
  `windowShortened`.
- `reach-of?node=<public key or meshcore:key>` (`from`, `to`): for one
  node, `radios[]` `{radio, adverts, copies, hopsMedian, hopsMin, hopsMax,
  firstHeardAt, lastHeardAt}`, with `adverts`, `advertsCapped`,
  `radiosAsked`. `404` for a node the events route does not serve.
- It is adverts reaching gateways, in that direction. It is not proof a
  message to the node arrives, and a node few radios recorded is not down:
  a repeater adverts every few hours and a radio is not always listening.
- `advert-reach` shares the heard-from route's limits: it reads its whole
  window, at most two such summaries are computed at a time, and a request
  that would wait gets `503` with `Retry-After`. Answers are kept 60 s per
  scope and whole-hour window, so ask for the default window (no `from`,
  no `to`) and you are served the kept answer. `reach-of` is a cheap read
  with a limit of its own and is not refused because those are busy. The
  two count an advert the same way (a radio's record of it inside the
  window), so their `adverts` agree.
- Named `advert-reach` because `reach` on `/mesh/delivery` is something
  else (radio checks between gateway radios).

### Changed: ingest `mesh.heard` takes two optional proofs

A heard record may carry `advert` (base64, the advert's whole payload, on
an advert) and `message` `{channel, plain}` (on a channel text packet;
`plain` is the base64 decrypted plaintext). The Grid verifies each against
the record's `hash` and reads the sender key, the name, the text and the
time from the proof alone; `sender` and `message.sender/text/sent_at` may
be sent beside them and are not read. A fact with no proof, or whose proof
fails, costs the fact and never the record, with a warning that carries
no content. Neither proof is stored. Reporters that send neither are
unaffected.

### MCP: `grid_mesh_packets` views `messages` and `reach`

`view: "messages"` (with `channel`) and `view: "reach"` (with `node`) are
views of the routes above. The tool count is unchanged (18).

## 2026-12-10 (later still: who each gateway radio hears directly)

### Added: `GET /api/v1/mesh/heard-from`

"Which nodes are connected", as far as a receiver can say it. Additive: one
new route and one new field; nothing existing changes.

- Per listed gateway radio, the key prefixes its copies of broadcast
  packets last came through, over a window (`from`, `to`, default the 24
  hours before the current hour, within the raw record; `place` and
  `radiusKm` scope the radios as on the other mesh routes). A flooded
  copy's LAST hop is the repeater the radio received; copies that came
  through no repeater are one `fromSender` row (the senders are not known
  and not told apart).
- Each radio: `packets`, `copies`, `rows`, and `heardFrom` rows `{prefix,
  node, candidates, fromSender, packets, copies, snrMedian, rssiMedian,
  lastHeardAt}`, most `packets` first, at most 50 (`truncated`).
  `packets` counts the packets whose FIRST copy at the radio came that way
  (the earliest, then the fewest hops), so the rows add up to the radio's
  `packets`; `copies` counts every copy.
- **A row is a prefix, not a node.** Packets carry 1, 2 or 3 bytes of a
  repeater's key, so one repeater can be several rows (`e1`, `e11a`) and a
  1-byte row can be several repeaters. `node` is set by the packet route's
  rule (2+ bytes and exactly one mesh node the events route serves; an
  inference); rows are not merged by node, and `rows` is not a count of
  nodes.
- Counted: copies of the kinds `GET /api/v1/mesh/packets` lists (adverts,
  channel text, channel data; never a packet addressed to one node), less
  direct-routed copies that still carry a path and a radio's own echo of a
  check it sent. The figures are close to that route's but not the same
  count: a hash heard again more than 10 minutes later is one packet here
  and two there, and a hash recorded more than 1,000 times is counted
  whole here and shown in pieces there.
- A row is what the radio received: not the other direction, and a prefix
  that is absent was not heard as a last hop, which is not a broken link.
  A radio with nothing counted is absent, not listed with zeros.
- The window is whole hours: `from` and `to` are moved down to the hour,
  so the hour in progress is not answered; the answer's `from` and `to`
  say what was covered. When the radios in scope recorded more than one
  request reads, `from` is moved later by whole hours and
  `windowShortened` is `true`.
- An answer is computed at most once a minute per scope and window, and
  only two are computed at a time: **503 with `Retry-After`** means wait
  and ask again. 504 past 5 seconds.
- MCP: `grid_mesh_packets` takes `view: "heard_from"`.

### Added: `firstHops` on `GET /api/v1/mesh/packets` entries

The hops of the packet's first recorded copy (what the detail's first
`copies` entry says), `null` when that copy was not flooded. `maxHops` is
unchanged: the most any copy had come through. When radios recorded a
packet in the same millisecond, the first copy is the one with the fewest
hops, then the lower radio key, in the list and the detail alike.

**For generated clients:** the spec lists `firstHops` as a required key of
a packet entry (every key is always written). A server from before this
change does not send it, so an SDK generated from this spec must ship only
after this server is fully deployed; a client that validates strictly
against the new schema would reject the old server's entries during the
deploy.

## 2026-12-10 (later: single packets and how far each went)

### Added: `GET /api/v1/mesh/packets` and `GET /api/v1/mesh/packets/{hash}`

A diagnostic: pick one broadcast packet and see which gateway radios
received it and through which repeaters. Additive: two new routes, nothing
existing changes.

- `GET /api/v1/mesh/packets` lists packets newest first: `hash`,
  `firstHeardAt`, `kind` (`ADVERT`, `CHANNEL_TEXT`, `CHANNEL_DATA`,
  `RADIO_CHECK`), `route` (`FLOOD`, `NOT_FLOODED`), `receivers` (how many
  listed gateway radios recorded it), `maxHops` (`null` when not flooded)
  and `check` (id, send time and sending radio) on one of SIERRA's radio
  checks. Parameters: `from`, `to` (default the last 24 hours), `place`
  and `radiusKm` as on `/mesh/delivery`, `kind`, `limit` (100, at most
  500), `before`. When `truncated`, pass `nextBefore` back as `before`
  (same other parameters): the order is `firstHeardAt` then `hash`, so
  entries first heard in the same millisecond are neither repeated nor
  skipped. One request reads a bounded number of records: a page can be
  short or empty and still `truncated`, with `scanLimited` true; keep
  following `nextBefore`. A read that takes over 5 seconds is a `504`.
- `GET /api/v1/mesh/packets/{hash}` (`?at=` picks among reuses of a hash,
  default the newest) adds `copies` (per receiving radio: `heardAt`,
  `hops`, `path`, `snr`, `rssi`, `timesHeard`, `late`), `notHeard` (radios
  with no copy in the 10 minutes from the first that were listening
  through its first minute), `unknown` (radios that were not listening, or
  whose record of the minute is incomplete; only radios with an hour on
  record in the last 7 days) and `links` (the hops the recorded paths
  show, `{from, to, toReceiver, copies, samePrefix}`).
- **`unknown` is not missed.** Only `notHeard` says a radio was listening
  and did not receive the packet.
- **A packet addressed to one node is never listed and never returned**:
  a direct message, a request or response, an acknowledgement, a returned
  path, a trace, and any kind the server does not know. Its hash answers
  with the same `404` as a hash nobody recorded.
- **No content and no sender.** An entry is the header any radio in range
  receives. A `path` starts at the first repeater, and `links` never start
  at the sender. The exception is a radio check, whose sender is SIERRA's
  own gateway radio (already published as `reach`).
- A path hop is `{prefix, node, candidates}`: the 1 to 3 byte key prefix
  the packet carries; `node` only when the prefix is at least 2 bytes and
  exactly one known repeater carries it (an inference: an uncatalogued
  repeater can share it), otherwise `null` with `candidates` saying how
  many repeaters the Grid publishes share it. A 1-byte prefix is never
  named. The candidates are the mesh nodes the events route serves, no
  more and no fewer: a retired node (its event is resolved) is not
  counted, and a radio whose own record as a receiver was removed at its
  operator's request is, like any other catalogued repeater.
- A broadcast sent again with the same hash within 10 minutes reads as one
  packet with late copies, not two.
- `copiesCapped` on an entry: the hash has more than 1,000 records (one
  packet repeated over and over). It is then listed in ten-minute pieces
  of the clock, each with at most its first 1,000 records, instead of
  being read whole; its radio checks are not matched.
- Both routes declare 504 (the read took longer than 5 seconds). A page
  that reaches the end of the record never says `scanLimited` and never
  gives a `nextBefore`.
- This is the **raw** record, kept about 7 days: `keptSince` says from
  when, `from` is moved up to it, and the newest entries can still gain
  receivers as late records arrive. A packet is the copies of one hash
  up to 10 minutes after the first (the bound `reach` uses for a check
  being heard): a copy that comes minutes later is `late`, not another
  packet and not a miss. A radio check is one entry, and its sending radio
  is not one of its receivers.
- Only listed radios are read (a mesh node the Grid holds, not retired,
  not asked to be left out), as on `/mesh/delivery`.

### Added: MCP tool `grid_mesh_packets`

`grid_mesh_packets(location?, hours?, hash?, at?)`: the list, or with
`hash` one packet's detail, as a view of the two routes above. 18 tools.

## 2026-12-10 (later: where heard packets came in)

### Added: `activity[].origin` on `GET /api/v1/mesh/delivery`

Each `activity` bucket now splits its flooded packets by where they came
into what the gateway radios hear. Additive: no existing field changes
shape.

```json
"origin": {
  "channel": {"firstHand": 41, "viaSierra": 212, "viaOther": 388, "unknown": 506},
  "direct":  {"firstHand": 0,  "viaSierra": 3,   "viaOther": 9,   "unknown": 14},
  "other":   {"firstHand": 77, "viaSierra": 420, "viaOther": 911, "unknown": 1340},
  "notClassed": 0
}
```

- The three kinds are channel text, direct text that was flooded (fewer
  than `directPackets`, which also counts routed direct text), and
  everything else. `other` includes adverts and the requests SIERRA's own
  monitors send, so it does not measure people using the mesh.
- The twelve class counts and `notClassed` add up to the bucket's
  `floodPackets`.
- **`origin` is `null` when no hour of the bucket has been classed**: the
  classes are computed after the counts and can lag them. Show that as
  unknown. `notClassed` counts the flooded packets of hours without classes
  inside a bucket that has some; it is not `unknown`, which is a packet
  that was looked at and could not be placed.
- `firstHand`: a receiver heard the packet with no hops, so it started
  within radio range of a gateway radio. `viaSierra`: the first repeater on
  its path is a node SIERRA monitors or lists as its own. `viaOther`: the
  first repeater is another known node. `unknown`: the first repeater could
  not be named (a 1-byte path hash, an unknown node, a prefix several nodes
  carry, a trace packet, or two receivers' copies within 2 seconds naming
  repeaters of different classes).
- **It is an inference that can be wrong either way, and never the
  sender.** A flooded packet's path lists the repeaters that forwarded it;
  nothing names who wrote it, and a direct text's two ends are stored
  nowhere. Known ways it errs: "a node SIERRA monitors" is one an operator
  monitor has read in the last 7 days (its event is ACTIVE with a recent
  `mesh.telemetry.admin`) or one listed in the server's
  `grid.meshcore.sierraNodes`, so a host's own repeater shared with SIERRA
  counts as `viaSierra` while it is monitored, and a SIERRA repeater nobody
  monitors or listed counts as `viaOther`; and a repeater the Grid has
  never catalogued that shares its first 2 bytes with one it has is counted
  as that one.
- **`unknown` is not a class of traffic.** Much of the mesh uses 1-byte
  path hashes, which several repeaters share, so `unknown` can be the
  largest count. Those packets belong to the other three in unknown
  proportion: do not present `viaSierra / floodPackets` as SIERRA's share,
  or `firstHand` as local traffic.
- A packet is the copies of it that receivers recorded within 60 seconds.
  Any copy with no hops makes it `firstHand`; otherwise the earliest copy
  whose first repeater can be named decides. One heard on both sides of an
  hour's edge is counted in both hours, as `floodPackets` counts it, with
  the same class.
- **Classes can change while an hour's raw record is kept** (about 7 days):
  a record that arrives late, or a node the Grid has learned or started or
  stopped monitoring since, changes them the next time the hour is
  computed. Once the raw record is pruned they are fixed.
- MCP: `grid_mesh_delivery` shows the same counts under
  `network_heard.flood_packets_by_where_they_came_in`, with the same
  cautions in its `note`, and `known: false` when `origin` is `null`.

### Changed: `activity[]` counts leave out SIERRA's radio checks

`floodPackets`, `channelPackets` and `directPackets` on `activity[]` no
longer count a packet whose hash is a radio check SIERRA's relay sent
(`reach`): they are test messages, not use of the mesh. No effect today,
checks being off. The per-receiver figures (`receivers[].buckets`) are
unchanged: a check is a packet the others heard like any other, so a
receiver's `floodPackets` can be higher than the `activity` bucket's for
the same hour. A check the relay reports after its hour was computed stays
counted until that hour is next computed (a later record for it, or a
server restart, while its raw record is kept): an `activity` count can go
down by an hour's checks after the fact.

## 2026-12-10 (later: radio checks between gateway radios)

### Added: `reach` on `GET /api/v1/mesh/delivery`

`reach[]` and `minReachChecks` (3). Radio checks are short test messages a
gateway radio sends on a hashtag channel a few times a day; `reach` says,
per ordered pair of gateway radios, what the receiver recorded of the checks
the sender sent in the window: `sender`, `senderName`, `receiver`,
`receiverName`, `checks`, `heard`, `missed`, `unknown`, `shareDelivered`
(`heard / (heard + missed)`, `null` under `minReachChecks` known outcomes),
`medianHops`, `medianDelayMs` (both `null` when none was heard),
`lastSentAt`, `senderInScope`, `receiverInScope`, `senderEvidence`. Not
bucketed.

- **`senderEvidence`** (`EVIDENCE_NEVER`, `EVIDENCE_STALE`,
  `EVIDENCE_CURRENT`): whether any radio has recorded a check the sender
  sent, its own radio included, as of the window's end (`to`), not of the
  time of the request. A check is found by a packet hash the relay works
  out; if a radio's firmware builds the packet differently, every receiver
  reads as having missed everything, exactly as if nobody could hear it.
  `EVIDENCE_NEVER`: none ever was, and `shareDelivered` is `null` from the
  sender's first check on: show it as unknown, never as 0%.
  `EVIDENCE_STALE`: some were, none sent in the 30 days up to `to`; the
  share is given and the misses count (this is what a radio that stopped
  being heard looks like), with the caution that a firmware change since
  would read the same. `EVIDENCE_CURRENT`: one sent in those 30 days was.

- **The list is empty today**: checks are off on SIERRA's relay until
  gateway hosts have agreed to their radios transmitting.
- A check is `missed` only when the receiver was listening from the send
  until a minute after it and lost no record. Otherwise it is `unknown`,
  which is never "not delivered".
- A missed check is one message on one path at one moment, and there are
  few a day. Do not present a pair's share as the state of a link, and do
  not present it as reach between the places the radios are in.
- With `place`, a pair is listed when either radio is in scope; the two
  `InScope` fields say which. Radios are listed by the receivers' rules
  (a mesh node, not retired, not asked to be left out).

### Added: the `mesh.check` ingest stream

`POST /api/v1/ingest/mesh.check` is the stream behind `reach`, for the mesh
relay only (`MeshCheckReport` in the spec). `accepted` counts the checks
stored or already held as reported; a check whose id is already used by
another packet, or whose packet is already held under another id, is not
taken and is named in `warnings`. The MCP tool
`grid_mesh_delivery` takes `view: "reach"`.

## 2026-12-10 (later: how well gateway radios hear the mesh)

### Added: `GET /api/v1/mesh/delivery`

What SIERRA's gateway radios heard over a window (default the last 24
hours, at most 31 days), from the hourly record the `mesh.heard` stream
feeds. These are packets, mostly adverts and routine traffic, not chat
messages.

Request: `?from=&to=`, `?place=`, `?bucket=HOUR|DAY|WINDOW` (an enum: the
name in upper case or its number 1, 2, 3; `bucket=hour` is refused; `HOUR`
for a requested window of up to 72 hours when omitted, else `DAY`; `HOUR` is
refused over 7 days), `?radiusKm=` (for a town; default 10, at most 50).

- **Share heard.** `shareHeard` of a radio is `sharedPackets` over
  `otherPackets`: of the distinct flooded packets some OTHER receiver heard
  while this radio was listening, the part it heard too, over the hours it
  listened at least `minListeningSeconds` (1200). A radio that listened part
  of an hour is not measured against the whole hour, and a packet stamped
  within two seconds of the start or end of its listening is left out. Its
  own copy counts when it is in the same hour or within a minute of the
  other's. It is not a share of what was sent, and a low share with few
  others can mean they hear traffic this radio is not placed to hear, not a
  fault.
- **Unknown is never zero, and never one.** A radio that was not listening
  has no bucket. `shareHeard` is `null` when the other receivers heard fewer
  than `minComparedPackets` (20) packets while it listened in the bucket,
  which includes a radio that listened alone. `otherReceivers` says how many
  it was compared with (never 0 beside a share) and `hoursCompared` in how
  many of its `hoursCounted` there was anything to compare.
- `receivers[]`: per listed radio (`id` is its mesh node id, `name` its
  advertised name, never a gateway's), `lastHeardHour` (its newest whole
  hour on record before `stream.rolledUpThrough`, however long ago) and
  buckets with `hours`, `hoursCounted`, `hoursCompared`, `packets`,
  `distinctPackets`, `floodPackets`, `lost`, `otherPackets`,
  `sharedPackets`, `otherReceivers`, `shareHeard`. How long a radio listened
  and what kinds of packet it heard are not published per radio. A radio in
  scope with nothing in the window is listed with no buckets.
- `places[]`: no single share. Per bucket `receivers` (those with a share),
  `shareHeardBest`, `shareHeardWorst`, `hoursCounted`, `hoursCompared`,
  `otherReceivers` and `packetsCompared` (the fewest receivers and the
  fewest packets any of the shares rests on); `hoursCompared` is likewise
  the fewest hours any of them rests on.
- The 20-packet minimum applies to each bucket by itself: on a quiet mesh
  an hourly series can be all `null` while the day has a share. To combine
  buckets, sum `sharedPackets` and `otherPackets` and divide.
- `scope`: how `place` chose receivers. `ATTACHED` for an area, county or
  highway (the radios whose mesh node attaches to it), `RADIUS` with
  `radiusKm` for a town (the radios whose shared position is within it),
  `ALL` without `place`. A radio that shares no position is in no place.
- `activity[]`: what all receivers heard together per bucket, network-wide:
  `hours`, `receivers`, `receiverHours`, `floodPackets`, `channelPackets`,
  `directPackets`. Direct text is a count only.
- `stream`: `lastReceivedAt` and `rolledUpThrough`. Only whole hours before
  `rolledUpThrough` are ever answered, and never the hour in progress, so a
  record that is behind reads as hours missing, not as hours in which little
  was heard. `from` and `to` in the answer are the bounds it covers; when
  `truncated`, `to` is the whole hour the answer stops at.
- Never listed: a radio the Grid holds no mesh node for, one that is retired
  and one in `grid.meshcore.heardForget`. What an unlisted radio heard still
  counts in `activity` and in the others' `otherPackets`. A forgotten radio
  leaves the counts of the hours still held raw (about a week); older hours
  keep what it contributed to the others' figures.

Whether a packet sent from one place reaches another, and whether traffic
started in the area or passed through, are not published (`reach`, in the
entry above, is about pairs of radios and a few test messages). Until
`meshRelay.telemetry.heard` is switched on the lists are empty and both
`stream` fields are `null`.

### Added: `meshHeard` on the place summary's `comms` domain

`GET /api/v1/places/{place}/summary`: every `domains[]` entry gains
`meshHeard`, `null` except on `comms` when at least one gateway radio of the
place has a share over the last 24 whole hours: `{best, worst, receivers,
hoursCounted, hoursCompared, comparedWith, packetsCompared, asOf}`. A range,
not one number: `best` and `worst` are the highest and lowest share among
the place's radios, `comparedWith`, `packetsCompared` and `hoursCompared`
the fewest other receivers, packets and hours any was measured against, `asOf` the end of the newest
hour in which one of them was compared with another (a radio can go on
listening after the others stop). A share is of what OTHER receivers heard:
a low one with a small `comparedWith` can mean they hear traffic this radio
is not placed to hear, not a fault. A town takes the radios within 10 km.
It does not move `mode`, `status`, `activeCount` or the summary's counts,
and may be up to a minute old. Additive.

### Added: MCP tool `grid_mesh_delivery`

A view of the route above (one `WINDOW` bucket): each gateway radio's share
heard to three decimals with a wording that never rounds a small share to 0
or a large one to 100, `null` with `share_unknown_because` when it is
unknown, how many receivers it was compared with, each place's best and
worst, the network's packet counts, and how current the record is (`stale`
is the tool's own two-hour line over the API's `stream` times). When the
place asked for has no gateway radio in scope, the tool reads the nearest
place that contains it and has one, and `location_widened` says which.

## 2026-12-10 (later: an ingest stream for what gateway radios hear)

### Added: the `mesh.heard` ingest stream

`POST /api/v1/ingest/mesh.heard` takes records of the packets the mesh
relay's gateway radios receive while they listen: which packet (the
firmware's packet hash), its route, hops and path, and its signal. Never a
packet's content, and the receiver is named by its radio's public key, not
by a gateway. Only the relay's reporter is granted the stream, and the relay
sends nothing until its own setting is turned on, which waits for gateway
hosts to be told. The records are stored and counted by the hour; **no read
route publishes them yet**, so no response changes. The request schema is
`MeshHeardReport` in the OpenAPI spec. A report is never refused because of
a message in it: a bad message is skipped with a warning, and a well-formed
report is answered `202` even when every message was skipped (`accepted: 0`),
so a `400` here always means the envelope or the server. A report that could
not be stored is answered `503` with `Retry-After` (this stream only), and
the stream has its own rate limit of one report per 5 seconds. Its reports do not change the
`relay` row of `/api/v1/sources`, which stays about the relay's telemetry.

## 2026-12-10 (mesh telemetry: readings a repeater sends by itself)

### Added: `how` on a mesh node's admin telemetry, and `pushed` on the telemetry archive

MeshCore 1.19 repeaters can send their battery voltage and temperature when
they change, instead of being asked. Nothing sends such readings yet (the
relay's setting is off), so today's responses differ only by the new keys.

- `mesh.telemetry.admin.how` on a mesh event, and `how` in the admin block of
  the `mesh_node` map layer (there only when set): `""` when `lastSuccessAt`
  was a read of the node's status, as until now; `"push"` when the node sent
  telemetry by itself; `"alive"` when it answered the monitor without being
  read. For `push` and `alive` the node was reached at `lastSuccessAt`, but
  the values are the latest the monitor has, not a reading taken then: the
  counters are from its last read, at the new `readAt` (equal to
  `lastSuccessAt` for a read; `null` when a monitor does not say). When
  several monitors report a node, the event shows the one whose read is
  newest (it was the one whose last success was newest, which is the same
  thing for monitors that only read). Archived samples always have
  `how: ""`.
- `GET /api/v1/mesh/telemetry` has two new keys. `pushed` lists what the node
  sent by itself in the window: `{at, reporterId, batteryVolts, temperatureC,
  receivedAt}`, either value `null` when that push did not carry it.
  `pushedTruncated` says the list was cut at 20,000. `samples`, `coverage`,
  `cadenceSeconds` and `reboots` are the monitor's reads, exactly as before,
  so a client that computes rates from `samples` needs no change. Draw
  `pushed` as extra points on a battery or temperature line.
- `POST /api/v1/ingest/mesh.repeater` accepts two optional keys per repeater,
  `how`, `read_at` and `pushes`; see the reporter guide.

## 2026-11-30 (mesh links are single radio hops; a node's neighbors are related to it)

### Changed: a mesh link is a hop the path pins down, never a 1-byte guess

The links of `GET /api/v1/mesh/links`, `/mesh/path` and the `mesh_link` map
layer come from the relay paths of received adverts: two nodes named one right
after the other are one radio hop apart. Until now a hop was matched to a node
whenever exactly one node the Grid knew carried its prefix, including 1-byte
prefixes, which about five repeaters share; that drew links between Sierra
nodes and valley or Bay Area repeaters that only share a first byte. A hop now
resolves as relay credit already does: a 2- or 3-byte prefix carried by one
relay-capable node, or a 1-byte prefix that fits exactly one node already
heard next to the hop beside it (anchored at the advert's sender and at the
radio that received it). A hop nothing pins down breaks the chain and makes no
link. A direct-routed advert's path, which is the route still ahead of it, no
longer makes links. No shape changes. Expect fewer, shorter links; links
recorded under the old rule leave the default 72-hour window over the three
days after the deploy and longer windows as they age out.

`bestSnr` is documented for what it is: the receiving gateway's reading of an
advert's last hop, attributed to every link that advert crossed, not a
measurement of the link itself.

### Added: `mesh-neighbor` relations on `GET /api/v1/events/{id}/related`

A mesh node's related events now include its neighbors: every node the Grid
observed a link with in the last 72 hours (the links of
`GET /api/v1/mesh/links?node=` at its default window), rule `mesh-neighbor`,
confidence `RELATION_MEDIUM`. They follow the node's gateway relations, the
most observed link first, and the reason states the link: "Neighbor: direct
link observed carrying 279 packets on 3 days in the last 72 hours". Any
node can have neighbors, monitored or not. A link to a node with no stored
event is not listed. A gateway that is also a neighbor is one
`mesh-monitor-gateway` entry whose reason says both. A well-connected repeater
has dozens of neighbors, so a client that showed every relation of a mesh node
should now show the first few.

### Changed: two repeaters that share a gateway are no longer related

`mesh-monitor-peer` no longer links repeaters because one gateway reads them
both ("Read through the same gateway, ..."): that says where a monitor
listens, nothing about the two nodes, and two that do hear each other are now
neighbors. The rule still links gateways that read the same repeater, and the
nodes of a monitor that states no gateways. The MCP `grid_mesh_node` tool's
`related` loses those rows too; its `links` already list the neighbors.

## 2026-11-26 (later: mesh activity and monitor reads are apart on MCP)

### Changed: a monitor's read is no longer counted as a node's activity in the MCP mesh tools

The `grid_mesh_*` tools counted a monitor's successful login as node activity:
`state` and `last_active_at` took the latest of heard, relayed and the monitor's
read, and `last_active_was` could be `answered a monitor`. Activity is now only
what the Grid observed on the mesh (`heard` or `relayed`), the line the Grid
explorer already draws. What a monitor says stays in the row's `monitor` block.

The two fail apart, and each issue now says so:

- A node still heard or relaying whose monitor gets no answer is `active`. Its
  "Did not answer" issue adds that the node is working and that the fault may be
  the monitor or its gateway (power or internet). It no longer alarms.
- A node a monitor is reading but that is quiet or silent on the mesh keeps that
  state. Its issue adds when the monitor last read it, and it no longer alarms.
- A node both silent and not answering alarms as before.

`last_active_was` is now `heard` or `relayed` only. `/api/v1` is unchanged.

## 2026-11-26 (later: the Ebbetts Pass gates say they are seasonal)

### `chain_control` closure points at the Ebbetts Pass gates are `seasonal` and `INFO`

On the `chain_control` map layer, a closure point (`category: "closed"`)
that is a gate of the Ebbetts Pass winter closure on Highway 4 now has
`chainControl.seasonal: true`, `chainControl.closure: "Ebbetts Pass winter
closure"`, the headline `Highway 4: Ebbetts Pass winter closure` (was
`Highway 4 road closed`) and severity `INFO` (was `MINOR`). It no longer
counts as an active item in the roads domain of a place summary. The
gate's own place stays in `areaLabel`.

A gate is recognized by its highway plus either the pass named in its place
or its position between the Mount Reba turnoff and the SR 89 junction, so
the gate Caltrans moves through the season (Mount Reba Road, the east end of
Lake Alpine, Raymond Meadows on the far side) is covered. Every other
closure point is unchanged: `MINOR`, no `seasonal`.

A client that picked the gate out by `severity: MINOR` or by its headline
should read `chainControl.seasonal` instead.

## 2026-11-26

### `roadSegment.beyond[]` on events says `seasonal` and `severity`

A road event's closures past its end (`roadSegment.beyond[]`, e.g. the
Ebbetts Pass winter closure on `road:hwy4-arnold-bearvalley`) now carry
`seasonal` (`true`) and `severity` (`INFO`), the same values the
`road_segment` map layer has had on `road.beyond[]` since 2026-11-19. A
client reading the event no longer has to decide for itself that such a
closure is a standing condition.

Additive. Each road event with such a closure gets one new revision at the
deploy, with nothing else changed in it. Revisions recorded before it are
served with both fields filled in the same way (corrected later the same
day: for a few hours they read `seasonal: false` and an empty `severity`,
which was never recorded and was wrong; only a named seasonal closure has
ever been listed in `beyond`).

## 2026-11-25 (burn line workflow is manual only)

### The burn line workflow no longer runs on a schedule; no API change

The daily burn line call is made by the scheduled task alone, at 06:00
Pacific. The GitHub workflow that used to make it hourly-until-read keeps
only its manual trigger. No client needs an update: the day's reading on
`/api/v1/events?layer=burn_status` now arrives shortly after 06:00 Pacific
from one caller instead of from whichever of the two ran first.

## 2026-11-24 (burn line reader as a scheduled task)

### The daily burn line call can run as a scheduled task; no API change

Nothing in the API changes and no client needs an update. This entry is here
because of what it will do to *when* the burn-day reading arrives.

The reader that phones the county burn lines (`cmd/burn-line`, the `burn-line`
reporter on `/api/v1/sources`) has run from a GitHub scheduled workflow, and
GitHub started it hours late: the day's reading on
`/api/v1/events?layer=burn_status` (`burnStatus.burnLines[].observation`)
landed between about 8am and noon Pacific. The reader is now also built as its
own container image, and a deploy points a schedule in the hosting account at
it, so that it can be started at 06:00 Pacific with retries later in the
morning. Once that schedule is switched on, expect `observedAt` shortly after
06:00 Pacific on a normal day. The reading itself, its fields and the 36 hour
freshness rule are unchanged.

Until then the workflow's hourly schedule keeps running. Both use the same
guard (nothing before 06:00 Pacific, and a line read since 06:00 today is not
called again), so having both on does not call a line twice.
## 2026-11-24

### The burn line reader can run on AWS models (internal; no API change)

`cmd/burn-line -provider=aws` transcribes the recording with Amazon Transcribe
and reads the status with a model on Amazon Bedrock, on the process's AWS
credentials. The default is unchanged (`-provider=openai`: Whisper and
`gpt-4o`), so the scheduled workflow reads as before and `burnStatus` on
`/api/v1/events?layer=burn_status` has the same fields and meanings.
`-recording <file>` reads a saved recording without placing a call or pushing.

The reader now checks a message's dates against the day in Pacific time. A run
after 4 pm Pacific on a UTC host used tomorrow's date and could read a current
burn-day message as out of date. The one reading on record taken that late
(Tuolumne, 2026-10-14) was a suspension "until further notice", which names
no day, so no published reading is known to be affected.

## 2026-11-23

### The Ebbetts Pass winter closure is recognised when its far end draws in

From 2026-11-22 Caltrans published the closure as "from the Mt. Reba turnoff
to 2.4 mi west of the Jct of SR 89 /Ebbetts Pass/". The shortened end was read
as a different closure, so `road:hwy4-arnold-bearvalley` and the
`road_segment` layer reported Hwy 4 Arnold to Bear Valley `CLOSED` (severity
`SEVERE`) while the road was open with R2 chains. A named seasonal closure may
now stop short of its end by a configured distance, towards its start (10 mi
west for this one). The road keeps its own status and the closure is
`roadSegment.beyond` again; `beyond.to` carries the offset in Caltrans's words
("2.4 mi west of the Jct of SR 89 /Ebbetts Pass/"). No field changes.

## 2026-11-21 (later: CHP chain-control logs left out)

### CHP chain-control logs are no longer road incidents

`ROAD_INCIDENT` events no longer include CHP's chain-control logs (CHP type
"CHAINS-Chain Control"), and they no longer feed per-road status. Chain
requirements are the `CHAIN_CONTROL` events and the `chain_control` map layer,
from Caltrans. A CHP log stayed listed hours after Caltrans lifted the chains
and was placed at the CHP office rather than on the highway. Any such event
still ACTIVE is RESOLVED by the first poll after the deploy. Same fields,
same types.

## 2026-11-21 (weather recorded)

### Weather locations are recorded

`grid.weather.record` is on. Each `weather.locations` entry is a `WEATHER`
event (`weather:{location id}`, source `openweather`, listed on
`/api/v1/sources`), always `ACTIVE` and `INFO`, and
`GET /api/v1/events/{id}/samples` returns its readings in `weather`, one
sample about every 15 minutes from now on (nothing before today). The event
carries no derived state yet. It adds no OpenWeatherMap calls.

## 2026-11-20 (later: weather rounding)

### Whole-number weather values are rounded, not truncated

`GET /api/v1/conditions`: `weather[].temperatureCelsius`, `feelsLikeCelsius`
and `windSpeedKmh` are now rounded to the nearest whole number, halves away
from zero. They were truncated toward zero, so -0.9 C read 0 and 16.6 km/h
read 16. Expect values to differ by one from before, mostly below freezing.
Same fields, same types.

## 2026-11-20 (retired mesh nodes)

### Changed: a mesh node taken out of service is `RESOLVED`, and stays that way

Operators can now list a decommissioned node in the Grid's configuration
(`grid.meshcore.retired`). Its event moves to `status: RESOLVED`, keeps its
history, timeline and telemetry archive, and no advert, relay or monitor
report makes it `ACTIVE` again while it is listed. The first entry is SIERRA
Eagle One
(`meshcore:ca57b9577ee6ee8444ffaa632c1bcaab62cd1cb3f8c0d0090b55c9ded65bbb25`).

Until now a mesh node was only ever `ACTIVE` or `EXPIRED` (a provisional
prefix-keyed event aside), and an expired node could come back on a single
relay credit. A reader that lists mesh nodes with the default status filter
(`ACTIVE,SCHEDULED`), or reads the `mesh_node` map layer, needs no change: a
retired node is simply no longer there. A reader that asks for `EXPIRED` to
show nodes that have gone quiet will not see retired ones; ask for `RESOLVED`
as well if you want them.

### Fixed: a node kept present by a relay stayed `ACTIVE` across deploys

A node with a relay on record but no advert was given a fresh 14-hour presence
window every time the service restarted, so with deploys less than 14 hours
apart it never expired. SIERRA Eagle One stayed `ACTIVE` from 2026-11-18 to
2026-11-20 on one relay credit this way. Such a node now leaves when its relay
window ends (`relayPresence`, 14 hours) and expires two hours later, whatever
restarts happen in between. Expect a few mesh nodes to move to `EXPIRED` in the
hours after this deploys.

## 2026-11-20 (weather samples)

### Added, off for now: weather readings as a series, through a `WEATHER` event per location

The Grid kept no weather history: `GET /api/v1/conditions` is the latest
reading and nothing else. Behind a configuration flag
(`grid.weather.record`, **off in this release**) it now keeps every reading
of every weather location and serves the series the way it serves a road's.
Nothing changes on the API until the flag is turned on, except the two
additions to existing shapes listed last.

With the flag on:

- **One `WEATHER` event per weather location**, id `weather:{location id}`
  (`weather:bearvalley`), source `openweather`. It is a standing event:
  `ACTIVE`, `INFO`, `nature: STATE`, `category: "weather"`, headline
  "Weather at Bear Valley, CA", the location's point as its geometry, and
  attached to the location's town place. Its detail is

  ```json
  "weather": {"locationId": "bearvalley", "locationName": "Bear Valley, CA"}
  ```

  **It carries no reading and no state**, so it is written once and has no
  history yet. It is the handle the readings are read through. States
  derived from the readings (freezing, precipitation) will be added to it
  later as revisions, behind their own flag. Like every `STATE` event it is
  left out of the summary's hazard counts.
- **`GET /api/v1/events/weather:{location id}/samples`** returns the
  location's readings in the envelope road samples use: `from`, `to`,
  `maxPoints`, `bucketSeconds`, `coverage`, `gaps` and the ETag all behave
  as documented on 2026-11-19. The points are in a new list, `weather`:

  ```json
  {"at": "2026-11-20T08:00:03Z", "samples": 1,
   "temperatureCelsius": -0.62, "temperatureCelsiusMin": -0.62, "temperatureCelsiusMax": -0.62,
   "feelsLikeCelsius": -5.4, "feelsLikeCelsiusMin": -5.4, "humidityPercent": 93,
   "windSpeedKmh": 16.6, "windSpeedKmhMax": 16.6, "windGustKmhMax": 41.8, "windDirectionDegrees": 250,
   "visibilityKm": 0.8, "visibilityKmMin": 0.8,
   "rainMmPerHour": null, "rainMmPerHourMax": null, "snowMmPerHour": 1.27, "snowMmPerHourMax": 1.27,
   "conditions": [{"weatherMain": "Snow", "weatherDescription": "light snow", "samples": 1}]}
  ```

  - **Figures are as OpenWeatherMap reported them, with decimals.**
    `/api/v1/conditions` goes on serving whole numbers, so the latest sample
    and the conditions entry of one reading can differ by up to a degree.
  - **`null` is "not reported", never 0.** OpenWeatherMap reports a gust only
    where it has one and leaves rain and snow out when it reports none. A
    figure counts only the readings that carried it.
  - **In a bucket** the plain field is the mean, `...Min` and `...Max` the
    extremes, `windDirectionDegrees` the direction of the mean wind vector
    (`null` when calm), and `conditions` every condition seen with how many
    readings had it, most frequent first.
  - **One sample per successful read of a location**, about every 15
    minutes, kept 400 days. A location whose read fails gets no sample, and
    after 45 minutes that is a `gap`. The series begins when the flag is
    turned on; there is nothing earlier.
- **A source row `openweather`** on `GET /api/v1/sources`. It is not
  healthy while a location's last reading is older than 1.5 times the
  refresh interval, the rule behind `conditions.weatherStatus`.

Two additions are visible with the flag off:

- **Every `GET /api/v1/events/{id}/samples` response has a `weather` key**,
  an empty list for a road, as a weather response has an empty `road`.
- **The spec** lists `WEATHER` among the `layer` filter values, `openweather`
  among `provenance.sourceId` values, and the `weather` detail block and
  `WeatherSamplePoint` schemas.

No request made to OpenWeatherMap is added: the samples are the readings the
service already takes for `/api/v1/conditions`.

### Fixed: a current-weather response with no weather in it is a failed read

An OpenWeatherMap answer with status 200 and no `main` block (or no `dt`
stamp) was read as 0 C, calm and clear, and served on
`/api/v1/conditions` as that location's weather. It is now a failed read:
the location keeps its previous reading and `weatherStatus` follows its age,
as with any other failure.

## 2026-11-20 (meshrelay v0.15.0)

### BREAKING: mesh relay tokens are `admin` or `host`; `operator` and `agent` tokens are refused

The mesh relay (`/mesh/relay/*`, a separate service from `/api/v1`) moves to
sierra-meshrelay v0.15.0. Nothing in the Grid API changes, and bridges need
no update: a gateway's bridge token (`smb_…`) and its pairing work as before.

- **Client tokens with the `operator` or `agent` role no longer work**, on the
  client websocket (`wss://…/mesh/relay/{gateway}`) or the API. Both answer
  `403` with "tokens with the operator role no longer work; ask a SIERRA admin
  for a new one". These tokens could open every gateway.
- **New: host tokens** (`smh_…`, role `host`), which open **one** gateway
  through `meshbridge connect` and nothing else: no API, no preempting. They
  are named `<gateway>.<label>`, expire (180 days by default), are limited to
  5 per gateway, record their last use, and are revoked when the gateway's
  bridge token is rotated or the gateway is re-paired or removed. An admin
  issues one with `meshbridge admin access grant <gateway> <label>`.
- **Every relay API route now needs an `admin` token**, reads included
  (`GET /mesh/relay/api/gateways`, `/gateways/{name}`, `/leases`, `/metrics`).
  New admin routes: `POST /clients` takes `gateway`, `label`,
  `expires_in_days` and `note`; `PATCH /clients/{name}` turns a retired-role
  token into an admin token; `GET /clients` lists expiry, last use and issuer.
- An expired token gets `401` "this token has expired", and its lease ends
  when it expires.
- **Public status** (`GET /mesh/relay/api/status`, unchanged in shape):
  `in_use_role` is now only `operator` (a person: an admin or the host) or
  `agent` (an automated read). It no longer says `admin`, so the page never
  tells which kind of person is on a node.

**Migration:** if you hold an `operator` or `agent` relay token, ask a SIERRA
admin either to make it an admin token (the token itself stays the same) or to
issue you a host token for your gateway. Code that read relay status with a
non-admin token should use the public status route instead.

## 2026-11-20 (mesh tools on MCP)

### Added: five MCP tools for the radio mesh

The MCP server at `/mcp` had no tool about the MeshCore mesh: an assistant
could only page through `grid_events layer=mesh` and read raw node records. It
now has:

- **`grid_mesh_status`**: the mesh around a place. How many nodes were heard
  recently, which are quiet, silent or have no activity on record and since
  when, which did not answer the monitor that logs in to them, low batteries,
  and whether the Grid's own mesh feed and monitors are reporting. With no
  `location` it covers the Ebbetts Pass area plus every monitored node
  wherever it is (the relay's gateways); a town, address or `lat,lng` lists
  the nodes within `radius_km` with distances. `show` is `attention` (default),
  `all`, `monitored` or `gateways`.
- **`grid_mesh_node`**: one node by name, short id (the first 8 characters of
  its public key), key prefix, key or event id. Its activity clocks with ages,
  the monitor's last reading with its age, the gateway it is read through, its
  recorded changes, and the links to its neighbours (traffic, best SNR, a
  strength band, last seen, distance). A name that matches several nodes
  returns them as `candidates` and reads none.
- **`grid_mesh_path`**: a route between two nodes or places, hop by hop, with
  each link's figures and a second route that avoids the first one's relays.
- **`grid_mesh_telemetry`**: a monitored node's battery, temperature and
  noise-floor trend (first, last, min, max, change, at most 12 bucketed means),
  reboots, receive-error share and the newest reading.
- **`grid_mesh_changes`**: nodes first recorded, expired, active again, or
  read through a different gateway over the last hours, and which went quiet.

What they will not say: **a node is never "down"**. The Grid hears the mesh
through community brokers and a few gateways, so a node is `active` (heard,
relayed or read by a monitor within 12 h), `quiet` (to 48 h), `silent`
(longer) or `unknown` (no activity on record); a monitor is `answering` or got
`no_answer`; a reading older than a day is given with its age and judged by
nobody; and when the `meshcore` source is not OK the summary's `health` is
`unknown`, because a deaf Grid and a quiet mesh look alike. A path is an
inference from links observed carrying traffic: `found: false` is "no path
observed", and a path found is not a promise of delivery.

`initialize`'s instructions, the `grid://reference` resource, the setup page,
`llms.txt` and the OpenAPI description of `/mcp` list the new tools.

### Added: `GET /api/v1/mesh/path`

A route between two nodes over the relay links of `/api/v1/mesh/links`:

```
GET /api/v1/mesh/path?from={publicKey}&to={publicKey}&window=72h
```

`from` and `to` each take 1 to 16 full public keys, comma-separated, and the
search runs from any node of one side to any node of the other. The response
has `found`, `path` and `alternate` (each `{hops, nodes[], links[]}` or
`null`), `linkCounts` (each requested node's links in the window), `nodes`
(name, type, status, activity clocks and position of every node mentioned) and
`basis`, a sentence on what the answer rests on. The route prefers fewer hops;
a link last seen over 24 hours ago, or seen fewer than 3 times, counts as half
a hop more. Only repeaters, room servers and relays the Grid has no record of
are passed through. `alternate` shares none of `path`'s relays.

It is an inference. Links are learned only from packet paths the Grid could
resolve without guessing, so real links are missing, and `found: false` does
not mean there is no path. Show `basis` with any route you display.

### Added: `/api/v1/mesh/links?node=` returns one node's links, with names

`GET /api/v1/mesh/links?node={publicKey}` returns only the links that end at
that node, most recently seen first, and two members the whole list does not
have: `node` (the key, normalized) and `nodes`, the same per-node object as on
`/mesh/path`. It answers "what does this node hear" without downloading the
whole edge list (about 1 MB) and joining it to the node records. `node` must
be a full 64-character key (a `meshcore:` prefix is accepted); a key prefix is
a `400`.

**Without `node` nothing changes**: the same body, the same `ETag`.

### Fixed: MCP search by the start of a node's public key found nothing

`grid_search`, `grid_events` and `search` describe finding a mesh node by "the
start of its public key", and a short id such as `cb0c0579` returned no hits:
the index holds a key as one word and matches the start of a word only for a
query marked as still being typed. The tools now send a single run of 4 or
more hex characters with `q_typing=true`. The HTTP API is unchanged: pass
`q_typing=true` yourself to match a key prefix.

### Changed: MCP `grid_search` and `fetch` on a mesh node

A `grid_search` hit of kind `MESH_NODE` now says `next: grid_mesh_node node=…`
(it said `grid_event id=…`). `fetch` on a mesh node returns its last activity,
state and monitor reading as text; it used to print the record's `observedAt`
as "Observed", which is not when the node was last heard.

## 2026-11-20

### Fixed: a page on another origin can use `ETag` and `If-None-Match`

The API has sent validators since 2026-11-12, but its CORS answers kept them
from scripts in a browser: the preflight did not allow the `If-None-Match`
request header, so a `fetch` that set it was blocked before it was sent, and
no response header was exposed, so `response.headers.get("ETag")` was `null`
on a cross-origin page. Both are fixed, on every route:

- the preflight answers `Access-Control-Allow-Headers: Content-Type,
  X-Requested-With, X-Csrf-Protection, If-None-Match`;
- every response, the `304` included, answers
  `Access-Control-Expose-Headers: ETag, Retry-After`, so a page can also read
  how long to wait on a `503`.

Nothing else moves: `Access-Control-Allow-Origin` is still `*`, `GET` is
still the only method allowed cross-origin, and the validators themselves are
unchanged. Clients outside a browser were never affected. A browser client
that already sends `If-None-Match` (the TypeScript SDK's `etag` option) starts
getting `304`s with no change on its side.

## 2026-11-19 (MCP setup page)

### Added: `/mcp` shows setup instructions to a browser

Opening <https://data.sierragridteam.org/mcp> in a browser now returns a page
with the steps to add the server to Claude, ChatGPT and Gemini, linked from
the landing page and `llms.txt`. It used to answer `405`.

**MCP clients see no change.** The page is served only to a `GET` (or `HEAD`)
whose `Accept` names `text/html` and does not name `text/event-stream`. Every
`POST`, and every `GET` that asks for an event stream, for `*/*`, or for
nothing in particular, is answered as before: JSON-RPC over `POST`, `405` with
`Allow: POST` otherwise. `GET` responses now carry `Vary: Accept`, and the
`405` text also says where the instructions are.

The OpenAPI description of `/mcp` gains the `GET` operation and lists the
`grid_search`, `search` and `fetch` tools, which it had been missing.

## 2026-11-19 (chains on the road event)

### A monitored road's event records the chain requirements on it: `roadSegment.chains`

The stored event of a monitored road (`road:{id}`, layer `ROAD_SEGMENT`)
recorded when the road closed and reopened, and nothing about chains: through
the storm of 2026-11-18 the event of Hwy 4 Arnold to Bear Valley read "open"
under R2. It now records them, beside the status and not as one. Additive:
`roadSegment.status` and the event's `severity` are as they were, and a road
under chains is still `OPEN`.

- **`roadSegment.chains[]`**: one entry per chain-control stretch on the
  road, highest level first:

  ```json
  {"level": "R2", "eventId": "cc:hwy4:r2"}
  ```

  `eventId` is the stretch: its `chain_control` map feature and its stored
  event, which have the extent, the signs and when it began. The stretches
  are the ones `road.chains` lists on the `road_segment` map layer, by the
  same rule. Empty when Caltrans reports none.
- **`headline`** says it: "Hwy 4 Arnold to Bear Valley: open, chains required
  (R2)" (the highest level on the road). A road with no chains reads as
  before.
- **`category`** of a road event is its state in one word: `open`, `chains`
  (open, under a chain requirement), `restricted`, `maintenance` or `closed`.
  **If you match on `category: "open"` to mean "the road is open", match on
  `roadSegment.status` instead**: an open road under chains is now `chains`.
  A restricted or closed road under chains keeps its status as the category
  and has the chains on `roadSegment.chains`.
- **Revisions.** One when a requirement starts, ends or changes level on the
  road (or moves to another stretch id), none when a stretch only grows or
  shrinks. Started or raised is recorded at once; lifted or lowered once a
  second refresh agrees (about 15 minutes), like a reopening.
- **Unknown is not "none".** While the chain-control read cannot say (one of
  Caltrans's two sources down, an unreadable sign on the highway), the event
  keeps the chains it has. On the map layer `road.chains` is absent then; on
  the event the list is the last known state. The `caltrans-cc` source says
  when that read is failing.
- **Timeline** (`GET /api/v1/events/{id}/timeline`): entries with `field:
  "chains"`, labelled "Chains R2" and "Chains lifted", `before` and `after`
  the highest level or `none`.
- **Related** (`GET /api/v1/events/{id}/related`): a road lists the stored
  stretches it is under, and a stretch the roads it is on, under the new
  rule `road-chains` (HIGH).
- History starts with this release. Revisions before it carry no chains,
  whatever the road was under: read the `chain_control` events for those.

## 2026-11-19 (forecasts after a deploy)

### Fixed: `GET /api/v1/conditions` had no forecast for minutes after each deploy

A new process answered `forecast: []` (with `weatherStatus: OK`) until its
first background refresh had finished the roads and reached the forecasts.
The forecasts are now read from NWS as soon as the process starts, apart
from the road refresh, so the gap is the few seconds those calls take. An
empty `forecast` can still happen in that short window, or when NWS is down
with nothing cached: treat it as "not available", as before.

## 2026-11-19 (chains on roads)

### Road segments say which chain requirements are on them: `road.chains`

In a storm a monitored road such as `road:hwy4-arnold-bearvalley` is `OPEN`
while Caltrans requires chains on most of it. That is right: chains do not
change a road's status. But nothing on the road's own feature said so, and
each client had to work out which `chain_control` stretch lies on which road.
The `road_segment` map layer now states it. Additive: `status`, `severity`
and `headline` are as they were, and so are the `chain_control` layer and the
stored events.

- **`road.chains[]`**: one entry per chain-control stretch (R1, R2, R3; not
  closures, not truck or hold levels) that lies on the road, highest level
  first, then by `eventId`:

  ```json
  {"level": "R2", "eventId": "cc:hwy4:r2",
   "headline": "Hwy 4 chains required, Mill Creek to Mount Reba Road (R2)",
   "from": "Mill Creek", "to": "Mount Reba Road",
   "since": "2026-11-18T08:53:41-08:00", "inferred": false}
  ```

  Every value is the stretch's own, the `chain_control` feature with that id
  (`eventId` is its id, `since` its `effective`, `from` and `to` its
  `chainControl.from.place` and `to.place`). The stretch is not clipped to the
  road: `from` and `to` can lie past the road's ends.
- **Absent is not empty.** `chains` is absent when it is not known: the
  chain-control read failed, came from one of Caltrans's two sources only, or
  has a sign on the road's highway whose status or position could not be
  read; or the road has no measured route yet. `"chains": []` is Caltrans
  reporting no chain requirement on this road. Render absent as "unknown",
  never as "none".
- **Which stretch is on which road.** Same highway (Hwy 4 is never Hwy 49),
  and either one of the stretch's signs stands within 250 m of the road's
  line, or none does but its signs stand past both ends of the road. A
  stretch that runs on past one end of a road and covers less than 1 km of
  it is not on it: R2 from Blue Lake Springs up is on Arnold to Bear Valley
  and not on the last 170 m of Murphys to Arnold. A single sign within 250 m
  of where two monitored roads meet is on both.
- The entry and the `chain_control` layer are separate reads of Caltrans,
  each kept for up to 5 minutes, so one can show a change up to 5 minutes
  before the other.

Migration: none needed. A client that matched `chain_control` features to
roads itself can read `road.chains` instead.
## 2026-11-19 (road status)

### Fixed: a road no longer reads OPEN because a Caltrans or CHP read failed

On 2026-11-18 the monitored road `road:hwy4-arnold-bearvalley` alternated
`CLOSED` and `OPEN` for five hours (revisions 4 to 9). Each `OPEN` revision
had also lost the Ebbetts Pass winter closure (`roadSegment.beyond`), which
Caltrans was listing the whole time: the read of its road-conditions page had
come back with nothing, and that counted as "no conditions". A failed CHP
read was treated the same way.

- When the road-conditions page of a highway or the CHP incident feed cannot
  be read, road status is worked out from the last good read of it: for up to
  two hours for road conditions (Caltrans edits them rarely, and the page was
  unreadable for up to an hour at a time that day), and for up to twice
  `roads.refreshInterval` (30 minutes) for CHP incidents. After that the road
  set is not refreshed at all, and monitored-road events keep their state.
- A response that is not a road-conditions page (an error page, an empty
  body) is a failed read, not an empty one. A real page that lists nothing
  for the highway is still "no conditions".
- `GET /api/v1/sources`: the `roads` row is `STALE` or `UNAVAILABLE` while an
  input is failing, and its `lastError` says which and since when, e.g.
  "road segments: road conditions for Hwy 4 unavailable since 17:05Z; last
  good read used (HTTP error 503 fetching road conditions for highway 4)".
  Before, `roads` stayed `OK` through these failures.

No field or value changed. The revisions recorded on 2026-11-18 stay in the
event's history.

### Fixed: a CHP incident on a road beside a highway no longer sets the highway's status

On 2026-11-18 `road:hwy49-angels-sonora` read `RESTRICTED` and then `CLOSED`
for 75 minutes (revisions 6 and 7) because of CHP incident `chp:261118MR0292`,
"21151 Old Sonora Columbia Rd": a county road, closed for a downed power pole,
82 m from the Hwy 49 line. Any CHP incident within 100 m of a monitored road
counted as on it.

A CHP incident now sets a monitored road's status, and is listed in
`road.statusCauses[]` / `roadSegment.causes[]`, only when it is on the highway
itself: CHP's own location text names the route ("Sr49 / Reynolds Ferry Rd"),
or its point is within 25 m of the road's line. Any other incident within
100 m is near the road and sets nothing. The incident's own event
(`layer=road_incident`) is unchanged. Lane closures and Caltrans road
conditions are unaffected.

One consequence to know: a CHP incident on the highway that CHP locates by a
street address without the route number, and places more than 25 m off the
line, no longer sets the road's status.

## 2026-11-19 (seasonal closures)

### Changed: a seasonal closure past a road's end is INFO and marked `seasonal`

`road.beyond[]` on the `road_segment` map layer (the Ebbetts Pass winter
closure past Bear Valley) was rated `SEVERE`, so it led the place summary's
roads domain, and every client's "highest severity" list, from November to
May. It is the road's yearly state, not today's news.

- `road.beyond[].severity` is now `INFO` (`severityRank` 0), and each entry
  has `seasonal: true`. Its `status` is still `CLOSED`.
- The place summary no longer counts or lists it: the roads domain's
  `activeCount`, `highestSeverity` and `headlines`, and with them
  `severityCounts` and `mode`. The headline id `road:{segment}:beyond-{index}`
  no longer appears while the closure is seasonal.
- Still reported: `road.beyond[]` on the map layer, and the monitored road's
  event (`roadSegment.beyond`, headline "...: open; Ebbetts Pass winter
  closure in effect").

Migration: a client that ranked this closure down or worded it specially can
stop; a client that wants to show it reads `road.beyond[]` and `seasonal`.

## 2026-11-19 (later still)

### Monitored roads say what set their status: `roadSegment.causes`, the description, related events

A monitored road's event (`road:{id}`, layer `ROAD_SEGMENT`) read "Hwy 4
Murphys to Arnold: closed" and nothing else, while the `road_segment` map
layer knew the closure was CHP incident `chp:261118ST0331`. The event now
carries it. Additive: no existing field changes, and the place summary and
the map layer are as they were.

- **`roadSegment.causes[]`**: what a `CLOSED` or `RESTRICTED` status was read
  from. Each has `status` (`CLOSED` or `RESTRICTED`, what that item set),
  `source` (`incident`, `lane_closure` or `road_condition`), `eventId` (the
  Grid event it is: `chp:{log number}` for a CHP incident, the same id as
  `road.statusCauses[].eventId` on the map layer; an empty string otherwise)
  and `text` (Caltrans's highway-conditions text for a `road_condition`; an
  empty string for an incident or a lane closure, whose wording on the roads
  service is written by a model: read the linked event). Empty for an open
  road. Ordered closures first, then by source, event id and text.
- **`description`** of the road's event is the text of its `road_condition`
  causes (a blank line between two), and stays an empty string when there
  are none. The headline is unchanged.
- **`GET /api/v1/events/{id}/related`** links a road and each stored event
  its causes name, both ways, under the new rule `road-status-cause` with
  `RELATION_HIGH`: the road lists the incident ("Set this road's status:
  closed") and the incident lists the road ("This road's status (closed) was
  set by this report"). The link follows the road's current causes and ends
  when the cause does. A cause whose event is not stored is not listed.

Causes are part of the road's recorded state, so a change of causes is a
revision even when the status does not move (closed for a fire, then closed
for snow). A cause appearing is recorded at once; a cause no longer reported
is dropped once a second refresh agrees, like a reopening. **Expect one new
revision on each road that is closed or restricted at the first refresh
after this deploys**, as its stored event gains its causes; open roads write
nothing. The event's timeline has no entry of its own for a change of causes
yet: such a revision is counted in "N changes since" and is in
`/events/{id}/history`.

## 2026-11-19 (later)

### Fixed: Hwy 4 Arnold to Bear Valley read CLOSED for the Ebbetts Pass winter closure

From 2026-11-17 23:35Z the monitored road `hwy4-arnold-bearvalley` (the
`road_segment` map layer, the `road:hwy4-arnold-bearvalley` event and the
place summary's roads domain) read `CLOSED`, on and off, while the road was
open with chains required. Caltrans had reworded the seasonal closure past the
road's end as "closed from the Mt. Reba turnoff to ...", and the period in
"Mt." kept it from being recognised as the named seasonal closure, so it was
put on the segment. An abbreviation's period is now ignored. The closure is
reported in `road.beyond` again and the segment keeps its own status. The
event's history keeps the false revisions it recorded.

## 2026-11-19

### BREAKING: event samples are shaped for a chart

`GET /api/v1/events/{id}/samples` shipped on 2026-11-17 returning every stored
row of a monitored road. It now answers a bounded number of points, says what
the window holds and where it has holes, and no longer reports a travel time
for a closed road. **`GET /api/v1/roads/{road}/history` is unchanged**: the
same rows, the same shape, no ceiling. A client that wants the raw rows reads
that.

What moved, for a client of the 2026-11-17 shape (`eventId`, `layer`, `from`,
`to` are as before):

- **`road[]` is a list of points, not rows.** A point has `at`, `samples`,
  `status`, `congestion`, `durationMinutes`, `durationMinutesMin`,
  `durationMinutesMax`, `delayMinutes` and `delayMinutesMax`. `at`, `status`
  and `congestion` read as before when a point is one sample.
  `durationMinutes` and `delayMinutes` are now numbers with one decimal
  (`28.4`), not integers: a generated client's type changes.
- **New request parameter `maxPoints`** (default 500, above 2000 is read as
  2000, below 1 or not a number is a 400). A window holding more samples than
  that is answered in buckets, so the default week of one road (about 670
  samples) is now about 336 half-hour points. Pass `maxPoints=2000` to get a week
  sample by sample.
- **`bucketSeconds`** is 0 when each point is one sample (`samples: 1`, and
  the minimum, maximum and value are equal). Otherwise it is the width of a
  bucket: the narrowest of 5, 15 and 30 minutes, 1, 2, 3, 6 and 12 hours and
  1 day that brings the answer to `maxPoints` or fewer, then the fewest whole
  days. A bucketed point's `at` is the bucket's start, `samples` how many
  samples it holds, `durationMinutes` and `delayMinutes` their mean,
  `status` the most restrictive among them (CLOSED, then RESTRICTED, then
  MAINTENANCE, then OPEN) and `congestion` the worst. Buckets are aligned to
  the Unix epoch, so a bucket starts at the same time whatever window asked
  for it; the first point's `at` can therefore be earlier than `from`, and the
  first and last buckets hold only the samples inside the window.
- **A closed road has no travel time.** The router goes on answering for a
  closed segment (27 to 30 minutes on a closed pass), and the old shape passed
  that on. A sample taken while the status was CLOSED now contributes nothing:
  a closed point's `durationMinutes`, its minimum and maximum, and both delay
  fields are `null`, and a bucket averages only its samples that were not
  closed. `null` also still means a refresh that had no travel time. Draw
  nothing for `null`; never 0.
- **`coverage`** `{first, last, samples}`: the first and last sample in the
  window and how many it holds, before bucketing (`null`, `null`, `0` for an
  empty window).
- **`gaps`** `[{from, to}]`: stretches of the window without samples, oldest
  first. Two consecutive samples more than 45 minutes apart (three sampling
  intervals) are a gap; so are the stretch from `from` to the first sample and
  from the last sample to `to` (to now, when `to` is in the future). An empty
  window is one gap. Break the line there: before this, a chart joined across
  an outage.
- **Conditional GET.** The response carries an `ETag`; `If-None-Match` answers
  304 until a sample lands in (or leaves) the window. A window ending now
  also revalidates every 15 minutes, because its trailing gap grows.

Unchanged: an event on a layer without samples, or an unknown id, is 404;
`from` not before `to` is 400; the default window is the 7 days before `to`.
Other layers' series will arrive as further lists beside `road`, in the same
envelope.

## 2026-11-18

### `Event.subhead`: what tells two events with one headline apart

Additive; nothing existing changes, and a client on an older SDK is
unaffected (it does not read the field).

The weather service issues one product as several alerts, typically one per
elevation band, and their `headline` is the same line: on 2026-11-17 two
`WEATHER_ALERT` events for Ebbetts Pass both read "Winter Storm Warning", one
for 3000 to 5000 ft and one above 5000 ft. `headline` stays as it is.

- **`Event.subhead`** (string, always present) is a short line saying what is
  particular to this event among events with the same headline, and `""` when
  there is nothing to add. Show it beside the headline in any list.
- Today only NWS alerts carry one, and only while another alert of the same
  product (`category`) is in effect. It is AI-written when
  `enhancement.fields` lists `subhead` (at most 60 characters, for example
  `1 to 3 ft above 5,000 ft`), and otherwise the alert's own zone names for the
  zones the Grid covers (for example `Sierra Nevada of Calaveras and Tuolumne
  Counties Between 3000-5000 ft`, up to 160 characters).
- It is derived text, like `summary`: a change to it alone does not create a
  revision or move `observedAt`. It does move the ETag of the event and of
  lists of its layer.
- **`properties.subhead`** carries the same value on `weather_alert` map
  features, beside `summary`; the key is absent when the event has none.
- Search matches it.

## 2026-11-17 (later still)

### Monitored roads are recorded

`grid.roadSegments.record` is on. Each monitored road is a `ROAD_SEGMENT`
event (`road:{road id}`, source `roads`, listed on `/api/v1/sources`),
revised when its status or a seasonal closure past its end changes, and
`GET /api/v1/events/{id}/samples` returns its travel-time series. They are
standing state (`nature: STATE`): always `ACTIVE`, in every list for their
places. See "Monitored roads are events" below.

### Burn-line calls are kept as readings

`grid.readings.enabled` is on. A call to a county burn line that repeats the
answer is now a revision of kind `READING` on the county's burn event, where
it used to overwrite the previous call. History returns changes unless asked
(`?kind=READING`), so default history is unchanged. Two things move: a burn
event's `revision` increases with each call, and its `observedAt` moves only
with a revision (it used to follow the hourly check). See "Revisions have a
kind" below.

### Chain requirements are recorded

`grid.chainControl.record` is on. Each stretch of highway under a chain
requirement that has a sign inside a coverage area is a `CHAIN_CONTROL` event
(source `caltrans-cc`, listed on `/api/v1/sources`), with the id of its
feature on the `chain_control` map layer. See "Chain requirements are events"
below. The place summary does not count them; its roads domain still reports
chain controls from the live layer.

### Source health history is on

`grid.sourceHealth.enabled` is on. From this deploy the Grid keeps one
`SOURCE_HEALTH` event per upstream feed (`source:{id}`), and `/api/v1/sources`
lists the `grid` row (kind `INTERNAL`) that owns them. See "Source health has
a history" below for the shape. Each feed's first revision is written at its
first poll after the deploy, and its `since` is when recording began.

## 2026-11-17 (later)

### Revisions have a kind: `CHANGE` or `READING`

Until now the Grid kept history for one thing: a change in an event's content
or status. A reading that confirmed the state was written over the last one.
A county burn line that says "not a burn day" three days running left one
revision, and the three calls were gone.

- `EventRevision.kind` is `CHANGE` (what every revision has been) or `READING`:
  a reading with content of its own arrived and the state held. The snapshot
  is the event as it stood with that reading. Never unspecified.
- `Event.readings` counts an event's `READING` revisions, so
  `revision - readings` is its number of changes.
- `GET /api/v1/events/{id}/history` and `GET /api/v1/history` take `kind`
  (`CHANGE`, `READING`, repeated or comma-separated). **The default is
  `CHANGE`**, so a client that does not ask sees what it sees today. `q` with
  `kind=READING` is a 400: text search is over changes.
- `GET /api/v1/stats` reports `changes` and `readings` beside `revisions`,
  overall and per layer.
- `GET /api/v1/events/{id}/timeline` reads changes, counts changes in "N
  changes since" (it said "revisions"), diffs burn status (`permission`,
  `burnDay`, `calfireStatus`, which it never did), and lists up to 50 readings
  as `TIMELINE_READING` entries on the source's clock.
- The MCP `grid_history` tool takes `kind`.

Readings are written only when `grid.readings.enabled` is on, and it ships
off. Today one layer records them: `BURN_STATUS`, one per call to a burn line.
Two things to know once it is on, neither a shape change:

- Revision numbers in default history can skip (3, 7, 12): the numbers
  between are readings.
- A burn event's `revision` moves with each call, and its `observedAt` moves
  only with a revision, like every other layer's. It used to follow the hourly
  check. For "when was this last checked" read
  `burnStatus.burnLines[].observation.observedAt` and
  `burnStatus.calfireObservedAt`, as before.

### Source health has a history: the `SOURCE_HEALTH` layer

`GET /api/v1/sources` says whether a source is healthy now. Nothing said when
it was not, so a quiet week in an event's history could mean nothing happened
or that the Grid could not see.

With `grid.sourceHealth.enabled` (off as shipped) the Grid keeps one
long-lived event per upstream feed, id `source:{source id}`, layer
`SOURCE_HEALTH`: permanently `ACTIVE`, always `INFO`, in no place.
`sourceHealth` carries `sourceId`, `status`, `since`, the `error` of the
attempt that changed the status, and `lastSuccessAt`. A revision is a change
of status and nothing else, so `GET /api/v1/events/source:nws/history` is the
list of NWS outages as the Grid saw them.

- `since` is the time of the attempt that found the new status. A source goes
  from `STALE` to `UNAVAILABLE` at the first failed attempt after its stale
  window, not when the window ran out.
- The history is of changes that lasted. One failed poll that recovers at the
  next is not a revision (it shows on `/api/v1/sources` while it lasts);
  `STALE` is recorded once a source has gone two poll intervals without a
  good read.
- Feeds only. Push reporters (`alanpi`, `relay`, `burn-line`) get no event.
- These events are owned by a new source row, `grid`, of kind `INTERNAL`,
  which `/api/v1/sources` lists. It is not polled and has no health event.
- They appear in an unscoped `/api/v1/events`, in search and in the MCP
  `grid_events` tool (about twenty of them), and in no place's events or
  summary.
- History starts when the flag goes on. The first revision's `since` is that
  moment, not when the source entered its status: label it "recorded since".
- Turning the flag off ends these events (`EXPIRED`) and takes the `grid` row
  out of `/api/v1/sources`. The same holds for the chain-control and
  monitored-road layers below and their source rows.

### Chain requirements are events: the `CHAIN_CONTROL` layer

Chain controls were a live map layer only, so when a storm ended its sequence
(R1 at 14:10, R2 at 15:30, lifted at 06:00) was gone.

With `grid.chainControl.record` (off as shipped) each stretch of highway
under one requirement level is an event: layer `CHAIN_CONTROL`, source
`caltrans-cc`, id `cc:{route}:{level}` (`cc:hwy4:r2`). They are the same
stretches, with the same ids, headlines and severity, as the features of
`/api/v1/places/{place}/map/chain_control.geojson`, which is unchanged.

- `chainControl` carries `level`, `highway`, `direction`, `from`, `to`,
  `inferred` and every sign in `signs` (each with its own level, time and
  position). Times are RFC 3339 UTC.
- Appearing is revision 1. A stretch that grows or shrinks by a checkpoint is
  a revision. Caltrans lifting it is a `RESOLVED` revision. The id is reused:
  the next R2 on the same highway is the same event, `ACTIVE` again.
- A stretch is recorded from when it has a sign inside a coverage area, and
  then until Caltrans drops it, even if its remaining signs are all outside
  the area. Stretches that never enter an area have no event.
- While one of Caltrans's two feeds is down, stored requirements are left as
  they are and no new one is started; `caltrans-cc` says so on
  `/api/v1/sources`. **A change of
  level is a different event**: `cc:hwy4:r2` resolves and `cc:hwy4:r3` opens,
  so `/api/v1/history?layer=CHAIN_CONTROL&place=...` is the storm in order.
- The event's geometry is a point at the low end, like the map feature. It is
  attached to every place any of its signs is in, so `?place=` finds a
  stretch from either end.
- Stretches only. Pass-closure gates and truck or hold levels stay point
  features on the map layer.
- The place summary does not count these events: its roads domain already
  reports chain controls from the live layer. That exclusion is temporary.
- A read the Grid cannot vouch for (a district file failed, an unreadable
  sign) records what it has, marks `caltrans-cc` on `/api/v1/sources`, and
  resolves nothing.

### Monitored roads are events, and events can have samples

A monitored road's history was a table of samples: every 15 minutes, a status
and a travel time. "When did Hwy 4 close" had to be worked out from them, and
it was not in the same history as everything else.

With `grid.roadSegments.record` (off as shipped) each monitored road is one
long-lived event: layer `ROAD_SEGMENT`, source `roads`, id `road:{road id}`
(the id of its feature on the `road_segment` map layer).

- `roadSegment` carries `roadId`, `name`, `section`, `status` and `beyond`
  (named seasonal closures in effect past the segment's end, such as the
  Ebbetts Pass winter closure).
- A revision is a change of status or of those closures: the road closed,
  reopened, the winter closure took effect. Travel time, delay and congestion
  level are samples and never revise the event.
- A change that eases the road (reopened, a closure lifted) is recorded once
  a second refresh, about 15 minutes later, agrees. A closure or restriction
  is recorded at once. `observedAt` is the refresh the state was read at.
- The event is always `ACTIVE`; closed is its state, in `roadSegment.status`
  and `category`, with `severity` as on the map layer.
- No geometry. The shape is the map layer's. The event is attached to its own
  corridor place and to the places at either end.
- The place summary does not count these events; its roads domain already
  reports the roads. That exclusion is temporary.

New endpoint: **`GET /api/v1/events/{id}/samples`** (`from`, `to`) returns the
series behind an event whose layer keeps one. Today that is `ROAD_SEGMENT`:
`road[]` is the same samples as `GET /api/v1/roads/{road}/history`, which
stays. An event on any other layer answers 404.

### Every event says what kind of thing it is: `nature`

Some events are things that happen (a fire, an alert, a chain requirement).
Others are the standing state of something the Grid tracks (a mesh node, a
county's burn status, a feed's health, a monitored road): always `ACTIVE`,
revised when their state changes. Until now a client had to know which layers
were which, and each kept its own list.

`Event.nature` is `OCCURRENCE` or `STATE`, on every event the API returns. It
follows from the layer. Use it wherever a list of layers would otherwise be
hard-coded: a count of "events happening" is a count of `OCCURRENCE` events.
The place summary's hazard rollups leave `STATE` events out by the same rule.

### New enum values, declared ahead of use

`Layer` gains `SOURCE_HEALTH`, `CHAIN_CONTROL`, `ROAD_SEGMENT` and `WEATHER`;
`SourceKind` gains `INTERNAL`; `TimelineKind` gains `TIMELINE_READING`. `provenance.sourceId` gains `grid` (source health), `caltrans-cc` (chain control) and `roads` (monitored roads). No
response carries the layer or source-kind values until the flag for its layer
is on. They are published first
because a client with closed enums (the TypeScript SDK validates responses)
rejects a value it does not know. TypeScript SDK 0.5.0 and later accept
unknown enum values; a client on an older SDK, or with its own closed lists,
must update before the Grid starts writing these layers.

## 2026-11-17

### BREAKING for clients with closed enums: `calfireStatus` can be `CALFIRE_BURNING_ALLOWED`

Since 2026-11-06 CAL FIRE's burn page has said "Burning Allowed" for some
counties (Calaveras and Tuolumne among them), a wording the Grid did not
read. The county's CAL FIRE facet kept its earlier `CALFIRE_PERMIT_REQUIRED`,
carried forward, with a `calfireObservedAt` that stopped moving, while the
`calfire-burn` source read `OK`.

The Grid now reads it as `CALFIRE_BURNING_ALLOWED`: CAL FIRE is not
restricting burning in the county, and the air district's burn-day call
decides. `permission` is `ALLOWED` on a burn day and `PROHIBITED` on a
no-burn day, as with the permit statuses. It says nothing about whether a
permit is needed.

Also changed: when CAL FIRE's page answers with wording the Grid cannot read
for a county, or without that county, `calfireStatus` is
`CALFIRE_BURN_STATUS_UNKNOWN` (so `permission` is `UNKNOWN`) and the
`calfire-burn` source reads `STALE`/`UNAVAILABLE` with the wording in
`lastError`. The earlier status used to be carried forward silently; it is
now carried only while the page itself cannot be fetched.

Migration: a client that validates `calfireStatus` against a fixed list must
know the new value first (TypeScript SDK 0.5.0 or later accepts values it
does not know). Treat it as "CAL FIRE does not prohibit burning", never as
"no permit required".

## 2026-11-16

### BREAKING: Related mesh nodes follow the gateway that read them, not the whole monitor

`GET /api/v1/events/{id}/related` for a mesh node listed every node read by
the same monitor, so every gateway and shared repeater of the SIERRA relay
was related to every other, across parts of the mesh that cannot hear each
other. Relations now follow the reads the monitor states:

- `mesh-monitor-gateway`, `RELATION_MEDIUM`: a gateway and a repeater read
  through it. Reasons: "Read through this gateway" and, from the repeater, "A
  gateway this node is read through".
- `mesh-monitor-peer`, `RELATION_CONTEXT`: repeaters read through the same
  gateway ("Read through the same gateway, SIERRA Eagle Gateway"), and gateways
  that read the same repeater ("Also reads SIERRA Eagle One").

Nothing is followed further than that, so two groups with no gateway and no
repeater in common (Pinebrook, Eagle) no longer list each other. A gateway
that has read no repeater, and a repeater the relay has not read through a
published gateway, have no related events. The nodes of a monitor that states
no gateways (an operator's own monitor reading from one place) still list each
other as `mesh-monitor-peer` ("Also read by …").

Migration: none for the response shape or rule names. A client that matched
the old reason sentences ("Read by …, which listens through this gateway", "A
gateway of …", "Another gateway of …") must update them. Right after this
deploy the relay's nodes list nothing until each repeater's next successful
read (within its 30-minute cycle) reports its gateway.

### `mesh.telemetry.readVia`: the gateways a node was read through

New field on a mesh event's `telemetry`: `readVia`, the public keys (lowercase
hex) of the gateway nodes a monitor has read the node through. An empty list
for gateways, for nodes no monitor reads, and for monitors that state none.
The SIERRA relay reports the gateway that last read each shared repeater plus
any other that read it in the past 7 days, naming only gateways it publishes
as nodes. Additive; not part of the revision hash.

### A mesh node's read path is recorded per reading, and its moves are on the timeline

Additive.

- `MeshAdminTelemetry.via` (on `mesh.telemetry.admin` and on every sample of
  `GET /api/v1/mesh/telemetry`): the public key of the gateway node that
  reading was taken through, or an empty string when the monitor states none
  (always empty on samples archived before today). The archive keeps it per
  read, so the series shows which gateway each reading came through.
- `GET /api/v1/events/{id}/timeline` for a mesh node has a new entry kind,
  `TIMELINE_READ_PATH` (clock `SOURCE`, `field: "readVia"`): a monitor's read
  went through a different gateway than its previous one. `label` is "Read
  through SIERRA Eagle Gateway", `before` and `after` are the gateways' names
  (their keys when the Grid holds no node for them), `before` empty for the
  first read that stated a gateway. The 50 most recent, from the archive.
  These are not revisions: the gateway of a read is deliberately outside the
  revision hash, so a failover between two gateways does not fill a node's
  history. A client that switches on `kind` should treat unknown kinds
  generically, as before.

### Ingest: `mesh.repeater` reports take `read_via`

Each entry in a `mesh.repeater` report may carry `read_via`: a list of node
ids (public keys or prefixes, like `id`) of the reporter's own radios it has
read that node through. Optional; a monitor with one vantage point leaves it
out. Entries that are not node ids, name the node itself, or exceed 16 are
ignored with a warning. It may also carry `via`: the one of those radios that
took the reading in this entry (the read at `last_success`). See
`docs/mesh-reporter-guide.md`.

## 2026-11-15

### Text search on events and history (`q`)

`GET /api/v1/events` and `GET /api/v1/history` take a `q` parameter. Additive:
a request without `q` behaves as before, and the new response fields are
`null` or empty on it.

**What is searched.** An event's headline, location, summary, the source's
description and incident log, typed facts (incident type, cause, zone id,
closure type), mesh node names and public keys, and the source's name.

**Syntax.** Words are all required, in any order. `"quoted words"` are a
phrase. `-word` excludes. `OR` between terms starts an alternative. Words
match by stem (`flooded` finds "flooding"). A numbered road matches in any
spelling: `hwy 4`, `SR-4`, `state route 4` and `Sr4` are one road. At most 200
bytes and 16 terms; a query of only excluded or common words ("the") is a 400.
`qTyping=true` treats the last word as unfinished (`floo` finds "flooded"),
for search-as-you-type; leave it off for a finished question or a count.

**Events.** With `q` the order is newest `observedAt` first (not severity), and
the response adds:

- `totalMatches`: matching events across every page.
- `counts`: that total by `layer` and `category`.
- `matches`: keyed by event id, an excerpt showing where the text matched, as
  runs of plain text with the matched words flagged (`parts[].hit`).
- `search`: `query` (how it was read: `route4 crash`), `since` (when
  collection began) and `note`.

The other filters apply, including the status default (ACTIVE, SCHEDULED): add
`status` to search ended events. `counts=true` returns `totalMatches` and
`counts` without a text query.

**History.** `q` matches each revision's text as it stood then, so it finds
what a report once said and no longer says. Each revision gains `match`; the
response gains `totalMatches` and `search`. `collapse=event` answers one row
per event in `collapsed`: the first matching revision in full, the last one's
number and time, and how many matched. Use it for "when did this first say X,
and when did it stop".

**What a result means.** No match means no stored report's text matched, not
that nothing happened: only events collected since `search.since` are stored,
a source that was down left a gap, a revision is stored when content changes
(not on every poll), and weather readings and road conditions are not events.

**503 while the index is checked.** `q`, `counts` and `/api/v1/search` answer
503 `UNAVAILABLE` whenever the index is not known to be complete, rather than
"no matches" from a partial one. That is the first minutes after this release
deploys (the index is built then), and about a second each time the service's
writer changes, which is every deploy. Requests without them are unaffected.
Retry.

### The finder: `GET /api/v1/search`

One search box across kinds. `GET /api/v1/search?q=` returns the best few
matches of each kind, in a fixed kind order: `PLACE`, `ROAD`, `EVENT`,
`MESH_NODE`, `CAMERA`, `SCANNER`. Use it to turn a name into an id ("priest
fire", a node's name or the start of its public key, "bear valley", "hwy 4")
and then call the endpoint in the hit's `apiPath`.

- `hits[]`: `kind`, `id`, `title`, `detail`, `match` (an excerpt, as on the
  events search), `apiPath`, `url`, and `event`: for events and mesh nodes
  their `layer`, `category`, `status`, `severity` and `observedAt`; `null` for
  every other kind.
- `totals[]`: how many of each kind matched in all, zero included, so a caller
  knows when the few shown are not all.
- `unavailable[]`: kinds that could not be searched (the camera list when its
  source has never loaded). No hits of such a kind means unknown, not none.
- `search`: as on the events search.

Parameters: `q` (required, the same syntax), `qTyping`, `kind` (repeat or
comma-separate; default all), `limit` per kind (default 5, at most 20) and
`place`, which keeps only events and mesh nodes attached to a place and
cameras near it (the place, road and scanner directories are not narrowed).
Events and mesh nodes are ranked by relevance: a match in the headline,
location or an identifier counts most, and active and recent events are
raised. Events with the same headline and location (a lane closure's work
windows are one event each) are shown once; `totals` still counts every
event. Every status is searched and each hit says its own. It does not page:
for every matching event in date order with a total, use `q` on
`/api/v1/events`. 503 while the event index is being built, as there.

MCP gains `grid_search(q, kind?, limit?)`, whose hits name the tool to call
next. It also gains `search(query)` and `fetch(id)`: clients such as ChatGPT's
deep research only use tools with exactly those names and shapes
(`{results: [{id, title, url}]}` and `{id, title, text, url, metadata}`). They
are thin forms of `grid_search` and `grid_event`.

### `geometryFormat=NONE` on the history lists

`GET /api/v1/history` and `GET /api/v1/events/{id}/history` accept
`geometryFormat=NONE`, as `/api/v1/events` does: each revision's event keeps
`geometry.bbox` and `geometry.centroid` and carries no shape. They answered
400 to it before, which is what the Grid explorer's saved-updates list was
sending.

### MCP: `grid_events` and `grid_history` search text

`grid_events` takes `q` and `count`, and returns `total`, `counts`, a `match`
excerpt per row and `search`. With `q` it includes ended events unless
`status` is passed (`status: "any"` works without `q`). `grid_history` takes
`q`, `limit` and `page_token`; with `q` it answers one row per event
(`matches`) unless `every_revision` is true. The tool descriptions and the
`grid://reference` resource no longer tell a model to list broadly and filter
or count the rows itself.

## 2026-11-14 (later)

### Mesh nodes have related events: the nodes their monitor reads

`GET /api/v1/events/{id}/related` returned nothing for a mesh node. It now
lists the other nodes read by the same operator-run monitor (the id in
`mesh.telemetry.admin.reporterId`: the SIERRA relay, an operator's own
monitor), so a gateway links to the repeaters read through its relay and each
repeater links back.

- `mesh-monitor-gateway`, `RELATION_MEDIUM`: a gateway (a `companion` node, the
  radio a monitor listens through) and a node that monitor reads. Reasons:
  "Read by SIERRA Mesh Relay, which listens through this gateway" and, from the
  repeater, "A gateway of SIERRA Mesh Relay, which reads this node".
- `mesh-monitor-peer`, `RELATION_CONTEXT`: two repeaters, or two gateways, of
  one monitor ("Also read by …", "Another gateway of …").

What is claimed is only that one monitor reads both. Which gateway a repeater
was read through is not reported, so no relation says so. A node no monitor
reads has no related events, and a mesh node is never related to a fire, an
outage or a road report. These relations are structural and do not depend on
time or distance; a related node is listed whatever its status, and carries its
latest reading (`mesh.telemetry.admin`) for how recent the monitor's read is.
Radio links between nodes stay at `GET /api/v1/mesh/links`.

Additive: the response shape is unchanged and the two rule names are new values
of `rule`, which clients already treat generically.

## 2026-11-14

### BREAKING: `chain_control` is one feature per stretch of highway, not one per Caltrans sign

`GET /api/v1/places/{place}/map/chain_control.geojson` listed every Caltrans
chain-control sign as its own feature: one per checkpoint and per direction.
A single stretch of road under chains therefore arrived as many features with
one headline ("Highway 4 chain control R2", seven times), and the place
summary's `roads` domain counted and headlined each sign. In the 2026-11-13
storm `ebbetts-pass` showed 15 features from this layer for four
requirements.

The layer now has **one feature per stretch**: a run of one highway under one
level. In that storm the same place reads:

| id | headline |
|---|---|
| `cc:hwy4:r2` | Hwy 4 chains required, Poison Springs to Mount Reba Road (R2) |
| `cc:hwy88:r2` | Hwy 88 chains required, Lumber Yard to Red Lake Creek (R2) |
| `cc:hwy108:r2` | Hwy 108 chains required, Cascade Creek to Kennedy Meadows (R2) |
| `cc:hwy207:r2` | Hwy 207 chains required, Jct Hwy 4 to Mt. Reba Summit (R2) |
| `cc:10-2515` | Highway 4 road closed (unchanged) |

What changed on a chain-requirement feature:

- **`id`** is `cc:{route}:{level}` (`cc:hwy4:r2`, `cc:us50:r1`, `cc:i80:r2`).
  The per-sign ids (`cc:10-ALP-4-0.65-W-14W`, `cc:3-9110`) are no longer
  feature ids; each is `chainControl.signs[].id`. The id holds while the
  stretch grows or shrinks by a checkpoint. It changes with the level, and a
  highway with two separate stretches at one level numbers them from the west
  or south (`cc:hwy89:r2`, `cc:hwy89:r2:2`), so a split or a merge renumbers.
- **`headline`** names the highway, the requirement, the two ends and the
  level. **`areaLabel`** is the two ends ("Poison Springs to Mount Reba
  Road"), or the one place.
- **`geometry`** is still a `Point`, now at the stretch's low end (the west or
  south end, `chainControl.from`). It marks where the requirement starts, not
  its extent.
- **`effective`** is the earliest of the signs' times.
- **`chainControl.direction`** is present only when every sign in the stretch
  faces one way.
- New: **`chainControl.from`** and **`.to`** (`{place, coordinates}`),
  **`chainControl.signs[]`** (every checkpoint as Caltrans reported it: `id`,
  `place`, `direction`, `level`, `since`, `coordinates`, `source`, and for
  CWWP2 signs `county` and `postmile`), and **`chainControl.inferred`**.

```json
{"type": "Feature", "geometry": {"type": "Point", "coordinates": [-120.18315, 38.38902]},
 "properties": {
  "id": "cc:hwy4:r2", "layer": "CHAIN_CONTROL", "kind": "Chain control", "category": "r2",
  "severity": "MODERATE", "severityRank": 2,
  "headline": "Hwy 4 chains required, Poison Springs to Mount Reba Road (R2)",
  "description": "Chains or traction devices are required on all vehicles except ...",
  "effective": "2026-11-13T13:45:34-08:00",
  "areaLabel": "Poison Springs to Mount Reba Road",
  "source": {"id": "caltrans", "name": "Caltrans", "attribution": "cwwp2.dot.ca.gov"},
  "chainControl": {
    "level": "R2", "highway": "Highway 4",
    "from": {"place": "Poison Springs", "coordinates": [-120.18315, 38.38902]},
    "to": {"place": "Mount Reba Road", "coordinates": [-120.02152, 38.4816]},
    "signs": [
      {"id": "cc:10-CAL-4-56.3-E-12E", "place": "POISON SPRINGS", "direction": "Eastbound", "level": "R2",
       "since": "2026-11-13T15:29:26-08:00", "coordinates": [-120.18315, 38.38902],
       "source": "cwwp2.dot.ca.gov", "county": "Calaveras", "postmile": "56.30"},
      "... five more ...",
      {"id": "cc:10-ALP-4-2.77-W-15W", "place": "MOUNT REBA ROAD", "direction": "Westbound", "level": "R2",
       "since": "2026-11-13T13:45:34-08:00", "coordinates": [-120.02152, 38.4816],
       "source": "cwwp2.dot.ca.gov", "county": "Alpine", "postmile": "2.77"}]}}}
```

How signs become a stretch:

- Same highway, same level, and the road between them under that level.
  Where Caltrans's CWWP2 portal covers the highway (District 10), that is
  read off the signs themselves: each sign speaks for its direction of travel
  until the next sign facing the same way, and the signs reading R-0 are part
  of the picture. The R-0 sign facing the other way at the edge of a stretch
  is its exit sign, not a gap, and the pass-closure gates (which read R-0 or
  "ROAD CLOSED" beside a chain sign reading R-2) are ignored.
- **Two levels are two stretches**, even end to end: Hwy 88 was R2 from
  Lumber Yard to Red Lake Creek and R1 at Pickett's Junction, which is
  `cc:hwy88:r2` and `cc:hwy88:r1`. A driver with snow tires and no chains may
  take one and not the other.
- Districts 3 and 9 reach us through cc.kml alone, which lists active signs
  only. There, signs of one highway and level within 15 km of each other are
  taken as one stretch, and the feature says so: **`chainControl.inferred:
  true`**. Its ends are the outermost signs reported, not a confirmed
  continuous extent.
- No sign that requires chains is ever dropped. One that cannot be joined to
  anything is a stretch of its own.
- A stretch is the same feature in every place it has a sign in: the id, the
  ends and the signs do not depend on the place asked for, so `signs[]` (and
  `to`) can lie outside the place's bounds.

Unchanged: seasonal pass closures (`category: closed`, `cc:{district}-{id}`,
one Point each) and cc.kml's truck and hold levels (no `level`, INFO, one
Point each; they are not part of any stretch). cc.kml sending one of those
twice with only the message id differing (US 50 at Meyers, messages 9013 and
9014) is now one feature. `metadata.schemaVersion` stays `1`: the envelope
did not change.

**`GET /api/v1/places/{place}/summary`**: the `roads` domain's `activeCount`
counts one per stretch, and a `kind: CONDITION` headline for a chain
requirement carries the stretch's id and headline. Counts for a place in a
storm drop accordingly (15 to 5 in the example above).

**Migration.** A client that showed one marker or one line per feature needs
no change to stay correct: it shows one per stretch, at the low end, with the
ends in `headline` and `areaLabel`. A client that grouped features by
`areaLabel` or `chainControl.direction` to work out the stretch itself should
stop, and read `chainControl.from`, `.to` and `.signs[]` (it will otherwise
print the two ends as one place name). A client that stored or matched
`cc:{checkpoint}` feature ids should match `chainControl.signs[].id`. To draw
every checkpoint, plot `signs[].coordinates`; do not join them with straight
lines, which are not the road.

## 2026-11-13 (later)

### BREAKING: the Ebbetts Pass winter closure no longer closes "Arnold to Bear Valley" (`road.beyond`)

Since 2026-11-12 the `road_segment` "Hwy 4 — Arnold to Bear Valley" read
`status: CLOSED`, although the road to Bear Valley was open. The closure was
the Ebbetts Pass winter closure, which Caltrans words as "Is closed from 0.5
mi east of the Jct of SR 207 /Mt Reba Turnoff/ to the Jct of SR 89 /Ebbetts
Pass/": it starts where that segment ends. Caltrans highway-conditions text
has no position; the Grid matches it to a segment by the places it names, and
the Mt Reba turnoff and Ebbetts Pass are places it knows that segment by.

That closure is at the same place every winter, so it is now named. A closure
whose text runs from the Mt Reba turnoff (as written, or up to 2 mi east of
it) to the SR 89 junction at Ebbetts Pass leaves the segment's `status`,
`severity`, `description` and `road.statusCauses` alone, and is reported on
the segment as `road.beyond[]`:

```json
"status": "OPEN",
"severity": "INFO",
"road": {
  "roadId": "hwy4-arnold-bearvalley",
  "beyond": [{
    "name": "Ebbetts Pass winter closure",
    "status": "CLOSED", "side": "END",
    "severity": "SEVERE", "severityRank": 3,
    "headline": "Hwy 4: Ebbetts Pass winter closure (past Bear Valley) — snow",
    "source": "road_condition", "reason": "snow",
    "from": "0.5 mi east of the Jct of SR 207 /Mt Reba Turnoff/",
    "to": "the Jct of SR 89 /Ebbetts Pass/",
    "description": "Is closed from 0.5 mi east of ... - Due to snow- Motorists are advised to use an alternate route"
  }]
}
```

`side` is `END` (past the segment's destination) or `START` (before its
origin); `from`, `to` and `description` are Caltrans's own words. Ebbetts Pass
is the only named closure today.

**Nothing else changed in how conditions are matched.** Every other text that
names Lake Alpine, the Mt Reba turnoff or Ebbetts Pass still closes the
segment or marks it chains-required, as before: a closure with another start
or end, one starting west of the turnoff or more than 2 mi east of it, a
closure "at" the turnoff, and a chain requirement over the same span. That
includes the early-season wording "Is closed from 0.6 mi east of Lake Alpine
to 7.2 mi west of the Jct of SR 89 /Ebbetts Pass/", which closes the segment
as it always has.

The whole text has to be the closure and nothing more. After the end, only
this may follow, in any letter case and spacing: a county in parentheses, "24
hrs a day", "- Due to" snow, ice or weather, "- For the winter" or "- For the
season", "- Motorists are advised to use an alternate route", and a full stop.
Anything else after it (another place, a chain requirement, a second sentence,
other hours, another reason) and the segment reads closed, as before. The same
closure published twice is one `beyond` entry.

**The place summary keeps the pass closure.** `GET
/api/v1/places/{place}/summary` for a place whose map shows the segment
(one whose bounds contain either end of it, such as `ebbetts-pass`, and the
segment's own corridor) lists the closure in
the `roads` domain at its own severity: `highestSeverity: SEVERE`, and a
headline `{"id": "road:hwy4-arnold-bearvalley:beyond-0", "kind": "CONDITION",
"layer": "ROAD_SEGMENT", "severity": "SEVERE", "headline": "Hwy 4: Ebbetts
Pass winter closure (past Bear Valley) — snow"}`. The id is the segment
feature's id, `:beyond-`, and the index into its `road.beyond`. It is not a
road id: `GET /api/v1/roads/{road}/history` answers 404 for it. The headline
names the closure and not the segment, which stays `OPEN` and `INFO`.

**Migrate:** a client that read "the pass is closed" from the last segment's
`status` should read `road.beyond`, or the summary's roads headline. A segment
that is `OPEN` with a `beyond` entry is open to its end and closed past it. A
client that looks a `CONDITION` headline up by `properties.id` should cut the
id at `:beyond-`. `GET /api/v1/roads/{road}/history` records the segment as OPEN from
the deploy on; samples from 2026-11-12 to then say CLOSED.

### "Chains or snow tires are required" (R1) marks the segment

Caltrans words R1 chain control in highway-conditions text as "Chains or snow
tires are required ...". That wording was read as a notice, so a segment under
R1 by text alone kept `chainControl: NONE`. It is now `REQUIRED`.
(`chain_control` checkpoints were not affected.)

Exactly this wording sets `REQUIRED`: "chains", optionally "or snow tires" or
"or traction devices", optionally "are", then "required" ("Chains are
required", "Chains required", "Chains or snow tires are required", "Chains or
traction devices are required"), and any text containing "chain control".
These do not: "Chains are not required", "Chains are no longer required",
"chains may be required", and the same wording after "no" ("No chains or snow
tires are required"). A closure stays a closure whatever it says about chains.
A restriction ("1-way controlled traffic ...") that also says "chains or snow
tires are required" stays `RESTRICTED`; one that says "chains are required" is
read as a chain requirement, as it always was.

**Changed value:** "No chains required" and "No chains are required" used to
set `REQUIRED`; they are notices now.

### `chain_control` closure points name their highway and place again

Caltrans changed the markup of its chain-control file, and the seasonal pass
gates reached the `chain_control` layer as a bare `headline: "road closed"`
with no highway, place or time. They are read again: `headline` "Highway 4
road closed", `areaLabel` "EAST END OF LAKE ALPINE - EBBETTS PASS",
`description`, `effective`, and `chainControl.highway`. Chain controls that
come from the same file (outside Caltrans District 10) get their level,
highway and place back the same way. A closure is recognised by its marker
style, its "Road Closed" header or a text that is exactly "Closed to
traffic.", any one of them, so a change to one does not turn a gate into a
chain control with no level.

**Changed value:** the `id` of features that come from this file is now
`cc:<district>-<message id>` (`cc:10-2515`), because Caltrans numbers its
messages per district and two districts could share `cc:<message id>`. It was
`cc:<message id>` under the old markup and `cc:<lat>,<lng>` since the markup
changed; `cc:<lat>,<lng>` remains the id of an entry with no district or no
message id. Checkpoint ids (`cc:10-ALP-4-0.65-W-14W`) are unchanged.

## 2026-11-13

### The Grid moved to a new AWS account (no API change)

`data.sierragridteam.org` is now served from the Sierra Grid account on
PostgreSQL (RDS) instead of SQLite on EFS in the previous account, with the
mesh relay on DynamoDB. The hostname, the API surface and every response are
unchanged, and the full event history was carried across. What a consumer may
notice: the hostname's addresses changed (the record is now a CNAME to a new
load balancer; do not pin IPs), responses are faster (a 200-event page in
tens of milliseconds server-side instead of seconds), and the former name
`info.ersn.net`, deprecated since 2026-07-06, no longer resolves at all: use
`data.sierragridteam.org`.

## 2026-11-12 (later still)

### A retired weather alert names the alert that replaced it

`WeatherAlertDetail` has a new optional field, `replacedByEventId`: the event id
of the alert that replaced this one (for example `wx:urn:oid:...`). It mirrors
NWS's own `replacedBy` and the CAP `references` of the newer message. It is set
only when the alert was retired (`status` `RESOLVED`) because a newer alert in
the feed referenced it, and it appears on the revision that retires the alert and
every later one. It is empty on every other alert, including one NWS cancelled
or that simply lapsed. Additive; no client change needed. Clients that merge a
superseded alert into its successor's card can follow the id.

## 2026-11-12 (later)

### The explorer pages leave data.sierragridteam.org; `/` is a page for API consumers

The embedded explorer site is removed from this service. Browsing the data
(events, map, places, sources, history, mesh) moves to the separate explorer
at <https://grid.sierragridteam.org>. What remains on this host besides the API:

- `/` is a short overview for people and agents building on the API: what the
  service is, its conventions, three `curl` examples, and a prompt to hand an
  LLM agent. Plain HTML, no build step; the copy button is the only script.
- `/llms.txt` (new) is the same overview in the
  [llms.txt](https://llmstxt.org/) format, as `text/plain`.
- `/changelog` still publishes this file, now rendered by the server.
- `/docs`, `/mcp-guide`, `/events`, `/event`, `/map`, `/places`, `/sources`,
  `/history`, `/roads`, `/mesh` and `/relay` now answer `404`, and the 404 page
  links the explorer and the OpenAPI spec. The OpenAPI spec is the reference
  until a fuller documentation site exists; its `externalDocs` now points at
  `/`. The `/relay` page is gone, but the relay's public status API
  (`GET /mesh/relay/api/status`) is unchanged.

**No API change.** `/api/v1/*`, `/api/openapi.json`, `/mcp`, `/livez` and
`/readyz` behave exactly as before.

## 2026-11-12

### Conditional GET and `Cache-Control: public, max-age=30` now reach clients

The `/api/v1` RPCs have always computed an `ETag` and a `Cache-Control`
header, but the gateway dropped both before the HTTP response, so no client
ever received them. They are now sent:

- Every GridService response (`/api/v1/events`, `/places`, `/sources`,
  `/conditions`, ...) carries `Cache-Control: public, max-age=30`. A browser
  or proxy may now reuse a response for up to 30 seconds without asking
  again. If a page must show a change sooner, send `Cache-Control: no-cache`
  on the request or revalidate (below).
- The RPCs with a validator also carry a weak `ETag`: the event list, event
  detail, an event's history, timeline and related events, `/history`,
  `/places`, `/places/{place}` and `/cameras` (when the camera directory is
  configured). Send it back as `If-None-Match` and an unchanged resource
  answers `304 Not Modified` with no body (the same `ETag` and
  `Cache-Control` headers). Every instance of the service returns the same
  tag for the same data.
- A stray `Grpcgateway-Content-Type: application/grpc` response header is
  gone.

No client change is needed; clients that ignore these headers behave as
before, except for caching that honours `max-age`.

### Ingest: any instance accepts a report; 503 with Retry-After during a handover

`POST /api/v1/ingest/{stream}` can now land on any instance of the service.
The instance that holds the writer role keeps the report; any other forwards
it unchanged (same token, same body) and returns that instance's answer, so a
reporter sees the same `202`/`204`/`4xx` as before. While no instance holds
the writer role, which happens for well under a few seconds during a deploy,
the answer is `503` with `Retry-After: 2` and the usual JSON error envelope
(`code` 14, `UNAVAILABLE`). Retry after that many seconds; reporters that
already retry on `503` need no change.

## 2026-11-11

### Mesh: SIERRA gateway nodes appear on the Grid

The companion node behind every SIERRA mesh-relay gateway is now a `MESH` event
(`nodeType: "companion"`), with the relay's readings in `telemetry.admin`
(`reporterId: "relay"`): battery, uptime, airtime and packet counts. Before,
only gateways opted in one by one were read, and their nodes appeared only if
a broker happened to hear them advertise. Now the relay forwards each gateway
node's own signed advert, so it appears even when no broker hears it. A node
that has never advertised a location has no geometry; none is invented. (One
that stops sharing it keeps its last position.) Additive: no client change.

## 2026-11-10

### Mesh headlines drop the "(repeater)" suffix

A mesh event's headline is now the node's name ("Bald Mountain Solar"), not
"Bald Mountain Solar (repeater)". The mesh layer tracks relay infrastructure,
so the role was noise in lists and map labels. A role that is unusual on the
layer is still named, with a space instead of an underscore: "Murphys BBS (room
server)", "node abcdef12 (companion)". The role stays on `mesh.nodeType` and
`category`. The headline is content-hashed, so each repeater gets one new
revision when this deploys.

### Burn-status headlines lead with the answer

A burn-status headline is now the combined answer, not a list of both
authorities: "Burn day", "No-burn day", "Burning suspended by CAL FIRE",
"Burn day above 3,500 ft only" (an elevation-restricted day with a readable
CAL FIRE status) or "Burn status unknown". It used to read "Calaveras County —
burn day; CAL FIRE permit required". The county is `areaLabel`; each facet stays
in `burnStatus` (`burnDay`, `calfireStatus`, `burnLines`), and `permission` is
still the field to act on. The headline follows `permission`, so it never reads
more permissive than it. Each county gets one new revision on deploy, and a
reworded CAL FIRE status no longer changes the headline.

### CHP incident metadata has a fixed set of keys; steadier headlines and labels

`roadIncident.metadata` on an AI-enhanced CHP incident now uses only these
keys, each present only when CHP's text states it: `incident_type`, `injuries`,
`vehicles_involved`, `lanes_blocked`, `emergency_services`, `work_type`. The
model used to choose its own keys on every run, so one fact appeared as
`intersection` in one revision and `location_intersection` in the next, and it
restated location, coordinates and times that are already typed fields
(`areaLabel`, `geometry`, `effective`, `observedAt`). Those keys are gone.

The incident headline (the model's condensed line) is at most about 80
characters, carries no trailing full stop and no filler such as "reported and
being handled by responders". `areaLabel` no longer changes wording between
revisions while the incident's point is unchanged. Cached enhancements are
invalidated on deploy, so each open CHP incident gets one new revision.

### Mesh telemetry history skips re-sent cached readings

A monitor sometimes re-sends a cached repeater reading as a new one: a new
`reportedAt` and `lastSuccessAt` with the same `uptimeSeconds` and packet
counters. The telemetry archive behind `GET /api/v1/mesh/telemetry` now
keeps one sample for that reading, so a series shows the gap the monitor really
had instead of a flat line of copies. The live event's `mesh.telemetry.admin`
still shows what the monitor last sent. Samples archived before this deploy are
unchanged.

### New: `GET /api/v1/stats` — ingest totals

`GET /api/v1/stats[?place=]` returns what the Grid has recorded since it began
keeping history: `events` (every status), `revisions` across them (each
recorded change; a source update that changed nothing is not counted),
distinct `sources`, `since` (earliest first ingest, null when empty),
`layers[]` (`{layer, events, revisions}`, largest first) and `computedAt`.
`place` takes a slug or id (404 if unknown) and includes the place's ended
events. Counts are numbers in JSON and are cached for up to five minutes.

### `geometryFormat=NONE` on `/api/v1/events` for fast lists

`GET /api/v1/events?geometryFormat=NONE` returns every event without its shape:
`geometry.bbox` and `geometry.centroid` are set, `geometry.geojson` is empty and
there is no `geometry.object`. Use it for lists that do not draw shapes, then
fetch `/api/v1/events/{id}` for one event's geometry. Fire perimeters,
evacuation zones and outage areas were 96% of an all-statuses page's bytes, and
reading them cold made deep pages take 5-16 s; NONE pages read a separate,
geometry-free copy of each event. Other RPCs still take only `BASE64` and
`OBJECT`. Until a newly deployed server finishes backfilling that copy (a few
minutes after start), NONE pages are correct but not yet faster.

### Weather alerts carry their area

A `WEATHER_ALERT` event's `geometry` is now the area of the NWS zones it names
(`weatherAlert.zones`): one MultiPolygon, the zones' official boundaries
simplified to about 500 m without self-crossing rings (a single zone is ~11
KB, a 30-zone heat advisory ~170 KB). The `weather_alert` map layer draws
them, and an alert also attaches to the counties and towns its zones cover
(by real overlap, not a shared border). It used to have no geometry at all.
Fire-weather products (Red Flag Warning, Fire Weather Watch) use NWS fire
zones, others public forecast zones, as NWS lists them. Existing active alerts
gain the shape on their next poll after deploy (one revision each); an alert
whose zones cannot be read keeps the shape it had, or has none yet.

### Conditions: precipitation, snow, sky, a 7-day forecast and town elevations

`GET /api/v1/conditions` adds, all additive:

- Each hourly `forecast[].periods[]` entry: `precipitationProbabilityPercent`,
  `precipitationMm`, `snowfallMm` (mm of snow), `snowLevelMeters`,
  `skyCoverPercent` and `weather` (NWS's grid weather in words, e.g. "Chance
  of light rain showers"; empty when none). The numbers are `null` when NWS
  gave no value for the hour, never 0. NWS forecasts amounts over spans
  (usually 6 hours); each hour carries an equal share, so sum hours for totals.
- `forecast[].daily[]`: the 7-day forecast as NWS's named 12-hour periods
  (`name`, `start`, `end`, `isDaytime`, `temperatureCelsius`,
  `precipitationProbabilityPercent`, `windSpeed`, `windDirection`,
  `shortForecast`, `detailedForecast`).
- `forecast[].gridElevationMeters`: the elevation of the NWS grid cell the
  forecast is for, which can differ from the town's.
- `locations[]`: the monitored towns (within `place`) with `latitude`,
  `longitude`, `elevationMeters` (USGS 3DEP at the configured point) and NWS
  `zone`.

`forecast` now has an entry for every location in scope whose NWS forecast is
available. It used to be joined to `weather`, so an OpenWeatherMap failure for
a town also hid its NWS forecast.

`/conditions` no longer fails when OpenWeatherMap is down for every town. It
used to answer 500, losing the NWS forecasts and fire weather too. It now
answers with `weather: []`, `lastUpdated: null` and the new `weatherStatus:
UNAVAILABLE` (also `OK`, or `STALE` when current weather, or any one town's
reading, is older than 1.5x its 15-minute refresh interval), plus `locations`,
`forecast` and `fireWeather` as usual. Render UNAVAILABLE as "current
conditions unknown", not as no towns.

Each `weather[]` entry gains `observedAt`, when that town's reading was taken.
A town whose fetch fails keeps its previous reading, so `observedAt` can be
older than `lastUpdated`; show its age rather than presenting it as current.
A 7-day `forecast[].daily` period that has ended is dropped even while the
NWS 7-day product is failing, so the strip never starts in the past.

### New: `GET /api/v1/events/{id}/timeline`

One event's timeline, oldest first, every entry marked with whose clock it is
on. `clock: TIMELINE_CLOCK_SOURCE` entries are times the upstream stated:
CHP's report time and each log line, a fire's start, a lane closure's planned
start, set-up and planned end, an alert or evacuation in effect and ending,
PG&E de-energization, estimated restoration and all-clear, a mesh node's last
advert, heard, relayed and monitor read. `clock: TIMELINE_CLOCK_GRID` entries
are when the Grid recorded something: first stored, a status change (resolved,
expired, back again) and changes to severity, fire size and containment,
evacuation level and customers out, with `before` and `after`. Each entry has
`kind`, `label`, `detail`, `revision`, `field`. Clients no longer need to infer
a report time from revision stamps. Reads up to the 500 most recent revisions
(`truncated`). ETag supported.

### Message signs name every route they are on (`messageSign.routes`)

Where routes run together Caltrans files a sign under one of them, so the
Yosemite Junction sign ("EB 120 W/O YOSEMITE") showed as a second SR-108 sign
beside Soulsbyville's, with the same pass-status message, and read as a
duplicate. The `message_sign` layer's `messageSign.routes` now lists the filed
route and the one in the sign's name (`["SR-108", "SR-120"]`; Moccasin
`["SR-120", "SR-49"]`). Absent when the two agree. `route` is unchanged.

### Chain-control and road-closure times are Pacific, and closures have one

Two fixes to entries from Caltrans's `cc.kml` (the `chain_control` layer and
the roads' chain and closure points):

- **A road closure now has its start time.** The seasonal pass gates say
  "Effective from: ..." rather than "Chain control effective from: ...", so
  their `effective` was empty. It is now set.
- **Times are Pacific.** Caltrans's stamps carry no zone and were read as UTC,
  so `effective` and the last-updated time were 7-8 hours early (`08:19`
  Pacific served as `08:19Z`). They are now RFC 3339 with the Pacific offset
  (`2025-12-24T08:19:00-08:00`). CWWP2 checkpoint times were already right.

### Road segments have a history: "closed since" and travel time vs typical

The Grid now keeps each monitored road segment's status and travel time at
every roads refresh (about 15 minutes; kept 400 days, starting with this
deploy).

- New `GET /api/v1/roads/{road}/history[?from=&to=]` returns them:
  `samples[]` of `{at, status, congestion, durationMinutes, delayMinutes}`,
  oldest first; default window the last 7 days. `road` is the segment id
  (`road.roadId`, with or without the `road:` prefix); unknown ids are 404.
- The `road_segment` layer's `road` block adds `statusSince` (when the
  current status began, by the Grid's samples; `statusSinceAtLeast` when it
  already held at the first sample) and `typicalMinutes` with `typicalBasis`
  (`HOUR_OF_WEEK` or `ALL_HOURS`): the median OPEN travel time over the last
  eight weeks. Both are absent until there are samples, so expect them to
  fill in over the days after deploy (typical needs a few weeks of an hour
  slot before it uses `HOUR_OF_WEEK`).

### A contained fire no longer comes back as a second fire

When CAL FIRE drops a contained fire from its active list, FIRIS keeps
publishing its perimeter, and the Grid used to mint that perimeter as a new
`firis:<name>` fire (Gann, Dove and Ross each had two events). A perimeter
with the same name as a CAL FIRE incident that ended in the last 30 days, and
within 10 km of it, is now treated as that fire: no new event, and an existing
standalone for it is resolved. Existing duplicate events in the archive are
unchanged.

### Road segments say what closed them, and where (`road.statusCauses`)

A CLOSED or RESTRICTED `road_segment` now lists the items that set that
status in `road.statusCauses[]`: `{status, source, sourceId, eventId, title,
description, begin, end, extent, fromKm, toKm}`. `source` is `incident` (CHP),
`lane_closure` (Caltrans, with `begin` and `end`) or `road_condition`
(Caltrans highway-conditions text). `extent` says what is known about where it
applies: `SPAN` (`fromKm`..`toKm` along the segment from its start; a
closure that runs past the segment is cut at the segment's end), `POINT`
(one place), or `UNKNOWN` (a text-only condition, such as a seasonal pass
closure, which has no position). Draw SPAN and POINT where they are; for
UNKNOWN, say the extent is not known rather than painting the whole section
closed. Absent when the segment is OPEN.

### New: `GET /api/v1/events/{id}/related`

Events about the same situation as one event, strongest first:
`related[]` of `{event, rule, confidence, reason}`. Rules today:

| rule | pairs | confidence |
| --- | --- | --- |
| `fire-evacuation-named` | fire and an evacuation zone whose Cal OES notes name it | HIGH |
| `fire-road-named` | fire and a road report naming it | HIGH |
| `fire-evacuation-near` | fire and a zone within 8 km issued up to 72 h after it started (nearest fire only; never a zone whose notes name another fire) | MEDIUM |
| `fire-outage-cause` | fire and an outage within 10 km that PG&E attributes to fire | MEDIUM |
| `fire-shutoff-near` | fire and a PSPS shutoff within 25 km, starting up to a day before it or while it burned | LOW |
| `weather-shutoff` | Red Flag / Fire Weather / wind product and a shutoff inside its area while in effect | LOW |
| `weather-outage` | wind, winter storm or severe storm product and an unplanned outage inside its area | CONTEXT |
| `weather-road` | the same products and a road report (not planned work) inside its area | CONTEXT |

It works from either side (an evacuation lists its fire). `reason` is one
plain sentence ("Cal OES notes name the Ross Fire"); relations never claim a
cause the sources do not state. Related events carry no shapes. New rules
will appear over time: treat unknown `rule` names generically. Relations are
computed when asked, so they reflect the current store.

## 2026-11-09

### CHP incidents carry their numbered log (`roadIncident.log`)

A CHP incident's dispatch log is now structured on the detail block:
`roadIncident.log` is `[{number, at, text}]`, oldest first, one entry per line
CHP published (`Nov 9 2026 11:46AM [3] TOT FIRE` becomes
`{"number": 3, "at": "2026-11-09T19:46:00Z", "text": "TOT FIRE"}`). It is
parsed from the feed's markup, not by AI; the same lines stay verbatim in
`description`. `at` is CHP's Pacific stamp as an instant and is never null.
Empty for Caltrans lane closures and for incidents CHP has logged nothing
on. A new log line is a new revision, as it already was through
`description`.

The time CHP first reported an incident was already structured: it is the
event's `effective`. Use it, not `observedAt` (the latest update), as the
report time.

## 2026-11-07 (later)

### An unreachable monitored repeater keeps its last readings

A repeater the SIERRA Mesh Relay polls (a shared repeater) stays on the mesh
layer while it is unreachable, with `mesh.reachability: UNREACHABLE` and its
last `mesh.telemetry.admin` block (whose `lastSuccessAt` says how old it is).
It used to drop out of the layer, or come back with no telemetry, 45 minutes
after its last successful read. A node any monitor reports that relays keep
present also keeps that monitor's last readings now. No client change.


### BREAKING: a page can hold fewer than `pageSize` items

`GET /api/v1/events`, `/api/v1/events/{id}/history` and `/api/v1/history` now
stop a page before its encoded size passes about 3 MiB and return a
`nextPageToken` for the rest. `pageSize` (0 = 50, max 200) is now a ceiling, not
a count: a page of fire perimeters, evacuation zones or PG&E outage areas can
hold far fewer items than you asked for. An item larger than the budget on its
own is served alone on its page.

This replaces a failure. Until now such a page went past the gateway's 4 MiB
limit and answered `429 RESOURCE_EXHAUSTED` ("received message larger than
max"), and the only remedy was guessing a smaller `pageSize`. That 429 no longer
happens, and the advice to keep `pageSize` at or below 50 with RESOLVED or
EXPIRED events is withdrawn.

**Migration:** keep requesting while `nextPageToken` is non-empty, passing it
back as `pageToken` with the same filters. An empty `nextPageToken` is the only
end-of-list signal. Code that stops when a page holds fewer than `pageSize`
items will now stop early and miss events. Tokens are unchanged: a token from
before this change still resumes where it left off.

### An interrupted request is `503 UNAVAILABLE`, not `500 INTERNAL`

When a deploy hands over to a new instance, requests still running after the
drain's grace period are cancelled. They used to answer
`500 {"codeName": "INTERNAL"}`, which reads as a server bug. They now answer
`503 UNAVAILABLE` ("request interrupted ... retry"), like requests that arrive
during the handoff. Retry the same request; a page request with the same
`pageToken` resumes exactly where it was.

Deep pages are also much faster. An all-statuses page took 25 to 40 seconds,
whatever its size, because the store sorted every matching event with its full
geometry. Those long reads are what the drain cut off. It now sorts only the
key columns and reads geometry for the page's own rows.

### `geometryFormat=OBJECT`: geometry as a plain JSON object

Every route that returns events, revisions or places (`/api/v1/events`,
`/events/{id}`, `/events/{id}/history`, `/history`, `/places`,
`/places/{place}`, `/places:resolve`) accepts `geometryFormat` (also
`geometry_format`), `BASE64` or `OBJECT`, case-insensitive. Any other value is
`400 INVALID_ARGUMENT`.

- `OBJECT`: each geometry carries the RFC 7946 GeoJSON in a new field,
  `geometry.object`, as a plain JSON object
  (`{"type": "Point", "coordinates": [-120.36108, 38.24239]}`). `geometry.geojson`
  is `""`, so the geometry is not sent twice. `bbox` and `centroid` are
  unchanged. A geometry with no GeoJSON (a mesh node with only a centroid) has
  no `object`.
- `BASE64` (the default when the parameter is omitted): byte-for-byte the
  response you get today. `geometry.geojson` is the base64 string to
  `JSON.parse(atob(...))`, and there is no `object` key (not even `null`).
  The base64 field is now documented as the legacy form. It is not going away.

The format is part of the ETag, so a cached base64 body never answers an
`OBJECT` request with 304. Pages are cut at the size of the format you asked
for. An object encodes larger than the base64 bytes, so an `OBJECT` page of
perimeters can hold fewer events. The OpenAPI spec types `geometry.object` as
`GeoJSONGeometry`, the same RFC 7946 schema the `.geojson` routes use.

No client change is needed. New clients should pass `geometryFormat=OBJECT`.

## 2026-11-07

### BREAKING: `/api/openapi.json` is now OpenAPI 3.0.3 and describes the whole API

The spec moves from Swagger 2.0 to **OpenAPI 3.0.3**. Schemas move from
`#/definitions/X` to `#/components/schemas/X`. It is now meant to be enough on
its own to build a client or a UI:

- An `info.description` overview: the resource model, a quickstart (resolve a
  place → summary → events → map layers), conventions, caching, error codes,
  severity and status, and the fail-loud rules.
- Every operation has a summary, a description and a tag. Every field has a
  description, closed-set strings carry enums, and there are examples taken
  from production responses.
- Routes not built from the proto are described too:
  `GET /api/v1/places/{place}/map/{layer}.geojson` (all 13 layers, with the
  per-layer `properties`), `GET /api/v1/mesh/links`,
  `POST /api/v1/ingest/{stream}` (bearer auth) and `POST /mcp`.
- `rpcStatus` documents `codeName`. A test fails CI when a hand-built route
  has no spec entry.

**Migration:** regenerate any client built from the old spec, and update
`$ref` paths if you read the spec directly.

### BREAKING: invalid parameters now return 400 instead of being ignored

- `GET /api/v1/mesh/links` and `/places/{place}/map/mesh_link.geojson`: a
  `window` that is not a positive duration (`bogus`, `72`, `0s`) now returns
  `400 INVALID_ARGUMENT`. It used to fall back to 72h silently. Send a Go
  duration such as `72h` or `168h`, or omit `window`.
- `GET /api/v1/mesh/telemetry`: a `node` that is not 8–64 hex characters
  (optionally prefixed `meshcore:`) now returns `400 INVALID_ARGUMENT`. It used
  to return an empty 200.
- `GET /api/v1/events`, `/events/{id}/history`, `/history`: a negative
  `page_size` now returns `400 INVALID_ARGUMENT`. 0 still means the default
  (50), and values above 200 are still clamped to 200.

### ETags on map layers and mesh links now revalidate (weak tags)

The `.geojson` layers and `GET /api/v1/mesh/links` used to change their `ETag`
every second, because it hashed `generatedAt`, so `If-None-Match` almost never
produced a `304`. The tag now covers only the data: features or links,
`sourceStatus`, `lastSourceUpdate` and attribution. It is now **weak**
(`W/"…"`). A client that echoes the tag back needs no change. After a `304`,
your cached `generatedAt` stays at the original fetch time.

### ETags on events no longer go stale

`GET /api/v1/events`, `/events/{id}` and place-filtered `/history` could answer
`304` with an outdated body after a change that adds no new revision. These
changes are an event's AI enhancement or summary, mesh telemetry, a burn-line
reading (and its `observedAt`), and the event's place attachments. Their ETags
now change with them. Response shapes are unchanged.

### `places:resolve` returns towns

`GET /api/v1/places:resolve` now includes `TOWN` places. A point matches a town
within 3 km of the town's centre (`grid.places.townRadiusMeters`). Towns sort
after evacuation zones and before corridors, with the nearest town first.
Events still do not attach to towns.

### Summary headlines say whether they are an event

Each `domains[].headlines[]` entry in `GET /api/v1/places/{place}/summary`
gains `kind` (`EVENT` or `CONDITION`) and `layer` (e.g. `ROAD_INCIDENT`,
`ROAD_SEGMENT`). A `CONDITION` id such as `road:hwy4-arnold-bearvalley` is a
map feature, not an event: `GET /api/v1/events/{id}` returns 404 for it. Find
it by `properties.id` in that layer's `.geojson`. Additive.

### Sources say whether they are a feed or a reporter

Each `GET /api/v1/sources` row gains `kind`: `FEED` (an upstream the Grid
polls; events name it in `provenance.sourceId`) or `REPORTER` (an operator-run
monitor that pushes to `/api/v1/ingest/{stream}`: `alanpi`, `relay`,
`burn-line`; health only). Judge a row by `status`; as a check on the Grid
itself, treat it as stale when `lastAttemptAt` is older than
`staleAfterSeconds`. The old advice to compare `lastAttemptAt` with
`pollIntervalSeconds` misfired for reporters. `burn-line`'s
`pollIntervalSeconds` now states the burn poller's hourly check (it said 60).
Additive.

### The summary links the evacuation viewer

`summary.evacuationSourceUrl` in `GET /api/v1/places/{place}/summary` is the
authoritative evacuation viewer (`https://protect.genasys.com/`), the same URL
as the `evacuation` map layer's `metadata.sourceUrl`. It is set whatever
`evacuationStatus` says, so a client can link it next to "unknown, check
Genasys". Additive.

### A corridor's summary and map include its own road segment

`GET /api/v1/places/{corridor}/summary` and its `road_segment.geojson` left out
the corridor's own segment, because the corridor's bounding box sits a few
metres inside the segment's endpoints. `hwy4-arnold-bearvalley` read `roads: OK,
INFO` while that stretch of Hwy 4 was CLOSED. They now always include it.

### The spec marks nullable fields and has valid responses

- Every field that can be JSON `null` is `nullable: true`: timestamps,
  wrapper-typed numbers (`summary.activeEvacuations`, the mesh gauges) and
  message-typed fields such as `geometry` and `enhancement`. A `$ref` field
  becomes `allOf: [{$ref}]` with `type` and `nullable` beside it. Scalars,
  enums, arrays and maps are never null, and an event's unused per-layer detail
  blocks are absent rather than null.
- Fields the server always fills are typed as present and never null: no
  `nullable`, and listed in their schema's `required`. They are
  `Event.provenance`, `Event.ingestedAt`, `provenance.fetchedAt`,
  `geometry.bbox` and `geometry.centroid` (whenever `geometry` itself is set),
  `Place.geometry`, a lane closure's `plannedStart`, a burn line's
  `observation.observedAt` (when `observation` is set), every field of a
  history revision (`observedAt`, `ingestedAt`, `event`), the summary's
  `generatedAt` and `summary`, `places:resolve`'s `query`, a camera's
  `location`, and the mesh telemetry archive's `from`, `to`, `coverage` and
  each sample's `reading` and `receivedAt`. Every other field outside an
  event's detail blocks is in `required` too, because the key is always sent;
  the ones that can be `null` keep `nullable`. A generated client therefore
  types these as present and drops the null checks. The wire format is
  unchanged.
- Enum- and message-typed fields keep their descriptions, which the 2.0 to 3.0
  conversion used to drop (`Event.status`, `Event.layer`, ...).
- Every 304/4xx/5xx response object is valid: a complete inline object (the
  RPC's own description, the `rpcStatus` body, real error examples, the 304
  `ETag`/`Cache-Control` headers) or a pure `$ref`, never both. The unused
  shared `NotFound` and `InvalidArgument` responses are gone.
- Docs corrections: `canonicalUrl` and `provenance.sourceUrl` can be empty
  (CHP incidents, Caltrans lane closures, FIRIS perimeters and NWS alerts have
  neither); fall back to the source's `homepageUrl`. The quickstart recommends
  AREA, COUNTY or CORRIDOR places for dashboards, not towns. `mode` documents
  every input that can raise it: road conditions never do, so show domain
  severity beside it. Map-feature `source.id` says which ids (`google`) have no
  registry row and to judge those layers by `metadata.sourceStatus`. During a
  handoff the RPCs answer `503` as JSON `UNAVAILABLE`, not plain text.

No lane-closure `canonicalUrl` was added: Caltrans publishes no per-closure
page, and a map pin is not an authoritative link.

### Smaller fixes

- `GET /api/v1/mesh/telemetry` accepts the event id form `node=meshcore:<key>`,
  as `/events` hands it out, as well as the bare key. The response's `node` is
  the bare key.
- `/api/v1/ingest/{stream}` answers a non-POST method with `405` and
  `Allow: POST`. It used to return `501`.
- Errors from the `.geojson` layers, `/api/v1/mesh/links` and ingest now use the
  same `{code, codeName, message, details}` envelope as every other route.
  `codeName` and `details` are new there.
- Docs: the README is now an accurate quickstart. `/docs` gains a "building a
  UI" section and loses several stale claims (`burnLinePhone` is
  `burnLines[].phone`). This changelog is served at `/changelog`.

## 2026-11-04 (later)

### Mesh relay: public gateway status, and a `/relay` page

New, unauthenticated: `GET /mesh/relay/api/status`, served by the mesh relay
(not the Grid; snake_case like the rest of the relay API). One entry per SIERRA
gateway: `name`, `online` (a bridge is attached), `node_state`
(`connected | disconnected | mismatch`, absent while offline because it is then
unknown), `ready` (a session could start now), `in_use`, `in_use_role` (the holder's
role — `admin | operator | agent` — never its name), `connected_since`,
`last_seen`, `agent_version`, `link_kind`, plus `generated_at`.

It deliberately carries no pubkeys, node names, notes, lease holders, bridge OS
or link detail: a gateway sits at a volunteer's house, and a node key would tie
it to the node's own (possibly located) adverts.

The site's new `/relay` page renders it. A failed read is "gateway status
unknown", never "all gateways offline".

## 2026-11-04

### New service: the SIERRA Mesh Relay (`/mesh/relay/*`)

A separate process (`cmd/mesh-relay`), not part of `/api/v1`: nothing in the Grid
API changes, and no existing response shape moves. It is the meeting point for
MeshCore gateway bridges at volunteers' houses and the authenticated clients
that use a node through them. Every route that reaches a node needs a bearer
token; the only unauthenticated routes are `/mesh/relay/healthz` and a static
status-page shell that holds no data.

- `wss://…/mesh/relay/{gateway}/dial` — bridges (`sierra-mesh-bridge.v1`)
- `wss://…/mesh/relay/{gateway}` — clients (`sierra-mesh-client.v1`), one
  exclusive lease per gateway; admins may add `?preempt=1`
- `https://…/mesh/relay/api/…` — admin JSON API (snake_case, its own spec):
  gateways, client tokens, leases, metrics

Wire protocol: `docs/mesh-relay-wireprotocol.md`. Service spec and
implementation notes: `docs/mesh-relay-server.md`. Deploying it needs a
reverse-proxy rule routing `/mesh/relay/*` to the relay's own service.

## 2026-11-03 (later)

### Mesh nodes: relays bring expired repeaters back

More `layer=mesh` events are `ACTIVE`. A repeater that advertises only every
few days but relays traffic all day no longer expires between adverts: relay
evidence (including a direct-routed packet's remaining route) within
`relayPresence` (14h) brings an `EXPIRED` node back to `ACTIVE`, with its
stored name and position, and `mesh.telemetry.lastRelayedAt` set. Expect a
one-time wave of `EXPIRED` -> `ACTIVE` revisions after deploy (about 200 nodes
on 2026-11-03), mostly in the Bay Area part of the geofence.

### Mesh nodes: an operator monitor is additional data, not a source of nodes

**Behavior change, no field changes.** `layer=mesh` events now come only from
the mesh itself (signed adverts, relays, forwarded packets). An operator
monitor's reports (`mesh.repeater`) add `mesh.reachability` and
`mesh.telemetry.admin` to those nodes but no longer define them:

- **No event is created from a monitor report alone.** Existing events for
  nodes no advert ever announced (ids keyed by a key PREFIX rather than a full
  64-hex public key) will go `EXPIRED` after the usual grace. A monitor still
  keeps a known node `ACTIVE` between its adverts while it is reaching it.
- **`mesh.name` / `mesh.nodeType` are the node's own advert**, not the
  monitor's label (e.g. `SIERRA Eagle One 🦅`, not `SIERRA Eagle One`).
- **`mesh.reachability` and `telemetry.admin` no longer blank when the monitor
  goes quiet** (including after every server deploy). The last values stay,
  with their own `admin.reportedAt`, until the monitor reports again or has
  been silent about two hours. Expect far fewer mesh revisions that flip
  reachability to `MESH_REACHABILITY_UNSPECIFIED` and back.

Migration: none required. If you treated a prefix-keyed mesh id as a node,
it will expire; the same node appears under its full-key id once its advert
is heard.

## 2026-11-03

### Mesh nodes: when a node last advertised, when it last relayed, and relays keep it ACTIVE

**No field changes or disappears; two fields are added, and more mesh nodes
stay `ACTIVE`.** See "Relays keep a node ACTIVE" below.

- **`mesh.telemetry.lastHeardAt`** (RFC 3339) on every `layer=mesh` event from
  `/api/v1/events` and `/api/v1/events/{id}`: when the Grid last received the
  node's own advert, on the Grid's clock.
- **`mesh.telemetry.lastRelayedAt`** (RFC 3339): when the Grid last received a
  flood-routed packet of any type (message, ack, path, another node's advert)
  that carried this node's hash as a relay hop. A backbone repeater adverts
  every day or two and relays all day, so for a repeater this is usually the
  fresher of the two.
- **`mesh_node` and `mesh_link` map features**: `properties.mesh.lastHeardAt`
  and `properties.mesh.lastRelayedAt`, the same values. Omitted when none is
  on record.

Both are `null` when none is on record. That means unknown, not down. Both
start filling at deploy. `lastHeardAt` appears on the first tick for nodes whose
recent adverts are in the observation store, and otherwise on the node's next
advert. `lastRelayedAt` appears with the first relayed packet seen after deploy,
which takes seconds to minutes for an active repeater.

**Migration: stop reading `observedAt` as "last heard".** The docs, the `/mesh`
roster and the MCP tool descriptions all said a mesh event's `observedAt` was
when the Grid last heard the node. It is not. It moves only when something in
the node's revision changes (name, role, position, reachability), so a repeater
that kept advertising the same thing showed an `observedAt` days old. On
2026-11-03, eight SIERRA repeaters read 2026-10-31. Four of them (Columbia,
Forest Meadows, Lilac Park, Snowshoe Lake) had relayed flood traffic in the
previous two hours, and Lilac Park had advertised three times since. Use the
later of `lastRelayedAt` and `lastHeardAt`.
`observedAt` itself is unchanged. The map features' `updatedAt` is still the
last revision.

Relay attribution is deliberately conservative:

- Only **flood-routed** packets count. A direct-routed packet's path is the
  route it still has to travel, so a node listed there may never have heard it.
  (CoreScope counts those hops, which is why it can show a node "relaying"
  while the operator monitor reports it unreachable.)
- A hop is credited to a node only when exactly **one** candidate fits, and
  only repeaters and room servers are candidates (companions never relay).
  A 2- or 3-byte hash fits when exactly one known node carries it. A 1-byte
  hash (one of 256 values, shared by about five repeaters each) never fits on
  its prefix alone. It fits only when exactly one of the *known neighbours* of
  the next hop along carries that byte: the observer that reported the packet
  heard its last hop directly, and an advert's sender transmitted to its
  first. Neighbours are learned only from unambiguous 2+ byte paths, live or
  replayed from the last 48h of stored receptions at boot. A node seen only on 1-byte paths next to
  nodes it has never been linked to gets no `lastRelayedAt`. On a 3,000-packet
  capture this agreed with CoreScope on 97% of the hops both resolved.
- Relay paths are not signed. A relay can keep a node the Grid already knows
  `ACTIVE` (below), but it never creates a node or changes its name, role or
  position. Those still come only from the node's signed advert.

**Relays keep a node ACTIVE.** A mesh node used to stay `ACTIVE` only for a
window after each advert, and `EXPIRED` two hours after that. Repeaters advert
every 12 to 48 hours, so they expired between adverts while relaying all day:
in the week to 2026-11-03, 384 repeaters expired and 338 came back, 134 of
them more than once. Now a relay attributed to a node keeps it present for
`grid.meshcore.relayPresence` (14h), the same floor one advert buys. Expect:

- More `ACTIVE` mesh nodes, and far fewer `ACTIVE` → `EXPIRED` → `ACTIVE`
  cycles in `/history` and `/api/v1/events/{id}/history`.
- A node that only relays shows `observedAt` at its last relay when it is
  revived. Its signal fields (`snr`, `rssi`, `hopCount`, `gateways`,
  `lastAdvertAt`) are its last advert's, unchanged.
- An `EXPIRED` node can come back `ACTIVE` on a relay alone, as a new revision.

**Fixed: zeroed signal after a restart.** For a node not re-heard since the
last deploy, `mesh.telemetry` came out as `snr: 0, rssi: 0, hopCount: 0` with
`lastAdvertAt: null`, which reads as "heard direct at 0 dB". The node's last
real reading is now kept. A block already stored in that zeroed shape is
replaced with nulls the next time the node is written, at the latest on the
next deploy.

The values are filled in when the event is served, not stored in it, so they
never create a revision and never appear in `/history` or
`/api/v1/events/{id}/history`.

## 2026-10-15

### Burn status: Tuolumne's burn line is now read daily

**No field or shape changes.** `burn:tuolumne-county` has carried `burnDay:
BURN_DAY_UNKNOWN` because its line (209-533-5598) was published but not dialed.
It is now dialed with Calaveras's line in the daily run, so from the first run
after deploy its `burnLines[0]` carries an `observation` and `burnDay` becomes
YES/NO/MARGINAL. `permission` can now be `BURN_PERMISSION_ALLOWED` for Tuolumne
when CAL FIRE also permits it. Until that first reading lands, the `burnline`
source in `/api/v1/sources` reports "no reading has been pushed" for Tuolumne.

A pushed reading now reaches `burn:<county>` within seconds of the daily run,
instead of on the burn poller's next hourly tick.

The `burn-line` reporter row in `/api/v1/sources` no longer reads STALE ("no
report received yet") for up to a day after each deploy. The server now restores
the reporter's last report time from the stored readings at startup.

## 2026-10-14

### Map features carry the AI `summary`; weather alerts carry the NWS CAP fields

**Additive only.** No existing key changes or disappears.

- **`properties.summary`** on every `/api/v1/places/{place}/map/{layer}.geojson`
  feature whose event has an AI-written summary. It is the same value as
  `summary` on `/api/v1/events`. The key is **omitted** (never `""`) when there
  is none, so fall back to `properties.description`, which is unchanged.
- **`properties.summaryEnhanced: { "enhancedAt": "<RFC 3339>" }`** is present
  alongside a machine-written summary, so a client can label it. The model name
  and the model's input and output stay on `/api/v1/events` (`enhancement`).
- **`weather_alert` features**: `properties.weather` gains `nwsSeverity`,
  `certainty`, `urgency` and `instruction`, the same values as
  `weatherAlert.*` on `/api/v1/events`. `instruction` is NWS's text verbatim.
- **`road_incident` features**: `properties.description` was already the AI
  narrative for CHP incidents (the raw original is only on `/api/v1/events`),
  so `summary` there usually repeats `description`. Do not render both.

Today the summarized layers are `weather_alert` and CHP incidents on
`road_incident`. A layer enhanced later gets the same keys with no further
change.

**Weather-alert summaries are written differently from this date forward.**
Existing summaries are kept until their alert changes.

- They no longer mention the alert's instructions ("the alert includes
  instructions, consult the original"). Render `weather.instruction` /
  `weatherAlert.instruction` instead.
- They no longer use day-relative words ("tonight", "today"). Timing appears
  only in the alert's own weekday terms, and is left out when the alert gives
  it only relative to the issue day. Use `effective`/`expires`.
- They spell out abbreviations ("relative humidity", not "RH"), keep the alert's
  qualifiers ("possible", "portions of"), and use no exclamation marks.

A place-scoped event list already exists as a query parameter:
`GET /api/v1/events?place=ebbetts-pass&layer=weather_alert`. There is no
`/api/v1/places/{place}/events` path.

## 2026-10-09

### Mesh: values change on every `MESH` event, and `meshcore` health now reports a deaf broker

**No field or shape changes.** Three values change, and because two of them are
hashed, every mesh node gets **one new revision** in
`/api/v1/events/{id}/history` on the first tick after deploy. That revision
records these values changing, not anything about the node.

- **`canonicalUrl`** was `https://map.meshcore.io` for every node, which is a
  world map: that site has no per-node URL. It is now the node's own page on
  CoreScope, a packet analyzer subscribed to the same MQTT broker as the Grid:
  `https://corescope.stonekitty.net/#/nodes/{publicKey}`. The page lists the
  node's recent adverts, each with every receiving gateway and relay path, and
  links to each packet. The URL is the same for every revision of a node
  (it is built from the public key only). A node known only by a key prefix (a
  monitored repeater no advert has matched yet) keeps the map URL. The
  `mesh_node.geojson` features carry it as `properties.source.url`.
- **`provenance.attribution`** was `MeshCore community mesh via LetsMesh`, and
  **`provenance.sourceUrl`** was `https://analyzer.letsmesh.net/about`. They
  are now `MeshCore community mesh via gomesh.dev` and `https://www.gomesh.dev/`.
  The Grid has only ever subscribed to `mqtt.gomesh.dev`. The LetsMesh label was
  a mistake: gomesh.dev's own page names no LetsMesh connection, and LetsMesh
  runs separate brokers. Nodes credited to a push forwarder are unchanged.
- **`GET /api/v1/sources` → `meshcore`** now goes `STALE`, then `UNAVAILABLE`,
  with the reason in `lastError`, when a configured MQTT broker is not
  delivering. "Not delivering" means the session is down, or it is open but has
  carried no message for 15 minutes. It used to read `OK` in both cases whenever
  an operator monitor was reporting. While the source is failing, mesh nodes are
  not expired, and the mesh map layers say `STALE` rather than going empty.

Why: from 2026-10-03 to ~09:00 UTC on 2026-10-09 the subscriber received almost
nothing, `meshcore` read `OK` throughout, and about 680 nodes were marked
`EXPIRED`. Those nodes become `ACTIVE` again on their next advert, as usual.
The likeliest cause, reproduced: any second process using the Grid's fixed MQTT
client id knocked its broker session off. Client ids now carry a per-process
suffix.
The `mesh.packet` entry below says the brokers hear the SIERRA backbone "every
few days". That was measured during this outage. Through a working subscription,
the broker carries most backbone repeaters' adverts, several of them twice a day.

### New push-ingest stream: `mesh.packet` — forward the adverts your radio hears

**Additive**, and only for operators holding a push-ingest token. `POST
/api/v1/ingest/mesh.packet` accepts the raw over-the-air packets a MeshCore
companion radio received, in the per-packet envelope the community MQTT
bridges publish (`packet_type`, hex `raw`, `SNR`, `RSSI`, `origin_id`), and
feeds the ADVERTs to the Grid's MeshCore registry through the same decoder and
Ed25519 signature check as an MQTT reception. Non-advert packets are accepted
and ignored. The `202` response's `accepted` counts adverts applied; a packet
that could not be used is a `warnings[]` entry naming its index and why
(`malformed` or `rejected`). The rate limit on the write endpoint is now **per
stream**, so a reporter authorized for both streams can run a forwarder and a
telemetry monitor on two cadences.

Why: the SIERRA backbone repeaters reach the community brokers only through a
distant gateway, every few days each, while companions in the area hear them
daily. A forwarder closes that gap with no change to the read API: nodes it
hears appear in `GET /api/v1/events?layer=mesh` and the `mesh_node` /
`mesh_link` map layers as before, with `provenance.attribution` naming the
reporter (`MeshCore community mesh via <reporter name>`) the way it names a
broker's operator. `GET /api/v1/sources` shows one health row per reporter
whichever streams it posts to.

The read surface is unchanged. Setup is in `docs/mesh-reporter-guide.md`
("Forwarding packets").

### New layer `BURN_STATUS`: per-county residential burning status

**Purely additive.** A new event layer, two new sources, and a new
`GetPlaceSummary` domain. Nothing existing changes shape; a client that ignores
the layer sees no difference.

Two independent authorities gate a legal burn and **both** must permit it. They
are carried as separate facets and never merged, because they fail
independently:

| facet | authority | changes |
| --- | --- | --- |
| `burnDay` | the county air district's permissive-burn-day call | daily; flips weekly in winter/spring |
| `calfireStatus` | CAL FIRE's seasonal suspension of burn permits on State Responsibility Area land | about twice a year |

- **`GET /api/v1/events?layer=burn_status`** returns one event per configured
  county (`burn:calaveras-county`, `burn:tuolumne-county`), carrying a
  `burnStatus` detail block. `place` filtering works for the county, its towns
  and any overlapping area — a query for a town sees its county's status.
- **`GET /api/v1/events/{id}/history`** is the point of the layer. The event is
  ambient and permanently ACTIVE, so its **revision timeline is the answer to
  "when did this change"**. Per-reading fields (the message text, transcript,
  confidence, observation timestamps) are excluded from the content hash, so
  only a real transition mints a revision.
- **`GET /api/v1/places/{place}/summary`** gains a `burn` domain, reported only
  where at least one county is configured.
- **`GET /api/v1/sources`** gains `burnline` and `calfire-burn`.

**New push stream: `burn.line`** on the existing
`POST /api/v1/ingest/{stream}` endpoint. No new endpoint and no new auth
surface — a reporter granted the `burn.line` stream posts a reading and gets the
same 202 body, rate limiting, size caps and `/api/v1/sources` health row as the
`mesh.repeater` stream. Mint a credential with
`make ingest-token REPORTER=<id> STREAMS=burn.line`.

Unlike `mesh.repeater`, an accepted `burn.line` reading is **staged in the
store** rather than held in memory, and that difference is deliberate: a mesh
monitor re-reports every few minutes, so losing a buffer to a restart costs
nothing, whereas a burn line is called **once a day** — an in-memory buffer would
leave `burnDay` UNKNOWN until the next morning after any deploy. The reading
keeps its own `observedAt`, so a rehydrated one is re-judged by the freshness
gate rather than resurrected as current. It still writes no events; the
scheduler remains the only writer of those.

**`burnStatus` fields**: `burnDay` (`BURN_DAY_UNKNOWN|_YES|_NO|_MARGINAL`),
`calfireStatus` (`CALFIRE_BURN_STATUS_UNKNOWN|CALFIRE_BURNING_SUSPENDED|CALFIRE_PERMIT_REQUIRED|CALFIRE_NO_PERMIT_REQUIRED`),
`permission` (`BURN_PERMISSION_UNKNOWN|_ALLOWED|_PROHIBITED`), `calfireEffective`,
`calfireArea`, `calfireObservedAt`, and `burnLines[]`.

**`burnLines[]` is a LIST, not one phone number.** Each entry is
`{id, name, phone, burnDay, observation{message, transcript, confidence, observedAt}}`.
A county can have more than one recorded line, and one air-district line can
speak for several counties — so render the per-line answers when they differ,
and treat the top-level `burnDay` as their merge (most restrictive wins). A line
we publish but do not read still appears, with `burnDay: BURN_DAY_UNKNOWN` and
its `phone` populated; that is deliberate, so you can always offer the number.

#### Two things a consumer MUST get right

1. **`permission` is deliberately pessimistic — do not re-derive it optimistically.**
   It is the *more restrictive* of the two facets. `PROHIBITED` is conclusive on
   its own (either authority can forbid burning), but `ALLOWED` requires **both**
   facets to be known and permissive. Anything else is `UNKNOWN`. Render
   `UNKNOWN` as "check the burn line", never as a green light — someone acts on
   this holding a match.
2. **`burnDay` is not a government API.** The authority is the county's recorded
   phone line, which a scheduled job calls daily, transcribes, and extracts — so
   `observation.confidence` is a transcription confidence and the value can be
   wrong in ways an API cannot. Always offer `burnLinePhone` alongside it. A
   reading older than `grid.burn.burnDayStaleAfter` (36h default) is **not**
   served as today's answer: the facet reads `BURN_DAY_UNKNOWN` and the
   `burnline` source goes unhealthy.
3. **`BURN_DAY_MARGINAL` means elevation-restricted**, not "somewhat". It is a
   burn day that applies only above a stated elevation (typically 3500 ft); only
   `observation.message` carries the threshold, and `permission` deliberately
   reports `UNKNOWN` rather than `ALLOWED` for it.

**Not a map layer.** These events carry no geometry — burn status is an
administrative fact about a county, not a footprint — so there is no
`burn_status.geojson`, and the layer is absent from the map namespace.

**Not counted as a hazard.** Like mesh-node presence, burn status is ambient
INFO state: it is excluded from `summary.totalActive`, `severityCounts`,
`topEvents` and `mode`, and appears only in its own `burn` domain.

Tuolumne's line is published but not dialed, so its `burnDay` reads
`BURN_DAY_UNKNOWN` while `calfireStatus` is populated; its entry in
`burnLines[]` still carries the county's real number.

### `POST /api/v1/ingest/{stream}?preflight=true` — check a token before reporting

**Additive** (write endpoint only). A credentialed POST with `?preflight=true`
answers `204 No Content` once the token authenticates and is granted the
stream, and returns the usual `401`/`403`/`404` otherwise. The body is ignored
and nothing is recorded: it doesn't count as a report, doesn't start the
rate-limit window, and doesn't change the reporter's health. Use it before
expensive work to produce a report. The burn-line reader checks it before
placing any paid call.

### Caltrans lane closures: an unconfirmed overrun now resolves after 12h

**Behavior change, no shape change.** A CWWP2 lane closure the crew radioed set
up (10-97) but never picked up (10-98) used to stay `ACTIVE` for as long as its
row stayed in the file, sometimes days past its planned end. It now stays
`ACTIVE` through an overrun for up to 12 hours past `closure.plannedEnd`
(configurable), then is presumed picked up and becomes `RESOLVED`, like any
other ended window. Closures with `closure.endIndefinite: true` are unaffected.
A real pickup call still resolves a closure as soon as it is seen.

### Road segment status now uses the same lane closures as the closure events

**Behavior change, no shape change.** A road's `status` / `statusExplanation`
(the `road_segment` map layer's `status` and `description`, and the place
`summary`'s `roads` domain built from them) now derive their lane closures from
the CWWP2 portal — the same source as the `road_incident` layer's Caltrans
closures — instead of `lcs2way.kml`. Only closures that are set up right now
(ACTIVE events) count; SCHEDULED windows never mark a segment RESTRICTED or
CLOSED. Previously the two could disagree. If CWWP2 is unreachable for longer
than two roads refresh intervals (~30 min), segment data stops refreshing and
ages (the last good value is served) rather than reporting OPEN on unknown
closure state.

## 2026-10-02

### New map layer: `message_sign` — what Caltrans's message signs are showing

**Additive.** `GET /api/v1/places/{place}/map/message_sign.geojson` serves one
Point per Caltrans changeable message sign (the roadside electronic signs)
inside the place's bounds, with the text it is showing right now. The source is
the CWWP2 data portal (`cwwp2.dot.ca.gov`, District 10: 107 signs, 6 of them
within the `ebbetts-pass` bounding box). Like the other condition layers it is
scoped by the place's bounding box, not its polygon.

**Treat it as context, never as a hazard.** Most of what the signs say is
statewide safety-campaign boilerplate: on 2026-10-01, 82 of District 10's 107
signs read "BE THE DRIVER / WHO SAVES LIVES / DON'T SPEED". Nothing is filtered
out, because the campaigns rotate and no fixed list can keep up. So:

- Every feature is `severity: INFO` (rank 0), even if the text says
  "CHAINS REQUIRED". The `chain_control` layer carries the requirement.
- `/summary` does not read this layer. It never moves the `mode`, a domain, or
  `topEvents`.
- It is a live projection, not stored. There are no events and no history.

Feature shape:

- `id`: `cms:<district>:<sign index>`, e.g. `cms:10:V50`. Where an index isn't
  unique in its district (District 12 numbers every sign `1`), the id uses the
  sign's position instead: `cms:12:38.10000,-120.50000`.
- `category`: `message` (showing text), `blank` (dark), or `unknown` (the
  portal didn't report the sign's message, or reported one that contradicts
  itself). `unknown` is never "blank".
- `headline`: the sign text verbatim, one line, pages joined by `" / "`
  (`"GUSTY WIND WARNING / OVER PACHECO PASS"`). For the other categories it is
  `"Sign is blank"`, `"Sign message unknown"` or `"Sign out of service"`.
- `areaLabel`: Caltrans's location name without the sign number
  (`"EB 4 W/O MURPHYS"`).
- `effective`: when the sign last changed message. Omitted where the portal
  doesn't report it.
- `properties.messageSign`: `signId`, `district`, `route`, `direction`,
  `inService`, and `pages`. `pages` holds one or two pages of exactly three
  lines, with a blank line kept as `""` so a client can draw the sign face.
  It is omitted for blank and unknown signs. `route` names one route where two
  share the road (the Moccasin sign on EB 49 is filed under `SR-120`).

`sourceStatus` follows the usual rules. The portal answering with an error, an
empty file, or a file older than an hour is `UNAVAILABLE` (or `STALE` from a
cached last-good). A sign with no position is `STALE`, with the other signs
kept. A sign that can't be read is listed as `unknown` and does not degrade
the layer.
## 2026-10-01

### New map layer: `camera` — Caltrans traffic cameras

**Additive.** `GET /api/v1/places/{place}/map/camera.geojson` serves the
cameras `GET /api/v1/cameras?place=` lists (below) as GeoJSON: one `Point`
per camera, nearest first, with the same ids and distances. Like `mesh_link`,
`camera` is a map-layer slug only, not a Layer enum value. It never appears in
`/events`, and it never feeds the place summary.

```json
{
  "type": "Feature",
  "geometry": {"type": "Point", "coordinates": [-120.2748, 37.99242]},
  "properties": {
    "id": "d10-172",
    "layer": "CAMERA",
    "kind": "Traffic camera",
    "severity": "INFO",
    "severityRank": 0,
    "headline": "EB 108 W/O Soulsbyville Rd",
    "areaLabel": "Soulsbyville",
    "source": {"id": "caltrans", "name": "Caltrans CCTV", "url": "https://cwwp2.dot.ca.gov/data/d10/cctv/image/179eb108wosoulsbyvillerd/179eb108wosoulsbyvillerd.jpg", "attribution": "Caltrans"},
    "camera": {
      "imageUrl": "https://cwwp2.dot.ca.gov/data/d10/cctv/image/179eb108wosoulsbyvillerd/179eb108wosoulsbyvillerd.jpg",
      "imageRefreshMinutes": 2,
      "streamUrl": "https://wzmedia.dot.ca.gov/D10/TUO_EB108_WO_Soulsbyville.stream/playlist.m3u8",
      "route": "SR-108",
      "county": "Tuolumne",
      "elevationFeet": 2926,
      "distanceMeters": 0
    }
  }
}
```

- Every feature is `INFO`: cameras are reference views, not hazards. Don't
  count them as active items, and don't read an empty layer as an all-clear.
- `properties.camera` carries the RPC's fields, camelCase. `streamUrl`,
  `direction`, `county`, `elevationFeet` and `imageRefreshMinutes` are omitted
  when Caltrans gives none. `distanceMeters` is always present (0 = inside the
  place). Load `imageUrl` and `streamUrl` straight from Caltrans; the Grid does
  not proxy them.
- `metadata.sourceStatus` is the camera list's health, as on the RPC: `OK`,
  `STALE` with `lastSourceUpdate`, or `UNAVAILABLE` when no list has been
  fetched or cameras aren't configured. `metadata.attribution` is `Caltrans`.
- The site's Map screen shows the layer, with the live snapshot and a video
  link in each camera's popup.

### New: `GET /api/v1/cameras?place=` — Caltrans traffic cameras

**Additive.** The `ListCameras` RPC. It lists Caltrans CCTV cameras in or near
the coverage area, each with a live snapshot image and, where Caltrans
publishes one, an HLS video stream. Seeing the pass is the fastest check on
chain-control and closure data. Cameras are reference views, not events: they
never appear in `/events` or the summary. The `camera` map layer (above) serves
the same list as GeoJSON.

```json
{
  "cameras": [{
    "id": "d10-172",
    "name": "EB 108 W/O Soulsbyville Rd",
    "nearbyPlace": "Soulsbyville",
    "county": "Tuolumne",
    "route": "SR-108",
    "direction": "",
    "location": {"lat": 37.992423, "lng": -120.274801},
    "elevationFeet": 2926,
    "imageUrl": "https://cwwp2.dot.ca.gov/data/d10/cctv/image/179eb108wosoulsbyvillerd/179eb108wosoulsbyvillerd.jpg",
    "imageRefreshMinutes": 2,
    "streamUrl": "https://wzmedia.dot.ca.gov/D10/TUO_EB108_WO_Soulsbyville.stream/playlist.m3u8",
    "description": "",
    "distanceMeters": 0
  }],
  "sourceStatus": "OK",
  "lastSourceUpdate": null,
  "attribution": "Caltrans"
}
```

- **Links, not proxies.** `imageUrl` and `streamUrl` point at Caltrans. Load
  them directly (`<img>`, an HLS player). Re-fetch the image every
  `imageRefreshMinutes` (0 = not reported). `streamUrl` is empty for an
  image-only camera.
- **Which cameras.** A camera is listed when it is within 25 km of a coverage
  area and Caltrans marks it in service. Out-of-service cameras are dropped,
  not flagged, because they serve a "Down for Construction" placeholder.
  Today that is four cameras: Hwy 108 Soulsbyville, Hwy 88 Pine Grove, and
  Hwy 120 at Ferretti Rd and Buck Meadows. **There is no camera on Hwy 4 or
  Hwy 49 inside the area, and none on Ebbetts, Carson or Sonora Pass.** An
  empty list means "no camera nearby", never "all clear".
- **`?place=`** keeps the listed cameras within 25 km of the place, nearest
  first. It accepts any place, including towns and corridors, which contain no
  camera themselves. `distanceMeters` is measured from the place, or without
  `?place` from the nearest coverage area; 0 means inside it.
- **`sourceStatus`** is the camera list's health: `OK`, `STALE` (served from
  an older fetch; `lastSourceUpdate` says when) or `UNAVAILABLE` (no list yet,
  or cameras not configured). The images are live either way.
- **`id`** is `d{district}-{index}`, the Caltrans district plus the portal's
  camera index.
- Not paginated. Carries a weak `ETag`; the list refreshes every 6 hours.

### BREAKING: `road_incident`: Caltrans lane closures from CWWP2, scheduled windows included

**Breaking for consumers that read every `road_incident` row as "happening
now".** Applies to `GET /api/v1/events` (`layer=road_incident`),
`/api/v1/events/{id}` and its history, `/api/v1/history`, the
`road_incident.geojson` map layer, `/api/v1/places/{place}/summary`, and
`/api/v1/sources`. CHP incidents are unchanged.

Lane closures now come from the Caltrans CWWP2 data portal (`cwwp2.dot.ca.gov`,
Districts 3 and 10) instead of QuickMap's `lcs2way.kml`. The KML listed only
closures that were set up at that moment. CWWP2 lists every planned work
window, so the layer now carries upcoming roadwork too. On 2026-10-01 the
incident box held 234 windows (about 24 set up) against the 23 closures the KML
showed.

- **One event per work window.** Caltrans files a multi-day job as one row per
  day, and neither the closure id nor the log number identifies a job: one log
  number can move between places, and some jobs get a new log number every
  day. New ids are `caltrans:d{district}-{CWWP2 index without colons}`, e.g.
  `caltrans:d10-C4QB-0004-2026-10-02-070100`. Don't parse them.
- **`status: SCHEDULED`** for a window not yet set up, with `effective` set to
  its planned start. It becomes `ACTIVE` when the crew radios the closure set up
  (10-97), and `effective` moves to that time. It becomes `RESOLVED` when picked
  up (10-98), cancelled (10-22), or when its window ends without being set up.
  The default `/events` filter (`ACTIVE,SCHEDULED`) therefore now returns
  upcoming roadwork. **Pass `status=ACTIVE` for only what is on the road now.**
- **`expires` stays `null`.** The planned end is an estimate crews overrun. A
  set-up closure stays `ACTIVE` until it is picked up, even past its window.
- **New `roadIncident.closure` block** (`LaneClosureDetail`), on Caltrans
  closures only: `windowId, district, closureId, logNumber, route, direction,
  facility, closureType, workType, lanesClosed, totalLanes,
  estimatedDelayMinutes, closureDuration, plannedStart, plannedEnd,
  endIndefinite, setUpAt, beginLocation, endLocation, begin, end`.
  `roadIncident.logNumber` still carries the closure id.
- **No AI on closures.** The rows are structured, so `headline` (what and why:
  `"Hwy 88 one-way traffic control (Tree Work)"`), `areaLabel` (where:
  `"Hwy 88 at Schneidr Road (Left), near Markleeville"`), `description`
  (`"Closed: lane 1, right shoulder (of 2 lanes). Estimated delay: 10 min."`)
  and `severity` are composed from Caltrans's own fields. On closures,
  `summary`, `enhancement`, `roadIncident.impact`, `.duration` and `.metadata`
  are now empty. Severity: a full closure is `SEVERE` (`MODERATE` on a ramp);
  one-way traffic, alternating lanes or any closed travel lane is `MODERATE`;
  shoulders or turn lanes only is `MINOR`.
- **Closures in place at deploy keep their ids and history.** Each closure
  stored under the old `caltrans:{closureId}-{log}-{hash}` id is matched to its
  CWWP2 window and keeps that id until it is picked up. It gets one revision
  for the new text, not a `RESOLVED` revision plus a duplicate event. Every
  window after that uses the new ids.
- **GeoJSON `road_incident`:** `properties.source` follows the feed. CHP is
  `{"id":"chp","name":"CHP / Caltrans","attribution":"quickmap.dot.ca.gov"}` as
  before; Caltrans closures are
  `{"id":"caltrans","name":"Caltrans","attribution":"cwwp2.dot.ca.gov"}` (every
  feature used to carry the CHP block). `properties.status` is `SCHEDULED` for
  planned windows. `properties.incident.closure` carries `windowId,
  closureType, workType, lanesClosed, totalLanes, estimatedDelayMinutes,
  plannedStart, plannedEnd, setUpAt`. `properties.description` is the composed
  description. `metadata.attribution` reads `quickmap.dot.ca.gov ·
  cwwp2.dot.ca.gov`.
- **Summary:** a `SCHEDULED` road closure is not counted in
  `summary.totalActive`, `severityCounts` or `topEvents`, nor in the `roads`
  domain's `activeCount`, `highestSeverity` or `headlines`. Planned roadwork is
  a calendar; a week of it would bury a live collision. A `SCHEDULED` weather
  watch or PSPS still counts. `mode` never counted `SCHEDULED` events.
- **`/api/v1/sources`:** the `caltrans` row's `attribution` is now
  `cwwp2.dot.ca.gov · quickmap.dot.ca.gov`, and so is the `chain_control`
  layer's `metadata.attribution`, which had said QuickMap alone since CWWP2
  began supplying chain-control levels. The row's health is the lane-closure
  poller's, every 10 minutes. A district file that is unreachable, empty, or
  has stopped regenerating (newest record over an hour old) degrades it, as
  does an in-area row whose set-up/pick-up/cancel flags can't be read. None of
  these ever resolves a closure.

**Migration:** to show only closures on the road now, filter on `status ==
"ACTIVE"` (or request `status=ACTIVE`). Map clients should style `SCHEDULED`
features differently from active ones. Don't key anything on the shape of a
`caltrans:` id.

## 2026-09-30

### `chain_control` map layer: Caltrans CWWP2 merged in

**Not a shape change. Feature ids, headlines and attribution values change.**
Applies to `GET /api/v1/places/{place}/map/chain_control.geojson` and anything
built on it: the `/summary` roads domain, and a road's `chainControlInfo`.

Chain controls now come from **two** Caltrans sources, merged: QuickMap's
`cc.kml` (as before) and the CWWP2 data portal (`cwwp2.dot.ca.gov`, District
10). CWWP2 reports every checkpoint, each with an explicit `R-0` when no
controls are in effect. So `sourceStatus: OK` with zero features is now a
**confirmed** "no chain controls". Before, it only meant "the KML was empty",
which is also what a broken feed looked like. Neither source can erase the
other's controls: a control either one reports is shown.

- **Feature `id`s:** `cc:<checkpoint index>` for CWWP2 entries, e.g.
  `cc:10-ALP-4-0.65-W-14W` (district, county, route, postmile, direction,
  sign); `cc:<message id>` for `cc.kml` entries, as before. When both report
  the same checkpoint, only the CWWP2 entry is served. The layer is a live
  projection, not stored, so no history is affected.
- **Road closures render as closures.** A `cc.kml` "Road Closed" entry (the
  seasonal Ebbetts/Sonora/Tioga gates) used to serve with an empty highway and
  the headline `"chain control"`. It is now `"Highway 4 road closed"`, with
  `category: "closed"`, and severity `MINOR` (rank 1; it was `INFO`). It
  still ranks below an R-1 chain control. Because `/summary`'s roads domain
  counts condition features above INFO as active, an in-area seasonal gate (the
  Ebbetts closure at Mount Reba) now appears in that domain's `activeCount` and
  headlines all winter. The summary `mode` is unaffected.
- CWWP2 entries: `properties.chainControl.highway` reads `Highway 4` /
  `US 50` / `I-80`, `areaLabel` is Caltrans's upper-case checkpoint name
  (`ARNOLD`), `effective` is when the checkpoint entered its level (Pacific
  offset), `source.attribution` is `cwwp2.dot.ca.gov`.
- **`sourceStatus`:** `UNAVAILABLE` (or `STALE` from a cached last-good) when
  CWWP2 fails and `cc.kml` has nothing; `STALE` with features when either source
  fails but the other has controls, when an in-area checkpoint reported a
  malformed status, or when a checkpoint has no position.

## 2026-09-15 (evening)

### New: `GET /api/v1/mesh/telemetry?node=` — one node's telemetry archive

**Additive.** The first endpoint that answers "how did this move", rather than
"what is it now".

An event carries a mesh node's LATEST monitor reading; nothing kept the earlier
ones, so a battery or temperature curve could not be drawn at all. Every accepted
report is now archived, one row per report per node, and this returns them for
one node over a window.

- `node` (required, full public key), `from` and `to` (RFC 3339; default the last
  24 hours, clamped to 400 days).
- Each sample is `{receivedAt, reading}` where `reading` is the same
  `MeshAdminTelemetry` message the event carries — so the archive cannot describe
  a reading differently from the live record, and an unread gauge is `null` in
  both. `reading.reportedAt` is the sample's own time.
- The response carries what a chart needs in order not to lie: `coverage` (what
  the archive holds for this node, so an empty window is distinguishable from a
  quiet node), `cadenceSeconds` (the observed median gap, so a client knows which
  gaps are abnormal), `reboots` (sample times where uptime went backwards, where
  every lifetime counter restarts), and `truncated`.

Per node by design — a cross-node dump is a different product. Retention defaults
to a year (`grid.meshcore.telemetryRetention`).

## 2026-09-15 (later still)

### Fixed: PG&E outages no longer churn geometry (and their revision history stops filling with noise)

**No field changes shape.** What changes is how often a `pge:` event mints a
revision, and what `GET /api/v1/events/{id}/history` contains for one.

PG&E's outage service publishes points on one ArcGIS layer and affected-area
polygons on another, joined on `OUTAGE_ID`. The polygon layer intermittently
answers with **zero rows** — HTTP 200, no error envelope (confirmed live: all
three in-window outages carried polygons at 21:08, none at 21:12, all three again
16 seconds later). We believed it, so every outage's geometry reverted to its
centre point, which moved the content hash, which wrote a revision — and another
when the layer came back. One 7-customer planned outage had accumulated **25
revisions in an afternoon**, every one of them the same area redrawn as a point
and back, with its Hwy 4 corridor `placeIds` entry attaching and detaching each
time.

An outage now keeps the last footprint PG&E published for it while the layer is
blank, and `GET /api/v1/sources` reports `pge` as degraded for those polls —
the condition is surfaced rather than absorbed. Consumers polling
`/api/v1/history` for power events will see far fewer entries; the ones that
remain are real changes.

## 2026-09-15 (later)

### BREAKING: `mesh.telemetry.snr`, `.rssi` and `.hopCount` are now nullable

**Migration: treat `null` as "no bridge has heard this node", and stop reading a
`0` as a measurement.** A consumer that only displays these values needs no
change beyond rendering the absent case; one that does arithmetic on them must
handle `null`.

These three were bare proto scalars, so the gateway's marshaler published an
unset value as `0`. That is a claim, and on live data it was a false one: on
2026-09-15 three of nine operator-monitored repeaters had never been heard by any
MeshCore MQTT bridge, and the API was reporting them as `snr: 0, rssi: 0,
hopCount: 0` — a reading of 0 dB, heard DIRECT, for a node the mesh has not heard
at all. `hopCount` is the sharpest case: 0 hops is a real and useful reading
(heard direct), so it cannot also mean "unknown".

They are wrapper types now, exactly like the admin gauges added earlier today,
and are `null` unless a bridge actually reported the advert they came from —
which `lastAdvertAt` being non-null marks too. The `mesh_node` GeoJSON layer
follows the same rule and had the mirror-image bug: `omitempty` on the scalars
dropped a genuine `hopCount: 0` along with the unset case, so a directly-heard
node looked unheard. Both now omit only what is genuinely absent.

One-time effect on stored history: past revision snapshots decode with these
three fields empty (the old bytes no longer match the field type). They are
hash-excluded volatile values that were never part of an event's identity, and
live nodes repopulate within one telemetry-persist interval.

## 2026-09-15

### New: `POST /api/v1/ingest/{stream}` — authenticated push ingest, and operator-reported mesh telemetry

**Additive. No existing field changes shape or type.** The first WRITE endpoint
on `/api/v1`, plus the data it carries.

Until now the only input for the `MESH` layer was the community MeshCore MQTT
bridges, which see only what a node broadcasts. An operator-run monitor that logs
into a repeater's admin interface can report things no broadcast feed contains —
battery, temperature, uptime, airtime, packet counters — and, uniquely, can
report a node it TRIED to reach and could not.

- **`POST /api/v1/ingest/{stream}`** accepts a report from a configured reporter.
  `Authorization: Bearer <token>` is required; the token is issued per reporter by
  the operator (only its SHA-256 hash is stored in this repository). Returns `202`
  with `{reporterId, stream, accepted, warnings, receivedAt}` — `202`, not `200`,
  because the report is validated and buffered, not yet in the store; the next
  ingest tick merges it. Errors use the same `{code, message}` shape as the rest
  of the surface: `401` unknown token, `403` stream not granted, `404` unknown
  stream, `413` body too large, `429` reporting faster than the configured
  minimum, `400` malformed. The endpoint is not mounted unless a reporter is
  configured, and the CORS policy (`corsAllowMethods: [GET]`) leaves it
  unreachable from a cross-origin browser page.
  - Stream `mesh.repeater` (`schema_version: 1`) carries `{schema_version,
    generated_at, repeaters[]}`; each repeater has an `id` (hex public key or a
    prefix of one), `name`, `last_attempt`/`last_success`, and the metrics listed
    below. **A report is the reporter's COMPLETE current set** — a node omitted
    from a report is treated as no longer monitored.
- **`mesh.reachability`** on `MESH` events and `properties.mesh.reachability` on
  the `mesh_node` layer: `"REACHABLE" | "UNREACHABLE"`. **A node no monitor
  watches has neither**, and must not be rendered as one that is down — the two
  surfaces spell that third state differently, following each one's existing
  convention:
  - on `/api/v1/events` the field is always present (the gateway emits
    unpopulated fields) and reads `"MESH_REACHABILITY_UNSPECIFIED"`;
  - on the `.geojson` layer the property is **omitted**.
  This field IS part of the event's content hash, so a repeater going unreachable
  creates a revision and shows up in `/api/v1/events/{id}/history`.
- **`mesh.telemetry.admin`** on `MESH` events: the last sample an operator monitor
  read off the node (`reporterId`, `reportedAt`, `lastSuccessAt`,
  `lastAttemptAt`, `batteryVolts`, `batteryPercent`, `batteryPercentSource`,
  `temperatureC`, `humidity`, `pressure`, `noiseFloorDbm`, `lastSnrDb`,
  `lastRssiDbm`, `txQueueLen`, `uptimeSeconds`, `airtimeMs`, `rxAirtimeMs`,
  `packetsSent`, `packetsReceived`, `sentFlood`, `sentDirect`, `recvFlood`,
  `recvDirect`, `directDups`, `floodDups`, `fullEvents`, `recvErrors`). The
  `mesh_node` map layer carries a readable subset as `properties.mesh.admin`.
  - **Gauges are absent rather than zero when unread.** A monitor that could not
    read a humidity sensor omits the field; `0` always means a real measurement.
    A node the monitor has NEVER reached carries no `admin` block at all, rather
    than a row of zeroed counters.
  - **Telemetry is excluded from the event's content hash**, so a monitor
    reporting every few minutes refreshes these values without creating a
    revision per report. Consumers polling `/api/v1/events/{id}` see fresh values;
    consumers walking `/history` see only meaningful changes.
- **A node reported by a monitor and heard over MQTT is ONE event.** Monitors
  identify a node by a prefix of its public key; the prefix is resolved against
  the known node catalog, so both inputs converge on the same event id. While a
  node is known only by prefix its id is `meshcore:<prefix>`; once an advert
  supplies the full key the event id becomes `meshcore:<full key>` and the
  prefix-keyed event is retired as superseded. **Do not treat a mesh event id as
  permanent for a node not yet heard over MQTT.**
- **`GET /api/v1/sources` gains one row per reporter** (e.g. `alan-pi`), with the
  same `status`/`lastSuccessAt`/`lastError` health shape as every other feed, so a
  monitor that goes quiet is visible. Mesh events themselves stay attributed to
  the `meshcore` source whichever input observed them.

## 2026-09-02

### `GET /api/v1/sources`: `homepageUrl` populated, source `name`s disambiguated

**Additive plus display-value changes — no field is added, removed or retyped.**
The sources board listed pairs that looked like duplicates of each other. They
were never duplicates: `calfire`/`firis`, `pge`/`psps` and `chp`/`caltrans` are
each two distinct feeds covered by one poller, so every health cell in a pair —
poll interval, thresholds, last success to the second — is identical, and the
name was the only thing distinguishing them.

- **`homepageUrl` is no longer always `""`.** The field has been in the `Source`
  proto since the gateway migration but nothing ever wrote it — there was no
  column behind it. Every source now carries its upstream's human-facing page.
  If you skipped rendering it because it was always empty, it is live now.
- **`name` changed on nine of the ten sources** (only `meshcore` is unchanged).
  Every one now reads `ORG (subject)`, so a row says which feed it is and not
  merely who publishes it — the three shared-poller pairs need it, the rest
  follow the same shape for consistency:

  | id | was | now |
  | --- | --- | --- |
  | `calfire` | `CAL FIRE` | `CAL FIRE (active incidents)` |
  | `firis` | `CAL FIRE / FIRIS` | `FIRIS (fire perimeters)` |
  | `pge` | `PG&E` | `PG&E (electric outages)` |
  | `psps` | `PG&E PSPS` | `PG&E (public safety power shutoffs)` |
  | `chp` | `CHP / Caltrans` | `CHP (traffic incidents)` |
  | `caltrans` | `Caltrans` | `Caltrans (chain control + lane closures)` |
  | `caloes` | `Cal OES` | `Cal OES (evacuation zones)` |
  | `usgs` | `USGS` | `USGS Earthquakes` |
  | `nws` | `National Weather Service` | `National Weather Service (Sacramento)` |

- **`calfire`'s `attribution` was wrong and is corrected**, `CAL FIRE / FIRIS` →
  `CAL FIRE`. That string is an event-level provenance value — a `calfire:`
  incident enriched with an adopted FIRIS perimeter genuinely credits both — and
  it had been copied into the registry row, which describes only the CAL FIRE
  active-incidents feed. FIRIS has its own row. **If you display attribution (you
  should), this is the one whose text you were showing incorrectly.**

`id` is unchanged for every source and remains the stable key — key on `id`, not
on `name`. This entry changes only the source REGISTRY: a row describes the feed,
an event's `provenance` describes that event's contributors, and the two are
allowed to differ. (The next entry does change event provenance.)

### NWS events now carry `provenance.attribution` (it was empty)

**A value fills in where consumers previously got `""`.** Every event on
`layer=weather_alert` — and any event sourced from `nws` — shipped
`provenance.attribution: ""`. NWS was the only source whose events credited
nobody, against the standing rule that attribution renders wherever data does.
It is now `NOAA / National Weather Service`, matching the `nws` source row and
the `fire_weather` / `weather_alert` geojson `metadata.attribution`.

- If you rendered attribution conditionally and NWS alerts showed none, they
  will now show it. **You should display it.**
- `provenance.sourceName` is unchanged in the normal case — it remains the
  **issuing office** (`NWS Sacramento CA`), which is deliberately more specific
  than the source row's name. A product arriving with no `senderName` now falls
  back to `National Weather Service` instead of an empty string.
- **`provenance.sourceUrl` stays empty, deliberately.** NWS publishes no public
  per-alert HTML page — only `api.weather.gov/alerts/{id}`, which is JSON — so
  there is nothing honest to link. This is not an oversight; do not expect one.
- **One-time effect:** `attribution` is part of the event content hash, so the
  first poll after this deploys writes a **single new revision** for each active
  NWS alert, whose diff shows only this field. Expect a small bump in
  `/api/v1/history` around the deploy; it does not repeat.


## 2026-08-13

### New `power` layer: PG&E outages and Public Safety Power Shutoffs

**Additive — nothing existing changes shape.** A new event layer covering both
PG&E electric outages and PSPS de-energizations, sourced directly from PG&E's
public ArcGIS services.

- `GET /api/v1/events?layer=power` — the event feed. `category` separates
  `unplanned` | `planned` | `psps`.
- `GET /api/v1/places/{place}/map/power.geojson` — a new map layer (an
  **eleventh** layer slug; the others are unchanged). Features carry a new
  `properties.power` block.
- `GET /api/v1/places/{place}/summary` — **`domains[]` now contains a `power`
  entry**, always present. If you index `domains` by position rather than by
  `domain`, re-read it by name.
- `GET /api/v1/sources` — **two new rows, `pge` and `psps`.** If you assert on
  the number of sources, that count changed.
- `Event.detail` gains a `power` variant (`PowerDetail`): `outageId`, `cause`,
  `customersAffected`, `crewStatus`, `estimatedRestoration`, and for PSPS
  `eventId`, `eventName`, `timePeriod`, `stage`, `medicalBaselineAffected`,
  `deEnergizationStart`, `deEnergizationEnd`.

Things worth knowing before you render it:

- **Most outages are tiny.** Statewide, the median PG&E outage affects ONE
  customer. Severity reflects that (`<10` customers → `INFO`, `≥10` → `MINOR`,
  `≥100` → `MODERATE`, `≥1000` → `SEVERE`; a *planned* outage is demoted one
  rank because PG&E notified those customers). An outage PG&E reports with **no
  customer count** floors at `MINOR`, not `INFO` — unknown is not evidence of
  small, and its headline says "customer count not reported". Filter with
  `severity_min=MINOR` rather than expecting the feed to be pre-curated — we
  ingest every row so that a disappearing row reliably means "restored".
- **INFO-severity power events are excluded from the place-summary rollup**
  (`totalActive`, `severityCounts`, `topEvents`, `mode`) — the same carve-out
  mesh presence gets, so a quiet county isn't reported as "21 active" on the
  strength of single-premise service calls. They still appear in full in the
  `power` domain, in `/api/v1/events`, and on the map layer. A `MINOR` outage
  (10+ customers) counts normally.
- **`estimatedRestoration` is an estimate, not an expiry.** PG&E routinely
  overruns it, so it is NOT mapped onto `expires` (which stays null) and must
  not be used to hide an event. Same for PSPS `deEnergizationEnd`.
- **A PSPS is `SCHEDULED` until de-energization begins**, then `ACTIVE`. A
  `Warning` stage is `SEVERE`, a `Watch` is `MODERATE`.
- **`medicalBaselineAffected`** is customers whose medical equipment depends on
  grid power. No other feed on this service reports it.
- **Freshness is enforced, not assumed.** PG&E publishes its own ETL stamp; when
  it stops advancing, the `pge` source reports degraded and the layer's
  `sourceStatus` goes `STALE` rather than serving frozen outages as current.

### Evacuations: the directive text was empty, and the "as of" was missing

**Affects every evacuation event and the `evacuation` map layer.** Cal OES moved
the public directive text out of `PUBLIC_INFO` and into `NOTES`, and stopped
populating `ZONE_NAME`, `EVENT_TYPE` and `STATEWIDE_LAST_UPDATED` — measured
empty on **all 37 active rows statewide** on 2026-08-13. Nothing failed, because
a null column parses fine. The visible result was that **`description` was empty
on every evacuation we served** — on the one layer whose whole job is carrying a
county's instruction verbatim — while text like *"...issuing an immediate
EVACUATION ORDER... Leave Now."* sat unread in `NOTES`.

- `description` now falls back to `NOTES` when `PUBLIC_INFO` is empty. Still
  verbatim, still never paraphrased. The documented field wins when present, so
  this survives Cal OES moving it back.
- `observedAt` now falls back to the row's ArcGIS edit timestamp. It was
  **null on every evacuation** before this. It is the only freshness signal the
  layer populates, and it is what makes an ORPHANED zone visible — one a county
  lifted that the aggregation never retracted. If you show an "as of", it will
  now have a value, and that value can be days old.
- `headline` is unchanged and still falls back to the zone id when the zone has
  no name. `NOTES` is deliberately **not** used as a label: its content varies by
  county — a street in Tuolumne, the full sheriff's instruction in Monterey, the
  event type ("Flooding") in Tulare — so it is reliable as text and unreliable as
  a title.

An orphaned zone stays `ACTIVE`. Cal OES still lists it, and retiring a
life-safety event on our own inference would publish an all-clear no authority
issued. The age is surfaced instead, and logged for an operator to chase.

### Evacuations: non-Genasys counties link to their own viewer

**Affects `properties.source.url` on the `evacuation` map layer and
`provenance.sourceUrl` on evacuation events.** A zone in a county that is not on
Genasys used to get the generic `protect.genasys.com` viewer — which does not
contain that county's zones at all. Tuolumne (`US-CA-Toulumne117`) now links to
Tuolumne County's own evacuation-zone viewer.

Note those county viewers show **currently live zones only**, so a zone we still
report can be absent there — that absence is evidence the order was lifted. The
layer-level `metadata.sourceUrl` still points at Cal OES in every state.

### `weather_alert` and `earthquake` map layers now carry `properties.status`

**Additive.** Both omitted `status` while `/api/v1/events` carried it. That was
left over from byte-compatibility with the pre-2026-07 builder, which no longer
exists — and it had become harmful: the 2026-08-11 change made an advance watch
report `SCHEDULED` until its onset *precisely so consumers could distinguish it
from a warning in force*, and told them to read `status`. A map client reading
`weather_alert.geojson` had no such field, so every alert looked equally live.
`status` is the UPPERCASE lifecycle enum, matching `Event.status` and the other
layers.

### Fire weather: `red-flag` no longer starts hours before the Red Flag does

**Affects `conditions.fireWeather.state` and the `fire_weather` map layer.** NWS
lists a product on `/alerts/active` from the moment it is **issued**, which is
routinely hours before the weather. We took any listed Red Flag Warning as
current, so the service reported `state: "red-flag"` while the governing
product's own start time was still six hours away — asserting conditions NWS
says have not begun. Observed live at 2026-08-13T05:49Z against a warning
effective 12:00Z.

This is the same mistake the 2026-08-11 change fixed for the alert itself (which
now reads `SCHEDULED` until onset) and never propagated to the classification
derived from it.

A Red Flag Warning that has not begun now reports **`elevated`**, not
`red-flag` — and not `normal`, which would hide a real issued product. The
warning still supplies `sourceEvent` and the headline, and `elevated` escalates
a place's `mode` to `WATCH` exactly as `red-flag` does, so **nothing is
under-alerted by this**; only the claim about what is happening *now* changes. A
product that publishes no start time is still treated as in force.

### Map layers: `metadata.attribution` really is populated on every layer now

**Follow-up to the 2026-08-11 entry, which was only true of the event layers.**
`road_segment`, `chain_control`, `fire_weather` and `mesh_link` never pass
through the registry lookup that change added, so all four were still serving
`metadata.attribution: ""` in production. They now credit their upstreams from
the same source registry. Two per-feature blocks that were also blank —
`fire_weather` (`nws`) and `road_segment` (`google`) — now carry attribution too.

### Wildfire `headline`: upstream whitespace no longer doubles the separator

CAL FIRE ships trailing whitespace on some incident names, which reached the
headline verbatim: `Dennis Fire  — 16 ac, 40% contained` rendered with a double
space while its siblings rendered correctly. The name, county, location and URL
are trimmed on ingest.

### `conditions?place={town}` returned no weather for 3 of 7 towns

**Affects `GET /api/v1/conditions?place=`.** A TOWN place is a point, so its
bbox is the point itself — and stored place geometry is trimmed to 5 decimals
(the repo-wide GeoJSON convention) while the configured weather coordinates it
is compared against are not. A town therefore matched its own weather only when
its configured coordinates happened to have no more than 5 decimals:
`columbia` (38.034900 vs stored 38.0349) worked, `murphys` (38.139117 vs stored
38.13912) did not.

Live, `?place=murphys` — a resident asking for their own town's weather —
returned an empty list, as did `arnold` and `bearvalley`. All seven towns now
return their location. A zero-width or zero-height box is widened by ~11 m,
which is a rounding allowance and **not** a "near this town" radius: the nearest
pair of configured locations is kilometres apart, so no town picks up a
neighbour. Polygon places are untouched.

### BREAKING: road-incident event ids change, and Caltrans closures stop merging

**Affects every `road_incident` event id.** `Closure ID` is a route-level
PROJECT id, not a closure id, and using it alone merged unrelated closures into
one event. Measured on a live feed of 593 closure rows:

```
Closure ID alone            271 distinct — 77 of them covered >1 closure
Log Number alone             58 distinct — a small per-project counter
Closure ID + Log Number     419 distinct — still merged unrelated closures
+ location text             425 distinct — every group is 1 or 2 rows
```

`C99CB` alone covered **16 unrelated Route 99 ramp closures**; `C128AA` covered
18 spanning ~130 km. Because the id was also the dedup key, 15 of those 16 were
**silently dropped every poll**, and which one survived depended on feed order —
so one stored event's history walked 30 km across the map (33 distinct centroids
under `chp:C99CB`).

New ids, namespaced by feed:

| feed | before | after |
|---|---|---|
| CHP incident | `chp:260813SA0270` | `chp:260813SA0270` (unchanged) |
| Caltrans closure | `chp:C99CB` | `caltrans:C99CB-14-d65d75` |

The Caltrans form is `{ClosureID}-{LogNumber}-{hash of the location text}`. The
location text is what separates closures sharing the first two (the live case:
`C89HA`/`14`, four rows 167 km apart, split by "Lake Almanor Resort Rd" vs
"Eagle Point Campground"). Two captures 9.7 h apart shared 424 of 425 keys with
zero coordinate drift.

**The `chp:` prefix on a Caltrans record is also gone.** Those ids contradicted
the event's own `provenance.sourceId: "caltrans"` — 21 of 27 active incidents in
production. Prefix and source now agree on every row.

**You will see more road incidents.** In the service area the count went 27 → 46
on the same feed: the extra 19 are closures the colliding id was discarding.

**Migration: none needed, and none is possible.** The old ids are absent from the
first successful poll, and `caltrans` is a `resolve` source, so the disappearance
sweep retires them with a recorded closing revision — their history stays
queryable at `/api/v1/history`, it just ends. A rename was considered and
rejected: the mapping is 1:N (one stored row conflated 16 closures, with their
revisions interleaved), so there is no correct way to split it, and attaching the
mashup to whichever closure "won" would give one real ramp closure a fabricated
multi-week history. **If you cache or link road-incident ids, re-fetch them.**

### Road incidents: scope, severity range, and no more invented place names

Three fixes to the road-incident path, all visible in the data.

**Severity spans the scale again.** `light` and `moderate` impact both mapped to
one value, and `api.AlertSeverity` (`INFO|WARNING|CRITICAL`) has no fourth level
— so four impact values squeezed through three and a shoulder closure ranked
with a multi-lane closure. Live before: `{SEVERE 1, MODERATE 26}`. After:
`{SEVERE 1, MODERATE 12, MINOR 3, INFO 2}`. The grid event now grades from the
AI-assessed impact directly (`severe→SEVERE, moderate→MODERATE, light→MINOR,
none→INFO`), bypassing the enum the way weather alerts already do; an incident
whose enhancement was deferred keeps its previous severity. **If you bucket on
`severity`, expect MINOR and INFO road incidents for the first time.**

**`areaLabel` no longer invents geography.** A collision at Sonora Pass was
labelled `"... (near Merced)"` — 134 km away, taken from a CHP *dispatch-centre*
token (`1039 MERCED`). The enhancer now receives a list of places within 15 km
of the incident, built from configured towns, corridors and the settlements
along them, and is told it may name no locality outside that list. Where nothing
is near, the list is empty and the model must name nothing — so remote incidents
keep the feed's own route-and-cross-street text. The impact enum also gained a
rubric anchored to lanes, and the prompt's `"near treasure island"` example —
which demonstrated the exact pattern that produced the bug — is gone.

**The incident scope no longer reaches the Central Valley.** `mother-lode` was
4.7× the service area, taking in Merced, Modesto and Turlock despite a comment
claiming otherwise; 41 of 60 rows were out-of-area and each paid for an AI
enhancement. It is now the service area plus ~27 km for the approach routes.
Live: 27 → 18 incidents in the area, **0 now attach to no place** (was 3).

Cached enhancements are invalidated once by a prompt version in the content-hash
key — without it every already-cached incident would keep serving pre-fix text,
including the hallucinated label, for up to 24h.

## 2026-08-11

### Map layers: `metadata.attribution` is now populated on every layer

**Affects `GET /api/v1/places/{place}/map/{layer}.geojson`.** The field was
hardcoded and returned `""` for every layer except `evacuation`, so eight of the
nine served an empty attribution — while every feature inside them carried a
populated `properties.source.attribution`. It now comes from the source
registry, which has always had a line for each feed, and a layer aggregating two
feeds credits both (`road_incident` → `California Highway Patrol ·
quickmap.dot.ca.gov`).

If you render the envelope's attribution — which is the documented place to read
it — you were displaying nothing for eight layers. No shape change; the field
was always present, just empty. A registry row with no attribution still yields
`""` rather than a fabricated line.

### Wildfire `headline`: acreage carries thousands separators

`Gann Fire — 10339 ac, 90% contained` is now `Gann Fire — 10,339 ac, 90%
contained`. The format is otherwise unchanged (`{name} — {acres} ac, {pct}%
contained`), and only the acreage number is affected — a big fire is the one
that most needs reading at a glance and was rendering least readably. **If you
parse acreage out of `headline`, stop** — `wildfire.acres` is a typed float and
always has been.

### Weather alerts: `headline` is now the reason, not the issuance boilerplate

**Affects `layer=weather_alert` events and `conditions.fireWeather.headline`.**
No field is added, removed or retyped. The `headline` string changes shape:

```
before   Fire Weather Watch issued August 11 at 9:57AM PDT until August 13
         at 9:00PM PDT by NWS Sacramento CA                        (100 chars)
after    Fire Weather Watch — thunderstorms and strong outflow winds  (61)
```

The old value was CAP `properties.headline` passed through verbatim, and every
token in it is already a structured field on the same record — the product name
is `category`, the two stamps are `effective` and `expires`, the office is
`provenance.sourceName`. It said nothing new, in four places at once (the event,
`conditions.fireWeather.headline`, and both the `weather` and `fire` domain
lists on a place summary).

The new value is composed deterministically from the product name plus the
reason clause NWS publishes in `parameters.NWSheadline`, which we were not
parsing. It is **not** AI-generated, deliberately: `headline` participates in the
content hash, so a model-written one would differ on every poll and mint a
revision each time. Where a product publishes no `NWSheadline` — most do not —
the headline is the bare product name (`Winter Storm Watch`).

**If you display `headline`, you get a shorter and more useful line and need do
nothing. If you parsed it for the issuance time or the office, stop** — read
`effective` / `expires` / `provenance.sourceName`, which have always carried
those and are typed. `description` is unchanged and still verbatim.

### Weather alerts: `effective` / `expires` are the hazard's window, not the product's — **behaviour change**

CAP publishes four timestamps in two pairs, and we were reading the wrong pair.
`effective`/`expires` describe the **product**: when the office issued it, and
by when the office must re-issue it. `onset`/`ends` describe the **hazard**. They
routinely disagree, because a watch is issued the moment it is written:

```
                    effective  2026-08-11T09:57  ← issued Tuesday morning
                    expires    2026-08-12T16:00  ← office's re-issue deadline
                    onset      2026-08-13T05:00  ← the storms
                    ends       2026-08-13T21:00
```

We shipped `effective`/`expires` verbatim and never parsed `onset`/`ends` at
all. Two visible consequences, both now fixed:

- **`expires` was often before the hazard.** The Fire Weather Watch above
  advertised `expires: 2026-08-12T23:00Z` for storms running through the 13th —
  the record said the alert was over a day and a half before the weather it
  warns about. **If you hide or grey out alerts past `expires`, you were hiding
  live warnings early.**
- **`status` was never `SCHEDULED` for an advance watch.** The status test
  compared `effective` to now, and `effective` is issuance, so a watch for
  Thursday's storms went straight to `ACTIVE` on Tuesday. It is now `SCHEDULED`
  until `onset`, which is what the field was specified to mean.

`effective` and `expires` now carry `onset` and `ends` when the product
publishes them, falling back to the old values when it does not (most products
publish neither, and are unaffected). No field is added, removed or retyped.

**Event ids do not move.** `NWSAlertID`'s synthesized fallback still keys on the
product's own `effective`, deliberately — an id is an identity, not a schedule.

Same correction applies to `conditions.fireWeather.effective`/`expires`, which
took the same pair from the governing product.

### Weather alerts: `summary` is a regional summary, not a transcription

The AI `summary` on weather alerts was averaging three to four times its useful
length — one live Fire Weather Watch ran to 865 characters, of which ~350 was a
transcription of seven NWS fire zones with their elevation bands (mostly outside
this service's area) plus a restatement of the issuance and expiry times. The
prompt asked it to unwrap the alert's `* WHAT/WHERE/WHEN` blocks into prose with
no length ceiling, so it did.

It is now capped at two sentences / 320 characters and told to lead with the
hazard and what it means locally: no zone identifiers or elevation bands, no
issuing office, no timestamps (all of which the record already carries as typed
fields), and no restating the headline it sits under. Where a place name is
attached to the event it is named, rather than the region described generically.

```
after   Thunderstorms with gusty, erratic outflow winds expected in Ebbetts Pass
        Corridor late Wednesday night through Thursday evening; isolated to
        scattered wet and dry storms with lightning possible even away from main
        rain cores. Lightning may start new fires and could combine with strong
        outflow winds to make fires grow rapidly.
```

Unchanged: `summary` is still absent when enhancement is disabled or over
budget, `enhancement` still badges it with the model and the captured I/O, and
directive text is still never paraphrased — `weatherAlert.instruction` and
`description` remain verbatim.

### Event data: three fields change value (no shape change)

No field is added, removed or retyped, and no URL or status code moves. Three
fields now carry **different values** than they did, and each was wrong before.

**`headline` on `evacuation` events now names the zone.** The format is
unchanged — `Evacuation {Level} — {what}` — but `{what}` was the zone name
falling back to the **county**, and Cal OES frequently sends no zone name. A
county-wide activation therefore produced a dozen simultaneous records all
reading `Evacuation Order — CALAVERAS`, distinguishable only by `id`:

```
before   Evacuation Order — CALAVERAS      (x12, identical)
after    Evacuation Order — CAL-E-109-C
         Evacuation Order — CAL-E-139-D    …
```

A zone that *does* have a name now carries both: `Evacuation Warning — Zone A
(CAL-E-046)`. **If you match on this string, stop** — `evacuation.zoneId` is the
stable identifier and always has been. The zone id is also what an evacuee is
told over the radio, which is why it beats the county as the fallback.

**`areaLabel` on `mesh` events is now empty.** It was being set to the node's
own name, which is not a location: `areaLabel` is the human description of
*where* something is (`Hwy 4 at Avery`, `10km NE of Murphys`), and a mesh node
has coordinates and nothing else. The name was never lost — it is
`mesh.name`, and it is the `headline` — so this removes a duplicate that was
also a false claim. The Grid does not reverse geocode; an empty string is the
honest answer and `geometry` carries the position.

**`mesh.telemetry.snr` / `.rssi` stop being clobbered by absent readings.**
Community MQTT bridges are inconsistent about which keys they send. An advert
that omitted `SNR` was decoding to `0` and overwriting the last real
measurement, so a node heard at 4.5 dB began reporting `0` the moment one
bridge left the field out. Absent and zero are now distinguished, and the last
known reading survives an advert that does not carry one. An explicit `RSSI` of
`0` is also treated as unknown — received signal strength is negative dBm, so
`0` is not a value any radio produces.

`hopCount` is deliberately **not** included in that change: `0` is a real
reading there (a zero-hop beacon heard directly), and it comes from the decoded
over-the-air frame rather than the bridge envelope.

**Consumer impact.** If you display `mesh.telemetry`, values will look
*steadier* and fewer will read `0`; a genuine `0` SNR is still reported. If you
display `areaLabel` for mesh nodes, you now get an empty string — render it as
absent, not as a blank line, and use `mesh.name` for the node's identity.

### Site: `/assets/*` must revalidate (no API change)

Static assets under `/assets/` are served `Cache-Control: no-cache` instead of
`max-age=300`, and every site response now carries an `ETag`, so revalidation
costs a conditional request and a `304` rather than the file again. The page
HTML and the JavaScript it loads are one unit — the script binds to the markup
by element id — and a five-minute window in which a browser could hold new HTML
beside old script produced a hard failure on load after each deploy.
`_astro/*` keeps its immutable caching (those filenames are content-hashed) and
`lib/*` still caches for a day.

## 2026-08-10

### `/api/v1/history` is much faster (no API change)

No request or response shape changed — this is purely a latency fix, recorded
here because consumers were feeling it. The cross-event revision archive was
measured at **6–40s** (`page_size=50` took 18.7s, 39.0s and once timed out at
40s); a browser client with any sane request deadline saw it as a hang.

Cause: `event_revisions` had no index on `observed_at`, so the query behind
`/api/v1/history` scanned the whole revision table and sorted it in a temp
B-tree on every call. Store migration **v4** adds
`idx_revisions_observed(observed_at DESC, event_id ASC, revision DESC)`,
matching the query's `ORDER BY` exactly, so the range filter and the sort are
both satisfied by an index walk. The migration applies automatically on boot
(append-only ladder); no operator action.

**If you previously worked around this** by avoiding `/api/v1/history`, capping
`page_size`, or setting a long client timeout, you can undo that. The per-event
timeline (`/api/v1/events/{id}/history`) was never affected — it keys on the
primary key.

Two things worth knowing that did **not** change, because they are sometimes
misreported as bugs:

- The `from` / `to` bounds **do** filter (verified: `from=2027-01-01` returns 0
  revisions; `to=2026-08-01` returns only July). The window is half-open,
  `[from, to)`, over `observedAt`.
- `observedAt` is **upstream-stamped**, and mesh nodes timestamp their own
  adverts from unsynchronized on-board clocks. A `MESH` revision can therefore
  carry a future time and sort above genuinely newer records. That is the
  upstream value reported verbatim. To ask *when this service learned
  something*, read `ingestedAt`, which we stamp and which is monotonic.

### Site: the documentation site has been rebuilt (no API change)

`data.sierragridteam.org` has moved from the dark dev-console layout to a
"broadsheet" design — paper for reading, black for data. The API is untouched;
this affects only the human-facing site. Three changes worth noting for anyone
who links to or embeds it:

- **The Map screen no longer draws a basemap when nothing can honestly be
  drawn.** If every selected layer is `UNAVAILABLE`, errored, or empty, the map
  element is removed from the page and replaced with a banner naming which case
  it is. A rendered basemap with zero features reads as an all-clear, which this
  API's contract forbids. A *partial* failure counts too: one failed layer among
  eight empty ones is an unknown, not a confirmed-clear region.
- **Events is now a list + full record**, replacing the table + raw-JSON
  inspector. The record shown is rendered by the same code as the `/event`
  permalink page, so the two can no longer disagree. `/event?id=…` is unchanged
  and remains the permalink.
- **Docs endpoint examples are runnable.** Each carries a RUN button that
  fetches that exact URL live and prints the real response, so an example that
  has gone stale now fails visibly instead of quietly misleading.

The remaining screens have now been rebuilt on the same system, completing the
redesign. Nothing below changes a request or a response; they are listed because
they change what a linked-to page looks like or how a control behaves:

- **Roads** leads with the two-idiom split it always should have: road
  *incidents* are events, road *conditions* (congestion, chain control) are
  projections that never appear in `/events`. Incidents are now record rows that
  open the full event; the segment and chain-control tables are unchanged in
  content.
- **Map layer controls are chips, not checkboxes**, and the page prints one
  `GET …/map/{layer}.geojson` per selected layer. Layers are still
  multi-select — several can be drawn at once, as before.
- **History is a feed of records** carrying `rev {n}`, replacing the six-column
  table, and each row now shows its ingest age alongside the id. Filters, the
  date range and paging are unchanged.
- **Places** gains client-side `kind` filter chips and a single directory table
  (place · kind · geometry · parent) in place of the per-kind groups. The
  geometry column distinguishes a full GeoJSON body from `bbox only` — worth
  knowing before you rely on a place for point-in-polygon work. The endpoint
  reference that used to sit at the top of this page now lives only in Docs,
  which has the runnable version.
- **Sources** shows each feed's `attribution` string on the board, and states
  the staleness rule (`STALE` once last success is older than
  `staleAfterSeconds`, default three poll intervals). **Read those live values
  rather than hard-coding intervals** — they are per-source tunables.
- **AI-enhanced text is badged neutrally** rather than in the alert accent. It
  was rendering in signal red, which made a machine paraphrase look like a
  warning. The verbatim upstream `description` remains reachable on every
  record, unchanged.
- **Events was rebuilt around its filter and data regions.** Place moved out of
  the filters into a scope header (it is scope, not a facet); the filters are a
  plain row of chips per facet that requery on click (no apply step); the
  request echo is a sticky black band carrying the literal page size and the
  server's full sort rule including the tiebreak. Row titles lead with the
  record's distinguishing field — `ZONE CAL-E043 — Evacuation Warning` — because
  a headline is not distinguishing for evacuation records, and each row now
  shows both its ingest and observed times. **`status` is now two choices** —
  `open only` (the API default, ACTIVE+SCHEDULED) or `include closed` (all four)
  — rather than four independent checkboxes. Any other subset is still valid on
  the endpoint and can be sent by hand; the echoed URL prints whatever is used.
- **The event detail pane is one flat sequence of open sections** — envelope,
  detail, geometry, provenance, enhancement, revision timeline — each under a
  small caps heading and a heavy rule, with a single raw-protojson disclosure at
  the foot instead of one per card.
- **Relative times are spelled** (`2 min ago`, not `2m ago`) everywhere. In the
  uppercase mono meta lines the compact form read as "two months".
- **Absent values in event data no longer render as a dash.** Absence has three
  distinct meanings and now three renderings: `not provided by source`,
  `n/a for {layer}`, and a red `MISSING` with the source URL for a value that
  should exist and does not. A dash reads as "nothing to report", which is
  precisely the inference the fail-loud contract exists to prevent.

- **Maps are light, and inert until you use them.** The basemap moved from CARTO
  dark to OpenFreeMap's Positron, so hazard geometry now paints in the paper
  severity ramp rather than the dark-adapted one — if you were colour-matching
  screenshots of the map, the hexes changed. Maps also no longer capture the
  scroll wheel: gestures are disabled until the map is clicked or focused, and
  released on Escape. A map whose tile host is unreachable still draws its
  geometry over a blank backdrop rather than rendering nothing.
- **The paper family is neutral, not warm** (2026-08-11). Paper moved
  `#f4f1ea → #fbfbfa` and the four surface tokens beneath it followed
  (paper-sunken, both rules, the faint text tone). Ink, the accent and both
  severity ramps are unchanged, so **if you colour-match hazard geometry or
  chips to this site, nothing you key on moved** — only the page under them.
- **Long ids truncate and copy.** Event ids run to seventy characters
  (`meshcore:3811ef…`); they are clipped with an ellipsis and click-to-copy
  hands over the full value. Copying now marks itself with a tick beside the
  value rather than replacing the text with the word "copied" — the id stays
  legible and the line does not reflow.
- **Every screen that filters now filters the same way.** Map, History, Places
  and Roads used a label/grid form with native `<select>`s while Events used
  chips; they are now one component — a facet per query parameter, labelled with
  the parameter's own name, above the rule that divides the query from its
  results. Behaviour is unchanged on each page except that place is chosen from
  a styled menu rather than an OS dropdown, and a `?place=` naming a corridor or
  a town (rather than an AREA) is now preserved by every picker instead of being
  silently reset by two of them.

**Not changed, and worth stating because it is often asked for:** `/api/v1/events`
returns no total record count. `EventList` is `{events, nextPageToken}` — keyset
pagination over an opaque cursor. Clients cannot render "12 of 47" or a page
count without a server change, and the site does not fabricate one. Where a real
count IS available it is used: the Events header reports
`summary.totalActive` for a scoped place, which is live and exact.

## 2026-08-06

### CORS is now open (`Access-Control-Allow-Origin: *`)

Every `/api/v1/...` response (and the `.geojson` map layers) now returns
`Access-Control-Allow-Origin: *`, so **any** web origin can fetch The Grid
directly from the browser. Previously only an explicit allowlist
(`ersn.net`, `sierragridteam.org`, and localhost dev ports) got a CORS header;
every other origin's cross-origin fetch was blocked by the browser.

**Impact for consumers**: purely additive — nothing that worked before stops
working. If you were on the old allowlist, no change is needed. If you were
building a browser client from any other origin (or a local dev server on a
non-standard port) and hitting CORS errors, those are gone.

No field names, types, status codes, or URLs change. This is a response-header
change only.

Notes:
- The API stays public, read-only, keyless, and **credential-less** — `*` CORS
  is served with `Access-Control-Allow-Credentials: false` (the two are required
  to go together). Don't send cookies/credentials on cross-origin requests; they
  won't be honored.
- Only `GET` is granted cross-origin (`Access-Control-Allow-Methods: GET`). The
  `/mcp` JSON-RPC endpoint is POST and remains not callable cross-origin from a
  browser.

## 2026-08-04

### Wildfire detection widened, and fires now attach to a place by perimeter and by proximity

Fire is now the **widest** thing The Grid watches. Previously the `wildfire`
layer was scoped to the same box as everything else — the union of
`hazards.areas[].bounds` — which was in fact *narrower* than the CHP/Caltrans
incident box, so a fire on the edge of the coverage region could be invisible
until it had already crossed in. No field names, types or status codes change;
what changes is **which fires appear, and on which places**.

Three changes, all wildfire-only (`layer=wildfire` events, the `wildfire`
geojson layer, and the `fire` summary domain):

- **Wider ingest scope.** The CAL FIRE incident filter and the FIRIS perimeter
  query now run over the hazard-area union grown by
  `grid.wildfire.marginDegrees` (default 0.5° ≈ 55 km a side). Expect more
  `wildfire` events in `GET /api/v1/events?layer=wildfire`, including fires
  outside the coverage footprint.
- **In scope by perimeter, not just by point.** CAL FIRE publishes one origin
  coordinate per incident; a large fire's perimeter can reach tens of km from
  it. An incident whose *perimeter* overlaps the scope is now kept along with
  its acreage, containment and incident URL. Previously it was dropped and only
  the orphaned perimeter surfaced, as a bare `firis:` standalone with unknown
  containment.
- **Approaching fires attach to a place.** A wildfire within
  `grid.wildfire.placeBufferMeters` (default 20 km) of an **area** or **town**
  place now attaches to it, so it appears in that place's
  `map/wildfire.geojson`, in `?place=`-filtered event queries, and in the place
  summary — before the perimeter crosses the boundary. Counties and corridors
  are unchanged (strict geometry).

**Consumer note:** a proximity-attached fire is a normal active event for that
place. It counts toward `summary.totalActive` and `severityCounts`, is eligible
for `topEvents`, and can lift `summary.mode` to WATCH/ACTIVE. A place can
therefore report an active fire whose perimeter is not inside its boundary —
that is intended, but if you render "fires in `<place>`" you may want to say
"fires in or near `<place>`".

**Event ids can change for fires that were previously perimeter-only.** A fire
whose CAL FIRE origin point sat outside the old box surfaced as a bare
standalone `firis:<name>` (perimeter acreage, no containment, no incident link).
Now that the incident itself is in scope, the same fire is the richer
`calfire:<uuid>` event with the perimeter adopted. Verified live on the **Gann
Fire** (3,760 ac, Valley Springs): it was `firis:gann` attached only to Calaveras
County and absent from the Ebbetts Pass map entirely; it is now
`calfire:e51208a8-…` with the CAL FIRE incident URL and location, attached to
`area:ebbetts-pass`.

The old `firis:<name>` event is **RESOLVED on the first tick** after its
perimeter is adopted, so the fire is never drawn twice. Previously the `firis`
source's `disappearance: expire` policy would have held the orphan ACTIVE for its
full 24h grace. This applies in steady state too, not just at deploy: any fire
CAL FIRE adds to its curated list after we already had its perimeter now
transitions cleanly. A consumer holding the old id sees `status: RESOLVED` (a
recorded revision — the history is kept, nothing is deleted) and should follow
the `calfire:` event.

## 2026-07-27

### BREAKING: wildfire perimeter source WFIGS → CAL FIRE / FIRIS combo feed

The `wildfire` layer's perimeter source moved from the NIFC WFIGS interagency
upload to the **CAL FIRE / FIRIS combo feed** (`CA_Perimeters_NIFC_FIRIS_public_
view` — the layer CAL FIRE's own public map uses). It combines CAL FIRE Intel +
FIRIS IR-flight + WFIGS perimeters and updates every ~5 min, so mapped perimeters
now appear **hours sooner** (the Dove Fire had a perimeter here while WFIGS still
returned none). Fire geometry/adoption semantics are unchanged; the feed carries
many rows per fire, deduped to one (latest IR flight) before the name-join. See
`docs/design/firis-perimeter-source-design.md`.

**Breaking (source id + event-id namespace renamed).** Migration: repoint any code
keyed on the source id `wfigs`, or on stored `wfigs:` event ids, to `firis`. On
deploy, the old standalone `wfigs:` events are transitioned to `EXPIRED` once (a
recorded revision) and superseded by fresh `firis:` events — a consumer that
cached a `wfigs:` id will get a 404 for it after the swap.

Consumer-visible changes (no field *renames*, but value changes):

- **`GET /api/v1/sources`**: the `wfigs` source row is replaced by **`firis`**
  (name `CAL FIRE / FIRIS`, attribution `CAL FIRE / FIRIS / NIFC`).
- **Event provenance / geojson `source`**: adopted CAL FIRE incidents now carry
  attribution `CAL FIRE / FIRIS` (was `CAL FIRE / WFIGS`); standalone perimeters
  emit `{id: firis, name: "CAL FIRE / FIRIS", attribution: "CAL FIRE / FIRIS /
  NIFC"}` (was the `wfigs`/`NIFC WFIGS` block).
- **Standalone perimeter event ids** use the **`firis:`** namespace (was
  `wfigs:`) — e.g. `firis:{normname}`. Adopted fires keep their `calfire:` ids.
- Standalone perimeters carry **no `containment`/`cause`** (the combo feed has
  neither); `wildfire.containment` is `0` and `cause` is omitted on them. Adopted
  CAL FIRE incidents keep their containment/cause. The wildfire layer's
  `metadata.sourceStatus` now aggregates `calfire` + `firis`.
- **Severity of standalone perimeters may read higher.** With containment unknown
  (treated as 0%), `severity`/`severityRank` sit at the uncontained floor
  (`SEVERE`+), where a WFIGS standalone that reported partial containment could
  previously read lower — a deliberately conservative default for an
  un-cross-referenced active perimeter. Adopted incidents are unaffected (they use
  CAL FIRE's containment). Consumers that style/sort by `severityRank` should
  expect this.
- **Standalone `headline` format** drops the containment clause: `"{name} — {N}
  ac"` (was `"{name} — {N} ac, {P}% contained"`).

### Added — per-location fire-weather forecast (`conditions` + `fire_weather` layer)

Adds a short-range NWS fire-weather forecast — keyless, additive, informational
(never an un-issued Red Flag). See `docs/design/fire-weather-forecast-design.md`.

- **`GET /api/v1/conditions` gains `forecast[]`** — a per-location NWS gridpoint
  forecast (48h hourly), joined to `weather[]` by `locationId`. Each
  `WeatherForecast`: `source`, `issuedAt`, `horizonHours`, `periods[]` (`time`,
  `temperatureCelsius`, `humidityPercent`, `windSpeedKmh`, `windDirectionDegrees`,
  `windGustKmh`), plus an at-a-glance summary (`peakWindGustKmh`/`peakWindGustAt`,
  `minHumidityPercent`). Honors `?place=` (same location set as `weather[]`).
- **The `fire_weather` map layer gains per-location forecast Points.** Alongside
  the region banner (issued state), each in-area configured location now emits a
  `Point` feature with `properties.fireWeather.forecast`
  (`peakWindGustKmh`/`peakWindGustAt`/`minHumidityPercent`/`source`/`issuedAt`/
  `horizonHours`). These are **`severity: INFO`** — a windy/dry *forecast* never
  colors the layer like an issued Red Flag; only the banner carries the issued
  state. Fail-soft: a forecast outage omits the block/points, never blocks
  conditions.
  - **Consumer note (behavioral):** `fire_weather` is now a **multi-feature**
    collection. Discriminate features by `kind` — `Fire weather` (the null-geometry
    banner) vs `Fire-weather forecast` (the per-location `Point`). `properties.
    fireWeather.state`/`category` are **banner-only** (now `omitempty`); code that
    read `features[0]` as the issued state, or assumed `state` on every feature,
    must select the banner by `kind`.

## 2026-07-25

### BREAKING: mesh-node presence layer renamed `NETWORK` → `MESH`

The mesh-node presence layer was enum `NETWORK` while the rest of the surface
called it `mesh_node` (map layer, `/api/v1/mesh` endpoints). That split made the
layer undiscoverable — `?layer=mesh_node` returned `400 unknown layer` while only
`?layer=network` worked, so clients (and MCP agents) concluded no per-node presence
data existed. The layer is now uniformly **mesh**.

**Migration for consumers (ersn.net, sierragridteam.org):**

- **`event.layer` / `topEvents[].layer` now serialize as `"MESH"`** (was
  `"NETWORK"`). Update any equality check on the old string.
- **The event detail block renamed `detail.network` → `detail.mesh`** (same
  fields: `publicKey`, `nodeType`, `name`, `telemetry{…}`). The `.geojson` feature
  property renamed `properties.network` → `properties.mesh` to match.
- **Query values:** `?layer=mesh` is now canonical; `?layer=mesh_node` also works;
  **`?layer=network` is kept as a legacy alias** so existing URLs don't break.
  Applies to `/api/v1/events` and `/api/v1/history`.
- **Unchanged:** the enum *number* (13) — so persisted data needs no migration —
  the map-layer slug/URL (`mesh_node.geojson`), and `properties.layer` on that
  layer (`"MESH_NODE"`, the uppercased slug).
- Per-node fields are otherwise unchanged: `headline`/`areaLabel` carry the node
  name, `observedAt` is when the Grid last heard the node, and
  `detail.mesh.telemetry.lastAdvertAt` is the node's self-reported advert time
  (diagnostic only — node clocks skew).
- The MCP server (`internal/mcp`) advertises the `mesh` layer and how to find a
  node by name in its `grid_events` tool schema and the `grid://reference`
  resource.

## 2026-07-24

### Added — place-scoped mesh topology layer `mesh_link.geojson`

Makes the relay topology a drop-in map layer, consistent with every other
`.geojson` layer (the global `GET /api/v1/mesh/links` stays for whole-mesh views).

- **`GET /api/v1/places/{place}/map/mesh_link.geojson?window=<Go duration>`** —
  the topology scoped to a place, as one self-contained subgraph
  `FeatureCollection`: `Point` features for the nodes located **inside** the place
  **plus the 1-hop neighbours they link to** (so a link out to the wider mesh
  isn't amputated at the boundary), and `LineString` features for the edges among
  them. Node `properties.network` gains **`inRegion`** (`true` = inside the place,
  `false` = a pulled-in neighbour; omitted on the plain `mesh_node` layer). Edge
  `properties.meshLink` carries `a`, `b`, `observations`, `daysActive`,
  `firstSeen`, `lastSeen`, `bestSnr`. Same camelCase envelope + `metadata`
  (`sourceStatus`, etc.) as the other layers; `window` defaults to `72h`.

## 2026-07-23

### Added — mesh relay topology endpoint `GET /api/v1/mesh/links`

The MeshCore relay topology is now served as a **derived, durable** graph instead
of one frozen path sample per node. A path is a property of a *reception*, not of
a node, so per-advert relay paths are rolled up over time and served as a weighted
edge list.

- **New `GET /api/v1/mesh/links?window=<Go duration>`** — the whole mesh's relay
  links (global, not place-scoped). Response `{window, generatedAt, links[]}`;
  each link is `{a, b, observations, daysActive, firstSeen, lastSeen, bestSnr}`
  (`a`/`b` are node public keys, canonical `a < b`). `daysActive` (distinct days
  the link was observed) and `lastSeen` let a client weight and recency-fade an
  intermittent mesh honestly. `window` defaults to `72h`, clamps to ~400d. Join
  `a`/`b` to node coordinates from `GET /api/v1/events?layer=network` (or the
  `mesh_node.geojson` layer) to draw the links.

### BREAKING: Removed — `telemetry.path` / `telemetry.pathNodes` (`NETWORK` layer)

- **`telemetry.path` and `telemetry.pathNodes` are gone** from network events
  (`GET /api/v1/events?layer=network`) and from the `mesh_node.geojson` `network`
  block. They were briefly shipped earlier on 2026-07-23; a single frozen path
  per node was the wrong model. **Migration:** use `GET /api/v1/mesh/links` for
  relay topology. `telemetry.snr`/`rssi`/`hopCount`/`gateways`/`lastAdvertAt`
  remain as last-heard values.

### Changed — trustworthy observed time (`NETWORK` layer)

- **Observed time is our receive time, not the node's.** Mesh node clocks are
  frequently badly skewed (we saw adverts stamped months in the future). A
  network event's `observedAt` — which `/events` orders and `since`-filters on —
  is now **when we received the advert**, never the node-reported timestamp. The
  node's own stamp survives only as `telemetry.lastAdvertAt` (diagnostic). If you
  sorted or filtered network events by `observedAt`, results are now correct.

## 2026-07-16

### Added — MeshCore mesh-node presence (`NETWORK` layer, `meshcore` source)

New data source: MeshCore LoRa mesh-node presence, ingested from community MQTT
bridges. One event per node (keyed by its Ed25519 public key). All additive —
no existing response shape changes.

- **`GET /api/v1/events?layer=network`** — mesh nodes as events. Each carries a
  `network` detail block: `publicKey`, `nodeType`
  (`companion|repeater|room_server|sensor`), `name`, and a nested `telemetry`
  (`snr`, `rssi`, `hopCount`, `path`, `gateways`, `lastAdvertAt`). `severity` is
  always `INFO`; `status` is `ACTIVE` while heard, `EXPIRED` after ~5 days of
  silence (a mesh has no departure signal). Scope: any node advertising a
  location inside a configured area; locationless nodes are dropped.
- **`GET /api/v1/places/{place}/map/mesh_node.geojson`** — a new map layer.
  Point features `[lng, lat]`, the shared camelCase `properties` envelope plus a
  `network` block. Node locations are quantized to ~4 decimals (~11 m).
- **`GET /api/v1/sources`** — a new `meshcore` source row (health = broker
  connectivity: `OK` while ≥1 broker connected).
- **`GET /api/v1/places/{place}/summary`** — a new `comms` domain, present
  **only when the source is enabled**. Mesh presence is ambient `INFO` state, so
  it does **not** count toward top-level `summary.totalActive`, `severityCounts`,
  `topEvents`, or `mode` (same exclusion as baseline conditions, 2026-07-09).

The `telemetry` sub-block is deliberately excluded from the event content hash,
so the advert firehose refreshes liveness without minting revisions — only a
node's identity, role, name, location, or status change writes history.

Disabled by default (no brokers configured). NOTE for the public docs site
(`../web`): add the `network`/`mesh_node` layer + `network` detail block to the
`/api/v1` reference — that source lives outside this repo.

## 2026-07-09

### Fixed — `summary` domains no longer count baseline conditions as active

`GET /api/v1/places/{place}/summary` domains previously set `activeCount` (and
`headlines`) to the raw count of every merged item, including always-present
baseline condition features. On a genuinely quiet area this produced a
self-contradicting rollup — e.g. `mode: QUIET`, `summary.totalActive: 0`,
`topEvents: []`, yet `domains[roads].activeCount: 4` (four OPEN road segments)
and `domains[fire].activeCount: 1` (a "normal" fire-weather banner), all at
`INFO` severity. Now `activeCount`/`headlines` count **active** items only:
every event, but a condition feature (`road_segment`, `chain_control`,
`fire_weather`) only when it is **above `INFO`**. Baseline monitoring (an open
road, normal fire weather) is excluded, so a quiet domain reports
`activeCount: 0` with no headlines. `status`, `highestSeverity`, and the map
layers are unchanged — the full feature set still drives the `.geojson` layers.
A consumer that rendered `activeCount` will now show fewer (accurate) items.

### BREAKING: Changed — enum values are UPPERCASE on the `.geojson` and `summary` surfaces (map clients)

The `.geojson` map layers and the place `summary` previously lowercased a few enum
values that the proto RPCs already emitted as UPPERCASE. They are now consistent:
**every enum value in a response body is the UPPERCASE proto enum name, on every
endpoint.** The lowercase slug form now appears **only** in URLs and the geojson
`metadata` block (resource addressing).

What changes for a consumer:

- **`.geojson` `properties.layer`:** `"wildfire"` → `"WILDFIRE"` (now matches
  `event.layer`). Applies to all eight map layers.
- **`.geojson` `properties.status`:** the event-lifecycle value is now UPPERCASE
  (`"active"`→`"ACTIVE"`, `"scheduled"`→`"SCHEDULED"`) on the `wildfire` and
  `road_incident` layers; the `road_segment` road status too
  (`"open"`/`"closed"`/`"restricted"` → `"OPEN"`/`"CLOSED"`/`"RESTRICTED"`).
  (Evacuation `status` was already the UPPERCASE level `ORDER`/`WARNING`/….)
- **`summary` `topEvents[].layer`:** `"wildfire"` → `"WILDFIRE"`.
- **Unchanged — already consistent across both surfaces:** `severity`/`severityRank`;
  `fireWeather.state` and the `fire_weather` `category` (lowercase-hyphenated
  `normal`/`elevated`/`red-flag`); the per-kind `category` field (free-form source
  slug); the `{layer}` URL path segment and `?layer=` query value (still accepted
  case-insensitively); and `metadata.layer`/`metadata.area` (lowercase slugs).

**Migration:** a map client that string-compared `properties.layer` or
`properties.status` against a lowercase literal must compare case-insensitively
(or against the UPPERCASE name). One rule now holds everywhere: **enum values are
UPPERCASE; slugs — URLs and the geojson `metadata` block — are lowercase.**

### Added — the OpenAPI spec is now published

`GET /api/openapi.json` serves the generated OpenAPI (Swagger 2.0) description of
the `/api/v1` surface (protoc-gen-openapiv2, embedded). The `/docs` page links it.
Previously the spec was only a repo artifact.

## 2026-07-09

### Fixed — road incidents now attach to road corridors

`GET /api/v1/events?place={corridor}&layer=road_incident` (the "road alerts on a
corridor" query) returned **nothing**: corridors are `LineString` places (the
straight origin→destination chord), and event→place attachment used a
point-in-*polygon* test, which never matches a zero-width line — so no incident
ever attached to a corridor. Now a point event attaches to a corridor when it is
within ~1.5 km of the corridor line (`corridorBufferMeters`). `GET
/api/v1/places:resolve?lat=&lng=` gains the same behavior: a point on a monitored
road now resolves to its `corridor:*` place. (The chord is a straight
approximation of the real road, so the buffer is deliberately generous; incident
coordinates are approximate too.)

Also clarified: the `?place=` filter (and `/api/v1/places/{place}`) accept **either
the slug** (`hwy4-murphys-arnold`) **or the namespaced id**
(`corridor:hwy4-murphys-arnold`) — the bare slug is the intended form.

### BREAKING: Changed — the data API is now proto-defined gRPC + gRPC-Gateway at `/api/v1`

The hand-built snake_case `/v1` surface (added 2026-07-05) has been **removed** and
its endpoints re-defined as a Protocol Buffers `GridService` served over
gRPC-Gateway at `/api/v1`. This is the "real prefab project" shape: proto
messages + service definitions, auto-generated OpenAPI, gRPC reflection. Move any
consumer from `/v1/*` to `/api/v1/*` and update field casing.

**What changes for a consumer:**

- **Path prefix:** `/v1/...` → `/api/v1/...`. Query parameters are unchanged (the
  gateway accepts both snake_case and camelCase param names).
- **Field casing:** proto RPC responses are now **camelCase** (was snake_case):
  `next_page_token`→`nextPageToken`, `parent_id`→`parentId`, `observed_at`→`observedAt`,
  `area_label`→`areaLabel`, `matched_address`→`matchedAddress`, `homepage_url`→`homepageUrl`,
  `poll_interval_seconds`→`pollIntervalSeconds`, `last_success_at`→`lastSuccessAt`, etc.
- **Errors (proto RPCs):** now gRPC-standard `{code, codeName, message, details}`
  (was `google.rpc.Status`-style `{code, message, details}`) with the mapped HTTP
  status. The one hand-built endpoint (`.geojson`) still emits the
  `google.rpc.Status`-style body (`{code, message, details}`, no `codeName`).
- **camelCase everywhere (incl. `summary` and `.geojson`).** The place `summary`
  is now the `GetPlaceSummary` proto RPC, so it is camelCase like the rest
  (`place_id`→`placeId`, `active_evacuations`→`activeEvacuations`,
  `severity_counts`→`severityCounts`, `top_events`→`topEvents`, …); the
  `active_evacuations` explicit-null-vs-0-vs-N invariant is preserved (an
  `Int32Value` renders as JSON `null` when unknown). The `.geojson` map layers
  stay hand-built but their `properties`/`metadata` are now **camelCase** too
  (`area_label`→`areaLabel`, `severity_rank`→`severityRank`,
  `source_status`→`sourceStatus`, `updated_at`→`updatedAt`,
  `last_source_update`→`lastSourceUpdate`, `source_url`→`sourceUrl`,
  `generated_at`→`generatedAt`, `has_perimeter`→`hasPerimeter`, `zone_id`→`zoneId`,
  `depth_km`→`depthKm`, `log_number`→`logNumber`, …). Map clients reading the old
  snake_case property keys must update.
- **Also changed by the gateway move:** `HEAD` on `/api/v1/*` now returns `501`
  (the old `/v1` router answered `HEAD`); `page_size` out of range (`0`, `>200`,
  non-numeric) is now silently clamped to `1..200` rather than rejected with
  `400`; the `Accept: application/proto` binary rendering (never widely used) is
  gone — responses are JSON only.
- **Conditional GET (`ETag`/`If-None-Match` → `304`):** most read endpoints now
  carry a weak `ETag`; a matching `If-None-Match` returns `304` and skips the
  work. Coverage: `events/{id}` + `.../history` (keyed on the event revision);
  `events` + `history` lists (a global data-version that bumps on any event
  change, plus the filter set); `places` + `places/{place}` (the directory is
  static within a deploy); and the hand-built `.geojson` (body-hash). Not yet
  instrumented: `conditions`, `sources`, `places:resolve`, `scanners`.
- **`summary` conditional-GET (`ETag`) regressed:** moving to the
  `GetPlaceSummary` proto RPC dropped its body-hash `ETag` (a summary `ETag`
  would have to key off event **and** live-condition freshness, so it was
  deferred). It still carries `Cache-Control: public, max-age=30` — a blanket
  30-second freshness lifetime that in fact applies to **every** GridService RPC,
  including the other not-yet-`ETag`ged reads (`conditions`, `sources`,
  `places:resolve`, `scanners`): proxies/CDN may serve them up to 30&nbsp;s stale,
  and past that window a client gets a full re-download rather than a cheap `304`
  until an `ETag` is added.
- **`sources[].lastSuccessAt` (summary) shape change:** for a never-succeeded
  source it is now an explicit `null` (was an omitted key) — a consequence of the
  proto move (protojson `EmitUnpopulated`).
  (Wired via prefab 0.6.0's `etag` plugin.)

**Endpoint map (`/v1` → `/api/v1`):**

| Old `/v1` | New `/api/v1` | Notes |
|---|---|---|
| `GET /v1/events` | `GET /api/v1/events` | `ListEvents`; `{events, nextPageToken}`. |
| `GET /v1/events/{id}` | `GET /api/v1/events/{id}` | `GetEvent`. |
| `GET /v1/events/{id}/history` | `GET /api/v1/events/{id}/history` | `GetEventHistory`; `{revisions, nextPageToken}`. |
| `GET /v1/history` | `GET /api/v1/history` | `ListHistory`. |
| `GET /v1/places` | `GET /api/v1/places` | `ListPlaces`. |
| `GET /v1/places/{place}` | `GET /api/v1/places/{place}` | `GetPlace`. |
| `GET /v1/places/resolve` | `GET /api/v1/places:resolve` | **Path changed** to an AIP colon custom-verb (avoids the `{place}` route collision). `query.matched_address`→`query.matchedAddress`. |
| `GET /v1/sources` | `GET /api/v1/sources` | `ListSources`; a source's health field is `status`. |
| `GET /v1/scanners` | `GET /api/v1/scanners` | `ListScanners`. |
| `GET /v1/roads`, `/v1/roads/{id}` | *(removed)* | Roads are events: `GET /api/v1/events?place={corridor}&layer=road_incident`. |
| `GET /v1/weather` | `GET /api/v1/conditions` | `GetConditions` — current weather + fire-weather only. **Per-location alerts dropped** (alerts are events: `GET /api/v1/events?layer=weather_alert`). |
| `GET /v1/places/{place}/summary` | `GET /api/v1/places/{place}/summary` | `GetPlaceSummary` RPC, camelCase; evac fail-loud (`activeEvacuations` null vs 0 vs N) intact. |
| `GET /v1/places/{place}/map/{layer}.geojson` | `GET /api/v1/places/{place}/map/{layer}.geojson` | Same envelope, hand-built, now camelCase `properties`/`metadata`. |

The MCP endpoint (`/mcp`) is unchanged for its clients — it now calls `/api/v1`
in-process instead of `/v1`. Conditional-GET / ETag support is not yet wired
(deferred behind a future prefab `WithETag`).

## 2026-07-08

### BREAKING: Removed — legacy `/api/v1` surface

The original `/api/v1` REST surface and its OpenAPI specs have been **removed**;
those paths now return `404`. Everything it served is available on `/v1` (same
binary, same store, same data). Port old URLs with this map:

> **Superseded (2026-07-09):** the `/v1/...` targets in the "Use instead" column
> below were themselves folded back onto `/api/v1/...` on 2026-07-09 — replace
> `/v1/` with `/api/v1/` and see that entry for the current field casing and
> shape. `/v1` now `404`s.

| Removed | Use instead | Notes |
|---|---|---|
| `GET /api/v1/situation/{area}` | `GET /v1/places/{area}/summary` | `layers[]` → `domains[]`; adds `mode`; scanners moved to a sidecar. Evac fail-loud semantics identical. |
| `GET /api/v1/hazards/{area}/{layer}.geojson` | `GET /v1/places/{area}/map/{layer}.geojson` | Envelope byte-unchanged — URL move only. |
| `GET /api/v1/incidents/{area}` | `GET /v1/events?place={area}&layer=road_incident` | Typed `Incident` → Event envelope + `road_incident` detail. |
| `GET /api/v1/weather/alerts` | `GET /v1/events?layer=weather_alert` | Same envelope move. |
| `GET /api/v1/roads*` | `GET /v1/roads*` | Conditions shape kept; adds `?place=` filter. |
| `GET /api/v1/weather*` | `GET /v1/weather*` | Same shape, minus alerts (alerts are events). |
| `GET /api/v1/scanners/{area}` | `GET /v1/scanners?place={area}` | Path → query filter. |
| `GET /api/v1/metrics` (`GetProcessingMetrics`) | *(removed)* | Internal/admin ops surface. |
| `GET /api/docs/*.swagger.json` | *(removed)* | The gRPC-gateway/OpenAPI surface is gone; `/v1` is documented at `/docs`. |

The underlying Roads/Weather/hazards services are unchanged — they're still
consumed in-process by `/v1` and the ingest pollers; only the HTTP/gRPC-gateway
exposure was removed.

### Changed — `ebbetts-pass` coverage is now a polygon, not a square

The `ebbetts-pass` area footprint changed from a coarse square bounding box to a
hand-drawn coverage polygon (`data/places/areas.geojson`): a wedge along the
Hwy 4 corridor (Angels Camp → Bear Valley), bulging northwest to the Tiger Creek
forest above Arnold and extending southeast up Hwy 108 into the Stanislaus
National Forest (Pinecrest / Dodge Ridge), with the corners the square
over-reached cut off — San Andreas & Jackson (NW) and Farmington (SW). Because
area membership is point-in-polygon, events in those trimmed corners no longer
attach to `ebbetts-pass`, so `/v1/places/ebbetts-pass/*`,
`/v1/events?place=ebbetts-pass`, and `/api/v1/hazards/ebbetts-pass/*` return a
tighter, more relevant set; `/v1/places/ebbetts-pass` geometry is now the polygon
rather than a rectangle. The coarse fetch `bounds` were retightened to the
polygon's bounding box (they now reach slightly further east to cover the Hwy 108
/ Stanislaus extension, and no longer reach the far NW/SW). Memberships
re-converge within one poll cycle after deploy. The `/map` page now draws the
area outline so the footprint is visible.

### Changed — road-incident `original_text` no longer carries the "Last updated" stamp

The verbatim Caltrans/CHP incident text (`original_text` on `/api/v1/incidents`
and the road-incident event `description` on `/v1`) previously included the
feed's `Last updated: <date> <time>` line. Caltrans re-stamps that line every
poll, so it churned the stored event and minted a spurious grid revision each
poll (with `observed_at` advancing alongside it, since `observed_at` tracks the
content-observed time). The stamp is already captured structurally (it drives
the incident's last-updated / `observed_at`), so it's now stripped from the
verbatim text. Effect for consumers: `original_text` is slightly shorter (no
trailing "Last updated…"), and road-incident revision history stops showing
no-op revisions — a new revision now reflects a genuine content change.

## 2026-07-07

### Added — MCP endpoint for LLM agents at `/mcp`

A read-only Model Context Protocol server (Streamable HTTP, JSON-RPC 2.0) exposes
the `/v1` data to LLM agents (`docs/design/mcp-design.md`). Eight tools —
`grid_situation`, `grid_events`, `grid_event`, `grid_conditions`, `grid_resolve`,
`grid_places`, `grid_sources`, `grid_history` — plus a reference resource and a
`hazard_briefing` prompt. It's a thin in-process adapter over `/v1`: geometry is
stripped for token efficiency (a compact `location` centroid/bbox replaces it),
and the fail-loud honesty contract is preserved (per-source status, evacuation
`null`-vs-`0`, a reference-only disclaimer on every result). Tools accept a place
slug, an address, or `lat,lng`. Read-only and unauthenticated, like the rest of
the API. `GET /mcp` returns 405 (no server→client stream); clients POST JSON-RPC.

### Changed — wildfire severity now factors in fire size, not just containment

Wildfire `severity` was derived from containment percentage alone, which capped
every fire at MODERATE once it reached ≥50% containment and never returned
EXTREME — a 5,000-acre fire at 55% contained read MODERATE. Severity now also
weighs fire **size** (NWCG fire size classes) and is biased to over-estimate
active threat: it's the higher of the containment heuristic and a size
escalation, so a fire is never rated *below* its old value. Large, still-active
fires escalate — ≥1,000 ac and <50% contained → EXTREME, ≥100 ac → SEVERE;
small/contained fires are unchanged (e.g. a 9.5-ac fire at 60% stays MODERATE).

Affects `severity`/`severity_rank` on wildfire events (`/v1/events?layer=wildfire`,
the `.geojson` wildfire layer) and, transitively, place `summary` rollups and the
area `mode` (a large partly-contained fire can now push a place to ACTIVE). No
field or shape changes; only the computed value.

### Fixed — weather alerts were scoped to the wrong NWS zones (out-of-area alerts)

The configured NWS forecast zones were incorrect, so `weather_alert` events (and
the `fire_weather` classification) covered the wrong geography. `CAZ065` — used
for Calaveras mountain towns — is actually **"San Gorgonio Pass Near Banning"**
(a Southern California zone, NWS San Diego), which leaked an Extreme Heat Warning
into the central-Sierra service area; `CAZ258/259` (labeled Tuolumne) don't
exist. Corrected to the NWS Sacramento (STO) elevation-banded zones that actually
cover Calaveras & Tuolumne, each verified against `api.weather.gov/points`:
`CAZ137` (1000–3000 ft), `CAZ138` (3000–5000 ft), `CAZ139` (above 5000 ft).

Effect on consumers: out-of-area (SoCal) weather alerts stop appearing on
`/v1/events?layer=weather_alert`, `/api/v1/weather/alerts`, the map
`weather_alert` layer, and per-location `alerts`; real Motherlode/Sierra alerts
are now scoped correctly. Config-only change (`prefab.yaml`); no field or shape
changes.

## 2026-07-06

### Changed — evacuation `source_url` now deep-links into the specific Genasys zone

Evacuation events previously carried the generic Genasys viewer homepage
(`https://protect.genasys.com/`) as their `source_url`. When the Cal OES
`ZONE_ID` is a Genasys/Zonehaven-scheme id (`US-CA-X{county}-{agency}-{zone}`,
e.g. `US-CA-XCA-CCU-153`), the per-event `source_url` now deep-links straight to
that zone: `https://protect.genasys.com/zones/{ZONE_ID}`. This affects both
`provenance.source_url` on `/v1/events` (`layer=evacuation`) and the per-feature
`properties.source.url` in `/v1/places/{place}/map/evacuation.geojson` (and the
legacy `/api/v1/hazards/{area}/evacuation.geojson`).

- Counties **not** hosted on Genasys (e.g. Tuolumne, whose ids look like
  `US-CA-Toulumne101`) keep the generic viewer URL — we don't map their bespoke
  per-county viewers.
- The **layer-level `metadata.source_url` is unchanged** (still the generic
  viewer) — it must stay valid in the fail-loud UNAVAILABLE/empty states.

No field names or shapes change; only the `source_url` value is now more
specific. Consuming sites can link users directly to the affected zone.

### Changed — rebrand to **The Grid** + primary domain moves to `data.sierragridteam.org`

The service is now **The Grid**, the S.I.E.R.R.A data service. Its primary home is
**`https://data.sierragridteam.org`**; `info.ersn.net` remains a supported CNAME
alias through the transition, and ersn.net is a consuming site ("powered by
S.I.E.R.R.A"). **No endpoint paths, field names, or response shapes change** —
consumers on either hostname keep working. Point new integrations at
`data.sierragridteam.org`.

Cosmetic metadata updated to match: the OpenAPI docs served at
`/api/docs/{roads,weather}.swagger.json` now carry the title "The Grid — Roads/Weather
API" and contact `data.sierragridteam.org`, and the NWS `User-Agent` identifies
`data.sierragridteam.org`. The Go module path and GitHub repo were **renamed**
`github.com/dpup/info.ersn.net/server` → **`github.com/sierragridteam/sierra-data`**
(internal identity only — no effect on the HTTP API or its consumers).

### Added — road geometry: `Road.polyline`, and `road_segment` follows the highway

`GET /api/v1/roads` (and `/v1/roads`) now include a `polyline` on each road: an
ordered array of `{latitude, longitude}` tracing the actual route, decoded from
the Google Routes polyline we already request (Compute Routes **Pro** SKU — no
billing change). It falls back to a straight `[origin, destination]` pair when
the routing call is unavailable (e.g. no API key). Additive, non-breaking.

Consequently the **`road_segment` map layer** — `/api/v1/hazards/{area}/road_segment.geojson`
and `/v1/places/{place}/map/road_segment.geojson` — now draws each segment along
that polyline instead of a straight origin→destination line, so corridors follow
the highway. Same `LineString` geometry type, just more vertices; a straight
2-point line is still emitted as the fallback. (The corridor *place* geometry in
`/v1/places` is seeded statically and remains the 2-point line for now.)


### BREAKING: Changed — coverage area renamed `calaveras` → `ebbetts-pass` (`/api/v1` hazard URLs)

The one configured coverage area was mis-named "Calaveras County" (slug `calaveras`)
but actually spans **Calaveras and Tuolumne** along the Hwy 4 + Hwy 49 corridor, and
its slug shadowed the real `county:calaveras-county` place. It is now
**"Ebbetts Pass Corridor"**, slug/id `ebbetts-pass` (`area:ebbetts-pass`). Naming
convention going forward: coverage areas are named for their corridor/region
identity, never for an administrative unit they could be confused with.

The area slug is the `{area}` path segment on the legacy hazard endpoints and the
`{place}` segment on the new ones, so the URLs move:
- `/api/v1/hazards/calaveras/{layer}.geojson` → `/api/v1/hazards/ebbetts-pass/{layer}.geojson`
- `/api/v1/situation/calaveras` → `/api/v1/situation/ebbetts-pass`
- `/api/v1/scanners/calaveras` → `/api/v1/scanners/ebbetts-pass`
- `/v1/places/calaveras/*`, `?place=calaveras` → `ebbetts-pass`

**Consumers hitting `/api/v1/hazards/calaveras/*` (e.g. ersn.net maps) must update
the slug.** Done pre-deploy, so no stored-data migration (the dev DB is re-seeded).
Also fixed a docs typo that showed the county id as `county:calaveras` (correct:
`county:calaveras-county`).


### Changed — SQLite journal mode is configurable; default TRUNCATE (EFS-safe)

The grid store's journal mode is now `grid.journalMode` (`PF__GRID__JOURNALMODE`),
defaulting to **TRUNCATE** — which works on both local disk and a network
filesystem (NFS/EFS). WAL (the previous hardcoded mode) is faster for concurrent
reads but its memory-mapped `-shm` sidecar does **not** work over NFS/EFS, so it
is now opt-in and only for a real local disk. Rollback modes (TRUNCATE/DELETE/
PERSIST) run with `synchronous=FULL` (crash-safe history); WAL keeps NORMAL. Ops:
mount the persistent volume at the `/data` directory (not the file); a single
writer + single running task is required. Deploying on EFS needs no config change
(TRUNCATE is the default); WAL on local disk is `PF__GRID__JOURNALMODE=WAL`.


### Added — AI enhancement transparency: model I/O on `Event.enhancement`

`Event.enhancement` now carries `request` (the incident-specific prompt sent to
the model), `response` (the raw structured JSON returned), and a populated
`enhanced_at` (when the model ran — was previously unset on road incidents). So a
client can show what was sent and what came back, not just that enhancement
happened. Applies to both AI-enhanced layers (road incidents, weather alerts).
The data is **persisted** with the event (stored per revision, survives restart,
returned by `/v1/events/{id}` and `/history`) but **excluded from the content
hash**, so capturing it never churns revisions. On `/api/v1/incidents`, the same
I/O is exposed additively as `ai_request` / `ai_response` / `ai_enhanced_at`.

**Opt-in to keep lists lean.** The heavy `request` / `response` strings are
**omitted by default** and returned only when asked via `?enhancement_io=true`
(also `1`/`yes`). The lightweight provenance (`model`, `enhanced_at`, `fields` on
`/v1`; `ai_enhanced_at` on `/api/v1`) is always present. Applies to `/v1/events`,
`/v1/events/{id}`, `/v1/events/{id}/history`, `/v1/history`, and
`/api/v1/incidents`. The data site's event-detail page requests it; list views
and other consumers stay small by default.

### Added — `/api/v1/incidents[].original_text` (verbatim pre-AI text)

Each incident now carries `original_text`: the raw upstream feed text (CHP CAD
log / radio codes) as received, **before** any AI enhancement. `description` may
be an AI narrative; `original_text` is always the verbatim original, so a client
can show both — the "translate, never assert" transparency contract. Additive
field; existing consumers are unaffected.

### Fixed — road incident text roles on `/v1` events

For an AI-enhanced incident the `/v1` event now reads: `headline` = the short AI
condensed line, `summary` = the AI narrative, `description` = the **verbatim
original** (from `original_text`). `Event.enhancement.fields` accurately lists the
AI-generated Event fields (`headline, summary, severity`) — previously it listed a
`summary`/`description` that no longer matched the mapping. The
`.geojson` map envelope is unchanged (it shows the readable narrative as
`description`; byte-compatible).

## 2026-07-05 18:00 UTC

### Added — Grid Info Service v2: a `/v1` surface, a persistent event store, and a data site

The service now normalizes every hazard source into a canonical **event** model
persisted in SQLite with full revision history, and serves it through a new
first-principles API at `/v1` alongside a public data site. `/api/v1` is
untouched in shape (see the migration note below for behavior changes on the
hazard layers). All `/v1` JSON is **snake_case** (proto field names on the wire);
timestamps are RFC 3339; errors are `google.rpc.Status`; ETags/`If-None-Match`
everywhere. Full reference: the site's `/docs.html` (when deployed) and
`docs/design/v2-api-spec.md`; build/design notes in `docs/design/v2-implementation-plan.md`.

**New `/v1` endpoints:**

- `GET /v1/places/{place}/summary` — one-fetch place rollup: `mode`
  (QUIET/WATCH/ACTIVE), a cross-layer `summary`, per-`domains[]` status, top
  events, and a source-health sidecar. Carries the evacuation fail-loud invariant
  (`active_evacuations: int|null` + `evacuation_status`). Replaces
  `/api/v1/situation/{area}` (`layers[]` → `domains[]`, adds `mode`, scanners
  moved out).
- `GET /v1/places/{place}/map/{layer}.geojson` — RFC 7946 FeatureCollection per
  layer, envelope byte-identical to `/api/v1/hazards/{area}/{layer}.geojson`
  (map cutover is a source-URL swap).
- `GET /v1/events` — cross-layer query with filters
  `place,layer,status,severity_min,since,page_token,page_size` (default status
  `ACTIVE,SCHEDULED`), keyset pagination. Subsumes `/api/v1/incidents/{area}`
  (`layer=road_incident`) and weather-alert listing (`layer=weather_alert`).
- `GET /v1/events/{id}` — current revision of one event.
- `GET /v1/events/{id}/history` — that event's revision timeline.
- `GET /v1/history` — cross-event revision archive (`place,from,to,layer`).
- `GET /v1/places` / `GET /v1/places/{place}` — place directory (`kind`,`q`
  filters); places addressable by slug (`ebbetts-pass`) or id (`county:calaveras-county`).
- `GET /v1/places/resolve?lat=&lng=` or `?address=` — point/address → containing
  places, most-specific first (address path geocodes via the keyless Census
  geocoder).
- `GET /v1/roads` / `GET /v1/roads/{id}` — road conditions passthrough with an
  optional `?place=` bbox filter (alerts field retained).
- `GET /v1/weather` / `GET /v1/weather/{location}` — weather conditions +
  `fire_weather`, **minus per-location alerts** (alerts are events now — see
  below).
- `GET /v1/scanners?place=` — Broadcastify feed config (link-out only).
- `GET /v1/sources` — the source registry with per-source health.

**Event detail blocks are kind-specific only.** Each `detail` oneof block carries
only fields not already in the envelope — the incident/alert type is `category`,
the human location is `area_label`, the short line is `headline`, the sending
office is `provenance.source_name`, and the source page is `canonical_url`. The
`road_incident` `metadata` map additionally strips internal keys (`style_url`, a
KML rendering artifact; `source`; and `duration`, which is promoted to the typed
field). The `.geojson` envelope is unchanged (byte-compatible).

**Persistence (SQLite + revision history).** Events, their full revision
snapshots, the place directory, and source health live in a SQLite database
(`grid.dbPath`, default `./data/grid.db`; production points at a persistent volume (EFS) via
`PF__GRID__DBPATH=/data/grid.db`, mounted at `/data` in the container). The store
is the system of record: a restart **rehydrates** all events and revisions — no
warm-up re-fetch needed. Every state transition (including the all-clear when an
event leaves its feed) is written as a revision, so history is complete and
replayable.

**Sources registry + per-source health.** `/v1/sources` (and every
`source_status` on the map/summary endpoints) is driven by a registry of the
upstreams — `usgs, calfire, wfigs, caloes, nws, chp, caltrans` — each carrying
`status` (`OK|STALE|UNAVAILABLE`), last success/attempt times, poll interval, and
last error. A poll degrades a source `OK → STALE` (within 3× its poll interval of
the last success) `→ UNAVAILABLE` as failures age.

**Data site at `/`.** The homepage handler is replaced by an embedded static
site (`data.sierragridteam.org`) served at `/`: a source-health board, an event
explorer + detail/revision views, a place directory + zone resolver, a map layer
previewer, a history browser, and the hand-authored `/v1` reference at
`/docs.html`. Self-contained (MapLibre GL vendored, no CDN). The Docker
healthcheck on `GET /` still works.

### Changed — `/api/v1` hazard event layers are now store-backed (same envelope; behavior notes)

The five **event-backed** `/api/v1/hazards/{area}/{layer}.geojson` layers
(`wildfire`, `evacuation`, `weather_alert`, `earthquake`, `road_incident`) are
re-backed by the grid event store through a projection that is byte-compatible
with the previous live builders. The **conditions** layers (`road_segment`,
`chain_control`, `fire_weather`) are unchanged live projections. The envelope,
field names, and severity scale are identical; these are the deliberate behavior
changes (each also applies to the new `/v1/.../map/{layer}.geojson`):

- **`wfigs` standalone perimeter ids are stabilized.** A NIFC/WFIGS perimeter not
  joined to a CAL FIRE incident now has id `wfigs:{normalized-name}` (with a
  `-2`,`-3` centroid-ordered disambiguator for same-name perimeters), instead of
  the previous slice-index id that changed across polls. Ids were never stable
  before; treat this as an id-stability fix.
- **NWS "Extreme" alerts now rank `EXTREME` (rank 4), not `SEVERE`.** The store
  maps NWS severity directly; the old path collapsed "Extreme" into the API's
  `CRITICAL`, which projected to `SEVERE`. Sort/color for the top of the scale
  shifts up one rank. (`weather_alert` layer only.)
- **`earthquake` `updated_at` is omitted when it equals the event time.** Matches
  the prior omit-when-zero behavior; consumers already treated a missing
  `updated_at` as "never revised".
- **Upstream outages now serve `STALE` with the last-good stored data instead of
  `UNAVAILABLE`-empty**, once a source has succeeded and still has active events
  stored. The store *is* the last-good cache, so a transient source failure no
  longer blanks a layer that has data to show; `UNAVAILABLE`-empty is reserved
  for a source that failed with nothing stored to serve. The evacuation
  life-safety invariant is preserved: `UNAVAILABLE` still means empty features and
  `active_evacuations: null` — an error never becomes a `0`.
- **Store-backed layers no longer regenerate AI enhancement every poll.**
  Enhancement (and the summary text) is content-hash-gated and persisted with the
  event, so an unchanged alert keeps its enhanced fields across polls instead of
  being re-generated per refresh cycle — fewer OpenAI calls, stable output.
- **`road_incident` `headline` role corrected.** For an AI-enhanced incident,
  `headline` is now the short, card-renderable `condensed_summary` (previously it
  held the long detail text). The `/api/v1/hazards/{area}/road_incident.geojson`
  envelope shows the short headline + the readable narrative as `description`;
  the full `/v1` event field roles (`summary` = AI narrative, `description` =
  verbatim original) are finalized in the 2026-07-06 entry above. Unenhanced
  incidents (no condensed summary) keep the readable text as the `headline`. On
  deploy, existing stored incidents self-heal to the new shape on their next
  enhanced poll.

### Changed — weather alerts removed from `/v1/weather` (still on `/api/v1`)

On the new surface, `/v1/weather` and `/v1/weather/{location}` no longer carry
per-location `alerts[]` — weather alerts are events, queryable at
`/v1/events?layer=weather_alert` (and projected on the `weather_alert` map
layer). `fire_weather` stays on `/v1/weather`. The legacy `/api/v1/weather*` and
`/api/v1/weather/alerts` endpoints are **unchanged** — alerts remain there for
existing consumers.

### Deprecation plan — `/api/v1` (per `docs/design/v2-api-spec.md` §6)

`/api/v1` and `/v1` run on the same binary over the same store; there is no
compatibility shim to maintain. Frontends cut over per page: map layers first
(URL swap, zero shape risk), then the Now page onto `/summary`, then
incident/alert views onto `/events`. `/api/v1` will be **deleted after N quiet
weeks** in the access logs — target weeks, not months. New pollers (PSPS, FIRMS,
gauges, AQI) land on `/v1` only. Old → new mapping:

| Current | New |
|---|---|
| `/api/v1/situation/{area}` | `/v1/places/{area}/summary` |
| `/api/v1/hazards/{area}/{layer}.geojson` | `/v1/places/{area}/map/{layer}.geojson` |
| `/api/v1/incidents/{area}` | `/v1/events?place={area}&layer=road_incident` |
| WeatherService `/weather/alerts` | `/v1/events?layer=weather_alert` |
| `/api/v1/roads*` / `/api/v1/weather*` | `/v1/roads*` / `/v1/weather*` (weather minus alerts) |
| `/api/v1/scanners/{area}` | `/v1/scanners?place={area}` |

## 2026-07-04 21:00 UTC

### Added — region incidents are now AI-enhanced, with model-assessed severity

`GET /api/v1/incidents/{area}` items now go through the same AI pipeline as
road alerts (model: gpt-5-mini). Additive, non-breaking:

- `description` becomes a readable narrative (e.g. "A collision with injuries
  occurred; emergency services are on scene") instead of the raw type line.
- New optional fields on `Incident`: `condensedSummary` (short mobile text),
  `impact` (`IMPACT_NONE|LIGHT|MODERATE|SEVERE`), and `metadata` (structured
  extras like vehicles involved / injuries).
- `severity` is now derived from the model's impact assessment (severe →
  CRITICAL, moderate/light → WARNING, none → INFO — same mapping as road
  alerts) instead of a keyword heuristic, so severity values may shift for
  equivalent incidents compared to before.
- Enhancement is cached 24h by content hash and capped per refresh, so a large
  backlog enriches over a few refresh cycles — an incident may appear on one
  poll with structural fields and keyword-heuristic severity, then enhanced
  (with model severity) on the next. Consumers should treat the new fields as
  progressive enrichment.

## 2026-07-04 00:00 UTC

### BREAKING: Changed — weather alerts are now NWS-only; weather refresh 5m → 15m

The server was exceeding OpenWeather's One Call 3.0 free cap (1,000 calls/day)
fetching per-location alerts that, for US locations, are relabeled NWS data we
already fetch directly. OpenWeather is now used **only** for current conditions.

- **`GET /api/v1/weather/alerts`**: alerts with `source: "OPENWEATHERMAP"` are
  gone; every alert now has `source: "NWS"`. **Migration**: drop any
  source-based branching; read `headline` + `description` (authoritative NWS
  wording). The AI-enhancement fields `summary`/`details` — previously populated
  on OpenWeatherMap alerts — are empty on NWS alerts (unchanged for NWS-sourced
  alerts; the fields remain in the schema).
- **`GET /api/v1/weather`** (and `/weather/{location_id}`): per-location
  `alerts[]` are now the NWS alerts active in the location's configured forecast
  zone, instead of OpenWeather One Call alerts. Same `WeatherAlert` shape, but:
  ids are NWS URNs (no longer prefixed `{locationId}_…`), `zones` is populated,
  and the same alert appears under every location in the affected zone.
- The `hazards` `weather_alert` layer inherits this: feature `source` is always
  `NWS` now.
- **Freshness**: `weather.refreshInterval` raised from 5m to **15m** (current
  conditions may be up to ~15 minutes old; up to 30m when serving stale on an
  upstream failure). Alert latency is effectively unchanged — NWS alerts refresh
  on the same interval and NWS is the originating source.
- Reliability note: a NWS outage on the alerts path now propagates as an
  error/stale-cache response rather than being silently absorbed, consistent
  with the fail-loud `source_status` contract.
- Bug fix: the weather endpoints' serve-stale-on-upstream-failure fallback was
  dead code (the cache accessor it used never returns stale entries), so an
  upstream failure after the TTL returned an error even when ≤2×TTL-old data
  existed. The fallback now works: on refresh failure you may receive stale
  data with `lastUpdated` reflecting its true age, instead of a 5xx.

## 2026-06-29 00:00 UTC

### Changed — evacuation now distinguishes "no active zones" from "feed error"

Previously a healthy Cal OES feed reporting **no** active evacuation zones was
indistinguishable from a Cal OES **error**: both returned `source_status:
UNAVAILABLE` with empty features (and `situation.active_evacuations: null`). On a
normal quiet day that read as a permanent outage. The two are now split:

- **Confirmed-empty** (Cal OES healthy, no active zones):
  `…/evacuation.geojson` → `metadata.source_status: "OK"` with `features: []`;
  `…/situation` → `evacuation_status: "OK"`, `active_evacuations: 0`.
- **Error/unreachable** (transport error, non-2xx, or ArcGIS error-envelope):
  `source_status: "UNAVAILABLE"`, `evacuation_status: "UNAVAILABLE"`,
  `active_evacuations: null` (unchanged).

So `active_evacuations` can now be `0` (it previously never was). Consumer action:
render `0` as "no active evacuations reported by Cal OES" (still caveated — the
Genasys `source_url` is present in every state and it is never a guaranteed
all-clear), and keep rendering `null` as "unknown — check Genasys". The safety
invariant is preserved: **an error never becomes a `0`** (empty results are not
cached, so a later fetch error can't replay a stale `0`).

## 2026-06-27 01:15 UTC

### Changed — road-condition alerts are now localized to the matching segment

`GET /api/v1/roads` no longer duplicates a route-wide Caltrans road condition
(`roads.dot.ca.gov`, `alerts[].title = "SR N Road Condition"`) onto every
monitored segment of that highway. These advisories have no coordinates, so the
feed returns every condition on the route statewide; a segment now shows one only
when the condition text matches that segment's section/`locationKeywords`.

Effect for consumers: fewer, correctly-placed condition alerts. An out-of-area
advisory (e.g. an SR-4 closure at the Delta) no longer appears on the Calaveras
SR-4 segments, and the "No traffic restrictions are reported" filler no longer
shows. Geolocated CHP/lane-closure incidents (which have real coordinates) are
unaffected. No response-shape change.

## 2026-06-27 00:30 UTC

### Changed — hazard layer resilience + contract polish (code-review follow-up)

Hardening pass on the M1–M5 hazard endpoints. All additive/clarifying — no
consumer of the (still-unreleased) hazard API needs to change, but new fields and
states are now observable:

- **`source_status: STALE` is now emitted** (previously only OK/UNAVAILABLE). A
  layer reports `STALE` when it is serving the last good fetch after a transient
  upstream failure, or when one of a layer's multiple sources failed (e.g. CAL
  FIRE up but WFIGS down). `metadata.last_source_update` (and, in `/situation`,
  `layers[].last_source_update`) carries the RFC3339 time of that last good fetch.
- **`/situation` `active_evacuations` now also reports a count when evacuation
  data is `STALE`** (served from cache), with `evacuation_status: "STALE"`. It
  remains `null` only when truly `UNAVAILABLE`. Still never `0`.
- **`road_segment` numeric fields (`delay_minutes`, `duration_minutes`,
  `distance_km`) are now omitted when a segment has no live data yet**, instead of
  serializing `0`. A present `0` now unambiguously means a real zero (e.g. no
  delay). `congestion`/`status` were already omitted when absent.
- Evacuation zones are now selected by the area's geographic bounds (ArcGIS
  spatial query) rather than a county-name list, so an in-area zone tagged to a
  neighboring county is no longer dropped. No response-shape change.
- Internal: the new upstreams (USGS, CAL FIRE, WFIGS, Cal OES) and the live
  Caltrans chain-control fetch are now server-side cached (2–5 min TTL) with
  stale-on-error fallback; a burst of map clients no longer fans out to every
  source on every request.

## 2026-06-26 23:55 UTC

### Added — hazard layers M2–M5 (earthquake, wildfire, evacuation, situation rollup)

Completes the hazard aggregation roadmap. All additive — existing endpoints and
the M1 layers are unchanged.

New GeoJSON layers at `GET /api/v1/hazards/{area}/{layer}.geojson`:

- `earthquake` — USGS events (M≥2.5, last 7 days) within the area bounds, as
  Points with `properties.earthquake` (`magnitude, depth_km, felt`).
- `wildfire` — CAL FIRE active incidents joined to NIFC/WFIGS perimeters by fire
  name. Polygon where a perimeter exists, else a Point; `properties.wildfire`
  (`acres, containment, county, has_perimeter`).
- `evacuation` — Cal OES active evacuation zones (Order/Warning/Advisory/SIP) as
  Polygons; `properties.evacuation` (`zone_id, level, event_type, county`).
  **Fail-loud / life-safety:** this is an active-events-only source, so an empty
  result is `metadata.source_status = UNAVAILABLE` (never an implied all-clear),
  and `metadata.source_url` always links the authoritative Genasys viewer
  (`protect.genasys.com`). Attribution is "reference only".

New JSON (non-GeoJSON) endpoints:

- `GET /api/v1/situation/{area}` — one-call rollup for a dashboard: per-layer
  `source_status` + `feature_count`, a cross-layer `summary` (`highest_severity`,
  `severity_counts`, `top_headlines`), and a `scanners` sidecar.
  **`summary.active_evacuations` is `null` when evacuation data is unavailable**
  (`summary.evacuation_status` says which) — render `null` as "unknown", never as
  zero. A real `0` only appears when Cal OES answered with no active zones.
- `GET /api/v1/scanners/{area}` — Broadcastify scanner feeds for the area
  (`feed_id, channel_label, agency, broadcastify_url`). Link-out only; no embed.

## 2026-06-26 22:28 UTC

### Added — unified hazard GeoJSON feed (M1)

New map-ready endpoints aggregating hazard data into one standardized RFC 7946
GeoJSON interface (see `docs/design/hazard-aggregation-design.md`):

```
GET /api/v1/hazards/{area}/{layer}.geojson
```

- Areas are configured under `hazards.areas` in `prefab.yaml` (first: `ebbetts-pass`).
- M1 layers (re-project existing feeds): `road_incident`, `chain_control`,
  `road_segment` (LineString), `weather_alert` (null-geometry banner),
  `fire_weather` (null-geometry banner). Roadmap: `earthquake`, `wildfire`,
  `evacuation`, and a `/situation/{area}` aggregator.
- Every feature uses a common `properties` envelope (`id, layer, kind, severity,
  severity_rank, headline, source, …`) + a namespaced per-kind block, and a
  unified severity scale `INFO..EXTREME` (rank 0–4) for sort/color.
- Coordinates are RFC 7946 `[longitude, latitude]`. Collections carry a
  `metadata` member with `source_status` (OK/STALE/UNAVAILABLE) for fail-loud
  provenance. `Content-Type: application/geo+json`.
- Consumes directly in MapLibre GL / Leaflet (`addSource({type:'geojson'})`).

This is additive — existing endpoints are unchanged.

## 2026-06-26 16:47 UTC

A large API cleanup pass. Several responses changed shape — read the BREAKING
section first.

### BREAKING: response-shape changes (consumers must update)

| Area | Before | After | Migration |
|------|--------|-------|-----------|
| **Weather alert times** | `startTimestamp` / `endTimestamp` (unix seconds, as a quoted string) | `startTime` / `endTime` (RFC3339 string, e.g. `"2026-06-26T02:33:00Z"`) | Parse RFC3339 instead of `parseInt(...)*1000`. |
| **Enum values** | lowercase / mixed strings | UPPER_SNAKE enum names | See enum table below. |
| **Fire weather location** | `weatherData[].fireWeather` (one per location, all identical) | top-level `fireWeather` on the `/weather` and `/weather/{id}` responses | Read `response.fireWeather` once instead of per location. |
| **Empty timestamps** | `""` (empty string) | `null` / omitted | Treat missing time as null. Affects `fireWeather.effective/expires`, `chainControlInfo.effectiveTime`. |
| **Incidents URL** | _new this session, no migration_ | `GET /api/v1/incidents/{area}` (area is a path param) | n/a (endpoint is brand new). |
| **Metrics URL** | `GET /api/v1/roads/metrics` (returned all-zeros) | `GET /api/v1/metrics` (returns `501 Unimplemented` until real metrics exist) | Stop relying on it; it was never real data. |
| **Client errors** | `500` for unknown road/location/area | `404` (unknown id) / `400` (bad input) | Handle 4xx as "not found / bad request", not server error. |

**Enum value changes** (JSON string values):

| Field | Before | After |
|-------|--------|-------|
| `roads[].alerts[].impact` | `"none"`,`"light"`,`"moderate"`,`"severe"` | `"IMPACT_NONE"`,`"IMPACT_LIGHT"`,`"IMPACT_MODERATE"`,`"IMPACT_SEVERE"` |
| `roads[].alerts[].duration` | `"unknown"`,`"< 1 hour"`,`"several hours"`,`"ongoing"` | `"DURATION_UNKNOWN"`,`"DURATION_UNDER_ONE_HOUR"`,`"DURATION_SEVERAL_HOURS"`,`"DURATION_ONGOING"` |
| `incidents[].status` | `"active"` | `"ACTIVE"` |
| `fireWeather.state` | `"normal"`,`"elevated"`,`"red-flag"` | `"NORMAL"`,`"ELEVATED"`,`"RED_FLAG"` |
| weather `alerts[].source` | `"NWS"`, `"OpenWeatherMap"` | `"NWS"`, `"OPENWEATHERMAP"` |
| weather `alerts[].severity` | NWS text (`"Severe"`,`"Moderate"`,`"Minor"`) | `"CRITICAL"`,`"WARNING"`,`"INFO"` (shared scale) |

(Existing road `status`, `congestionLevel`, alert `type`/`severity`/`classification`
were already UPPER_SNAKE enums and are unchanged.)

### Added

- **Region-wide incidents feed**: `GET /api/v1/incidents/{area}` (e.g.
  `/api/v1/incidents/mother-lode`) — a flat list of CHP/Caltrans dispatch
  incidents in an area, independent of the monitored roads. Each incident has
  `id`, `type`, `severity`, `location`, `locationDescription`, `description`,
  `status`, `logNumber`, `started`, `lastUpdated`, `area`.
- **Authoritative NWS weather alerts**: `/weather/alerts` now returns NWS zone
  alerts (`source: "NWS"`, with `severity` and `zones`) alongside OpenWeatherMap
  alerts (`source: "OPENWEATHERMAP"`). New `?zones=CAZ064,CAZ065` filter narrows
  the NWS alerts (OpenWeatherMap alerts are not zone-scoped and always pass).
- **Fire-weather classification**: top-level `fireWeather` on `/weather` and
  `/weather/{id}` — `state` is `NORMAL` → `ELEVATED` (Fire Weather Watch) →
  `RED_FLAG` (Red Flag Warning), only ever `RED_FLAG` when NWS confirms it.
- **Road alert id**: `roads[].alerts[].id` (CHP log / closure number) — matches
  `incidents[].id` for the same event, so per-road alerts and the region feed can
  be correlated.
- **Chain control**: `roads[].chainControlInfo` (level R1/R2/R3, location,
  direction, `effectiveTime`) from the Caltrans chain-control feed.
- **Coverage**: Hwy 49 (Angels Camp ↔ Sonora) road; weather for Sonora, Columbia,
  Twain Harte, Dorrington.
- **HTTP caching**: read endpoints now send `Cache-Control: public, max-age=60`
  and `Last-Modified`.
- **CORS**: `https://www.ersn.net`, `https://ersn.net`, `https://sierragridteam.org`
  (and `www.`) are allowlisted; browser `fetch()` now receives
  `Access-Control-Allow-Origin`.

### Changed

- Incident `description` is humanized (`"1182-Trfc Collision-No Inj"` →
  `"Traffic Collision-No Injury"`).
- Incidents are de-duplicated and geometry-only placemarks dropped, so the feed
  is one clean entry per incident.
- All timestamps across the API are RFC3339 (`google.protobuf.Timestamp`).

### Fixed

- CORS: `Access-Control-Allow-Origin` is now emitted for allowlisted origins;
  `Access-Control-Allow-Methods` is correctly restricted to `GET`; the needless
  `Access-Control-Allow-Credentials` header was removed.
- Unknown road / location / area now return `404`, and bad input `400`, instead
  of `500`.
