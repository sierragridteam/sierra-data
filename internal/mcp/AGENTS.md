# internal/mcp: the MCP endpoint

`/mcp` serves The Grid's read-only data to LLM clients as Model Context
Protocol tools: JSON-RPC 2.0 over HTTP POST (Streamable HTTP, revision
`2025-06-18`), stateless, no session, no SSE stream, no authentication, no MCP
SDK. Design history: `docs/design/mcp-design.md`.

## The one rule: a tool is a view of `/api/v1`

Every tool answers by issuing in-process GETs against the gRPC-Gateway mux
(`Server.callAPI`, `callAPIJSON`) and reshaping the JSON. The package holds no
store, no service and no second query path, so the tools cannot say anything
the public HTTP API does not, and cannot expose anything it does not.

- A capability that needs a new query (one node's links, a path over the link
  graph) is built in `internal/gridapi` as a public route with tests and an
  OpenAPI entry, and the tool calls it. Do not compute it here.
- What does belong here is the reading a model would otherwise get wrong:
  names beside ids, ages beside times, dropped geometry, and the caveat in the
  data. That is presentation, and it is tested (`mesh_model.go`).
- `callAPIJSON` turns a non-2xx into a tool error. Use it wherever a failed
  call would otherwise read as an empty result. `callAPI` is for callers that
  need the status (a 404 that means "no such event").
- Public and read-only. Nothing from the mesh relay (its admin API, tokens,
  client lists, gateway credentials, frames) is reachable from this process;
  keep it that way. Do not add a tool that takes a credential.

## Tools

`registerTools` (tools.go) and `meshTools` (mesh.go) are the registry; a tool
is a name, a description, a JSON Schema and a handler. The description is the
only thing a model reads before choosing a tool: say when to use it, what the
arguments accept, and what the answer cannot show.

| Tool | Reads |
| --- | --- |
| `grid_situation` | `/places/{place}/summary` |
| `grid_events`, `grid_event` | `/events`, `/events/{id}` |
| `grid_search`; `search`, `fetch` | `/search`; the generic pair some clients require by exactly those names |
| `grid_conditions`, `grid_resolve`, `grid_places`, `grid_sources`, `grid_history` | `/conditions`, `/places:resolve`, `/places`, `/sources`, `/history` |
| `grid_mesh_status` | `/events?layer=mesh` (a place, or the whole feed), `/sources` |
| `grid_mesh_node` | `/events/{id}`, `/mesh/links?node=`, `/events/{id}/related`, `/events/{id}/timeline` |
| `grid_mesh_path` | `/mesh/path` |
| `grid_mesh_telemetry` | `/mesh/telemetry` |
| `grid_mesh_changes` | `/history?layer=mesh`, `/events/{id}/timeline` |
| `grid_mesh_delivery` | `/mesh/delivery?bucket=WINDOW` (and `/places` to resolve a location); `view: "reach"` reads the same answer's `reach` |
| `grid_mesh_packets` | `/mesh/packets` (and `/places` to resolve a location); with `hash`, `/mesh/packets/{hash}`; with `view: "heard_from"`, `/mesh/heard-from`; with `view: "messages"`, `/mesh/messages`; with `view: "reach"`, `/mesh/advert-reach`, or with `node` `/mesh/reach-of` |

**When you add, rename or remove a tool**, update every list of them in the
same change: `cmd/server/landing/mcp.html` ("What the assistant gets"),
`cmd/server/landing/llms.txt`, the `/mcp` description in
`api/grid/v1/openapi.overlay.yaml` (then `make openapi`), the `grid://reference`
resource (`resources.go`), the table above, the count in `TestInitializeAndList`
and a `CHANGELOG.md` section.

## Results

- `toolResult` sends the same object twice: indented JSON as text, and
  `structuredContent`. `callTool` adds the reference-only `disclaimer` to every
  result, error or not.
- Geometry is dropped (`reshape.go`); a centroid and bbox stay as `location`.
- A location or node argument that resolves to nothing is a **result**
  (`resolved: false` with a message, and `candidates` when a node name matches
  several), not an error: a model can act on it. A missing required argument or
  a failed upstream call is a tool error (`isError`). An unknown tool is a
  JSON-RPC error.
- Location arguments take a place slug or id, a directory name, an address or
  `lat,lng` (`resolvePlace`). Arguments that may be a node or a place
  (`grid_mesh_path`) skip the address geocoder (`lookupPlace`) and say how each
  side was read (`read_as`).
- Keep results small. Lists are capped with a `more` note; a series is at most
  12 bucketed means, never the raw samples.

## The honesty rules

They are the product. Every result that could be read as an all-clear says in
its data that it is not one.

- A source that is `UNAVAILABLE` is unknown, not clear. Evacuation `null` is
  not `0`.
- **Mesh: there is no "down".** The Grid hears the mesh through community
  brokers and a few gateways, so the most it can say is that it has not heard
  a node. `mesh_model.go` keeps four things apart and never merges them into
  one light:
  - activity (`active` within 12 h, `quiet` to 48 h, `silent` beyond,
    `unknown` with none on record), from the later of `lastHeardAt`,
    `lastRelayedAt` and the monitor's `lastSuccessAt`, never `observedAt`;
  - the monitor's own verdict (`answering`, `no_answer`, `not_read_lately`,
    `never_read`): a failed login is "did not answer that monitor";
  - a reading's age: a gauge older than 24 h is given with its age and raises
    no issue, and a gauge the monitor did not read stays `null`;
  - the feed: when the `meshcore` source is not OK, `summary.health` is
    `unknown`, because a deaf Grid and a quiet mesh look the same.
  The 12 h / 48 h marks and the monitor windows are the Grid explorer's
  (sierra-grid `src/lib/mesh-fleet.ts`, `mesh-monitors.ts`). Change them
  together or the two will disagree about a node.
- **Delivery: unknown is never zero, and the share is relative.**
  `grid_mesh_delivery` gives a null share with `share_unknown_because` for a
  radio that was not listening long enough or had too little to compare
  with (a lone receiver is unknown, not 100%; so is one whose others heard
  under the API's `minComparedPackets`); 0 is only a radio that listened
  and heard none of what the others did. A share is given to three decimals
  with `share_heard_text`, which says "under 1%" and "over 99%" instead of
  rounding to 0 or 100. A place gets best and worst, never one share.
  `basis` says the share is of what the OTHER receivers heard while the
  radio listened, in packets, not of what was sent; the answer's caveat is
  worded from the API's `otherReceivers`, not from how many rows are
  listed. The window shown is the API's `from`/`to`. `record.stale` is the
  tool's own line (two hours, `deliveryStaleAfter`) over the API's `stream`
  times, and says so. When the place asked for has no receiver in scope the
  tool asks `/places:resolve` for the places at its centre and reads the
  first area, county or corridor that has one (`containingPlaces`: at most
  three of those are tried; towns, sites and evacuation zones use up no
  try). Such a place includes the centre and may only overlap the place
  asked for, so the wording is "includes its centre", never "contains it".
  `location_widened`, `answer` and `scope` each name the place read and say
  the figures are not the place asked for: any one of them may be quoted
  alone. `mesh_delivery_route_test.go` runs the tool against
  the real route (a store, the Grid server and the gateway mux in process):
  keep it, the hand-written bodies in `mesh_test.go` go on passing after an
  API field is renamed. The tool computes nothing but wording: every figure is the
  API's `WINDOW` bucket.
- **Origin: where a packet came in, never who sent it.**
  `network_heard.flood_packets_by_where_they_came_in` is the API's
  `activity[].origin` with keys that say what each count is (heard
  first-hand by a receiver; first repeated by a node SIERRA monitors; by
  another node; first repeater unknown), plus `not_classed`. When the API's
  `origin` is `null` it is `known: false` with a note that starts
  `UNKNOWN`, never a block of zeros. Its `note` must go on saying: an
  inference that can be wrong either way; nothing names an author;
  "monitors" is not exactly SIERRA's repeaters; a repeater can be misnamed;
  unknown is not a kind of traffic and no share of local traffic follows;
  `other` includes SIERRA's own monitoring requests. The route test asserts
  those words and that "sent by", "understate" and "overstate" are absent.
  The tool description, `not_published`, the `grid://reference` resource
  and `landing/mcp.html` all describe the block: change them together.
- **Reach: a missed check is one message.** `grid_mesh_delivery` with
  `view: "reach"` lists the route's `reach` pairs (`mesh_reach.go`) and
  drops the share-heard figures so the two cannot be confused. The `basis`
  must go on saying: a check is one message on one path at one moment and
  a miss is not a broken link; there are few a day; unknown (the receiver
  was not listening) is never "not delivered"; a share is null under the
  API's `minReachChecks`; direction matters; it is about two radios, not
  their towns. No pairs is `UNKNOWN` (checks may be off), never "nothing
  gets through". The route test asserts those words. A row with the API's
  `senderEvidence` `EVIDENCE_NEVER` has no share and says its misses are
  NOT evidence (nobody has ever recorded that sender, so "unheard" and "not
  the packet looked for" cannot be told apart); the answer counts such
  pairs apart. `EVIDENCE_STALE` keeps its share and gets a note: recorded
  before, not in the last 30 days, which is what an outage looks like.
  With a location, the reach view widens only when the place has neither a
  receiver nor a pair: a place whose pair has one end there is answered as
  asked.
- A node is never named by its key alone: name plus `short_id` (the first 8
  hex), the full key only as `id` or in a `url`. A relay the catalogue does
  not hold is "uncatalogued node {short id}".
- Links are learned only from packet paths the Grid could resolve without
  guessing, so a link or path that is not listed was not observed. A path is an
  inference: `basis` and `answer` say so, found or not.
- The `honest` helper in `mesh_test.go` runs on every mesh result: no "is
  down", no `healthy`, no bare 64-character key. Call it in new mesh tests.

## Things that bit

- The finder (`/api/v1/search`, and `q` on `/events`) holds a public key as one
  word and matches the start of a word only for a query still being typed.
  A key prefix therefore needs `q_typing=true` (`looksLikeKeyPrefix`); without
  it "the start of its public key" finds nothing, which is how `grid_search`
  and `grid_events` behaved until 2026-11-20.
- A town is a point in the place directory and no mesh node attaches to it:
  `scopeNodes` takes the nodes within `radius_km` instead. Areas, counties and
  corridors use the store's attachment (`?place=`).
- Gateways sit at volunteers' houses, some outside every place and some
  sharing no position. The default scope adds every monitored node to the
  Ebbetts Pass area's for that reason.
- The landing page is served at the same URL to a browser (`mcpRoute` in
  `cmd/server/site.go`). The handler here still answers every non-POST with 405.

## Tests

`go test ./internal/mcp` needs no database but for one test: `fakeGrid`
(mcp_test.go) and `meshGrid` (mesh_test.go) stand in for the gateway mux, and
`Server.clock` pins now for the ages. `mesh_delivery_route_test.go` is the
exception (it skips without `TEST_DATABASE_URL`). The API routes the mesh tools call are tested where they
live (`internal/gridapi/mesh_path_test.go`).
- **Packets: unknown is not missed, a path has no sender, a 404 says
  nothing.** `grid_mesh_packets` keeps the API's three lists apart
  (`received_by`, `listening_and_did_not_hear`, `unknown`) and repeats
  beside `unknown` that it is not a miss. A `late` copy is said to be
  received, a list cut by the API's scan limit is said not to be a
  quiet mesh, and an entry the API marks `copiesCapped` is said to be
  part of a hash's record (`partial`), not a whole packet. A hop the API did not name is
  given as its prefix with the reason (1 byte, ambiguous, no known
  repeater), never as a guess, and a named one says "inferred". The
  not-found result says the hash may be a packet addressed to one node and
  that the two cases are not told apart: it must never read as "no such
  packet was sent".
- **Heard from: what a radio received, not a link.** `grid_mesh_packets`
  with `view: "heard_from"` (`mesh_heard_from.go`) lists the route's rows
  per radio and computes nothing. Its `basis` must go on saying: a row is
  what the radio RECEIVED; a row is a prefix, not a node; it does not show the other direction; a node
  not listed was not heard as a last hop, which is not a broken link; the
  senders' row is not one node; a name is an inference. No radios is
  `UNKNOWN`, never "hears nobody". The route test asserts those words.
