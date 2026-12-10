package ingest

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dpup/prefab/logging"

	gridv1 "github.com/sierragridteam/sierra-data/api/grid/v1"
	"github.com/sierragridteam/sierra-data/internal/clients/meshcore"
	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/lib/geojson"
	"github.com/sierragridteam/sierra-data/internal/pushingest"
	"github.com/sierragridteam/sierra-data/internal/store"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// MeshCore presence source constants. A node's canonical_url is its page on a
// packet analyzer reading the same broker (grid.meshcore.nodeUrl, see
// meshNodeURL); the community map is the fallback, because it has no per-node
// URL at all — only a map position and filters.
const (
	meshSourceID    = "meshcore"
	meshSourceName  = "MeshCore Mesh"
	meshAttribution = "MeshCore community mesh"
	meshMapURL      = "https://map.meshcore.io"

	// meshLocationDecimals rounds a stored coordinate to ~4 dp ≈ 11 m, matching
	// the repo-wide GeoJSON precision convention. It does NOT damp GPS jitter,
	// though it was written hoping to — see meshPositionEpsilonMeters.
	meshLocationDecimals = 1e4

	// meshPositionEpsilonMeters is how far an advert must fall from a node's
	// STORED position before we believe the node moved.
	//
	// Quantization alone cannot do this job, for two reasons measured on live
	// data. The jitter is bigger than any sane grid: one companion's adverts
	// spanned 245 m across 18 distinct positions while the node sat still, so a
	// 11 m grid rounds noise to a different cell almost every time. And rounding
	// has no HYSTERESIS — a node parked near a cell boundary flips between two
	// cells forever no matter how coarse the grid is, because the boundary is
	// what it is sitting on.
	//
	// A threshold measured from the last stored position has hysteresis built
	// in, the same shape as the reachability window's: noise changes nothing, a
	// real move registers exactly once. 150 m sits well above the observed noise
	// (p95 ≈ 70 m from a node's median position) and far below any movement a
	// coverage map cares about — a genuinely mobile node still tracked 23 km of
	// travel in the same sample.
	meshPositionEpsilonMeters = 150.0

	// meshPubKeyHex is the hex length of a full MeshCore Ed25519 public key. An
	// event id native part shorter than this is a PREFIX — a node an operator
	// monitor reported that we have not yet matched to a full key.
	meshPubKeyHex = 64

	// meshPushNodeType is the role assumed for a node known only from the
	// mesh.repeater push stream. It is not a guess: the stream's contract is
	// literally "repeaters an operator monitors". An MQTT advert, which carries
	// the node's own self-declared role, always wins over it.
	meshPushNodeType = "repeater"
)

// MeshRegistry is the read side of the MeshCore MQTT subscriber the normalizer
// depends on (satisfied by *meshcore.Registry; a fake is used in tests).
type MeshRegistry interface {
	// Snapshot returns the nodes currently present (each within its own
	// cadence-derived window; see meshcore.Registry.Snapshot).
	Snapshot() []meshcore.NodeState
	// Brokers reports each configured broker's delivery state; empty when the
	// registry has no brokers (fed only by push forwarders).
	Brokers() []meshcore.BrokerHealth
	// DrainObservations returns the receptions buffered since the last drain
	// (cleared), for the append-only relay-observation store (Tier 0). Paths
	// resolve by the same rules and catalog as DrainRelays, which runs first.
	DrainObservations(known []meshcore.KnownNode) []meshcore.Observation
	// DrainRelays returns, per full key, the latest reception of a flood packet
	// the node relayed since the last drain (cleared). Hops resolve by unique
	// prefix (2+ bytes) or against the learned neighbour graph, over the
	// registry's nodes plus `known`; see internal/clients/meshcore/relay.go.
	DrainRelays(known []meshcore.KnownNode) map[string]time.Time
	// ResolvePrefix maps a pubkey prefix to a full key on a unique match.
	ResolvePrefix(prefix string) (string, bool)
}

// MeshPushSource is the read side of the authenticated push-ingest buffer
// (satisfied by *pushingest.Registry). Nil when no reporter is configured.
type MeshPushSource interface {
	MeshReports() pushingest.MeshSnapshot
	ReporterIDs(stream string) []string
	ReporterConfig(id string) (config.Reporter, bool)
}

// NetworkNormalizer projects mesh-node presence into MESH events from TWO kinds
// of input, and the interesting part of this file is how they are combined.
//
//   - The MQTT advert firehose (internal/clients/meshcore): broadcast, signed,
//     carries identity and location, and only ever offers positive evidence — a
//     node that says nothing is indistinguishable from a node that is gone.
//   - Operator monitors pushing to /api/v1/ingest/mesh.repeater
//     (internal/pushingest): they log into a node's admin interface, so they
//     carry battery/airtime/counters nothing broadcasts, they can see nodes no
//     bridge covers, and — uniquely — they can report a FAILED attempt.
//
// Both are push sources wrapped in the pull-based Normalizer contract: each
// accumulates in memory and Poll takes a snapshot on the scheduler's tick, which
// keeps single-writer discipline, tick-based health and the disappearance sweep
// unchanged.
//
// A node seen by both is ONE event, because both inputs resolve to the same
// event id (a monitor's pubkey prefix is resolved against the node catalog).
// That is the whole dedupe story — there is no merge of two stored events,
// because two were never created.
type NetworkNormalizer struct {
	cfg      *config.Config
	registry MeshRegistry   // nil when MeshCore MQTT is not configured
	push     MeshPushSource // nil when no reporter is configured
	// brokerOps maps a broker URL to its config (operator name + https page),
	// used to attribute a node's provenance to the MQTT server's operator.
	brokerOps map[string]config.MeshcoreBroker
	now       func() time.Time

	// activityMu guards activity: the clocks this normalizer last handed the
	// store, so a tick writes only the nodes whose activity moved. Empty after
	// a restart, which costs one full write; the store's MAX merge makes that
	// harmless.
	activityMu sync.Mutex
	activity   map[string]store.MeshActivity

	// expired lists the mesh nodes the sweep has expired (see MeshCatalog),
	// cached for expiredTTL. relaySeen is each node's latest relay credit,
	// kept across ticks so relay presence outlives one drain. Both are only
	// touched from Poll, which the scheduler never runs concurrently, and are
	// guarded anyway.
	catalog    MeshCatalog
	livenessMu sync.Mutex
	expired    map[string]*gridv1.Event
	expiredAt  time.Time
	relaySeen  map[string]time.Time

	// retired is grid.meshcore.retired by public key: nodes their operator
	// took out of service. No input presents one, and retiring hands the
	// scheduler any the store still shows (see "Retired nodes" in AGENTS.md).
	// retiredSent is when each was last handed over, so the ten minutes an
	// already-resolved node lingers in the expired catalog do not repeat it.
	retired     map[string]bool
	retiredSent map[string]time.Time
}

// MeshCatalog lists the stored mesh events that are no longer ACTIVE.
//
// Our view of the mesh is a handful of sensors, so liveness is read
// liberally: a node CoreScope shows relaying all day must not read as gone
// here because its adverts are days apart. An EXPIRED node keeps its identity
// (key, name, role, position, all from its signed advert), and relay evidence
// for it within grid.meshcore.relayPresence brings it back.
type MeshCatalog func(ctx context.Context) ([]*gridv1.Event, error)

// expiredTTL bounds how stale the expired-node catalog may be. A node that
// expires is still in the registry or the store's active set when it does, so
// a few minutes' lag only delays reviving a node that expired just now.
const expiredTTL = 10 * time.Minute

// WithCatalog lets relay evidence revive expired nodes (see MeshCatalog).
func (n *NetworkNormalizer) WithCatalog(c MeshCatalog) *NetworkNormalizer {
	n.catalog = c
	return n
}

// NewNetworkNormalizer wires the normalizer to its inputs. Either may be nil,
// but not both: a poller with no input has nothing to say and the server does
// not register it.
func NewNetworkNormalizer(cfg *config.Config, registry MeshRegistry, push MeshPushSource) *NetworkNormalizer {
	ops := make(map[string]config.MeshcoreBroker, len(cfg.Grid.Meshcore.Brokers))
	for _, b := range cfg.Grid.Meshcore.Brokers {
		ops[b.URL] = b
	}
	// A malformed entry already stopped the server in config.LoadConfig.
	retired, _ := cfg.Grid.Meshcore.RetiredKeys()
	return &NetworkNormalizer{cfg: cfg, registry: registry, push: push, brokerOps: ops, now: time.Now, retired: retired}
}

// SourceIDs implements Normalizer: the mesh source itself, plus one row per
// configured reporter.
//
// A reporter gets its own source row so /api/v1/sources answers "is Alan's
// monitor still reporting?" the same way it answers that question for every
// other feed. Those rows are HEALTH ONLY — no event is ever stored with a
// reporter as its source. Keeping every mesh event on the `meshcore` source,
// whichever input heard it, is deliberate: a source_id that flipped as inputs
// came and went would both mint a revision and confuse the per-source sweep,
// which diffs each source's polled set against its stored set.
//
// A reporter authorized for both streams (a monitor and a packet forwarder on
// one Pi) is still one reporter and one row.
func (n *NetworkNormalizer) SourceIDs() []string {
	ids := []string{meshSourceID}
	if n.push != nil {
		seen := map[string]bool{meshSourceID: true}
		for _, stream := range []string{pushingest.MeshStream, pushingest.MeshPacketStream} {
			for _, id := range n.push.ReporterIDs(stream) {
				if !seen[id] {
					seen[id] = true
					ids = append(ids, id)
				}
			}
		}
	}
	return ids
}

// mergedNode accumulates every input's view of one node before it becomes an
// event. Keyed by the event's native id: the full public key when known, the
// reported prefix when not.
type mergedNode struct {
	key       string // full pubkey, or the prefix when unresolved
	mqtt      *meshcore.NodeState
	pushed    []pushingest.MeshNodeReport
	relayedAt time.Time // latest relay credit within relayPresence (noteRelays)
}

// Poll implements Normalizer.
//
// THE FAIL-LOUD RULE, generalized to several inputs: the poll fails hard when
// EVERY input is unavailable, and suppresses the sweep when SOME are. The
// original rule ("no broker connected ⇒ hard error") exists because an empty
// snapshot produced by OUR outage must never read as "every node left the mesh".
// With two kinds of input that same reasoning splits in two:
//
//   - no broker delivering AND no live reporter ⇒ hard error, exactly as before;
//   - one input healthy, another silent ⇒ emit what we actually have, but keep
//     the sweep off, because the nodes missing from this snapshot are missing
//     for our reason, not theirs.
//
// A silent REPORTER sets SweepSuppress: its own source row already carries its
// health, and suppression is bounded (pushingest.reporterDeadMultiple) so a
// monitor that never comes back cannot freeze the layer's lifecycle forever.
//
// A configured BROKER that is not delivering (session down, or open and
// carrying nothing for grid.meshcore.silenceAfter) fails the `meshcore` source
// itself, through PerSource. A broker has no source row of its own, so this is
// the only place its outage can show, and PerSource also skips the sweep and
// the last-seen refresh. This is deliberately unbounded: a broker that is gone
// for good is a config fix (remove it), not something to age past.
//
// The broker half used to be blind. "Connected" was paho's IsConnected, which
// is true while the client is reconnecting, nothing read the message clock, and
// a live monitor kept the hard error from firing. From 2026-10-03 to a restart
// on 2026-10-09 almost no adverts landed, the sweep expired ~680 nodes, and
// /api/v1/sources said OK throughout.
func (n *NetworkNormalizer) Poll(ctx context.Context, prior Prior) (*PollResult, error) {
	now := n.now()

	boxes := n.geofence()
	if n.registry != nil && len(boxes) == 0 {
		return nil, errEmptyScope("meshcore geofence")
	}

	var snap pushingest.MeshSnapshot
	if n.push != nil {
		snap = n.push.MeshReports()
	}

	// The registry has two doors — MQTT brokers and mesh.packet forwarders — and
	// its snapshot is current while EITHER is delivering. With no broker
	// delivering and no forwarder live the snapshot is only what was heard
	// before we went deaf, so it is left out exactly as before.
	var brokers []meshcore.BrokerHealth
	var nodes []meshcore.NodeState
	if n.registry != nil {
		brokers = n.registry.Brokers()
	}
	delivering, brokerErr := brokerDelivery(brokers)
	if delivering == 0 && snap.Live == 0 && snap.PacketLive == 0 {
		err := fmt.Errorf("meshcore: no broker delivering and no reporter live; not asserting node disappearance")
		if brokerErr != nil {
			err = fmt.Errorf("%w (%v)", err, brokerErr)
		}
		return nil, err
	}

	// Relays drain BEFORE the snapshot: DrainRelays stamps each resolved node,
	// and a relay is presence (see meshcore.Registry.presentLocked), so this
	// tick's relays must count in this tick's snapshot. Resolution uses the
	// store's mesh keys as well as the registry's own.
	expired := n.expiredNodes(ctx)
	prior = withExpired(prior, expired)
	var relays map[string]time.Time
	var known []meshcore.KnownNode
	if n.registry != nil {
		// A retired node is not offered as a candidate: it is gone, so a hop
		// that fits it belongs to another node or to nobody, and any credit
		// that still names it (the registry heard its advert) is dropped.
		known = n.withoutRetired(append(knownMeshNodes(prior), knownExpired(expired)...))
		relays = n.registry.DrainRelays(known)
		for key := range relays {
			if n.retired[key] {
				delete(relays, key)
			}
		}
	}
	relaySeen := n.noteRelays(relays, now)
	if n.registry != nil && (delivering > 0 || snap.PacketLive > 0) {
		nodes = n.registry.Snapshot()
	}

	// Nodes an enumerating reporter (our relay's shared repeaters) lists by
	// full key: each was explicitly added by its host.
	enumerated := map[string]bool{}
	for _, rep := range snap.Reports {
		if rep.Enumerates && len(rep.NodeID) == meshPubKeyHex {
			enumerated[rep.NodeID] = true
		}
	}

	merged := make(map[string]*mergedNode, len(nodes)+len(snap.Reports))
	for i := range nodes {
		nd := nodes[i]
		// Scope: an ADVERTISED node must have a location inside the geofence.
		// Locationless adverts can't be geofenced and are dropped. Pushed nodes
		// are exempt from both tests (below) — a reporter is an authenticated
		// operator asserting its own scope, not an anonymous broadcast. So is a
		// node an enumerating reporter lists: its signed advert establishes it
		// wherever it is, or without a location at all (a "shadow" repeater),
		// because its host asked us to track it. A locationless advert heard
		// passively is still dropped.
		if !enumerated[nd.PubKey] && (!nd.HasLocation || !inAnyBounds(nd.Lat, nd.Lng, boxes)) {
			continue
		}
		// Retired by its operator: not even its own advert presents it. The
		// advert most likely to arrive is an old one a gateway's radio kept.
		if n.retired[nd.PubKey] {
			continue
		}
		merged[nd.PubKey] = &mergedNode{key: nd.PubKey, mqtt: &nd}
	}

	// Resolve each reported prefix against the catalog of full keys we know:
	// this tick's adverts, the store's existing events, and the MQTT registry's
	// retained nodes. Resolution is what collapses "the node Alan monitors" and
	// "the node the bridge hears" into one event id.
	catalog := n.fullKeyCatalog(merged, prior)
	for _, rep := range snap.Reports {
		key := rep.NodeID
		// Matched before resolution: with the retired node out of the way its
		// prefix could resolve to a neighbour that shares it, and hand that
		// node the retired one's failed reads.
		if n.isRetired(key) {
			continue
		}
		if len(key) < meshPubKeyHex {
			if full, ok := resolveUnique(catalog, key); ok {
				key = full
			} else if n.registry != nil {
				if full, ok := n.registry.ResolvePrefix(key); ok {
					key = full
				}
			}
		}
		m := merged[key]
		if m == nil {
			m = &mergedNode{key: key}
			merged[key] = m
		}
		m.pushed = append(m.pushed, rep)
	}

	// A monitor is ADDITIONAL data, never what makes a node exist. Its reports
	// decorate a node the mesh is presenting this tick; on their own they hold
	// one only while the monitor is reaching it right now, and only one a
	// signed advert already established (a full key with a stored event). A
	// prefix nobody has heard advertise, or a node the monitor can no longer
	// reach and the mesh no longer shows, is left to the sweep like any other.
	// The reports of a node dropped here are kept aside: if relay presence
	// below keeps the node, they still decorate it.
	unheld := map[string][]pushingest.MeshNodeReport{}
	for key, m := range merged {
		if m.mqtt == nil && !n.monitorHolds(m, prior, now) {
			unheld[key] = m.pushed
			delete(merged, key)
		}
	}

	// Relay presence for nodes the registry is not presenting: pruned from
	// memory, or already EXPIRED. The registry's own relay presence covers the
	// nodes it holds; this covers the ones it forgot, from their stored
	// identity, so a repeater that adverts every few days but relays all day
	// stays on the map.
	for key, at := range relaySeen {
		if merged[key] != nil {
			merged[key].relayedAt = at
			continue
		}
		stored := priorByID(prior, meshSourceID+":"+key)
		c := stored.GetGeometry().GetCentroid()
		// An enumerated (shadow) repeater carries traffic too, wherever it is.
		inScope := enumerated[key] || (c != nil && inAnyBounds(c.GetLat(), c.GetLng(), boxes))
		if stored == nil || !inScope {
			continue
		}
		merged[key] = &mergedNode{key: key, relayedAt: at, pushed: unheld[key]}
	}

	events := make([]*gridv1.Event, 0, len(merged))
	var forceWrite []string
	for _, m := range merged {
		ev := n.buildEvent(m, now, prior, snap.MonitorSilent)
		events = append(events, ev)
		if n.shouldPersistTelemetry(ev, prior, now) {
			forceWrite = append(forceWrite, ev.GetId())
		}
	}
	// Deterministic order so a diff of two ticks is readable and tests are stable.
	sort.Slice(events, func(i, j int) bool { return events[i].GetId() < events[j].GetId() })

	promotions := promotedPrefixKeys(merged, prior)
	perSource := n.reporterHealth(snap)
	if brokerErr != nil {
		if perSource == nil {
			perSource = make(map[string]error, 1)
		}
		perSource[meshSourceID] = brokerErr
	}
	result := &PollResult{
		Events:                events,
		ForceWrite:            forceWrite,
		Superseded:            supersededIDs(promotions),
		Retired:               n.retiring(prior, now),
		MeshObservations:      n.drainObservations(known),
		MeshActivity:          n.meshActivity(merged, prior, relays),
		MeshActivityUnwritten: n.forgetMeshActivity,
		MeshTelemetry:         meshTelemetrySamples(events, now),
		MeshPushed:            meshPushedReadings(merged, now),
		MeshTelemetryRenames:  promotions,
		PerSource:             perSource,
	}
	if snap.SuppressSweep {
		result.SweepSuppress = append(result.SweepSuppress, meshSourceID)
	}
	return result, nil
}

// isRetired reports whether a reported node id, a full key or a prefix of
// one, names a retired node.
func (n *NetworkNormalizer) isRetired(id string) bool {
	id = strings.ToLower(id)
	if id == "" {
		return false
	}
	for key := range n.retired {
		if strings.HasPrefix(key, id) {
			return true
		}
	}
	return false
}

// withoutRetired drops retired nodes from a relay-candidate list.
func (n *NetworkNormalizer) withoutRetired(known []meshcore.KnownNode) []meshcore.KnownNode {
	if len(n.retired) == 0 {
		return known
	}
	out := known[:0]
	for _, k := range known {
		if !n.retired[strings.ToLower(k.PubKey)] {
			out = append(out, k)
		}
	}
	return out
}

// retiring lists the retired nodes the store still shows as ACTIVE or
// EXPIRED, for PollResult.Retired. `prior` is the store's active mesh events
// plus the expired catalog, which lags the store by up to expiredTTL; a node
// handed over is not listed again inside twice that, so one retirement is one
// transition and one log line, and a failed write is tried again.
func (n *NetworkNormalizer) retiring(prior Prior, now time.Time) []string {
	var out []string
	for key := range n.retired {
		id := meshSourceID + ":" + key
		if priorByID(prior, id) == nil {
			continue
		}
		if at, ok := n.retiredSent[id]; ok && now.Sub(at) < 2*expiredTTL {
			continue
		}
		if n.retiredSent == nil {
			n.retiredSent = make(map[string]time.Time, len(n.retired))
		}
		n.retiredSent[id] = now
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// meshActivity returns the activity clocks that advanced this tick, for the
// nodes this layer covers: the in-region nodes of this tick, plus every node
// the store holds as a live mesh event (a quiet repeater can drop out of the
// snapshot between its adverts while relaying all day).
//
// Two clocks, two sources. last_heard_at is the registry's ReceivedAt (a real
// advert reception, never the seed's last_seen_at fallback); last_relayed_at
// is the latest flood packet that named the node as a hop. Relay hops resolve
// against the registry's whole catalog plus the store's keys (see
// meshcore.Registry.DrainRelays), and only then are cut down to the covered
// set, so a global collision still blocks a local attribution.
//
// `relays` is this tick's DrainRelays, taken in Poll before the snapshot (a
// relay is presence too) and only on a successful poll: on a hard error Poll
// returns first, and the evidence waits for the next tick.
func (n *NetworkNormalizer) meshActivity(merged map[string]*mergedNode, prior Prior, relays map[string]time.Time) []store.MeshActivity {
	covered := n.fullKeyCatalog(merged, prior)
	coveredSet := make(map[string]bool, len(covered))
	for _, k := range covered {
		coveredSet[k] = true
	}

	now := make(map[string]store.MeshActivity, len(coveredSet))
	for k, m := range merged {
		if m.mqtt != nil && !m.mqtt.ReceivedAt.IsZero() && coveredSet[k] {
			now[k] = store.MeshActivity{PubKey: k, LastHeardAt: m.mqtt.ReceivedAt}
		}
	}
	for k, t := range relays {
		if !coveredSet[k] {
			continue
		}
		a := now[k]
		a.PubKey, a.LastRelayedAt = k, t
		now[k] = a
	}

	n.activityMu.Lock()
	defer n.activityMu.Unlock()
	if n.activity == nil {
		n.activity = make(map[string]store.MeshActivity, len(now))
	}
	var out []store.MeshActivity
	for k, a := range now {
		prev := n.activity[k]
		next := store.MeshActivity{
			PubKey:        k,
			LastHeardAt:   laterOf(prev.LastHeardAt, a.LastHeardAt),
			LastRelayedAt: laterOf(prev.LastRelayedAt, a.LastRelayedAt),
		}
		if next.LastHeardAt.Equal(prev.LastHeardAt) && next.LastRelayedAt.Equal(prev.LastRelayedAt) {
			continue
		}
		n.activity[k] = next
		out = append(out, next)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PubKey < out[j].PubKey })
	return out
}

// expiredNodes returns the expired-node catalog by public key, refreshed at
// most every expiredTTL. A failed refresh keeps the previous list: this only
// widens liveness, so stale is better than none.
func (n *NetworkNormalizer) expiredNodes(ctx context.Context) map[string]*gridv1.Event {
	if n.catalog == nil {
		return nil
	}
	n.livenessMu.Lock()
	defer n.livenessMu.Unlock()
	now := n.now()
	if n.expired != nil && now.Sub(n.expiredAt) < expiredTTL {
		return n.expired
	}
	evs, err := n.catalog(ctx)
	if err != nil {
		logging.Warnw(ctx, "MeshCore: reading expired nodes failed; keeping the last list", "error", err)
		return n.expired
	}
	out := make(map[string]*gridv1.Event, len(evs))
	for _, ev := range evs {
		if k, ok := strings.CutPrefix(ev.GetId(), meshSourceID+":"); ok && len(k) == meshPubKeyHex {
			out[k] = ev
		}
	}
	n.expired, n.expiredAt = out, now
	return out
}

// noteRelays folds this tick's relay credits into relaySeen and returns the
// nodes credited within relayPresence.
func (n *NetworkNormalizer) noteRelays(relays map[string]time.Time, now time.Time) map[string]time.Time {
	window := n.cfg.Grid.Meshcore.RelayPresenceWindow()
	n.livenessMu.Lock()
	defer n.livenessMu.Unlock()
	if n.relaySeen == nil {
		n.relaySeen = make(map[string]time.Time, len(relays))
	}
	for k, t := range relays {
		if t.After(n.relaySeen[k]) {
			n.relaySeen[k] = t
		}
	}
	out := make(map[string]time.Time, len(n.relaySeen))
	for k, t := range n.relaySeen {
		if window <= 0 || now.Sub(t) > window {
			delete(n.relaySeen, k)
			continue
		}
		out[k] = t
	}
	return out
}

// knownExpired offers expired nodes to relay resolution, so their hops
// resolve (and a twin among them still blocks a wrong attribution).
func knownExpired(expired map[string]*gridv1.Event) []meshcore.KnownNode {
	out := make([]meshcore.KnownNode, 0, len(expired))
	for k, ev := range expired {
		out = append(out, meshcore.KnownNode{PubKey: k, Role: ev.GetMesh().GetNodeType()})
	}
	return out
}

// expiredPrior answers ByID from the expired catalog where the active set has
// no such event, so a revived node rebuilds from its stored identity and
// position. ForSource stays the ACTIVE set: the sweep and the activity
// coverage are about live events.
type expiredPrior struct {
	Prior
	expired map[string]*gridv1.Event
}

func withExpired(p Prior, expired map[string]*gridv1.Event) Prior {
	if len(expired) == 0 {
		return p
	}
	return &expiredPrior{Prior: p, expired: expired}
}

func (p *expiredPrior) ByID(id string) *gridv1.Event {
	if ev := priorByID(p.Prior, id); ev != nil {
		return ev
	}
	if k, ok := strings.CutPrefix(id, meshSourceID+":"); ok {
		return p.expired[k]
	}
	return nil
}

func (p *expiredPrior) ForSource(src string) []*gridv1.Event {
	return priorForSource(p.Prior, src)
}

// forgetMeshActivity drops the record of what the store holds, after a failed
// write, so the next tick re-sends every covered node's clocks. The store
// merges by MAX, so a re-send is harmless.
func (n *NetworkNormalizer) forgetMeshActivity() {
	n.activityMu.Lock()
	n.activity = nil
	n.activityMu.Unlock()
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// brokerDelivery counts the brokers that are delivering and, when any
// configured broker is not, returns an error naming each one and why. Nil
// brokers (MQTT not configured, a forwarder-only registry) is not a failure:
// nothing was expected.
func brokerDelivery(brokers []meshcore.BrokerHealth) (delivering int, err error) {
	var deaf []string
	for _, b := range brokers {
		if b.Delivering() {
			delivering++
			continue
		}
		deaf = append(deaf, b.URL+" "+b.Problem)
	}
	if len(deaf) == 0 {
		return delivering, nil
	}
	return delivering, fmt.Errorf("%d of %d MQTT brokers not delivering: %s",
		len(deaf), len(brokers), strings.Join(deaf, "; "))
}

// drainObservations drains the MQTT reception firehose into the append-only
// observation store (Tier 0). Unlike the presence events above, observations are
// NOT geofenced here — a relay hop just outside the fence can still connect two
// in-region nodes, and the raw path is retained for re-resolution; the
// edge-build/projection step applies the located + in-region filter. These are
// measurements, not events.
func (n *NetworkNormalizer) drainObservations(known []meshcore.KnownNode) []store.MeshObservation {
	if n.registry == nil {
		return nil
	}
	obs := n.registry.DrainObservations(known)
	if len(obs) == 0 {
		return nil
	}
	storeObs := make([]store.MeshObservation, 0, len(obs))
	for _, o := range obs {
		storeObs = append(storeObs, store.MeshObservation{
			PubKey:    o.PubKey,
			HeardAt:   o.HeardAt,
			Broker:    o.Broker,
			Gateway:   o.Gateway,
			SNR:       o.SNR,
			RSSI:      o.RSSI,
			HopCount:  o.HopCount,
			Path:      o.Path,
			PathNodes: o.PathNodes,
		})
	}
	return storeObs
}

// reporterHealth maps each reporter's state onto its source row. A reporter that
// has never reported is an error, not a success: RecordAttempt(nil) would paint
// a monitor that was never set up as a healthy feed.
//
// A reporter on both streams is listed under each and has one health, so the
// second listing overwrites the first with the same verdict.
func (n *NetworkNormalizer) reporterHealth(snap pushingest.MeshSnapshot) map[string]error {
	if len(snap.Reporters) == 0 && len(snap.PacketReporters) == 0 {
		return nil
	}
	out := make(map[string]error, len(snap.Reporters)+len(snap.PacketReporters))
	for _, h := range append(append([]pushingest.ReporterHealth{}, snap.Reporters...), snap.PacketReporters...) {
		switch h.State {
		case pushingest.ReporterOK:
			out[h.ID] = nil
		case pushingest.ReporterUnknown:
			out[h.ID] = fmt.Errorf("no report received yet")
		default:
			err := fmt.Errorf("no report since %s (%s)",
				h.LastAcceptedAt.UTC().Format(time.RFC3339), h.State)
			if h.LastError != "" {
				err = fmt.Errorf("%w; last error: %s", err, h.LastError)
			}
			out[h.ID] = err
		}
	}
	return out
}

// buildEvent renders one merged node. Field precedence is by INPUT CLASS, never
// by recency: identity fields are hashed, so a rule like "most recent wins"
// would let two inputs that disagree flip the winner every tick and mint a
// revision each time. A signed advert beats a monitor's reading; among monitors,
// configured priority then reporter id.
// monitorHolds reports whether a node no advert or relay is presenting this
// tick stays present on a monitor's word alone. The mesh must have
// established it (a full key we already hold as an event, which only an
// advert can mint), and either a monitor reached it within the unreachable
// window, or an enumerating reporter (the relay's shared repeaters) still
// lists it by full key. A host asked us to watch that one, so "watched and
// unreachable", with its last readings, is what the Grid shows, not a blank
// node; it leaves when the host stops sharing it.
func (n *NetworkNormalizer) monitorHolds(m *mergedNode, prior Prior, now time.Time) bool {
	if len(m.key) != meshPubKeyHex || priorByID(prior, meshSourceID+":"+m.key) == nil {
		return false
	}
	window := n.cfg.Grid.Ingest.UnreachableAfterOrDefault()
	for _, r := range m.pushed {
		if r.Enumerates && len(r.NodeID) == meshPubKeyHex {
			return true
		}
		if !r.LastSuccess.IsZero() && now.Sub(r.LastSuccess) <= window {
			return true
		}
	}
	return false
}

func (n *NetworkNormalizer) buildEvent(m *mergedNode, now time.Time, prior Prior, monitorSilent bool) *gridv1.Event {
	reports := slices.Clone(m.pushed)
	sort.Slice(reports, func(i, j int) bool {
		if reports[i].Priority != reports[j].Priority {
			return reports[i].Priority > reports[j].Priority
		}
		return reports[i].ReporterID < reports[j].ReporterID
	})

	// Identity is the advert's. Without one this tick, the stored identity
	// (which an advert set) rides forward; a monitor's label fills in only
	// where neither exists. Preferring the label flipped a node's name on
	// every restart ("SIERRA Eagle One" vs the advert's "SIERRA Eagle One 🦅").
	name, nodeType := "", ""
	stored := priorByID(prior, meshSourceID+":"+m.key).GetMesh()
	if m.mqtt != nil {
		name, nodeType = m.mqtt.Name, m.mqtt.Role
	} else {
		name, nodeType = stored.GetName(), stored.GetNodeType()
	}
	for _, r := range reports {
		if name == "" {
			name = r.Name
		}
		if nodeType == "" {
			nodeType = meshPushNodeType
		}
	}

	ev := NewEvent(
		meshSourceID+":"+m.key,
		gridv1.Layer_MESH,
		gridv1.Severity_INFO,
		gridv1.EventStatus_ACTIVE,
		meshHeadline(name, nodeType, m.key),
	)
	ev.Category = nodeType
	// NO AreaLabel. It is the human description of WHERE something is — "Hwy 4
	// at Avery", "10km NE of Murphys" — and this was setting it to the node's
	// own NAME, which is neither a place nor new information: the name is
	// already the headline and `mesh.name`. It made a mesh event claim a
	// location it does not have.
	//
	// A mesh node has coordinates and nothing else; the Grid does not reverse
	// geocode, and inventing a description from lat/lng would be worse than
	// leaving it empty. Empty is the honest answer, and the geometry carries
	// the position for anyone who needs it.
	ev.CanonicalUrl = n.meshNodeURL(m.key)

	var brokers []string
	if m.mqtt != nil && !m.mqtt.HasLocation {
		// An enumerated node whose advert has no location (a shadow
		// repeater): never invent one. A position an earlier advert published
		// rides forward, as below.
		ev.Geometry = priorByID(prior, ev.GetId()).GetGeometry()
		brokers = m.mqtt.Brokers
	} else if m.mqtt != nil {
		ev.Geometry = stablePosition(prior, ev.GetId(), m.mqtt.Lat, m.mqtt.Lng)
		brokers = m.mqtt.Brokers
	} else {
		// A report carries no coordinates, and the Grid does not invent them —
		// but it does not FORGET them either. A node in this branch is one the
		// monitor still reaches while no bridge has heard it within its presence
		// window, and for the quiet backbone repeaters this path exists for that
		// is the normal state: they advertise about once a day and are present
		// in the registry snapshot for 14h of it. Rebuilding the event without
		// geometry here wiped the position the node's last advert established,
		// which detached it from every place (and so from every place-scoped map
		// and summary), minted a revision, and minted another when the next
		// advert put it back. Lilac Park reached revision 40 that way, and the
		// Ebbetts Pass mesh map showed one of nine SIERRA repeaters.
		//
		// So the stored position rides forward, byte for byte, the same way
		// `stablePosition` keeps it across GPS wobble and `keepPriorAttribution`
		// keeps the broker attribution across a restart: this tick says nothing
		// about where the node is, and "nothing new" is not "nowhere". A node a
		// monitor knows that has NEVER advertised a location stays place-less,
		// as before, until an advert supplies one.
		ev.Geometry = priorByID(prior, ev.GetId()).GetGeometry()
	}
	// Place attachment: the reporter's configured placeIds, which UpsertEvent
	// unions with the geometric matches for whatever geometry is set above.
	// Where a reporter configures none and the node has no stored position, the
	// node is honestly place-less.
	ev.PlaceIds = reporterPlaceIDs(reports)

	// observed_at is when this node's content was observed; it's zeroed in the
	// content hash, so it only persists on an actual identity/location change.
	// Mesh node clocks are frequently skewed (we've seen adverts stamped
	// months in the future), so the event's observed time — which the feed
	// orders and `since`-filters on — is OUR receive time, never the
	// node-reported advert timestamp. The node's stamp is kept only in
	// telemetry.lastAdvertAt (diagnostic; reveals the skew).
	observed := m.relayedAt
	if m.mqtt != nil {
		// The latest evidence that the node is there: its advert, or a relay
		// (which alone can keep it present; see Registry.presentLocked).
		observed = laterOf(observed, laterOf(m.mqtt.LastHeardAt, m.mqtt.LastRelayedAt))
	}
	for _, r := range reports {
		// A successful admin read proves the node is alive; where a monitor has
		// never reached it, the report time still stands as "this is current
		// information about the node" — an actively-monitored, unreachable
		// repeater is a live and useful fact, not a stale record.
		if r.LastSuccess.After(observed) {
			observed = r.LastSuccess
		} else if r.LastSuccess.IsZero() && r.ReportedAt.After(observed) {
			observed = r.ReportedAt
		}
	}
	if !observed.IsZero() {
		ev.ObservedAt = tsProto(observed)
	}

	ev.Provenance = n.meshProvenance(brokers)
	if len(brokers) == 0 {
		keepPriorAttribution(ev, prior)
	}
	detail := &gridv1.MeshDetail{
		PublicKey:    m.key,
		NodeType:     nodeType,
		Name:         name,
		Reachability: n.reachability(reports, now),
		Telemetry:    meshTelemetry(m.mqtt, reports, stored.GetTelemetry()),
	}
	// A silent monitor (restarted process, or a STALE reporter) says nothing
	// about this node, and nothing new is not nothing: its last readings ride
	// forward rather than blanking, which minted a revision on every node it
	// monitors at every deploy. A live monitor that no longer lists the node,
	// or a DEAD one, does clear them.
	if len(reports) == 0 && monitorSilent {
		detail.Reachability = stored.GetReachability()
		if detail.Telemetry.GetAdmin() == nil {
			detail.Telemetry.Admin = stored.GetTelemetry().GetAdmin()
		}
	}
	// The gateways a node was read through come from one monitor's reports
	// (the relay's). While any monitor is silent, another's report says nothing
	// about them, so the stored ones ride forward the same way.
	if monitorSilent && len(detail.Telemetry.GetReadVia()) == 0 {
		detail.Telemetry.ReadVia = stored.GetTelemetry().GetReadVia()
	}
	ev.Detail = &gridv1.Event_Mesh{Mesh: detail}
	return ev
}

// reachability derives the HASHED reachability field.
//
// It deliberately ignores the monitor's own `online` boolean and uses the age of
// its last SUCCESS instead. The boolean is a per-poll verdict that flips on any
// marginal repeater, and because this field is hashed, every flip would mint a
// revision — the history would fill with noise and the signal ("Lilac Park has
// been down since Tuesday") would be buried in it. An age threshold has
// hysteresis built in: one missed poll changes nothing, a sustained outage
// transitions exactly once.
//
// Any monitor reaching the node makes it reachable; UNSPECIFIED means no monitor
// has even attempted it, which is not the same as unreachable and must not
// render as one.
func (n *NetworkNormalizer) reachability(reports []pushingest.MeshNodeReport, now time.Time) gridv1.MeshReachability {
	window := n.cfg.Grid.Ingest.UnreachableAfterOrDefault()
	var bestSuccess, bestAttempt time.Time
	for _, r := range reports {
		if r.LastSuccess.After(bestSuccess) {
			bestSuccess = r.LastSuccess
		}
		if r.LastAttempt.After(bestAttempt) {
			bestAttempt = r.LastAttempt
		}
		// A report with no attempt stamps at all still means the monitor listed
		// this node, so the report time itself counts as an attempt.
		if r.LastAttempt.IsZero() && r.ReportedAt.After(bestAttempt) {
			bestAttempt = r.ReportedAt
		}
	}
	if bestAttempt.IsZero() {
		return gridv1.MeshReachability_MESH_REACHABILITY_UNSPECIFIED
	}
	if !bestSuccess.IsZero() && now.Sub(bestSuccess) <= window {
		return gridv1.MeshReachability_REACHABLE
	}
	return gridv1.MeshReachability_UNREACHABLE
}

// meshTelemetry assembles the volatile block. Everything here is zeroed by
// store.ContentHash, so none of it mints a revision — which is exactly why the
// counters and gauges an operator monitor reports belong in it, and exactly why
// persisting it needs PollResult.ForceWrite (see shouldPersistTelemetry).
func meshTelemetry(mqtt *meshcore.NodeState, reports []pushingest.MeshNodeReport, stored *gridv1.MeshTelemetry) *gridv1.MeshTelemetry {
	t := &gridv1.MeshTelemetry{}
	// The signal block is set ONLY from a real reading. These are wrapper types
	// precisely so that this `if` is visible on the wire: a node an operator
	// monitors but the mesh has never heard reports no SNR, not 0 dB, and no hop
	// count, not "heard direct".
	//
	// "A registry entry" is not a reading. A node seeded from the store at boot
	// (or kept present by relays alone) has zero values in these fields, and
	// until 2026-11 they went out as 0 dB / 0 hops, and the first tick after
	// every restart (a full reconcile) wrote them over the node's real stored
	// reading. HasSignal marks an advert this process received; without one,
	// the stored reading rides forward, the way stablePosition carries a
	// position: nothing new is not nothing.
	switch {
	case mqtt != nil && mqtt.HasSignal:
		t.Snr = wrapperspb.Double(mqtt.SNR)
		t.Rssi = wrapperspb.Int32(mqtt.RSSI)
		t.HopCount = wrapperspb.UInt32(mqtt.HopCount)
		t.Gateways = mqtt.Gateways
		t.LastAdvertAt = tsProto(mqtt.LastAdvertAt)
	case stored.GetLastAdvertAt() != nil:
		// Only a stored block stamped with its advert is a reading. The zeroed
		// blocks the bug above wrote carry no stamp, and are dropped here
		// rather than carried, which heals them on the next write.
		t.Snr = stored.GetSnr()
		t.Rssi = stored.GetRssi()
		t.HopCount = stored.GetHopCount()
		t.Gateways = stored.GetGateways()
		t.LastAdvertAt = stored.GetLastAdvertAt()
	}
	// The freshest successful sample wins; reports arrive pre-sorted by
	// precedence, so an equal timestamp resolves to the higher-priority monitor.
	var best *pushingest.MeshNodeReport
	for i := range reports {
		r := &reports[i]
		if r.Telemetry == nil {
			continue
		}
		// By when the values were READ, not by the monitor's last success:
		// a success that read nothing (the node only answered, or sent its
		// telemetry by itself) carries values from an older read, and must
		// not displace another monitor's newer one. Unknown read time loses.
		if best == nil || reportReadAt(r).After(reportReadAt(best)) {
			best = r
		}
	}
	if best != nil {
		t.Admin = best.Telemetry
	}
	// Every monitor's gateways, not only the freshest reading's: a second
	// monitor reading the node must not hide the ones the first states.
	for _, r := range reports {
		for _, gw := range r.ReadVia {
			if !slices.Contains(t.ReadVia, gw) {
				t.ReadVia = append(t.ReadVia, gw)
			}
		}
	}
	sort.Strings(t.ReadVia)
	return t
}

// shouldPersistTelemetry decides whether this tick must write an otherwise
// hash-equal event so a fresh telemetry sample reaches the store.
//
// Without this the sample would essentially never be written: telemetry is
// excluded from the content hash (so it mints no revision — the point), and the
// scheduler skips the write path entirely for hash-equal events (so nothing
// persists it). The result would be a battery reading frozen at whatever was
// current the last time the node was renamed or moved.
//
// It is COALESCED rather than per-tick for the reason the write-skip exists in
// the first place: every commit on a network filesystem invalidates every
// reader's page cache, and the mesh poller was the layer that made that
// measurable. One write per node per telemetryPersistInterval bounds the cost
// independently of how fast monitors report, and the staleness it trades away is
// bounded by the same interval.
func (n *NetworkNormalizer) shouldPersistTelemetry(ev *gridv1.Event, prior Prior, now time.Time) bool {
	admin := ev.GetMesh().GetTelemetry().GetAdmin()
	if admin == nil {
		return false
	}
	if prior == nil {
		return false
	}
	stored := prior.ByID(ev.GetId())
	if stored == nil {
		return false // new event: the normal write path handles it
	}
	prev := stored.GetMesh().GetTelemetry().GetAdmin()
	if prev == nil {
		return true // first sample for a node that already existed
	}
	if prev.GetReportedAt() == nil {
		return true
	}
	return now.Sub(prev.GetReportedAt().AsTime()) >= n.cfg.Grid.Ingest.TelemetryPersistIntervalOrDefault()
}

// supersededPrefixIDs names prefix-keyed events that a full-key event now
// replaces — the promotion case.
//
// A monitor identifies a node by a prefix of its public key. Until an advert
// tells us the full key, that node's event is keyed by the prefix. When the
// bridge finally hears it, the same node acquires its proper id, and the old
// prefix event must go — otherwise the node is drawn twice for the whole expire
// grace.
//
// This is positive evidence, which is the only thing Superseded may ever be
// populated from: we are not saying "the prefix event stopped appearing", we are
// saying "here is the full key it was always a prefix OF, and here is the event
// now carrying it". Same shape as a standalone fire perimeter being adopted by a
// CAL FIRE incident.
func promotedPrefixKeys(merged map[string]*mergedNode, prior Prior) []MeshKeyRename {
	if prior == nil {
		return nil
	}
	var out []MeshKeyRename
	for _, ev := range prior.ForSource(meshSourceID) {
		id := ev.GetId()
		native, ok := strings.CutPrefix(id, meshSourceID+":")
		if !ok || len(native) >= meshPubKeyHex {
			continue // already a full key (or not ours): nothing to promote
		}
		for key := range merged {
			if len(key) == meshPubKeyHex && strings.HasPrefix(key, native) {
				// Both halves are in hand HERE and nowhere else, which is why the
				// telemetry rename is paired with the supersession rather than
				// inferred later: after this tick the provisional id is retired and
				// nothing in the store connects the two keys.
				out = append(out, MeshKeyRename{From: native, To: key})
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].From < out[j].From })
	return out
}

// supersededIDs names the provisional EVENTS a promotion retires.
func supersededIDs(promotions []MeshKeyRename) []string {
	if len(promotions) == 0 {
		return nil
	}
	out := make([]string, 0, len(promotions))
	for _, p := range promotions {
		out = append(out, meshSourceID+":"+p.From)
	}
	return out
}

// reportReadAt is when a report's values were read: its last success, or for
// one whose last success read nothing, the read time it states (zero if it
// states none).
func reportReadAt(r *pushingest.MeshNodeReport) time.Time {
	if r.Telemetry.GetHow() == "" {
		return r.LastSuccess
	}
	return tsTime(r.Telemetry.GetReadAt())
}

// meshPushedReadings is what the tick's nodes sent their monitors by
// themselves, for the archive. From every monitor's report, whichever one's
// reading the event carries; only for a node known by its full key (a
// monitor that takes pushes knows the node it subscribed to).
func meshPushedReadings(merged map[string]*mergedNode, now time.Time) []store.MeshPushedReading {
	var out []store.MeshPushedReading
	for key, m := range merged {
		if len(key) != 64 {
			continue
		}
		for _, r := range m.pushed {
			for _, p := range r.Pushed {
				out = append(out, store.MeshPushedReading{PubKey: key, Reporter: r.ReporterID, At: p.At,
					ReceivedAt: now, BatteryVolts: p.BatteryVolts, TemperatureC: p.TemperatureC})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PubKey != out[j].PubKey {
			return out[i].PubKey < out[j].PubKey
		}
		return out[i].At.Before(out[j].At)
	})
	return out
}

// meshTelemetrySamples projects this tick's events into archive rows — one per
// node that carries a monitor sample.
//
// Built from the EVENTS rather than from the raw reports because this is where
// a prefix has already been resolved to the node's full public key: filing a
// sample under the prefix and the same node's later samples under the full key
// would split one node's history in two.
//
// `now` is our receive time. It is written once — the insert ignores a duplicate
// — so it records when we FIRST saw this sample, which is the honest meaning
// against the monitor's own reported_at beside it.
func meshTelemetrySamples(events []*gridv1.Event, now time.Time) []store.MeshTelemetrySample {
	var out []store.MeshTelemetrySample
	for _, ev := range events {
		d := ev.GetMesh()
		admin := d.GetTelemetry().GetAdmin()
		if admin == nil || d.GetPublicKey() == "" || admin.GetReportedAt() == nil {
			continue
		}
		// The sample is the READ the values come from. When the monitor's
		// last success was something else (how), that is readAt: the store
		// then drops it as the same read reported again, unless this is the
		// first report to carry it. With no known read time there is no
		// sample.
		readAt := admin.GetLastSuccessAt()
		if admin.GetHow() != "" {
			if readAt = admin.GetReadAt(); readAt == nil {
				continue
			}
		}
		out = append(out, store.MeshTelemetrySample{
			PubKey:     d.GetPublicKey(),
			ReportedAt: admin.GetReportedAt().AsTime(),
			ReceivedAt: now,
			Reporter:   admin.GetReporterId(),
			Via:        admin.GetVia(),
			// The monitor's own stamps: when it last read the node. The store
			// uses LastSuccessAt to drop a report that repeats an archived read.
			LastSuccessAt: tsTime(readAt),
			LastAttemptAt: tsTime(admin.GetLastAttemptAt()),

			BatteryVolts:     wrapperFloat(admin.GetBatteryVolts()),
			BatteryPct:       wrapperFloat(admin.GetBatteryPercent()),
			BatteryPctSource: admin.GetBatteryPercentSource(),
			TemperatureC:     wrapperFloat(admin.GetTemperatureC()),
			Humidity:         wrapperFloat(admin.GetHumidity()),
			Pressure:         wrapperFloat(admin.GetPressure()),
			NoiseFloorDBm:    wrapperInt32(admin.GetNoiseFloorDbm()),
			LastSNRdB:        wrapperFloat(admin.GetLastSnrDb()),
			LastRSSIdBm:      wrapperInt32(admin.GetLastRssiDbm()),
			TxQueueLen:       wrapperInt32(admin.GetTxQueueLen()),

			UptimeS:     admin.GetUptimeSeconds(),
			AirtimeMs:   admin.GetAirtimeMs(),
			RxAirtimeMs: admin.GetRxAirtimeMs(),
			PacketsSent: admin.GetPacketsSent(),
			PacketsRecv: admin.GetPacketsReceived(),
			SentFlood:   admin.GetSentFlood(),
			SentDirect:  admin.GetSentDirect(),
			RecvFlood:   admin.GetRecvFlood(),
			RecvDirect:  admin.GetRecvDirect(),
			DirectDups:  admin.GetDirectDups(),
			FloodDups:   admin.GetFloodDups(),
			FullEvts:    admin.GetFullEvents(),
			RecvErrors:  admin.GetRecvErrors(),
		})
	}
	return out
}

// tsTime is a timestamp's time, or zero when it is unset (AsTime would give
// the Unix epoch).
func tsTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

// wrapperFloat / wrapperInt32 carry a wrapper's "unset" through to the archive
// as NULL. GetValue() would flatten it to 0 — the one thing the wrappers exist
// to prevent.
func wrapperFloat(v *wrapperspb.DoubleValue) *float64 {
	if v == nil {
		return nil
	}
	f := v.GetValue()
	return &f
}

func wrapperInt32(v *wrapperspb.Int32Value) *int64 {
	if v == nil {
		return nil
	}
	n := int64(v.GetValue())
	return &n
}

// fullKeyCatalog collects every full public key we currently know: this tick's
// adverts plus the store's existing mesh events. The store half matters when
// MQTT is down or disabled — a node's full key, once learned, stays known.
func (n *NetworkNormalizer) fullKeyCatalog(merged map[string]*mergedNode, prior Prior) []string {
	keys := make([]string, 0, len(merged))
	for k := range merged {
		if len(k) == meshPubKeyHex {
			keys = append(keys, k)
		}
	}
	if prior != nil {
		for _, ev := range prior.ForSource(meshSourceID) {
			if native, ok := strings.CutPrefix(ev.GetId(), meshSourceID+":"); ok && len(native) == meshPubKeyHex {
				keys = append(keys, native)
			}
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// knownMeshNodes offers the store's live mesh nodes (full keys, with their
// roles) to relay resolution: a candidate it can credit, and one more chance to
// see that a prefix is shared.
func knownMeshNodes(prior Prior) []meshcore.KnownNode {
	if prior == nil {
		return nil
	}
	var out []meshcore.KnownNode
	for _, ev := range prior.ForSource(meshSourceID) {
		if native, ok := strings.CutPrefix(ev.GetId(), meshSourceID+":"); ok && len(native) == meshPubKeyHex {
			out = append(out, meshcore.KnownNode{PubKey: native, Role: ev.GetMesh().GetNodeType()})
		}
	}
	return out
}

// resolveUnique returns the single catalog entry carrying a prefix. Two matches
// resolve to none: attaching a repeater's telemetry to the wrong repeater is
// worse than leaving it unattached. Same rule meshcore.resolvePath uses on
// relay hops.
func resolveUnique(catalog []string, prefix string) (string, bool) {
	var match string
	for _, k := range catalog {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if match != "" {
			return "", false
		}
		match = k
	}
	return match, match != ""
}

// reporterPlaceIDs unions the configured place attachments of every monitor that
// reported a node, sorted so the set is stable across ticks (place_ids are
// excluded from the content hash, but a stable order keeps diffs readable).
func reporterPlaceIDs(reports []pushingest.MeshNodeReport) []string {
	var out []string
	for _, r := range reports {
		out = append(out, r.PlaceIDs...)
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// meshProvenance attributes a node to the operator(s) of the MQTT broker(s) it
// was heard on: provenance source_url is the primary operator's https page (not
// the wss:// broker URL), and attribution names the operator(s). Falls back to
// the community map when a broker has no configured operator — which is also the
// push-only case, where no broker heard the node at all. Brokers are sorted, so
// a stable broker set yields a stable provenance (no per-poll revision churn).
func (n *NetworkNormalizer) meshProvenance(brokers []string) *gridv1.Provenance {
	sourceURL := ""
	var names []string
	seen := map[string]bool{}
	for _, b := range brokers {
		// A mesh.packet forwarder occupies a broker's slot in the registry; its
		// operator is the reporter, named from config like a broker's is.
		if id, ok := pushingest.ReporterFromPacketSource(b); ok {
			if n.push == nil {
				continue
			}
			rc, ok := n.push.ReporterConfig(id)
			if !ok {
				continue
			}
			name := firstNonBlank(rc.Name, rc.ID)
			if !seen[name] {
				seen[name] = true
				names = append(names, name)
			}
			continue
		}
		mb, ok := n.brokerOps[b]
		if !ok {
			continue
		}
		if sourceURL == "" && mb.OperatorURL != "" {
			sourceURL = mb.OperatorURL
		}
		if mb.Operator != "" && !seen[mb.Operator] {
			seen[mb.Operator] = true
			names = append(names, mb.Operator)
		}
	}
	attribution := meshAttribution
	if len(names) > 0 {
		attribution = meshAttribution + " via " + strings.Join(names, ", ")
	}
	if sourceURL == "" {
		sourceURL = meshMapURL
	}
	return NewProvenance(meshSourceID, meshSourceName, attribution, sourceURL)
}

// meshNodeURL is a node event's canonical_url: grid.meshcore.nodeUrl with the
// node's public key substituted, which lands a reader on that node's recent
// packets as the broker delivered them.
//
// It must be a function of the node's identity ALONE. canonical_url is hashed,
// so a link that followed the latest packet (or the broker that heard it) would
// mint a revision on every advert; the packet links live one click in, on the
// node page. A key we only know as a prefix (a monitored node no advert has
// matched yet) gets the map instead of a page that would not resolve, and so
// does anything that is not plain hex, because it is going into a URL.
func (n *NetworkNormalizer) meshNodeURL(key string) string {
	tmpl := n.cfg.Grid.Meshcore.NodeURL
	if tmpl == "" || !strings.Contains(tmpl, "{publicKey}") || len(key) != meshPubKeyHex || !isLowerHex(key) {
		return meshMapURL
	}
	if u := safeURL(strings.ReplaceAll(tmpl, "{publicKey}", key)); u != "" {
		return u
	}
	return meshMapURL
}

func isLowerHex(s string) bool {
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// keepPriorAttribution holds on to the bridge credit when this tick did not
// learn which broker heard the node.
//
// meshProvenance derives `attribution` and `source_url` from the brokers in THIS
// tick's snapshot, and both are hashed. A node rehydrated from the store on boot
// has no broker until its next advert — Seed carries pubkey, role, name,
// location and reconstructed cadence, but not the broker set — so after every
// restart a repeater on a 12-hour cycle sat attributed to nobody for hours and
// then flipped back when it was next heard. Two revisions per node per deploy,
// which means the churn scaled with how often we ship: measured across 45 live
// nodes, 505 attribution flips, 11.2 each, 26 of them inside one minute.
//
// Not knowing which bridge heard a node is missing information, not a change of
// source — the fourth instance of the rule the wildfire perimeter, the PG&E
// footprint and the mesh position all follow. Only the two fields that name the
// bridge are carried: `fetched_at` stays FRESH because we did observe the node
// this tick, we simply cannot say through whom.
func keepPriorAttribution(ev *gridv1.Event, prior Prior) {
	prev := priorByID(prior, ev.GetId()).GetProvenance()
	if prev.GetAttribution() == "" {
		return
	}
	ev.Provenance.Attribution = prev.GetAttribution()
	ev.Provenance.SourceUrl = prev.GetSourceUrl()
}

// geofence returns the bboxes an ADVERTISED node's location must fall within.
// MeshCore presence is monitored over a deliberately WIDER area than the hazard
// region (config meshcore.bounds — e.g. to include the Bay Area for liveness
// confidence); when unset it falls back to the union of hazard-area bounds.
//
// Pushed nodes are not geofenced at all. The fence exists to scope an anonymous
// global broadcast feed; a reporter is an authenticated operator whose whole
// report is an assertion about its own equipment, and the nodes that most need
// this path — quiet backbone repeaters — are precisely the ones that advertise
// no location to test.
func (n *NetworkNormalizer) geofence() []config.GeoBounds {
	if len(n.cfg.Grid.Meshcore.Bounds) > 0 {
		return n.cfg.Grid.Meshcore.Bounds
	}
	boxes := make([]config.GeoBounds, 0, len(n.cfg.Hazards.Areas))
	for _, a := range n.cfg.Hazards.Areas {
		boxes = append(boxes, a.Bounds)
	}
	return boxes
}

// inAnyBounds reports whether a coordinate falls within any bbox. Precise polygon
// attachment happens later in the store's matchPlaces; this is the coarse gate.
func inAnyBounds(lat, lng float64, boxes []config.GeoBounds) bool {
	for _, b := range boxes {
		if b.Contains(lat, lng) {
			return true
		}
	}
	return false
}

// meshHeadline renders a card-safe one-liner: the node's name, falling back
// to a short key when a node has no name. The mesh layer is relay
// infrastructure, so a repeater is the expected case and its role is noise
// in every list, header and map label ("Bald Mountain Solar (repeater)"):
// only a role that is unusual on this layer is named, "<name> (room server)".
// The role is always on `mesh.nodeType` and `category`.
func meshHeadline(name, nodeType, key string) string {
	if name == "" {
		short := key
		if len(short) > 8 {
			short = short[:8]
		}
		name = "node " + short
	}
	if nodeType == "" || nodeType == meshcore.RoleRepeater {
		return name
	}
	return fmt.Sprintf("%s (%s)", name, strings.ReplaceAll(nodeType, "_", " "))
}

func firstNonBlank(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func quantizeCoord(v float64) float64 {
	return math.Round(v*meshLocationDecimals) / meshLocationDecimals
}

// stablePosition returns the node's geometry for this tick: the fresh advert
// position, unless the node is still within meshPositionEpsilonMeters of where
// it is already stored, in which case the STORED geometry rides forward byte for
// byte.
//
// Geometry is hashed — movement is meaningful — so every wobble in a node's
// self-reported GPS fix was minting a revision. One stationary companion reached
// revision 75 that way, 18 distinct positions inside a 245 m circle, each one a
// full-blob snapshot recording that a node had not moved.
//
// Returning the PRIOR geometry rather than a re-rounded fresh one is the point:
// equal bytes are what make the content hash equal. Rounding a new fix to a grid
// produces a new value whenever the fix crosses a cell line, which for a node
// parked on a boundary is most of the time.
//
// Same shape as the wildfire perimeter and PG&E footprint rules — when this tick
// says something we have reason not to believe, keep what we had — but a
// different reason: those are upstream feeds blinking, this is a real
// measurement that is simply less precise than the thing it measures.
func stablePosition(prior Prior, id string, lat, lng float64) *gridv1.Geometry {
	fresh := GeometryFromPoint(quantizeCoord(lat), quantizeCoord(lng))
	prev := priorByID(prior, id).GetGeometry()
	c := prev.GetCentroid()
	if c == nil {
		return fresh // nothing stored (or no location yet): this fix is the truth
	}
	if geojson.MetersBetween(c.GetLat(), c.GetLng(), lat, lng) > meshPositionEpsilonMeters {
		return fresh
	}
	return prev
}
