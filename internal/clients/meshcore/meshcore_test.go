package meshcore

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dpup/prefab/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildAdvert assembles a signed ADVERT payload the way MeshCore firmware does:
// pubkey(32) ‖ ts(4 LE) ‖ sig(64) ‖ appdata, sig over pubkey ‖ ts ‖ appdata.
func buildAdvert(t *testing.T, priv ed25519.PrivateKey, role byte, loc *[2]float64, name string, ts uint32) []byte {
	t.Helper()
	pub := priv.Public().(ed25519.PublicKey)

	flags := role & roleMask
	app := []byte{0} // placeholder for the flags byte
	if loc != nil {
		flags |= flagLocation
		var b [8]byte
		binary.LittleEndian.PutUint32(b[0:4], uint32(int32(loc[0]*1e6)))
		binary.LittleEndian.PutUint32(b[4:8], uint32(int32(loc[1]*1e6)))
		app = append(app, b[:]...)
	}
	if name != "" {
		flags |= flagName
		app = append(app, []byte(name)...)
	}
	app[0] = flags

	tsb := make([]byte, 4)
	binary.LittleEndian.PutUint32(tsb, ts)

	msg := make([]byte, 0, 36+len(app))
	msg = append(msg, pub...)
	msg = append(msg, tsb...)
	msg = append(msg, app...)
	sig := ed25519.Sign(priv, msg)

	payload := make([]byte, 0, advAppDataAt+len(app))
	payload = append(payload, pub...)
	payload = append(payload, tsb...)
	payload = append(payload, sig...)
	payload = append(payload, app...)
	return payload
}

func TestDecodeAdvertRepeaterWithLocation(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)

	ts := uint32(time.Date(2026, 7, 15, 10, 0, 0, 0, time.UTC).Unix())
	loc := [2]float64{38.1374, -120.4579} // Murphys, CA
	payload := buildAdvert(t, priv, 2, &loc, "Murphys Ridge", ts)

	adv, err := DecodeAdvert(payload)
	require.NoError(t, err)
	assert.Equal(t, RoleRepeater, adv.Role)
	assert.Equal(t, "Murphys Ridge", adv.Name)
	assert.True(t, adv.HasLocation)
	assert.InDelta(t, 38.1374, adv.Lat, 1e-6)
	assert.InDelta(t, -120.4579, adv.Lng, 1e-6)
	assert.True(t, adv.SignatureValid)
	assert.Equal(t, hex.EncodeToString(priv.Public().(ed25519.PublicKey)), adv.PubKey)
	assert.Equal(t, ts, uint32(adv.Timestamp.Unix()))
}

func TestDecodeAdvertCompanionNoLocation(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	payload := buildAdvert(t, priv, 1, nil, "Handheld", 1_700_000_000)

	adv, err := DecodeAdvert(payload)
	require.NoError(t, err)
	assert.Equal(t, RoleCompanion, adv.Role)
	assert.False(t, adv.HasLocation)
	assert.Equal(t, "Handheld", adv.Name)
	assert.True(t, adv.SignatureValid)
}

func TestDecodeAdvertZeroLocationTreatedAsNone(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{0, 0} // firmware default for an unset fixed location
	payload := buildAdvert(t, priv, 2, &loc, "Unset", 1_700_000_000)

	adv, err := DecodeAdvert(payload)
	require.NoError(t, err)
	assert.False(t, adv.HasLocation, "(0,0) must not geo-place a node")
}

func TestDecodeAdvertBadSignature(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	payload := buildAdvert(t, priv, 2, nil, "Tampered", 1_700_000_000)
	payload[len(payload)-1] ^= 0xFF // flip a name byte, breaking the signature

	adv, err := DecodeAdvert(payload)
	require.NoError(t, err)
	assert.False(t, adv.SignatureValid)
}

func TestDecodeAdvertTooShort(t *testing.T) {
	_, err := DecodeAdvert(make([]byte, 50))
	require.Error(t, err)
}

// advertFrame wraps a bare advert payload in the MeshCore transport frame the
// bridges publish in `raw`: header (advert+flood) + path_len + path + payload.
// Each hop is a 1-byte repeater hash (hash_size 1); no hops → a zero-hop frame.
// DecodeFrame strips this back off (and recovers the path).
func advertFrame(payload []byte, hops ...byte) []byte {
	pathLen := byte(len(hops)) // hash_size 1 (top bits 0), hash_count = len(hops)
	frame := append([]byte{0x11, pathLen}, hops...)
	return append(frame, payload...)
}

// envelopeJSON wraps a payload the way the map-ecosystem bridges do; `hops` are
// the frame's relay-path hash bytes (the authoritative path source now).
func envelopeJSON(t *testing.T, packetType int, payload []byte, snr float64, rssi int, origin string, hops ...byte) []byte {
	t.Helper()
	m := map[string]any{
		"origin":      origin,
		"origin_id":   origin,
		"timestamp":   "2026-07-15T10:00:00.000000",
		"packet_type": fmt.Sprintf("%d", packetType), // bridges send numbers as strings
		"route":       "F",
		"raw":         hex.EncodeToString(advertFrame(payload, hops...)),
		"SNR":         fmt.Sprintf("%g", snr),
		"RSSI":        fmt.Sprintf("%d", rssi),
		"hash":        "AC9D2DDDD8395712",
	}
	b, err := json.Marshal(m)
	require.NoError(t, err)
	return b
}

func TestRegistryIngestsAdvert(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{38.1374, -120.4579}
	payload := buildAdvert(t, priv, 2, &loc, "Murphys Ridge", 1_700_000_000)

	r := NewRegistry(Config{})
	r.ingestRaw(envelopeJSON(t, 4, payload, 4.5, -93, "ag loft rpt", 0xc2, 0xe2), "broker-a")

	nodes := r.Snapshot()
	require.Len(t, nodes, 1)
	n := nodes[0]
	assert.Equal(t, RoleRepeater, n.Role)
	assert.Equal(t, "Murphys Ridge", n.Name)
	assert.True(t, n.HasLocation)
	assert.InDelta(t, 4.5, n.SNR, 1e-9)
	assert.EqualValues(t, -93, n.RSSI)
	assert.EqualValues(t, 2, n.HopCount) // last-heard advert's path length
	assert.Equal(t, []string{"ag loft rpt"}, n.Gateways)
	assert.Equal(t, []string{"broker-a"}, n.Brokers)
}

// A later advert that OMITS the signal fields must not erase what we already
// measured. Community bridges are inconsistent about which keys they send, and
// an omitted SNR arrived as a Go zero value that overwrote a real reading — so
// a node that had been heard at 4.5 dB started reporting 0 dB the moment one
// bridge left the field out. Absent and zero are different facts.
func TestRegistryKeepsTelemetryWhenAdvertOmitsIt(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{38.1374, -120.4579}
	payload := buildAdvert(t, priv, 2, &loc, "Murphys Ridge", 1_700_000_000)

	r := NewRegistry(Config{})
	r.ingestRaw(envelopeJSON(t, 4, payload, 4.5, -93, "gw", 0xc2, 0xe2), "broker-a")

	// A second advert for the same node with no SNR/RSSI keys at all.
	bare := map[string]any{
		"origin": "gw", "origin_id": "gw",
		"timestamp":   "2026-07-15T10:05:00.000000",
		"packet_type": "4", "route": "F",
		"raw":  hex.EncodeToString(advertFrame(payload, 0xc2, 0xe2)),
		"hash": "AC9D2DDDD8395713",
	}
	b, err := json.Marshal(bare)
	require.NoError(t, err)
	r.ingestRaw(b, "broker-a")

	nodes := r.Snapshot()
	require.Len(t, nodes, 1)
	assert.InDelta(t, 4.5, nodes[0].SNR, 1e-9, "an omitted SNR must not erase the last reading")
	assert.EqualValues(t, -93, nodes[0].RSSI, "an omitted RSSI must not erase the last reading")
}

// An explicit RSSI of 0 is not a reading — received strength is negative dBm —
// so a bridge sending it means "unknown" and the last real value stands.
func TestRegistryRejectsZeroRSSI(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{38.1374, -120.4579}
	payload := buildAdvert(t, priv, 2, &loc, "Murphys Ridge", 1_700_000_000)

	r := NewRegistry(Config{})
	r.ingestRaw(envelopeJSON(t, 4, payload, 4.5, -93, "gw", 0xc2, 0xe2), "broker-a")
	r.ingestRaw(envelopeJSON(t, 4, payload, 4.5, 0, "gw", 0xc2, 0xe2), "broker-a")

	nodes := r.Snapshot()
	require.Len(t, nodes, 1)
	assert.EqualValues(t, -93, nodes[0].RSSI)
}

func TestRegistryDrainObservations(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{38.1, -120.4}
	payload := buildAdvert(t, priv, 2, &loc, "Ridge", 1_700_000_000)

	r := NewRegistry(Config{})
	// Same node heard on two gateways: presence collapses to one, but EVERY
	// reception is captured for the topology firehose.
	r.ingestRaw(envelopeJSON(t, 4, payload, 4.5, -93, "gw-east", 0xc2, 0xe2), "broker-a")
	r.ingestRaw(envelopeJSON(t, 4, payload, 6, -80, "gw-west", 0xc2, 0xe2), "broker-b")

	obs := r.DrainObservations(nil)
	require.Len(t, obs, 2, "every reception captured, not collapsed like presence")
	assert.Equal(t, "broker-a", obs[0].Broker)
	assert.Equal(t, "gw-east", obs[0].Gateway)
	assert.InDelta(t, 4.5, obs[0].SNR, 1e-9)
	assert.EqualValues(t, -93, obs[0].RSSI)
	assert.EqualValues(t, 2, obs[0].HopCount)
	assert.Equal(t, []string{"c2", "e2"}, obs[0].Path)
	assert.Len(t, obs[0].PathNodes, 2) // parallel to Path; 1-byte hops with no known neighbour stay unresolved

	assert.Empty(t, r.DrainObservations(nil), "drain clears the buffer")
}

func TestRegistrySpamFloor(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	payload := buildAdvert(t, priv, 2, &[2]float64{38, -120}, "Ridge", 1_700_000_000)

	base := time.Date(2026, 7, 15, 10, 0, 0, 0, time.UTC)
	r := NewRegistry(Config{SpamFloor: time.Minute})
	r.now = func() time.Time { return base }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw"), "broker-a")

	// 10s later, SAME node+gateway → dropped by the floor.
	r.now = func() time.Time { return base.Add(10 * time.Second) }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw"), "broker-a")

	// Same instant, DIFFERENT gateway → kept (multi-gateway is resilience signal).
	r.ingestRaw(envelopeJSON(t, 4, payload, 5, -80, "gw2"), "broker-a")

	// 90s from the first advert → past the floor on the original gateway → kept.
	r.now = func() time.Time { return base.Add(90 * time.Second) }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw"), "broker-a")

	obs := r.DrainObservations(nil)
	assert.Len(t, obs, 3, "floor drops only the same node+gateway within the window")
}

func TestRegistryIgnoresNonAdvert(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	payload := buildAdvert(t, priv, 2, nil, "n", 1_700_000_000)

	r := NewRegistry(Config{})
	r.ingestRaw(envelopeJSON(t, 2, payload, 5, -90, "gw"), "broker-a") // TXT_MSG
	assert.Empty(t, r.Snapshot())
}

func TestRegistryMergesAcrossBrokers(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{38.1, -120.4}
	payload := buildAdvert(t, priv, 2, &loc, "Ridge", 1_700_000_000)

	r := NewRegistry(Config{})
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw-east"), "broker-a")
	r.ingestRaw(envelopeJSON(t, 4, payload, 6, -80, "gw-west"), "broker-b")

	nodes := r.Snapshot()
	require.Len(t, nodes, 1, "same pubkey collapses to one node")
	assert.Equal(t, []string{"gw-east", "gw-west"}, nodes[0].Gateways)
	assert.Equal(t, []string{"broker-a", "broker-b"}, nodes[0].Brokers, "brokers union, sorted")
}

func TestRegistryCadencePresence(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	payload := buildAdvert(t, priv, 2, &[2]float64{38, -120}, "Ridge", 1_700_000_000)

	base := time.Date(2026, 7, 15, 10, 0, 0, 0, time.UTC)
	// Big RetainFor so memory pruning never interferes; the per-node window is
	// what filters. k=3, floor 1h, ceil 100h.
	r := NewRegistry(Config{CadenceK: 3, GraceFloor: time.Hour, GraceCeil: 100 * time.Hour, RetainFor: 1000 * time.Hour})

	// First advert: no cadence yet → GraceFloor (1h) window.
	r.now = func() time.Time { return base }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw"), "broker-a")

	// A multi-gateway echo 10s later must NOT be counted as a new advert for
	// cadence (it would otherwise poison the interval toward seconds).
	r.now = func() time.Time { return base.Add(10 * time.Second) }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw2"), "broker-a")

	r.now = func() time.Time { return base.Add(30 * time.Minute) }
	assert.Len(t, r.Snapshot(), 1, "within GraceFloor for an unknown-cadence node")
	r.now = func() time.Time { return base.Add(90 * time.Minute) }
	assert.Empty(t, r.Snapshot(), "past GraceFloor, still no measured cadence")

	// A genuine second advert 10h after the first establishes a ~10h cadence →
	// window = 3 × 10h = 30h (echo above was correctly ignored, else it'd be far
	// shorter).
	r.now = func() time.Time { return base.Add(10 * time.Hour) }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw"), "broker-a")
	r.now = func() time.Time { return base.Add(10*time.Hour + 25*time.Hour) }
	assert.Len(t, r.Snapshot(), 1, "within 3× the measured cadence")
	r.now = func() time.Time { return base.Add(10*time.Hour + 35*time.Hour) }
	assert.Empty(t, r.Snapshot(), "past 3× the measured cadence")
}

func TestRegistryPrunesStaleNodes(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	payload := buildAdvert(t, priv, 2, &[2]float64{38, -120}, "Ridge", 1_700_000_000)

	base := time.Date(2026, 7, 15, 10, 0, 0, 0, time.UTC)
	r := NewRegistry(Config{RetainFor: time.Hour})
	r.now = func() time.Time { return base }
	r.ingestRaw(envelopeJSON(t, 4, payload, 4, -93, "gw"), "broker-a")
	assert.Len(t, r.Snapshot(), 1)

	r.now = func() time.Time { return base.Add(2 * time.Hour) }
	assert.Empty(t, r.Snapshot(), "node pruned past RetainFor")
}

func TestRegistrySeed(t *testing.T) {
	base := time.Date(2026, 7, 25, 12, 0, 0, 0, time.UTC)
	r := NewRegistry(Config{CadenceK: 3, GraceFloor: time.Hour, GraceCeil: 100 * time.Hour, RetainFor: 1000 * time.Hour})
	r.now = func() time.Time { return base }

	// Rehydrate two nodes as a restart would: A with a reconstructable ~10h cadence
	// (two adverts 10h apart), B with only a last-seen (no advert history).
	r.Seed([]SeedNode{
		{PubKey: "aa", Role: "repeater", Name: "Ridge", HasLocation: true, Lat: 38, Lng: -120,
			HeardTimes: []time.Time{base.Add(-12 * time.Hour), base.Add(-2 * time.Hour)}},
		{PubKey: "bb", Role: "companion", HasLocation: true, Lat: 38, Lng: -120,
			LastHeard: base.Add(-30 * time.Minute)},
	})

	present := func() map[string]bool {
		m := map[string]bool{}
		for _, n := range r.Snapshot() {
			m[n.PubKey] = true
		}
		return m
	}

	// Immediately after a restart both are present — no mesh-wide disappearance.
	got := present()
	assert.True(t, got["aa"])
	assert.True(t, got["bb"])
	assert.Equal(t, "Ridge", r.nodes["aa"].Name, "identity + location rehydrated")

	// 25h later: A's reconstructed 30h window (3×10h) keeps it across the gap; B,
	// with no cadence, falls to the 1h GraceFloor and is gone.
	r.now = func() time.Time { return base.Add(25 * time.Hour) }
	got = present()
	assert.True(t, got["aa"], "reconstructed cadence carries the slow node across a restart")
	assert.False(t, got["bb"], "unknown-cadence node uses GraceFloor")
}

// TestIngestEnvelopeOutcomes pins the exported door the mesh.packet push stream
// uses: the same decode, the same signature policy, the same presence update as
// an MQTT reception, with the outcome reported rather than logged.
func TestIngestEnvelopeOutcomes(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	loc := [2]float64{38.2501, -120.3468}
	payload := buildAdvert(t, priv, 2, &loc, "SIERRA Lilac Park", 1_700_000_000)

	t.Run("advert is accepted and attributed to the source and default gateway", func(t *testing.T) {
		r := NewRegistry(Config{RequireValidSignature: true})
		// No origin in the envelope: the forwarder's observer key stands in.
		out, err := r.IngestEnvelope(envelopeJSON(t, 4, payload, 4.5, -93, ""), "reporter:alan-pi", "e3635c65")
		require.NoError(t, err)
		assert.Equal(t, PacketAccepted, out)
		nodes := r.Snapshot()
		require.Len(t, nodes, 1)
		assert.Equal(t, "SIERRA Lilac Park", nodes[0].Name)
		assert.True(t, nodes[0].HasLocation)
		assert.Equal(t, []string{"e3635c65"}, nodes[0].Gateways)
		assert.Equal(t, []string{"reporter:alan-pi"}, nodes[0].Brokers, "a forwarder occupies a broker's slot")
		obs := r.DrainObservations(nil)
		require.Len(t, obs, 1)
		assert.Equal(t, "reporter:alan-pi", obs[0].Broker)
		assert.Equal(t, "e3635c65", obs[0].Gateway)
	})

	t.Run("an envelope with its own origin keeps it", func(t *testing.T) {
		r := NewRegistry(Config{})
		out, _ := r.IngestEnvelope(envelopeJSON(t, 4, payload, 4.5, -93, "gw-east"), "reporter:alan-pi", "e3635c65")
		assert.Equal(t, PacketAccepted, out)
		assert.Equal(t, []string{"gw-east"}, r.Snapshot()[0].Gateways)
	})

	t.Run("a meshcore:// link is the same frame", func(t *testing.T) {
		r := NewRegistry(Config{RequireValidSignature: true})
		env, err := json.Marshal(map[string]any{
			"packet_type": 4,
			"raw":         "meshcore://" + hex.EncodeToString(advertFrame(payload)),
		})
		require.NoError(t, err)
		out, err := r.IngestEnvelope(env, "reporter:alan-pi", "")
		require.NoError(t, err)
		assert.Equal(t, PacketAccepted, out)
		assert.Equal(t, []string{"reporter:alan-pi"}, r.Snapshot()[0].Gateways, "no origin, no observer: the source itself")
	})

	t.Run("a non-advert is ignored, not an error", func(t *testing.T) {
		r := NewRegistry(Config{})
		out, err := r.IngestEnvelope(envelopeJSON(t, 2, payload, 5, -90, "gw"), "src", "")
		require.NoError(t, err)
		assert.Equal(t, PacketIgnored, out)
		assert.Empty(t, r.Snapshot())
	})

	t.Run("malformed envelopes say why", func(t *testing.T) {
		r := NewRegistry(Config{})
		out, err := r.IngestEnvelope([]byte(`not json`), "src", "")
		assert.Equal(t, PacketMalformed, out)
		assert.Error(t, err)
		out, err = r.IngestEnvelope([]byte(`{"packet_type":4,"raw":"zz"}`), "src", "")
		assert.Equal(t, PacketMalformed, out)
		assert.Error(t, err)
		out, err = r.IngestEnvelope([]byte(`{"packet_type":4,"raw":"11"}`), "src", "")
		assert.Equal(t, PacketMalformed, out, "an advert frame too short to decode")
		assert.Error(t, err)
		assert.Empty(t, r.Snapshot())
	})

	t.Run("a bad signature is rejected under the policy and only then", func(t *testing.T) {
		tampered := append([]byte(nil), payload...)
		tampered[advSignatureAt+3] ^= 0xff
		env := envelopeJSON(t, 4, tampered, 4.5, -93, "gw")

		strict := NewRegistry(Config{RequireValidSignature: true})
		out, err := strict.IngestEnvelope(env, "src", "")
		assert.Equal(t, PacketRejected, out)
		assert.Error(t, err)
		assert.Empty(t, strict.Snapshot())

		lax := NewRegistry(Config{})
		out, err = lax.IngestEnvelope(env, "src", "")
		require.NoError(t, err)
		assert.Equal(t, PacketAccepted, out)
	})
}

// A registry that never Connects (fed only by mesh.packet forwards) must still
// be able to log: prefab's logging panics on a context with no logger, and the
// drop paths log through baseCtx.
func TestRegistryLogsWithoutConnect(t *testing.T) {
	r := NewRegistry(Config{})
	assert.NotPanics(t, func() { r.ingestRaw([]byte("not json"), "broker-x") })
}

// Close must stop a client that is still trying to reach its broker, or a
// quiesced Grid (internal/handoff) whose broker was down at release time would
// keep retrying and rejoin the feed when it came back. Pins the behaviour
// whatever paho's IsConnected reports mid-retry.
func TestCloseStopsReconnectingClients(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	var attempts atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			attempts.Add(1)
			c.Close() // not a broker: every connect fails and paho retries
		}
	}()

	r := NewRegistry(Config{Brokers: []Broker{{URL: "tcp://" + ln.Addr().String()}}})
	r.connectRetry = 20 * time.Millisecond
	require.NoError(t, r.Connect(logging.EnsureLogger(context.Background())))
	require.Eventually(t, func() bool { return attempts.Load() >= 2 }, 5*time.Second, 5*time.Millisecond,
		"the client should be retrying against the dead broker")

	r.Close()
	settled := attempts.Load()
	time.Sleep(300 * time.Millisecond) // ~15 retry intervals
	assert.LessOrEqual(t, attempts.Load()-settled, int32(1), "no retries after Close (one may already be in flight)")
}
