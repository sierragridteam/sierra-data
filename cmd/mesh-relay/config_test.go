package main

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/relayheard"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

func TestRelayConfigFrom(t *testing.T) {
	cfg, err := relayConfigFrom(config.MeshRelayConfig{Admins: []config.MeshRelayAdmin{
		{Name: "dpup", TokenSHA256: strings.Repeat("AB", 32)},
	}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	assert.Equal(t, strings.Repeat("ab", 32), cfg.BootstrapAdmins["dpup"])
	assert.Equal(t, time.Minute, cfg.LeaseDuration)

	for _, bad := range []config.MeshRelayAdmin{
		{Name: "dpup", TokenSHA256: "short"},
		{Name: "dpup", TokenSHA256: "smc_rawtokenpastedbymistake"},
		{Name: "Not A Slug", TokenSHA256: strings.Repeat("ab", 32)},
	} {
		_, err := relayConfigFrom(config.MeshRelayConfig{Admins: []config.MeshRelayAdmin{bad}})
		assert.Error(t, err, "%+v", bad)
	}
}

func TestCheckTelemetry(t *testing.T) {
	ok := config.MeshRelayTelemetryConfig{ExcludeGateways: []string{"private-box"},
		GridURL: "https://data.sierragridteam.org", IngestToken: "x"}
	require.NoError(t, checkTelemetry(testCtx(), ok))
	assert.True(t, ok.Enabled(), "a token and a Grid are enough: every paired gateway is polled")

	noToken := ok
	noToken.IngestToken = ""
	require.NoError(t, checkTelemetry(testCtx(), noToken), "a local relay without the token is not an error")
	assert.False(t, noToken.Enabled(), "and it does not poll")

	badName := ok
	badName.ExcludeGateways = []string{"Not A Gateway"}
	assert.Error(t, checkTelemetry(testCtx(), badName))

	badURL := ok
	badURL.GridURL = "data.sierragridteam.org"
	assert.Error(t, checkTelemetry(testCtx(), badURL))

	// The old opt-in list must not linger with a different meaning.
	oldKey := ok
	oldKey.Gateways = []string{"my-test-box"}
	err := checkTelemetry(testCtx(), oldKey)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "excludeGateways")
}

// The relay asks bridges for idle pushes only when the poller will take
// them: push on, shared repeaters on, and a Grid to report to.
func TestRelayListensOnlyForRepeaterPush(t *testing.T) {
	on := config.MeshRelayTelemetryConfig{RepeaterPush: true, Repeaters: true, GridURL: "https://grid.example", IngestToken: "t"}
	cfg, err := relayConfigFrom(config.MeshRelayConfig{Telemetry: on})
	require.NoError(t, err)
	assert.Equal(t, []string{"pushes"}, cfg.Listen)

	for name, change := range map[string]func(*config.MeshRelayTelemetryConfig){
		"push off":      func(c *config.MeshRelayTelemetryConfig) { c.RepeaterPush = false },
		"repeaters off": func(c *config.MeshRelayTelemetryConfig) { c.Repeaters = false },
		"no token":      func(c *config.MeshRelayTelemetryConfig) { c.IngestToken = "" },
	} {
		c := on
		change(&c)
		cfg, err := relayConfigFrom(config.MeshRelayConfig{Telemetry: c})
		require.NoError(t, err)
		assert.Empty(t, cfg.Listen, name)
	}
}

// Heard packets are asked for only with the setting and a Grid to send them
// to; they need no shared repeaters, and sit beside the pushes.
func TestRelayListensForHeardOnlyWhenAsked(t *testing.T) {
	on := config.MeshRelayTelemetryConfig{Heard: true, GridURL: "https://grid.example", IngestToken: "t"}
	cfg, err := relayConfigFrom(config.MeshRelayConfig{Telemetry: on})
	require.NoError(t, err)
	assert.Equal(t, []string{"heard"}, cfg.Listen)

	both := on
	both.RepeaterPush, both.Repeaters = true, true
	cfg, err = relayConfigFrom(config.MeshRelayConfig{Telemetry: both})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"pushes", "heard"}, cfg.Listen)

	for name, change := range map[string]func(*config.MeshRelayTelemetryConfig){
		"heard off": func(c *config.MeshRelayTelemetryConfig) { c.Heard = false },
		"no token":  func(c *config.MeshRelayTelemetryConfig) { c.IngestToken = "" },
		"no grid":   func(c *config.MeshRelayTelemetryConfig) { c.GridURL = "" },
	} {
		c := on
		change(&c)
		cfg, err := relayConfigFrom(config.MeshRelayConfig{Telemetry: c})
		require.NoError(t, err)
		assert.Empty(t, cfg.Listen, name)
	}
}

// The relay has one listener: pushes go to the poller and heard records to
// the forwarder, and either may be missing.
func TestListenerRoutesEachKind(t *testing.T) {
	assert.Error(t, listener{}.Heard(meshrelay.Heard{}), "no forwarder: the bridge keeps its records")
	assert.NotPanics(t, func() { listener{}.Push(meshrelay.Push{}) })

	// The forwarder's own answer is the listener's: here it is not running,
	// so the bridge keeps the message.
	f := relayheard.New(relayheard.Config{GridURL: "http://127.0.0.1:1", IngestToken: "t"}, noGateways{})
	assert.ErrorIs(t, listener{heard: f}.Heard(meshrelay.Heard{Gateway: "g", Pubkey: "aa11", Boot: "b", Seq: 1}),
		relayheard.ErrNotRunning)
	assert.Zero(t, f.Queued())
}

type noGateways struct{}

func (noGateways) Gateways() ([]*meshrelay.GatewayRecord, error) { return nil, nil }

// Radio checks transmit from hosts' radios: off unless asked for, and a
// setting that cannot be honoured stops the relay at startup.
func TestChecksConfig(t *testing.T) {
	base := config.MeshRelayTelemetryConfig{ExcludeGateways: []string{"private-box"}, Heard: true,
		GridURL: "https://data.sierragridteam.org", IngestToken: "x"}
	assert.False(t, base.Checks.Enabled, "off by default")
	require.NoError(t, checkTelemetry(testCtx(), base))

	on := base
	on.Checks = config.MeshRelayChecksConfig{Enabled: true}
	require.NoError(t, checkTelemetry(testCtx(), on))
	cc, err := checksConfigFrom(on)
	require.NoError(t, err)
	assert.Equal(t, []string{"private-box"}, cc.ExcludeGateways, "the poller's exclusions")
	assert.Equal(t, "America/Los_Angeles", cc.Location.String())
	assert.Equal(t, cc.QuietStart, cc.QuietEnd, "no quiet hours unless set")

	on.Checks.QuietStart, on.Checks.QuietEnd = "22:00", "07:30"
	cc, err = checksConfigFrom(on)
	require.NoError(t, err)
	assert.Equal(t, 22*60, cc.QuietStart)
	assert.Equal(t, 7*60+30, cc.QuietEnd)

	for name, bad := range map[string]config.MeshRelayChecksConfig{
		"not a hashtag channel": {Enabled: true, Channel: "sierra-test"},
		"too many a day":        {Enabled: true, PerDay: 100},
		"half the quiet hours":  {Enabled: true, QuietStart: "22:00"},
		"not a time":            {Enabled: true, QuietStart: "10pm", QuietEnd: "07:00"},
		"no such zone":          {Enabled: true, TimeZone: "Sierra/Nowhere"},
	} {
		c := base
		c.Checks = bad
		assert.Error(t, checkTelemetry(testCtx(), c), name)
		// Off, the same settings stop nothing.
		c.Checks.Enabled = false
		assert.NoError(t, checkTelemetry(testCtx(), c), name)
	}
}
