package main

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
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
