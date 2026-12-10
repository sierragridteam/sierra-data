package main

import (
	"testing"

	"github.com/dpup/prefab"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/config"
)

// The committed grid.meshcore.retired list parses: a malformed key stops the
// server at startup (config.LoadConfig), so it must be caught here first.
func TestCommittedRetiredNodesAreFullKeys(t *testing.T) {
	var mc config.MeshcoreConfig
	require.NoError(t, prefab.Config.Unmarshal("grid.meshcore", &mc))
	require.NotEmpty(t, mc.Brokers, "the repository's prefab.yaml was not read")
	keys, err := mc.RetiredKeys()
	require.NoError(t, err)
	require.Len(t, keys, len(mc.Retired), "an entry is listed twice")
	for _, r := range mc.Retired {
		require.NotEmpty(t, r.Name, "retired entry %s has no name", r.Key)
		require.NotEmpty(t, r.Since, "retired entry %s (%s) has no date", r.Key, r.Name)
	}
}

// Retiring a radio drops its new heard-packet records and nothing else: a
// retired node keeps its history. Only grid.meshcore.heardForget hands a
// radio to the tick that deletes. The committed list parses, and is empty.
func TestHeardForgetIsNotRetired(t *testing.T) {
	const retired = "ca57b9577ee6ee8444ffaa632c1bcaab62cd1cb3f8c0d0090b55c9ded65bbb25"
	const forgotten = "bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22bb22"
	cfg := &config.Config{}
	cfg.Grid.Ingest.Reporters = []config.Reporter{{ID: "relay"}} // the tick runs
	cfg.Grid.Meshcore.Retired = []config.MeshcoreRetiredNode{{Key: retired, Name: "x"}}
	cfg.Grid.Meshcore.HeardForget = []string{" " + forgotten[:32] + "BB22BB22BB22BB22BB22BB22BB22BB22 "}
	require.Equal(t, []string{forgotten}, meshMaintenanceConfig(cfg).HeardForget, "the tick deletes only what heardForget lists")
	require.Equal(t, map[string]bool{retired: true, forgotten: true}, heardDroppedRadios(cfg.Grid.Meshcore),
		"the ingest takes new records from neither")

	cfg.Grid.Meshcore.HeardForget = nil
	require.Empty(t, meshMaintenanceConfig(cfg).HeardForget, "a retired radio is not purged")

	var mc config.MeshcoreConfig
	require.NoError(t, prefab.Config.Unmarshal("grid.meshcore", &mc))
	keys, err := mc.HeardForgetKeys()
	require.NoError(t, err)
	require.Empty(t, keys, "nobody has asked; an entry here deletes a radio's record")
}
