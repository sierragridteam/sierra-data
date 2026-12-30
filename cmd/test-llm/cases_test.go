package main

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/ingest"
	"github.com/sierragridteam/sierra-data/internal/lib/alerts"
	"github.com/sierragridteam/sierra-data/internal/lib/llm"
)

func TestCasesAreWellFormed(t *testing.T) {
	set, err := loadCases()
	require.NoError(t, err)
	allowed := func(name string, got []string, values ...string) {
		assert.NotEmpty(t, got, name)
		for _, v := range got {
			assert.Contains(t, values, v, name)
		}
	}
	seen := map[string]bool{}
	closed, chains, siblings := 0, 0, 0
	for _, c := range set.Incidents {
		assert.False(t, seen[c.Name], "two cases named %q", c.Name)
		seen[c.Name] = true
		assert.NotEmpty(t, c.Raw.Description, c.Name)
		allowed(c.Name, c.RoadStatus, "open", "restricted", "closed")
		allowed(c.Name, c.Impact, "none", "light", "moderate", "severe")
		allowed(c.Name, c.ChainStatus, "none", "r1", "r2", "active_unspecified")
		for _, p := range slices.Concat(c.Forbid, c.Require) {
			_, err := regexp.Compile(p)
			assert.NoError(t, err, c.Name)
		}
		if slices.Equal(c.RoadStatus, []string{"closed"}) {
			closed++
		}
		if !slices.Contains(c.ChainStatus, "none") {
			chains++
		}
	}
	for _, c := range set.Weather {
		assert.NotEmpty(t, c.Description, c.Name)
		if len(c.Siblings) > 0 {
			siblings++
		}
	}
	// What a replay of recent days lacks, and the reason the cases exist.
	assert.GreaterOrEqual(t, closed, 5)
	assert.GreaterOrEqual(t, chains, 3)
	assert.GreaterOrEqual(t, siblings, 2)
}

func TestCheckIncident(t *testing.T) {
	c := incidentCase{
		RoadStatus: []string{"closed"}, Impact: []string{"severe"}, ChainStatus: []string{"none"},
		Forbid: []string{`(?i)\bEMS\b`},
	}
	good := alerts.StructuredDescription{RoadStatus: "closed", Impact: "severe", ChainStatus: "none", CondensedSummary: "Tree across both lanes"}
	assert.Empty(t, checkIncident(c, good))

	bad := good
	bad.RoadStatus = "restricted"
	bad.Details = "EMS is on scene."
	got := checkIncident(c, bad)
	require.Len(t, got, 2)
	assert.True(t, got[0].serious, "a wrong road status is serious")
	assert.False(t, got[1].serious)

	c.Require = []string{`(?i)\btree\b`}
	assert.Empty(t, checkIncident(c, good))
	c.Require = []string{`(?i)\bperson\b`}
	assert.Len(t, checkIncident(c, good), 1)
}

func TestCheckWeather(t *testing.T) {
	c := weatherCase{
		Product: "Winter Storm Warning", Headline: "Winter Storm Warning", PlaceNames: []string{"Ebbetts Pass Corridor"},
		Description: "Total snow accumulations of 1 to 3 feet above 5,000\nfeet. Travel could\nbe very difficult.",
	}
	sum := func(s string) ingest.NWSEnhancement { return ingest.NWSEnhancement{Summary: s} }
	assert.Empty(t, checkWeather(c, sum("Heavy snow of 1 to 3 feet above 5000 feet in the Ebbetts Pass Corridor. Travel could be very difficult.")))

	for name, s := range map[string]string{
		"certain":      "Snow in the Ebbetts Pass Corridor, making travel very difficult.",
		"no place":     "Heavy snow of 1 to 3 feet above 5000 feet.",
		"new number":   "Snow of 1 to 4 feet in the Ebbetts Pass Corridor.",
		"day-relative": "Heavy snow in the Ebbetts Pass Corridor tonight.",
		"empty":        "",
	} {
		assert.NotEmpty(t, checkWeather(c, sum(s)), name)
	}

	certain := c
	certain.Description = "Travel will be extremely difficult\nto impossible."
	assert.Empty(t, checkWeather(certain, sum("In the Ebbetts Pass Corridor, travel will be extremely difficult to impossible.")))
	assert.Len(t, checkWeather(certain, sum("In the Ebbetts Pass Corridor, travel could be extremely difficult to impossible.")), 1, "softened")
	// Another effect may keep its own "could" in the same sentence.
	assert.Empty(t, checkWeather(certain, sum("In the Ebbetts Pass Corridor travel will be extremely difficult, and winds could cause damage.")))
	certain.Description = "* WHAT...Heavy snow expected.\n\n* IMPACTS...Winds could cause damage."
	assert.Empty(t, checkWeather(certain, sum("Heavy snow is expected in the Ebbetts Pass Corridor.")))
	assert.Len(t, checkWeather(certain, sum("Heavy snow could bring trouble to the Ebbetts Pass Corridor.")), 1, "an expected hazard softened")

	alone := sum("Heavy snow in the Ebbetts Pass Corridor.")
	alone.Distinction = "1 to 3 ft above 5000 ft"
	assert.Empty(t, checkWeather(c, alone), "the server ignores a distinction with no sibling")
	c.Siblings = []ingest.NWSSibling{{Headline: "Winter Storm Warning", Description: "Up to a foot."}}
	assert.Empty(t, checkWeather(c, alone))
	alone.Distinction = "Up to 9 ft"
	assert.Len(t, checkWeather(c, alone), 1, "a number the alert does not have")
}

// scripted calls every road open and refuses weather alerts.
type scripted struct{}

func (scripted) CompleteJSON(_ context.Context, req llm.JSONRequest) (string, error) {
	if req.SchemaName == ingest.NWSSummarySchemaName {
		return "", errors.New("throttled")
	}
	return `{"road_status":"open","impact":"none","chain_status":"none","condensed_summary":"Nothing blocked","details":"Nothing blocked."}`, nil
}

func TestPick(t *testing.T) {
	items := []incidentCase{{Name: "tree"}, {Name: "slide"}}
	name := func(c *incidentCase) *string { return &c.Name }
	assert.Equal(t, items, pick(bedrockProbe{}, items, name))
	got := pick(bedrockProbe{only: regexp.MustCompile("sli"), caseRuns: 2}, items, name)
	assert.Equal(t, []incidentCase{{Name: "slide"}, {Name: "slide (run 2)"}}, got)
	assert.Equal(t, "slide", items[1].Name)
}

func TestRunCasesReportsWrongAndFailed(t *testing.T) {
	r := &report{}
	bedrockProbe{ai: scripted{}}.runCases(r, "m")
	out := r.String()
	assert.Contains(t, out, "tree across both lanes: **WRONG** road_status is `open`, expected closed")
	assert.Contains(t, out, "**Labelled weather alerts: 0 of 14 clean, 0 with a wrong road or chain status, 14 failed**")
}
