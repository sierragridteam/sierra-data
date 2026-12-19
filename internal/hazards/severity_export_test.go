package hazards

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestEvacStatusInactiveMatchesNormalize feeds the same status table to both
// EvacStatusInactive and normalizeEvacLevel: for every NON-BLANK status the
// two must agree ("" from normalizeEvacLevel <=> explicitly inactive). This is
// the sync guard for the duplicated keyword list — if a keyword is added to
// one and not the other, this table fails.
func TestEvacStatusInactiveMatchesNormalize(t *testing.T) {
	statuses := []string{
		// Explicitly inactive phrasings.
		"Evacuation Order Lifted",
		"LIFTED",
		"Back to Normal",
		"All Clear",
		"all-clear",
		"Repopulation in progress",
		"Repopulate",
		"No Evacuation",
		"no evac",
		// Active phrasings, recognized.
		"Evacuation Order",
		"Mandatory Evacuation",
		"Evacuation Warning",
		"Shelter in Place",
		"Advisory",
		"Voluntary Evacuation",
		// Active-by-default (unrecognized, conservative WARNING).
		"Prepare to leave",
		"GO NOW",
	}
	for _, status := range statuses {
		inactive := EvacStatusInactive(status)
		dropped := normalizeEvacLevel(status) == ""
		assert.Equal(t, dropped, inactive,
			"status %q: EvacStatusInactive=%v but normalizeEvacLevel drop=%v — keyword lists out of sync",
			status, inactive, dropped)
	}
}

// Blank is the deliberate divergence: normalizeEvacLevel conflates blank with
// inactive (returns ""), but EvacStatusInactive must report blank as NOT
// explicitly inactive so ingest keeps the zone active with a conservative
// default instead of fabricating an all-clear.
func TestEvacStatusInactiveBlankIsNotInactive(t *testing.T) {
	for _, blank := range []string{"", "   ", "\t\n"} {
		assert.Equal(t, "", normalizeEvacLevel(blank), "normalizeEvacLevel(%q)", blank)
		assert.False(t, EvacStatusInactive(blank),
			"EvacStatusInactive(%q): blank STATUS is missing data, never an explicit all-clear", blank)
	}
}

// SeverityFromNWSSeverity is the NWS-direct mapping: it must preserve
// "Extreme" as EXTREME (the api.AlertSeverity path collapses it to SEVERE).
func TestSeverityFromNWSSeverity(t *testing.T) {
	assert.Equal(t, SevExtreme, SeverityFromNWSSeverity("Extreme"))
	assert.Equal(t, SevSevere, SeverityFromNWSSeverity("Severe"))
	assert.Equal(t, SevModerate, SeverityFromNWSSeverity("Moderate"))
	assert.Equal(t, SevMinor, SeverityFromNWSSeverity("Minor"))
	assert.Equal(t, SevInfo, SeverityFromNWSSeverity("Unknown"))
	assert.Equal(t, SevInfo, SeverityFromNWSSeverity(""))
}

// TestSeverityFromPowerOutage pins the boundaries. The thresholds exist because
// the statewide MEDIAN PG&E outage affects ONE customer — half of every fetch is
// single-premise service calls — so the bottom of the scale has to absorb them
// or a real community-scale outage is buried under noise.
func TestSeverityFromPowerOutage(t *testing.T) {
	cases := []struct {
		customers int32
		planned   bool
		want      string
	}{
		{1, false, SevInfo},
		{9, false, SevInfo},
		{10, false, SevMinor},
		{99, false, SevMinor},
		{100, false, SevModerate},
		{999, false, SevModerate},
		{1000, false, SevSevere},
		{50000, false, SevSevere},
		// A pre-notified shutdown is one rank less urgent than the same
		// unplanned outage, floored at INFO — never demoted out of existence,
		// and a large planned de-energization still outranks a small unplanned one.
		{1000, true, SevModerate},
		{100, true, SevMinor},
		{10, true, SevInfo},
		{1, true, SevInfo},
	}
	for _, tc := range cases {
		got := SeverityFromPowerOutage(tc.customers, tc.planned)
		assert.Equal(t, tc.want, got, "customers=%d planned=%v", tc.customers, tc.planned)
	}
	// A demoted large outage must still outrank an undemoted small one.
	assert.Greater(t,
		severityRank(SeverityFromPowerOutage(1000, true)),
		severityRank(SeverityFromPowerOutage(50, false)))

	// An UNKNOWN count (PG&E reporting no EST_CUSTOMERS; JSON null unmarshals
	// to 0) must not land at the bottom of the scale. INFO is no longer merely
	// "low priority" — the place summary drops INFO-severity power events from
	// its rollup — so rating an unsized outage INFO would make a possibly
	// community-scale one vanish from the summary while its own headline says
	// the count is unknown. Unknown is not evidence of small.
	for _, planned := range []bool{false, true} {
		for _, n := range []int32{0, -1} {
			assert.Equal(t, SevMinor, SeverityFromPowerOutage(n, planned),
				"unknown count (n=%d, planned=%v) must floor at MINOR, not INFO", n, planned)
		}
	}
}

// TestSeverityFromPSPSStage: the PSPS layer is ACTIVE-ONLY — a shutoff that is
// over leaves the feed — so any row present is live, and an unrecognized stage
// must classify conservatively rather than dropping to INFO. Same life-safety
// bias as the evacuation WARNING default.
func TestSeverityFromPSPSStage(t *testing.T) {
	assert.Equal(t, SevSevere, SeverityFromPSPSStage("Warning"))
	assert.Equal(t, SevSevere, SeverityFromPSPSStage("  warning "))
	assert.Equal(t, SevModerate, SeverityFromPSPSStage("Watch"))
	assert.Equal(t, SevModerate, SeverityFromPSPSStage("WATCH"))

	assert.True(t, PSPSStageRecognized("Warning"))
	assert.True(t, PSPSStageRecognized("watch"))
	for _, unknown := range []string{"", "Imminent De-energization", "Stage 3"} {
		assert.False(t, PSPSStageRecognized(unknown), unknown)
		assert.Equal(t, SevSevere, SeverityFromPSPSStage(unknown),
			"an unrecognized stage on an active-only layer must not read as INFO: %q", unknown)
	}
}

func TestDemoteSeverity(t *testing.T) {
	assert.Equal(t, SevSevere, demoteSeverity(SevExtreme))
	assert.Equal(t, SevModerate, demoteSeverity(SevSevere))
	assert.Equal(t, SevMinor, demoteSeverity(SevModerate))
	assert.Equal(t, SevInfo, demoteSeverity(SevMinor))
	assert.Equal(t, SevInfo, demoteSeverity(SevInfo), "INFO is the floor")
}

// TestSeverityFromRoadImpact: road incidents used only two of the five levels
// because the api.AlertSeverity round-trip loses information twice —
// severityFromImpact merges "light" with "moderate", and the enum itself has no
// fourth level. Live, every incident was MODERATE or SEVERE; across the archive
// MODERATE 6,254 / SEVERE 436 / MINOR 11.
func TestSeverityFromRoadImpact(t *testing.T) {
	assert.Equal(t, SevSevere, SeverityFromRoadImpact("severe"))
	assert.Equal(t, SevModerate, SeverityFromRoadImpact("moderate"))
	assert.Equal(t, SevMinor, SeverityFromRoadImpact("light"))
	assert.Equal(t, SevInfo, SeverityFromRoadImpact("none"))
	assert.Equal(t, SevModerate, SeverityFromRoadImpact(" Moderate "), "case and space tolerant")

	// A shoulder closure must not rank with a multi-lane closure — the whole
	// point of the change.
	assert.NotEqual(t, SeverityFromRoadImpact("light"), SeverityFromRoadImpact("moderate"))

	// Unknown/absent returns "" so the caller falls back to the enum path. It
	// must NOT be INFO: an incident whose enhancement was deferred by the
	// per-refresh budget carries no impact yet, and rating it INFO would
	// under-report a real closure.
	for _, unknown := range []string{"", "unknown", "Severe!", "critical"} {
		assert.Equal(t, "", SeverityFromRoadImpact(unknown), unknown)
	}
}

// The rows are live 2026-10-01 CWWP2 closures; the comment is the severity the
// AI incidents pipeline gave the same closure, where it had one.
func TestSeverityFromLaneClosure(t *testing.T) {
	cases := []struct {
		name                       string
		work, facility, typ, lanes string
		total                      int
		want                       string
	}{
		{"C26EA full closure of SR-26 (AI: SEVERE)", "", "Conventional Hwy", "Full", "All", 2, SevSevere},
		{"full closure of a ramp is a detour", "", "Off Ramp", "Full", "All", 1, SevModerate},
		{"T88AA one-way traffic (AI: MODERATE)", "", "Conventional Hwy", "One-Way Traffic", "1", 2, SevModerate},
		{"C50KB alternating lists every lane but is not full (AI: MODERATE)", "", "Conventional Hwy", "Alternating Lanes", "Median, LShoulder, 1, 2, Auxiliary, RShoulder", 2, SevModerate},
		{"C88EA 1 of 3 lanes (AI: MODERATE)", "", "Conventional Hwy", "Lane", "1, RShoulder", 3, SevModerate},
		{"T88GA moving closure, 1 of 2 (AI: MODERATE)", "", "Conventional Hwy", "Moving", "1", 2, SevModerate},
		{"lane closure taking every travel lane closes the road", "", "Conventional Hwy", "Lane", "1, 2, RShoulder", 2, SevSevere},
		{"...unless it is a ramp", "", "On Ramp", "Lane", "1", 1, SevModerate},
		{"T88AA-2 shoulder only (AI: MINOR)", "", "Conventional Hwy", "Lane", "RShoulder", 2, SevMinor},
		{"C49GA turn lane + shoulder (AI: MINOR)", "", "Conventional Hwy", "Lane", "Rt Turn Ln, LShoulder", 2, SevMinor},
		{"lane count unknown, travel lane closed", "", "Conventional Hwy", "Lane", "1", 0, SevModerate},
		{"traffic break", "", "Freeway", "Traffic Break", "", 4, SevMinor},
		{"unknown type, nothing listed: conservative", "", "Conventional Hwy", "Something New", "", 2, SevModerate},
		{"case and padding are not drift", "", "conventional hwy", " full ", "", 2, SevSevere},
		{"T108GA Sonora Pass winter closure: the yearly state, not news", "Winter Closure", "Conventional Hwy", "Full", "All", 2, SevInfo},
		{"winter closure wording drift", "  winter  CLOSURE ", "Conventional Hwy", "Full", "All", 2, SevInfo},
		{"a winter closure that is not full is still the yearly state", "Winter Closure", "Conventional Hwy", "One-Way Traffic", "1", 2, SevInfo},
		{"other work on a full closure stays SEVERE", "Construction", "Conventional Hwy", "Full", "All", 2, SevSevere},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, SeverityFromLaneClosure(c.work, c.facility, c.typ, c.lanes, c.total), c.name)
	}
}
