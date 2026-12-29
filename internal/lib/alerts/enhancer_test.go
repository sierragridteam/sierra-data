package alerts

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/lib/llm"
)

// fakeModel answers every request with a canned text or error and records
// what it was asked.
type fakeModel struct {
	answer   string
	err      error
	req      llm.JSONRequest
	deadline time.Time
}

func (f *fakeModel) CompleteJSON(ctx context.Context, req llm.JSONRequest) (string, error) {
	f.req = req
	f.deadline, _ = ctx.Deadline()
	return f.answer, f.err
}

const incidentAnswer = `{"time_reported":"2025-09-11T09:58:00-07:00","details":"A vehicle went into a ditch. (Style: general traffic alert)","condensed_summary":"Vehicle in ditch.","location":{"description":"Highway 4 near Arnold","latitude":38.25,"longitude":-120.35},"last_update":null,"impact":"light","road_status":"open","restriction_details":null,"chain_status":"none","additional_info":{"incident_type":"collision","injuries":null,"vehicles_involved":"1","lanes_blocked":null,"emergency_services":"ambulance en route","work_type":null,"duration":null}}`

func TestEnhanceAlert(t *testing.T) {
	f := &fakeModel{answer: incidentAnswer}
	raw := RawAlert{ID: "test-001", Description: "Rte 4 EB - VEHICLE IN DITCH, EMS ENRT", Location: "Highway 4"}
	got, err := NewAlertEnhancer(f, "some-model", time.Minute).EnhanceAlert(context.Background(), raw)
	require.NoError(t, err)

	assert.Equal(t, "some-model", f.req.Model)
	assert.Equal(t, SystemPrompt, f.req.System)
	assert.Equal(t, AlertEnhancementSchemaName, f.req.SchemaName)
	assert.Contains(t, f.req.Prompt, "VEHICLE IN DITCH")
	assert.Contains(t, f.req.Prompt, `"place_names":[]`, "an ungrounded alert says so")
	assert.WithinDuration(t, time.Now().Add(time.Minute), f.deadline, 10*time.Second)

	assert.Equal(t, "test-001", got.ID)
	assert.Equal(t, "A vehicle went into a ditch.", got.StructuredDescription.Details, "the style note is stripped")
	assert.Equal(t, "Vehicle in ditch", got.CondensedSummary)
	assert.Equal(t, "light", got.StructuredDescription.Impact)
	assert.Equal(t, f.req.Prompt, got.Request)
	assert.Equal(t, incidentAnswer, got.Response)
}

func TestEnhanceAlertErrors(t *testing.T) {
	raw := RawAlert{ID: "x", Description: "d", Location: "l"}
	// The cause stays visible: a pass stops spending on a timeout.
	_, err := NewAlertEnhancer(&fakeModel{err: context.DeadlineExceeded}, "m", 0).EnhanceAlert(context.Background(), raw)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	_, err = NewAlertEnhancer(&fakeModel{answer: "not json"}, "m", 0).EnhanceAlert(context.Background(), raw)
	require.ErrorContains(t, err, "parsing response")
}

func TestAlertSchemaFitsBedrock(t *testing.T) {
	require.NoError(t, llm.CheckBedrockSchema(AlertEnhancementSchema))
}

func TestTruncateRunes_NoInvalidUTF8(t *testing.T) {
	// A byte-index cut at 147 would split the en-dash preceding byte 147; the
	// rune-aware truncation must never emit invalid UTF-8 (which would fail
	// protojson marshaling downstream).
	s := strings.Repeat("a", 146) + "–tail" // en-dash straddles byte 147
	out := truncateRunes(s, 147)
	if !utf8.ValidString(out) {
		t.Fatalf("truncateRunes produced invalid UTF-8: %q", out)
	}
	if len(s) <= 147 {
		t.Fatal("test setup: input should exceed 147 bytes")
	}
	// Short strings pass through unchanged.
	if got := truncateRunes("short", 147); got != "short" {
		t.Fatalf("short string altered: %q", got)
	}
}

func TestStripStyleNote(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "strips the observed leak",
			in:   "An animal was reported in the roadway. Traffic is flowing but use caution. (Style: general traffic alert - no lane closures or one-way control indicated.)",
			want: "An animal was reported in the roadway. Traffic is flowing but use caution.",
		},
		{
			name: "case-insensitive on the style token",
			in:   "Two lanes blocked, tow en route. (style: lane closure)",
			want: "Two lanes blocked, tow en route.",
		},
		{
			name: "leaves a clean description untouched",
			in:   "Overturned vehicle off the roadway, EMS and fire en route.",
			want: "Overturned vehicle off the roadway, EMS and fire en route.",
		},
		{
			name: "keeps a legitimate non-style trailing parenthetical",
			in:   "Debris in the right lane (a shredded tire), traffic slowing.",
			want: "Debris in the right lane (a shredded tire), traffic slowing.",
		},
		{
			name: "only strips the trailing note, not mid-sentence text",
			in:   "Report mentions style guide compliance and then continues normally.",
			want: "Report mentions style guide compliance and then continues normally.",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, stripStyleNote(tc.in))
		})
	}
}

func TestStripAttribution(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "strips courtesy-of attribution",
			in:   "An animal is in the roadway; CHP is on scene. Information courtesy of CHP.",
			want: "An animal is in the roadway; CHP is on scene.",
		},
		{
			name: "strips provided-by attribution",
			in:   "Two lanes blocked northbound. Provided by Caltrans.",
			want: "Two lanes blocked northbound.",
		},
		{
			name: "leaves prose without attribution untouched",
			in:   "Overturned vehicle off the roadway, EMS en route.",
			want: "Overturned vehicle off the roadway, EMS en route.",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, stripAttribution(tc.in))
		})
	}
}

func TestCleanDetails_StripsBoth(t *testing.T) {
	// The exact reported leak: style note AND CHP attribution, both removed.
	in := "An animal was reported in the roadway at Phoenix Lake Road and Longeway Road. CHP responded and was on scene. No lanes reported blocked; traffic is flowing but motorists should use caution while the animal is removed or contained. Information courtesy of CHP. (Style: general traffic alert - no lane closures or one-way control indicated.)"
	want := "An animal was reported in the roadway at Phoenix Lake Road and Longeway Road. CHP responded and was on scene. No lanes reported blocked; traffic is flowing but motorists should use caution while the animal is removed or contained."
	assert.Equal(t, want, cleanDetails(in))
}

// TestRawAlertCarriesGroundingToTheWire: the user prompt is json.Marshal of
// RawAlert, so PlaceNames reaches the model as `place_names` with no extra
// plumbing — that is the whole reason grounding was added as a field rather
// than a new EnhanceAlert parameter. If this marshalling ever changes, the
// system prompt's Place Names rule silently binds nothing.
func TestRawAlertCarriesGroundingToTheWire(t *testing.T) {
	body, err := json.Marshal(RawAlert{
		ID:         "chp:260812IN0965",
		Title:      "Traffic Collision",
		Location:   "SR 108 (38.3208, -119.6717)",
		PlaceNames: []string{"Avery", "Hwy 4"},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := string(body)
	if !strings.Contains(got, `"place_names":["Avery","Hwy 4"]`) {
		t.Errorf("grounding list missing from the prompt body: %s", got)
	}

	// An EMPTY list must be sent EXPLICITLY as [], not omitted. "We looked and
	// nothing is near" is a finding the prompt acts on; an absent key is
	// indistinguishable from a caller that forgot to ground the alert.
	body, err = json.Marshal(RawAlert{ID: "chp:x", PlaceNames: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"place_names":[]`) {
		t.Errorf("an empty grounding list must serialize explicitly: %s", body)
	}
}

// The prompt must actually carry the rules those fields rely on.
func TestSystemPromptCarriesGroundingAndImpactRules(t *testing.T) {
	for _, want := range []string{
		"Place Names",
		"place_names",
		"name NO locality at all",
		"NEVER convert latitude/longitude into a place name",
		"1039 MERCED", // the dispatch-centre trap that produced the bug
		"Impact Rating",
		"every through lane is open",
		"the LAST entry is the newest",
		"STAYS blocked until a later entry",
		"NOT Ebbetts Pass",
		"NEG 1125 = NOT blocking",
		"1022 = CANCELLED",
		"A sheriff is law enforcement",
		"across BOTH lanes",
		"blocks that lane, even if it is small",
		"is not in it → \"open\"",
		"Never expand it by guessing",
		"never \"open\"; restriction_details",
	} {
		if !strings.Contains(SystemPrompt, want) {
			t.Errorf("SystemPrompt is missing %q", want)
		}
	}
	// The example that taught the model the "near <place>" pattern must be gone.
	if strings.Contains(SystemPrompt, "treasure island") {
		t.Error("the 'near treasure island' example demonstrates the hallucination pattern and must not return")
	}
}

// TestHashRawAlertIgnoresPlaceNames pins the cache-key contract in both
// directions. The grounding list is a deterministic function of coordinates
// already inside Location, so it must not join the key — otherwise adding a
// town to config dumps every cached enhancement. The PROMPT version must,
// because without it a prompt fix is invisible for the 24h TTL and the service
// keeps serving text produced under the old rules.
func TestHashRawAlertIgnoresPlaceNames(t *testing.T) {
	h := NewContentHasher()
	base := RawAlert{ID: "chp:x", Title: "Collision", Description: "two vehicles", Location: "SR 108 (38.3208, -119.6717)"}
	grounded := base
	grounded.PlaceNames = []string{"Bear Valley", "Hwy 4"}

	if h.HashRawAlert(base) != h.HashRawAlert(grounded) {
		t.Error("grounding must not change the cache key — a config edit would dump the cache")
	}

	// Sanity: the key still discriminates on the things it should.
	moved := base
	moved.Location = "SR 4 (38.1391, -120.4561)"
	if h.HashRawAlert(base) == h.HashRawAlert(moved) {
		t.Error("a different location must produce a different key")
	}
}
