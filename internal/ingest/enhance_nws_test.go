package ingest

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sierragridteam/sierra-data/internal/lib/llm"
)

// fakeModel answers every request with a canned text or error and records
// what it was asked.
type fakeModel struct {
	answer string
	err    error
	req    llm.JSONRequest
}

func (f *fakeModel) CompleteJSON(_ context.Context, req llm.JSONRequest) (string, error) {
	f.req = req
	return f.answer, f.err
}

func TestNWSSchemaFitsBedrock(t *testing.T) {
	require.NoError(t, llm.CheckBedrockSchema(NWSSummarySchema))
}

func TestNWSEnhance(t *testing.T) {
	f := &fakeModel{answer: `{"summary":"Gusty winds and low humidity near Arnold through Friday evening."}`}
	e := NewNWSEnhancer(f, "some-model", time.Minute)

	enh, err := e.Enhance(testCtx(),
		"Red Flag Warning until 8 PM PDT",
		"* WHAT...Gusty winds and low humidity.",
		[]string{"Calaveras County", "Arnold, CA"}, nil)
	require.NoError(t, err)
	assert.Empty(t, enh.Distinction, "a response without the field is no distinction")
	assert.Contains(t, enh.Request, `"siblings":[]`, "a lone alert says so, with an empty list")
	assert.Equal(t, "Gusty winds and low humidity near Arnold through Friday evening.", enh.Summary)
	// I/O captured for transparency: the user prompt sent and the raw response.
	assert.Contains(t, enh.Request, "Summarize this NWS alert:")
	assert.Contains(t, enh.Request, "Red Flag Warning until 8 PM PDT")
	assert.JSONEq(t, `{"summary":"Gusty winds and low humidity near Arnold through Friday evening."}`, enh.Response)

	// Request assembly: the policy as the system prompt, the alert as data in
	// the user prompt.
	assert.Equal(t, "some-model", f.req.Model)
	assert.Equal(t, NWSSystemPrompt, f.req.System)
	assert.Equal(t, NWSSummarySchemaName, f.req.SchemaName)
	assert.Contains(t, f.req.System, "translates, never asserts")
	assert.Contains(t, f.req.System, "Never paraphrase directives")
	assert.Contains(t, f.req.Prompt, "Calaveras County")
}

func TestNWSEnhanceErrors(t *testing.T) {
	for name, c := range map[string]struct {
		model *fakeModel
		want  string
	}{
		"provider failure": {&fakeModel{err: assert.AnError}, assert.AnError.Error()},
		"empty summary":    {&fakeModel{answer: `{"summary":"  "}`}, "empty summary"},
		"not the schema":   {&fakeModel{answer: "not json"}, "parsing response"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewNWSEnhancer(c.model, "m", 0).Enhance(testCtx(), "h", "d", nil, nil)
			assert.ErrorContains(t, err, c.want)
		})
	}
}

// With siblings: their headline and text go to the model beside the alert's
// own, the schema requires both outputs, and the distinction comes back
// trimmed. Whether it is USED is the scheduler's decision (acceptDistinction).
func TestNWSEnhanceSiblingsAndDistinction(t *testing.T) {
	f := &fakeModel{answer: `{"summary":"Heavy snow near Arnold.","distinction":" 1 to 3 ft above 5,000 ft "}`}
	e := NewNWSEnhancer(f, "some-model", time.Minute)

	enh, err := e.Enhance(testCtx(), "Winter Storm Warning", "1 to 3 feet above 5000 feet.", nil,
		[]NWSSibling{{Headline: "Winter Storm Warning", Description: "Up to a foot between 4000 and 5000 feet."}})
	require.NoError(t, err)
	assert.Equal(t, "Heavy snow near Arnold.", enh.Summary)
	assert.Equal(t, "1 to 3 ft above 5,000 ft", enh.Distinction)
	assert.Contains(t, enh.Request,
		`"siblings":[{"headline":"Winter Storm Warning","description":"Up to a foot between 4000 and 5000 feet."}]`)

	// The policy for the second output, and the schema that requires it.
	assert.Contains(t, f.req.System, "Never paraphrase directives", "the summary rules are intact")
	assert.Contains(t, f.req.System, "what differs in THIS alert from its siblings")
	assert.Contains(t, f.req.Prompt, "Up to a foot between 4000 and 5000 feet.")
	var schema struct {
		Properties map[string]any `json:"properties"`
		Required   []string       `json:"required"`
	}
	require.NoError(t, json.Unmarshal(NWSSummarySchema, &schema))
	assert.Equal(t, []string{"summary", "distinction"}, schema.Required)
	assert.Contains(t, schema.Properties, "distinction")
}
