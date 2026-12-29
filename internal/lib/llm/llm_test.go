package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/aws/smithy-go"
	openai "github.com/sashabaranov/go-openai"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testReq = JSONRequest{
	Model:       "some-model",
	Prompt:      "Is it a burn day?",
	SchemaName:  "answer",
	Schema:      json.RawMessage(`{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}`),
	Temperature: 0.1,
}

type fakeConverse struct {
	in  *bedrockruntime.ConverseInput
	out *bedrockruntime.ConverseOutput
	err error
}

func (f *fakeConverse) Converse(_ context.Context, in *bedrockruntime.ConverseInput, _ ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error) {
	f.in = in
	return f.out, f.err
}

func message(stop types.StopReason, blocks ...types.ContentBlock) *bedrockruntime.ConverseOutput {
	return &bedrockruntime.ConverseOutput{
		StopReason: stop,
		Output:     &types.ConverseOutputMemberMessage{Value: types.Message{Role: types.ConversationRoleAssistant, Content: blocks}},
	}
}

func TestBedrockSendsTheSchemaAndReturnsTheLastTextBlock(t *testing.T) {
	f := &fakeConverse{out: message(types.StopReasonEndTurn,
		&types.ContentBlockMemberText{Value: "thinking aloud"},
		&types.ContentBlockMemberText{Value: `{"ok":true}`},
	)}
	got, err := Bedrock{Client: f}.CompleteJSON(context.Background(), testReq)
	require.NoError(t, err)
	assert.Equal(t, `{"ok":true}`, got)

	assert.Equal(t, "some-model", aws.ToString(f.in.ModelId))
	assert.Equal(t, int32(DefaultMaxTokens), aws.ToInt32(f.in.InferenceConfig.MaxTokens))
	require.NotNil(t, f.in.OutputConfig)
	assert.Equal(t, types.OutputFormatTypeJsonSchema, f.in.OutputConfig.TextFormat.Type)
	schema, ok := f.in.OutputConfig.TextFormat.Structure.(*types.OutputFormatStructureMemberJsonSchema)
	require.True(t, ok)
	assert.Equal(t, "answer", aws.ToString(schema.Value.Name))
	assert.JSONEq(t, string(testReq.Schema), aws.ToString(schema.Value.Schema))
	text, ok := f.in.Messages[0].Content[0].(*types.ContentBlockMemberText)
	require.True(t, ok)
	assert.Equal(t, testReq.Prompt, text.Value)
	assert.Empty(t, f.in.System, "no system prompt was given")
}

func TestBedrockSendsTheSystemPrompt(t *testing.T) {
	f := &fakeConverse{out: message(types.StopReasonEndTurn, &types.ContentBlockMemberText{Value: `{}`})}
	req := testReq
	req.System = "Be brief."
	_, err := Bedrock{Client: f}.CompleteJSON(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, []types.SystemContentBlock{&types.SystemContentBlockMemberText{Value: "Be brief."}}, f.in.System)
}

// Current Claude models answer 400 to a temperature, and think at length unless
// told not to.
func TestBedrockAsksClaudeForLowEffortAndNoTemperature(t *testing.T) {
	f := &fakeConverse{out: message(types.StopReasonEndTurn, &types.ContentBlockMemberText{Value: `{}`})}
	for model, claude := range map[string]bool{
		"global.anthropic.claude-haiku-5-5": true,
		"anthropic.claude-haiku-5-5":        true,
		"deepseek.v3.2":                     false,
	} {
		req := testReq
		req.Model = model
		_, err := Bedrock{Client: f}.CompleteJSON(context.Background(), req)
		require.NoError(t, err)
		if !claude {
			assert.InDelta(t, 0.1, aws.ToFloat32(f.in.InferenceConfig.Temperature), 1e-6, model)
			assert.Nil(t, f.in.AdditionalModelRequestFields, model)
			continue
		}
		assert.Nil(t, f.in.InferenceConfig.Temperature, model)
		sent, err := f.in.AdditionalModelRequestFields.MarshalSmithyDocument()
		require.NoError(t, err)
		assert.JSONEq(t, `{"output_config":{"effort":"low"}}`, string(sent), model)
	}
}

// The callers stop a pass on a timeout, so a model that hangs has to come back
// through the real SDK client as context.DeadlineExceeded.
func TestBedrockTimeoutIsADeadlineExceeded(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	client := bedrockruntime.New(bedrockruntime.Options{
		Region:       "us-west-2",
		BaseEndpoint: aws.String(srv.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("id", "secret", ""),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := Bedrock{Client: client}.CompleteJSON(ctx, testReq)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestNewBedrockTakesItsRegionFromTheCaller(t *testing.T) {
	b, err := NewBedrock(context.Background(), "us-west-2")
	require.NoError(t, err)
	assert.Equal(t, "us-west-2", b.Client.(*bedrockruntime.Client).Options().Region)
}

func TestCheckBedrockSchema(t *testing.T) {
	ok := `{"type":"object","properties":{"a":{"type":["string","null"]}},"required":["a"],"additionalProperties":false}`
	require.NoError(t, CheckBedrockSchema(json.RawMessage(ok)))
	for name, c := range map[string]struct{ schema, want string }{
		"length":   {`{"type":"object","properties":{"a":{"type":"string","maxLength":80}},"required":["a"],"additionalProperties":false}`, `$.a: "maxLength"`},
		"open":     {`{"type":"object","properties":{},"required":[]}`, "additionalProperties"},
		"optional": {`{"type":"object","properties":{"a":{"type":"string"}},"required":[],"additionalProperties":false}`, "$.a: not required"},
		"in items": {`{"type":"array","items":{"type":"number","minimum":0}}`, `$[]: "minimum"`},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, CheckBedrockSchema(json.RawMessage(c.schema)), c.want)
		})
	}
}

// A cut-off answer is half a JSON document. It must be an error, not
// something the caller tries to parse.
func TestBedrockRefusesACutOffAnswer(t *testing.T) {
	f := &fakeConverse{out: message(types.StopReasonMaxTokens, &types.ContentBlockMemberText{Value: `{"ok":tr`})}
	_, err := Bedrock{Client: f}.CompleteJSON(context.Background(), testReq)
	require.ErrorContains(t, err, "cut off")
}

func TestBedrockRefusesAnAnswerWithNoText(t *testing.T) {
	f := &fakeConverse{out: message(types.StopReasonEndTurn)}
	_, err := Bedrock{Client: f}.CompleteJSON(context.Background(), testReq)
	require.ErrorContains(t, err, "no text")
}

func TestOpenAISendsAStrictSchema(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{
			"message": map[string]any{"role": "assistant", "content": `{"ok":true}`},
		}}})
	}))
	defer srv.Close()
	cfg := openai.DefaultConfig("k")
	cfg.BaseURL = srv.URL

	got, err := OpenAI{Client: openai.NewClientWithConfig(cfg)}.CompleteJSON(context.Background(), testReq)
	require.NoError(t, err)
	assert.Equal(t, `{"ok":true}`, got)
	format := body["response_format"].(map[string]any)
	assert.Equal(t, "json_schema", format["type"])
	js := format["json_schema"].(map[string]any)
	assert.Equal(t, "answer", js["name"])
	assert.Equal(t, true, js["strict"])
	assert.Len(t, body["messages"], 1, "no system prompt was given")
}

func TestUnavailable(t *testing.T) {
	api := func(code string) error {
		return fmt.Errorf("enhancer: %w", &smithy.OperationError{Err: &smithy.GenericAPIError{Code: code}})
	}
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"timeout":     {fmt.Errorf("x: %w", context.DeadlineExceeded), true},
		"denied":      {api("AccessDeniedException"), true},
		"throttled":   {api("ThrottlingException"), true},
		"no network":  {&smithy.OperationError{Err: errors.New("dial")}, true},
		"bad request": {api("ValidationException"), false},
		"bad answer":  {errors.New("cut off"), false},
	} {
		if got := Unavailable(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}
