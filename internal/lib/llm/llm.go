// Package llm is the one seam between our prompts and whichever provider
// answers them: a prompt in, one JSON document matching a schema out. Its
// users are the burn line reader (cmd/burn-line) and the server's two
// enhancers (internal/lib/alerts, internal/ingest).
//
// It is deliberately this small. Prompts, schemas and what to do with a wrong
// answer stay with the caller; a provider here only carries the request and
// returns the model's text.
package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/document"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/aws/smithy-go"
	openai "github.com/sashabaranov/go-openai"
)

// JSONRequest asks a model for one JSON document.
type JSONRequest struct {
	// Model is the provider's model id ("gpt-4o", "deepseek.v3.2").
	Model string
	// System is the system prompt. Empty means none is sent.
	System string
	// Prompt is the whole user message.
	Prompt string
	// SchemaName names the schema to the provider (letters, digits, _ and -).
	SchemaName string
	// Schema is the JSON Schema the answer must match. Every object in it needs
	// "additionalProperties": false; both providers enforce the schema strictly.
	// Bedrock answers 400 to the keywords it does not support, among them
	// minLength, maxLength, minimum and maximum (CheckBedrockSchema): say a
	// limit in the property's description instead.
	Schema json.RawMessage
	// Temperature is passed through as given, except to Claude on Bedrock, whose
	// current models refuse any but their default.
	Temperature float32
	// MaxTokens bounds the answer. Zero means DefaultMaxTokens. Too low and
	// the JSON is cut off, which CompleteJSON reports as an error.
	MaxTokens int
}

// DefaultMaxTokens is generous for our prompts: a cut-off answer is not JSON.
const DefaultMaxTokens = 4000

// JSONCompleter returns the model's answer to req as JSON text. The text is
// guaranteed by the provider to match the schema, not checked here.
type JSONCompleter interface {
	CompleteJSON(ctx context.Context, req JSONRequest) (string, error)
}

// OpenAI answers through the Chat Completions API with a strict json_schema
// response format.
type OpenAI struct {
	Client *openai.Client
}

// CompleteJSON implements JSONCompleter.
func (o OpenAI) CompleteJSON(ctx context.Context, req JSONRequest) (string, error) {
	var messages []openai.ChatCompletionMessage
	if req.System != "" {
		messages = append(messages, openai.ChatCompletionMessage{Role: openai.ChatMessageRoleSystem, Content: req.System})
	}
	messages = append(messages, openai.ChatCompletionMessage{Role: openai.ChatMessageRoleUser, Content: req.Prompt})
	resp, err := o.Client.CreateChatCompletion(ctx, openai.ChatCompletionRequest{
		Model:               req.Model,
		Temperature:         req.Temperature,
		MaxCompletionTokens: req.MaxTokens,
		Messages:            messages,
		ResponseFormat: &openai.ChatCompletionResponseFormat{
			Type: openai.ChatCompletionResponseFormatTypeJSONSchema,
			JSONSchema: &openai.ChatCompletionResponseFormatJSONSchema{
				Name:   req.SchemaName,
				Strict: true,
				Schema: req.Schema,
			},
		},
	})
	if err != nil {
		return "", err
	}
	if len(resp.Choices) == 0 {
		return "", errors.New("llm: the model returned no choices")
	}
	return resp.Choices[0].Message.Content, nil
}

// ConverseAPI is the one Bedrock call this package makes
// (*bedrockruntime.Client satisfies it).
type ConverseAPI interface {
	Converse(ctx context.Context, in *bedrockruntime.ConverseInput, optFns ...func(*bedrockruntime.Options)) (*bedrockruntime.ConverseOutput, error)
}

// Bedrock answers through the Converse API with a json_schema text format.
// Credentials and Region come from the client: in the hosting account that is
// the task role, so there is no key.
type Bedrock struct {
	Client ConverseAPI
}

// NewBedrock builds a Bedrock client on the process's own AWS credentials.
// region may be empty when the environment names one (AWS_REGION, a profile).
// It makes no call: missing credentials or permissions show on the first
// CompleteJSON, not here.
func NewBedrock(ctx context.Context, region string) (Bedrock, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return Bedrock{}, fmt.Errorf("loading AWS configuration: %w", err)
	}
	if cfg.Region == "" {
		return Bedrock{}, errors.New("no AWS Region (set AWS_REGION)")
	}
	return Bedrock{Client: bedrockruntime.NewFromConfig(cfg)}, nil
}

// CompleteJSON implements JSONCompleter.
func (b Bedrock) CompleteJSON(ctx context.Context, req JSONRequest) (string, error) {
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = DefaultMaxTokens
	}
	var system []types.SystemContentBlock
	if req.System != "" {
		system = []types.SystemContentBlock{&types.SystemContentBlockMemberText{Value: req.System}}
	}
	in := &bedrockruntime.ConverseInput{
		ModelId: aws.String(req.Model),
		System:  system,
		Messages: []types.Message{{
			Role:    types.ConversationRoleUser,
			Content: []types.ContentBlock{&types.ContentBlockMemberText{Value: req.Prompt}},
		}},
		InferenceConfig: &types.InferenceConfiguration{
			MaxTokens:   aws.Int32(int32(maxTokens)),
			Temperature: aws.Float32(req.Temperature),
		},
		OutputConfig: &types.OutputConfig{
			TextFormat: &types.OutputFormat{
				Type: types.OutputFormatTypeJsonSchema,
				Structure: &types.OutputFormatStructureMemberJsonSchema{
					Value: types.JsonSchemaDefinition{
						Name:   aws.String(req.SchemaName),
						Schema: aws.String(string(req.Schema)),
					},
				},
			},
		},
	}
	if isClaude(req.Model) {
		// Claude 5.5 answers 400 to a temperature and thinks by default. Our
		// calls are short extractions, so it is asked for the least effort.
		in.InferenceConfig.Temperature = nil
		in.AdditionalModelRequestFields = document.NewLazyDocument(map[string]any{
			"output_config": map[string]any{"effort": "low"},
		})
	}
	out, err := b.Client.Converse(ctx, in)
	if err != nil {
		return "", err
	}
	if out.StopReason == types.StopReasonMaxTokens {
		return "", fmt.Errorf("llm: the answer was cut off at %d tokens", maxTokens)
	}
	msg, ok := out.Output.(*types.ConverseOutputMemberMessage)
	if !ok {
		return "", errors.New("llm: the model returned no message")
	}
	// A model that reasons first returns its reasoning as earlier blocks; the
	// answer is the last text block.
	text := ""
	for _, c := range msg.Value.Content {
		if t, ok := c.(*types.ContentBlockMemberText); ok {
			text = t.Value
		}
	}
	if text == "" {
		return "", errors.New("llm: the model returned no text")
	}
	return text, nil
}

// Unavailable reports whether err means the model could not be asked at all (a
// timeout, no permission, throttling, no network), so that the next call would
// most likely fail too. An answer that was cut off or malformed, or a request
// the model refused for its content, says nothing about the next one.
func Unavailable(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "ValidationException", "ModelErrorException":
			return false
		}
		return true
	}
	var op *smithy.OperationError
	return errors.As(err, &op)
}

// isClaude reports whether a Bedrock model id or inference profile
// ("global.anthropic.claude-haiku-5-5") is one of Anthropic's.
func isClaude(model string) bool {
	return strings.HasPrefix(model, "anthropic.") || strings.Contains(model, ".anthropic.")
}

// bedrockUnsupported are the JSON Schema keywords Bedrock's structured output
// refuses with a 400 (AWS's user guide, "Structured output", 2026-12).
var bedrockUnsupported = []string{"minLength", "maxLength", "minimum", "maximum", "multipleOf"}

// bedrockMaxUnions is how many properties may have a type array (or anyOf).
const bedrockMaxUnions = 16

// CheckBedrockSchema reports why Bedrock would refuse schema, for the limits
// ours could run into. It is for tests: a schema that fails is a 400 on every
// call, and nothing else here would say so before production does.
func CheckBedrockSchema(schema json.RawMessage) error {
	var root any
	if err := json.Unmarshal(schema, &root); err != nil {
		return err
	}
	unions := 0
	var walk func(path string, v any) error
	walk = func(path string, v any) error {
		node, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		for _, k := range bedrockUnsupported {
			if _, ok := node[k]; ok {
				return fmt.Errorf("%s: %q is not supported", path, k)
			}
		}
		_, anyOf := node["anyOf"]
		if _, typeArray := node["type"].([]any); typeArray || anyOf {
			unions++
		}
		if props, ok := node["properties"].(map[string]any); ok || node["type"] == "object" {
			if node["additionalProperties"] != false {
				return fmt.Errorf("%s: additionalProperties must be false", path)
			}
			required, _ := node["required"].([]any)
			for name, prop := range props {
				if !slices.Contains(required, any(name)) {
					return fmt.Errorf("%s.%s: not required (make it nullable instead)", path, name)
				}
				if err := walk(path+"."+name, prop); err != nil {
					return err
				}
			}
		}
		return walk(path+"[]", node["items"])
	}
	if err := walk("$", root); err != nil {
		return err
	}
	if unions > bedrockMaxUnions {
		return fmt.Errorf("%d nullable properties; the limit is %d", unions, bedrockMaxUnions)
	}
	return nil
}
