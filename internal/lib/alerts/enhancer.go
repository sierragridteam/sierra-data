package alerts

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sierragridteam/sierra-data/internal/lib/llm"
)

// alertEnhancer implements AlertEnhancer over a structured-output model.
type alertEnhancer struct {
	ai      llm.JSONCompleter
	model   string
	timeout time.Duration
}

// NewAlertEnhancer builds the incident enhancer on ai. model is the provider's
// model id. timeout bounds each call; 0 leaves it to the caller's context.
func NewAlertEnhancer(ai llm.JSONCompleter, model string, timeout time.Duration) AlertEnhancer {
	return &alertEnhancer{ai: ai, model: model, timeout: timeout}
}

// EnhanceAlert turns a raw alert into structured, traveler-facing text.
func (a *alertEnhancer) EnhanceAlert(ctx context.Context, raw RawAlert) (EnhancedAlert, error) {
	if a.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, a.timeout)
		defer cancel()
	}

	// Normalize nil to an empty slice BEFORE marshalling, so the model always
	// receives the key: an absent place_names is indistinguishable from a caller
	// that forgot to ground the alert, whereas an explicit [] says "we looked
	// and nothing is near" — which is what the prompt's Place Names rule keys
	// off. raw is a value copy, so the caller's struct is untouched.
	if raw.PlaceNames == nil {
		raw.PlaceNames = []string{}
	}
	// Create user prompt with raw alert data as JSON
	sent := raw
	sent.Description = readableCHPLog(raw.Description)
	rawAlertJSON, _ := json.Marshal(sent)
	userPrompt := fmt.Sprintf(`Parse this traffic incident report and return structured JSON:

Raw Alert: %s

Extract structured information following the schema.
Focus on making the details field human-readable by removing technical abbreviations and jargon.
If a style_url is provided, use the StyleUrl definitions ONLY to set road_status and to phrase the description naturally (e.g. mention one-way control or lane restrictions when they actually apply). Never name the KML style or append a meta/classification note such as "(Style: ...)" to details or any other field — describe the situation, not its category.
For the condensed summary, follow the examples provided - do NOT include location, keep it under 120 characters.`,
		string(rawAlertJSON))

	// Low temperature: this is jargon expansion and classification, and the
	// text should vary little between runs of the same report.
	jsonResponse, err := a.ai.CompleteJSON(ctx, llm.JSONRequest{
		Model:       a.model,
		System:      SystemPrompt,
		Prompt:      userPrompt,
		SchemaName:  AlertEnhancementSchemaName,
		Schema:      AlertEnhancementSchema,
		Temperature: 0.1,
		MaxTokens:   3000,
	})
	if err != nil {
		return EnhancedAlert{}, fmt.Errorf("alert enhancer: %w", err)
	}

	var structured StructuredDescription
	if err := json.Unmarshal([]byte(jsonResponse), &structured); err != nil {
		return EnhancedAlert{}, fmt.Errorf("alert enhancer: parsing response: %w", err)
	}

	// Defense-in-depth: despite the prompt, the model occasionally decorates
	// details with an internal style classification ("... (Style: general
	// traffic alert - no lane closures indicated.)") or a redundant source
	// attribution ("... Information courtesy of CHP.") — the latter duplicates
	// the source tag shown separately. Strip both before details reaches
	// traveler-facing text.
	structured.Details = cleanDetails(structured.Details)

	// Validate required fields
	if structured.Details == "" {
		structured.Details = raw.Description // Fallback to original
	}
	if structured.Location.Description == "" {
		structured.Location.Description = raw.Location // Fallback to original location string
	}
	// Ensure coordinates are populated from raw alert location if missing
	if structured.Location.Latitude == 0 && structured.Location.Longitude == 0 {
		// This shouldn't happen if AI follows instructions, but safety fallback
		structured.Location.Description = raw.Location
	}

	// Validate enum fields
	if !isValidImpact(structured.Impact) {
		structured.Impact = "unknown"
	}
	structured.ChainStatus = chainStatusFor(sent.Description, structured.ChainStatus)
	if status := roadStatusFor(sent.Description, structured.RoadStatus, structured.ChainStatus); status != structured.RoadStatus {
		structured.RoadStatus, structured.RestrictionDetails = status, ""
		if status == "restricted" {
			structured.RestrictionDetails = "Chain control in effect"
		}
	}
	if v := structured.AdditionalInfo["lanes_blocked"]; structured.RoadStatus == "open" && v != nil && !stillBlocked.MatchString(*v) {
		structured.AdditionalInfo["lanes_blocked"] = nil
	}
	structured.Impact = impactFor(structured.RoadStatus, structured.Impact)
	// Use AI-generated condensed summary (trust the AI to follow instructions)
	// Only fallback to a simple format if completely missing
	if structured.CondensedSummary == "" {
		structured.CondensedSummary = truncateRunes(structured.Details, 147) // Simple fallback
	}
	structured.CondensedSummary = CleanCondensed(structured.CondensedSummary)

	// Create enhanced alert. Request/Response record the exact model I/O (the
	// incident-specific user prompt and the raw structured response) so clients
	// can show what was sent and what came back.
	enhanced := EnhancedAlert{
		ID:                    raw.ID,
		OriginalDescription:   raw.Description,
		StructuredDescription: structured,
		CondensedSummary:      structured.CondensedSummary,
		ProcessedAt:           time.Now(),
		Request:               userPrompt,
		Response:              jsonResponse,
	}

	return enhanced, nil
}

// Helper functions

// styleNoteRe matches a trailing "(Style: ...)" meta annotation the model
// sometimes appends to details (the KML style is an internal classification
// input, not traveler-facing text). Anchored to the end and gated on a leading
// "style" so genuine parentheticals elsewhere in the prose are left intact.
var styleNoteRe = regexp.MustCompile(`(?i)\s*\(style\b[^)]*\)\s*$`)

// attributionRe matches a redundant source-attribution sentence the model
// sometimes adds ("Information courtesy of CHP.", "Provided by Caltrans.") — the
// source is already shown as a tag, so this is duplication. Gated on the
// attribution lead-in and a sentence-ending period to avoid touching prose.
var attributionRe = regexp.MustCompile(`(?i)\s*(?:information\s+)?(?:courtesy of|provided by)\b[^.]*\.`)

// stripStyleNote removes a single trailing "(Style: ...)" note.
func stripStyleNote(s string) string {
	return strings.TrimSpace(styleNoteRe.ReplaceAllString(s, ""))
}

// stripAttribution removes redundant "courtesy of / provided by <source>"
// attribution sentences.
func stripAttribution(s string) string {
	return strings.TrimSpace(attributionRe.ReplaceAllString(s, ""))
}

// cleanDetails removes the model's occasional style-note and source-attribution
// decorations from the traveler-facing details text.
func cleanDetails(s string) string {
	return strings.TrimSpace(stripAttribution(stripStyleNote(s)))
}

// truncateRunes returns s unchanged if it is within maxBytes, otherwise the
// longest rune-aligned prefix that fits in maxBytes plus an ellipsis. Slicing
// on a raw byte index can split a multi-byte UTF-8 rune, which would make the
// value invalid UTF-8 and fail protojson/proto marshaling of the resulting
// proto3 string field (headline/condensed_summary).
func truncateRunes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}

// isValidImpact validates impact enum values
func isValidImpact(impact string) bool {
	validImpacts := []string{"none", "light", "moderate", "severe"}
	for _, valid := range validImpacts {
		if impact == valid {
			return true
		}
	}
	return false
}

// CleanCondensed tidies the condensed summary, which is the incident's
// headline: one trailing full stop is dropped (a headline is a fragment, and
// the model adds one about half the time, so the same headline differed by
// punctuation between revisions). An ellipsis is kept.
func CleanCondensed(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasSuffix(s, ".") && !strings.HasSuffix(s, "..") {
		s = strings.TrimSpace(strings.TrimSuffix(s, "."))
	}
	return s
}
