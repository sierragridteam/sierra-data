package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"time"

	"github.com/sierragridteam/sierra-data/internal/ingest"
	"github.com/sierragridteam/sierra-data/internal/lib/alerts"
	"github.com/sierragridteam/sierra-data/internal/lib/llm"
)

// The Bedrock leg (-provider=bedrock) runs the server's own enhancers, not a
// copy of their requests: the two fixtures, then -replay real alerts the Grid
// has already published with a model's answer, side by side with that answer.
// The Grid keeps each request beside its response, so the corpus is public and
// needs no key; the models need AWS credentials that may invoke them.

type bedrockProbe struct {
	ai       llm.JSONCompleter
	timeout  time.Duration
	grid     string         // base URL whose /api/v1/history is replayed
	from     time.Time      // start of the replayed window
	replay   int            // how many of each kind to replay
	cases    bool           // also run and score the labelled cases
	only     *regexp.Regexp // the cases to run, by name; nil is all of them
	caseRuns int            // answers to ask for per case: one says little about a fix
}

func runBedrock(region string, models []string, runs int, b bedrockProbe) (*report, error) {
	ai, err := llm.NewBedrock(context.Background(), region)
	if err != nil {
		return nil, err
	}
	b.ai = ai

	r := &report{}
	r.h1("Bedrock enhancer probe")
	r.kv("Region", region)
	r.kv("Run at", time.Now().UTC().Format(time.RFC3339))

	var incidents, weather []recorded
	if b.replay > 0 {
		if incidents, err = b.recorded("ROAD_INCIDENT", b.from, b.from.AddDate(0, 0, 7)); err != nil {
			return nil, err
		}
		// Weather alerts are rarer, so the month before counts too.
		if weather, err = b.recorded("WEATHER_ALERT", b.from.AddDate(0, -1, 0), b.from.AddDate(0, 0, 7)); err != nil {
			return nil, err
		}
		r.kv("Replayed from", fmt.Sprintf("%s, from %s: %d incidents, %d weather alerts",
			b.grid, b.from.Format(time.DateOnly), len(incidents), len(weather)))
	}
	for _, m := range models {
		b.model(r, m, runs, incidents, weather)
	}
	return r, nil
}

func (b bedrockProbe) model(r *report, model string, runs int, incidents, weather []recorded) {
	r.h2("Model `" + model + "`")

	r.h3("Incident fixture, through the server's enhancer")
	enh := alerts.NewAlertEnhancer(b.ai, model, b.timeout)
	var took []time.Duration
	for i := range max(runs, 1) {
		start := time.Now()
		out, err := enh.EnhanceAlert(context.Background(), incidentFixture)
		d := time.Since(start)
		if err != nil {
			r.li(fmt.Sprintf("**Failed** after %s: %v", d.Round(100*time.Millisecond), err))
			continue
		}
		// The first call may include Bedrock compiling the schema.
		r.li(fmt.Sprintf("run %d: %s", i+1, d.Round(100*time.Millisecond)))
		if len(took) == 0 {
			scoreIncident(r, out.StructuredDescription)
			r.details("raw response", out.Response)
		}
		took = append(took, d)
	}
	if len(took) == 0 {
		return // the model does not answer: nothing below would either
	}

	r.h3("NWS fixture, through the server's enhancer")
	start := time.Now()
	out, err := ingest.NewNWSEnhancer(b.ai, model, b.timeout).Enhance(context.Background(),
		nwsHeadline, nwsDescription, []string{"Ebbetts Pass Corridor"}, nil)
	if err != nil {
		r.li("**Failed**: " + err.Error())
	} else {
		r.li("took " + time.Since(start).Round(100*time.Millisecond).String())
		scoreNWS(r, out.Summary)
		if out.Distinction != "" {
			r.li(fmt.Sprintf("**Distinction without siblings** %q (rule 14 asks for an empty string)", out.Distinction))
		}
	}

	if b.cases {
		b.runCases(r, model)
	}
	b.replayAll(r, model, "Replayed incidents", incidents, llm.JSONRequest{
		System: alerts.SystemPrompt, SchemaName: alerts.AlertEnhancementSchemaName, Schema: alerts.AlertEnhancementSchema, MaxTokens: 3000,
	}, []string{"impact", "road_status", "chain_status"})
	b.replayAll(r, model, "Replayed weather alerts", weather, llm.JSONRequest{
		System: ingest.NWSSystemPrompt, SchemaName: ingest.NWSSummarySchemaName, Schema: ingest.NWSSummarySchema, MaxTokens: 1500,
	}, nil)
}

// recorded is one published enhancement: what a model was sent and answered.
type recorded struct{ Model, Request, Response string }

// recorded reads up to b.replay distinct enhancements of layer from the Grid.
// None at all is an error: the window was not one with a working model.
func (b bedrockProbe) recorded(layer string, from, to time.Time) ([]recorded, error) {
	q := url.Values{
		"layer": {layer}, "page_size": {"200"}, "enhancement_io": {"true"},
		"from": {from.Format(time.RFC3339)}, "to": {to.Format(time.RFC3339)},
	}
	client := http.Client{Timeout: time.Minute}
	resp, err := client.Get(b.grid + "/api/v1/history?" + q.Encode())
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("reading %s history: HTTP %d", layer, resp.StatusCode)
	}
	var page struct {
		Revisions []struct {
			Event struct {
				Enhancement *recorded `json:"enhancement"`
			} `json:"event"`
		} `json:"revisions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
		return nil, fmt.Errorf("reading %s history: %w", layer, err)
	}
	seen := map[string]bool{}
	var out []recorded
	for _, rev := range page.Revisions {
		e := rev.Event.Enhancement
		if e == nil || e.Request == "" || seen[e.Request] || len(out) == b.replay {
			continue
		}
		seen[e.Request] = true
		out = append(out, *e)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no enhanced %s revision between %s and %s (-replay-from)", layer, from.Format(time.DateOnly), to.Format(time.DateOnly))
	}
	return out, nil
}

// replayAll sends each recorded request to model and prints both answers.
// Agreement on the enum fields is counted; the prose is for a person to read,
// against the request, for facts neither the source nor the prompt stated.
func (b bedrockProbe) replayAll(r *report, model, title string, set []recorded, req llm.JSONRequest, compare []string) {
	if len(set) == 0 {
		return
	}
	r.h3(fmt.Sprintf("%s (%d)", title, len(set)))
	req.Model, req.Temperature = model, 0.1
	agree := map[string]int{}
	var took []time.Duration
	for i, rec := range set {
		req.Prompt = rec.Request
		ctx, cancel := context.WithTimeout(context.Background(), b.timeout)
		start := time.Now()
		answer, err := b.ai.CompleteJSON(ctx, req)
		cancel()
		if err != nil {
			r.li(fmt.Sprintf("%d: **failed**: %v", i+1, err))
			continue
		}
		took = append(took, time.Since(start))
		var was, now map[string]any
		if json.Unmarshal([]byte(answer), &now) != nil {
			r.li(fmt.Sprintf("%d: **not JSON**", i+1))
			continue
		}
		_ = json.Unmarshal([]byte(rec.Response), &was)
		for _, k := range compare {
			if was[k] == now[k] {
				agree[k]++
			} else {
				r.li(fmt.Sprintf("%d: %s was `%v`, now `%v`", i+1, k, was[k], now[k]))
			}
		}
		r.details(fmt.Sprintf("%d: request, recorded answer (%s), new answer", i+1, rec.Model),
			rec.Request+"\n\n--- recorded\n"+rec.Response+"\n\n--- "+model+"\n"+answer)
	}
	for _, k := range compare {
		r.li(fmt.Sprintf("%s: same as recorded in %d of %d", k, agree[k], len(set)))
	}
	if len(took) > 0 {
		sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
		r.li(fmt.Sprintf("answered %d of %d; median %s, max %s", len(took), len(set),
			took[len(took)/2].Round(100*time.Millisecond), took[len(took)-1].Round(100*time.Millisecond)))
	}
}

func writeReport(r *report, out string) {
	fmt.Print(r.String())
	if out == "" {
		return
	}
	if err := os.WriteFile(out, []byte(r.String()), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "test-llm: write %s: %v\n", out, err)
		os.Exit(1)
	}
}
