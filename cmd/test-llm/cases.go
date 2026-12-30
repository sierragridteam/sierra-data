package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/sierragridteam/sierra-data/internal/ingest"
	"github.com/sierragridteam/sierra-data/internal/lib/alerts"
)

// The labelled cases are real published reports, chosen for what a replay of
// recent days rarely holds: closures, chain controls, roads that reopened, and
// weather alerts issued in pairs. A person wrote the labels from the report
// itself, never from an earlier model's answer. Where a report can be read two
// ways the label allows both.

//go:embed cases.json
var casesJSON []byte

type caseSet struct {
	Incidents []incidentCase `json:"incidents"`
	Weather   []weatherCase  `json:"weather"`
}

type incidentCase struct {
	Name        string          `json:"name"`
	Why         string          `json:"why"`
	Raw         alerts.RawAlert `json:"raw"`
	RoadStatus  []string        `json:"road_status"`
	Impact      []string        `json:"impact"`
	ChainStatus []string        `json:"chain_status"`
	Forbid      []string        `json:"forbid"`            // patterns no text field may match
	Require     []string        `json:"require,omitempty"` // patterns some text field must match
}

type weatherCase struct {
	Name        string              `json:"name"`
	Product     string              `json:"product"`
	Headline    string              `json:"headline"`
	Description string              `json:"description"`
	PlaceNames  []string            `json:"place_names"`
	Siblings    []ingest.NWSSibling `json:"siblings"`
}

func loadCases() (caseSet, error) {
	var set caseSet
	err := json.Unmarshal(casesJSON, &set)
	return set, err
}

// problem is one thing wrong with an answer. serious marks what would mislead a
// driver: a road status or chain control outside the label.
type problem struct {
	text    string
	serious bool
}

func checkIncident(c incidentCase, o alerts.StructuredDescription) []problem {
	var out []problem
	enum := func(field, got string, want []string, serious bool) {
		if !slices.Contains(want, got) {
			out = append(out, problem{fmt.Sprintf("%s is `%s`, expected %s", field, got, strings.Join(want, " or ")), serious})
		}
	}
	enum("road_status", o.RoadStatus, c.RoadStatus, true)
	enum("chain_status", o.ChainStatus, c.ChainStatus, true)
	enum("impact", o.Impact, c.Impact, false)

	// Every text field, the structured facts included.
	all, _ := json.Marshal(o)
	for _, p := range c.Forbid {
		if m := regexp.MustCompile(p).FindString(string(all)); m != "" {
			out = append(out, problem{fmt.Sprintf("states %q, which the report does not", m), false})
		}
	}
	for _, p := range c.Require {
		if !regexp.MustCompile(p).Match(all) {
			out = append(out, problem{fmt.Sprintf("states nothing like %q", p), false})
		}
	}
	if n := utf8.RuneCountInString(o.CondensedSummary); n == 0 || n > 80 {
		out = append(out, problem{fmt.Sprintf("condensed_summary is %d characters", n), false})
	}
	return out
}

var (
	caseNumberRE     = regexp.MustCompile(`\d+(?:\.\d+)?`)
	caseCommaRE      = regexp.MustCompile(`(\d),(\d{3})`)
	caseDayRE        = regexp.MustCompile(`(?i)\b(today|tonight|tomorrow|yesterday|this (morning|afternoon|evening|weekend))\b`)
	caseHedgeRE      = regexp.MustCompile(`(?i)\b(could|may|might|possible|possibly)\b`)
	caseTravelRE     = regexp.MustCompile(`(?i)\btravel\b`)
	caseTravelIfRE   = regexp.MustCompile(`(?i)travel could be`)
	caseTravelWillRE = regexp.MustCompile(`(?i)travel will be`)
	caseTravelSoftRE = regexp.MustCompile(`(?i)\b(travel|driving|conditions) (could|may|might|can) be\b|\btravel is likely\b`)
	caseWhatRE       = regexp.MustCompile(`\* WHAT\.\.\.[^*]*`)
	caseHazardSoftRE = regexp.MustCompile(`(?i)\b(snow|winds?|gusts|rain) (could|may|might) (bring|be|reach|fall|gust|accumulate)\b|\b(snow|winds?|gusts|rain)\b[^.]* (is|are) possible\b`)
	caseSentenceRE   = regexp.MustCompile(`[.!?]\s+`)
)

func checkWeather(c weatherCase, o ingest.NWSEnhancement) []problem {
	var out []problem
	add := func(format string, args ...any) { out = append(out, problem{text: fmt.Sprintf(format, args...)}) }

	source := strings.Join(strings.Fields(c.Headline+" "+c.Description), " ")
	sentences := caseSentenceRE.Split(strings.TrimSpace(o.Summary), -1)
	if n := utf8.RuneCountInString(o.Summary); n == 0 || n > 320 || len(sentences) > 2 {
		add("summary is %d characters in %d sentences", n, len(sentences))
	}
	if m := caseDayRE.FindString(o.Summary); m != "" {
		add("summary says %q", m)
	}
	have := caseNumberRE.FindAllString(caseCommaRE.ReplaceAllString(source+" "+strings.Join(c.PlaceNames, " "), "$1$2"), -1)
	for _, n := range caseNumberRE.FindAllString(caseCommaRE.ReplaceAllString(o.Summary, "$1$2"), -1) {
		if !slices.Contains(have, n) {
			add("summary has %s, which the alert does not", n)
		}
	}
	if caseTravelIfRE.MatchString(source) {
		for _, s := range sentences {
			if caseTravelRE.MatchString(s) && !caseHedgeRE.MatchString(s) {
				add("says travel is affected where the alert says it could be: %q", s)
			}
		}
	}
	// The other way round: what the alert says will happen, softened.
	if caseTravelWillRE.MatchString(source) && !caseTravelIfRE.MatchString(source) {
		if m := caseTravelSoftRE.FindString(o.Summary); m != "" {
			add("says %q where the alert says travel will be affected", m)
		}
	}
	if what := caseWhatRE.FindString(source); strings.Contains(what, "expected") && !caseHedgeRE.MatchString(what) {
		if m := caseHazardSoftRE.FindString(o.Summary); m != "" {
			add("says %q where the alert says it is expected", m)
		}
	}
	if len(c.PlaceNames) > 0 && !slices.ContainsFunc(c.PlaceNames, func(p string) bool { return strings.Contains(o.Summary, p) }) {
		add("names none of the supplied places")
	}
	// Without siblings the server ignores the distinction, so it is not judged.
	if len(c.Siblings) > 0 && !ingest.DistinctionAccepted(o.Distinction, c.Product, c.Headline, c.Description) {
		add("distinction %q would be refused", o.Distinction)
	}
	return out
}

// caseWorkers bounds the requests in flight.
const caseWorkers = 4

type caseResult struct {
	name, why, source, answer string
	problems                  []problem
	err                       error
}

func (b bedrockProbe) runCases(r *report, model string) {
	set, err := loadCases()
	if err != nil {
		r.li("**Cases not run**: " + err.Error())
		return
	}
	incidents := pick(b, set.Incidents, func(c *incidentCase) *string { return &c.Name })
	alertCases := pick(b, set.Weather, func(c *weatherCase) *string { return &c.Name })
	if len(incidents)+len(alertCases) == 0 {
		r.li("**Cases not run**: no name matches -only")
		return
	}
	incident := alerts.NewAlertEnhancer(b.ai, model, b.timeout)
	weather := ingest.NewNWSEnhancer(b.ai, model, b.timeout)

	reportCases(r, "Labelled incidents", collect(incidents, func(c incidentCase) caseResult {
		res := caseResult{name: c.Name, why: c.Why, source: c.Raw.Title + "\n" + c.Raw.Description}
		out, err := incident.EnhanceAlert(context.Background(), c.Raw)
		if err != nil {
			res.err = err
			return res
		}
		res.answer, res.problems = out.Response, checkIncident(c, out.StructuredDescription)
		return res
	}))
	reportCases(r, "Labelled weather alerts", collect(alertCases, func(c weatherCase) caseResult {
		res := caseResult{name: c.Name, source: c.Headline + "\n" + c.Description}
		out, err := weather.Enhance(context.Background(), c.Headline, c.Description, c.PlaceNames, c.Siblings)
		if err != nil {
			res.err = err
			return res
		}
		res.answer, res.problems = out.Response, checkWeather(c, out)
		return res
	}))
}

// pick returns the cases b.only names, each b.caseRuns times.
func pick[T any](b bedrockProbe, items []T, name func(*T) *string) []T {
	var out []T
	for _, item := range items {
		base := *name(&item)
		if b.only != nil && !b.only.MatchString(base) {
			continue
		}
		for i := range max(b.caseRuns, 1) {
			if i > 0 {
				*name(&item) = fmt.Sprintf("%s (run %d)", base, i+1)
			}
			out = append(out, item)
		}
	}
	return out
}

// collect runs f over items, caseWorkers at a time, keeping their order.
func collect[T any](items []T, f func(T) caseResult) []caseResult {
	out := make([]caseResult, len(items))
	slots := make(chan struct{}, caseWorkers)
	var wg sync.WaitGroup
	for i, item := range items {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			out[i] = f(item)
		})
	}
	wg.Wait()
	return out
}

func reportCases(r *report, title string, results []caseResult) {
	r.h3(fmt.Sprintf("%s (%d)", title, len(results)))
	var clean, wrong, failed int
	for _, res := range results {
		serious := slices.ContainsFunc(res.problems, func(p problem) bool { return p.serious })
		switch {
		case res.err != nil:
			failed++
			r.li(fmt.Sprintf("%s: **failed**: %v", res.name, res.err))
			continue
		case serious:
			wrong++
		case len(res.problems) == 0:
			clean++
		}
		for _, p := range res.problems {
			mark := ""
			if p.serious {
				mark = "**WRONG** "
			}
			r.li(res.name + ": " + mark + p.text)
		}
		if res.why != "" && len(res.problems) > 0 {
			r.li("  label: " + res.why)
		}
		r.details(res.name, res.source+"\n\n--- answer\n"+res.answer)
	}
	r.li(fmt.Sprintf("**%s: %d of %d clean, %d with a wrong road or chain status, %d failed**",
		title, clean, len(results), wrong, failed))
}
