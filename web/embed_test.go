package web

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// Browsers refuse to submit a form with a number that is not a multiple of its step, and policies
// set through the config or the API can hold any number.
func TestPolicyFormAcceptsAnyNumber(t *testing.T) {
	html, err := os.ReadFile("static/index.html")
	if err != nil {
		t.Fatal(err)
	}
	_, form, _ := strings.Cut(string(html), `id="policyForm"`)
	form, _, _ = strings.Cut(form, "</form>")
	inputs := regexp.MustCompile(`<input type="number"[^>]*>`).FindAllString(form, -1)
	if len(inputs) != 4 {
		t.Fatalf("found %d number inputs in the policy form, want 4", len(inputs))
	}
	for _, input := range inputs {
		if !strings.Contains(input, `step="any"`) {
			t.Errorf("only accepts multiples of its step: %s", input)
		}
	}
}

func TestProfilesUIElementsEmbedded(t *testing.T) {
	htmlBytes, err := os.ReadFile("static/index.html")
	if err != nil {
		t.Fatal(err)
	}
	html := string(htmlBytes)
	for _, want := range []string{
		`data-tab="profiles"`,
		`id="tab-profiles"`,
		`id="profileTypeSelect"`,
		`id="profileService"`,
		`id="profileFilter"`,
		`id="profileHighlight"`,
		`id="profileTraceID"`,
		`id="btnUploadPprof"`,
		`/api/v1/export/profiles.arrow`,
		`id="flamegraphContainer"`,
		`id="btnFlameResetZoom"`,
		`id="topFunctionsBody"`,
		`id="kpiStoreProfiles"`,
	} {
		if !strings.Contains(html, want) {
			t.Errorf("index.html missing %s", want)
		}
	}

	jsBytes, err := os.ReadFile("static/app.js")
	if err != nil {
		t.Fatal(err)
	}
	js := string(jsBytes)
	for _, want := range []string{
		`/api/v1/profiles/types`,
		`/api/v1/profiles/flamegraph`,
		`/api/v1/profiles/pprof`,
		`View Profiles`,
		`computeFlameLayout`,
	} {
		if !strings.Contains(js, want) {
			t.Errorf("app.js missing %s", want)
		}
	}
}

// The unit has to be chosen with the type: "cpu" may come in nanoseconds and as a count.
func TestProfileTypeOptionsIncludeTheUnit(t *testing.T) {
	js, err := os.ReadFile("static/app.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`JSON.stringify([t.profile_type, t.unit])`, `params.set('unit', unit)`} {
		if !strings.Contains(string(js), want) {
			t.Errorf("app.js missing %s", want)
		}
	}
}
