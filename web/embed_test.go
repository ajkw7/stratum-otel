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
