package httppattern

import "testing"

func TestMatcherSelectsMostSpecificPatternAndCapturesValues(t *testing.T) {
	matcher, err := New([]string{"/items/{id}", "/items/fixed"})
	if err != nil {
		t.Fatal(err)
	}

	match, ok := matcher.Match("/items/42?view=full")
	if !ok || match.Pattern != "/items/{id}" || match.Params["id"] != "42" {
		t.Fatalf("Match() = %#v, %v; want wildcard capture id=42", match, ok)
	}

	match, ok = matcher.Match("/items/fixed")
	if !ok || match.Pattern != "/items/fixed" || len(match.Params) != 0 {
		t.Fatalf("Match() = %#v, %v; want literal pattern", match, ok)
	}
}

func TestNewRejectsInvalidAndConflictingPatterns(t *testing.T) {
	for _, patterns := range [][]string{{"items"}, {"/items/{id}", "/items/{name}"}} {
		if _, err := New(patterns); err == nil {
			t.Errorf("New(%q) succeeded, want error", patterns)
		}
	}
}
