package httppattern

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
)

// Match contains the ServeMux path pattern selected for a request and its captures.
type Match struct {
	Pattern string
	Params  map[string]string
}

// Matcher compiles path-only patterns with the standard library ServeMux rules.
type Matcher struct {
	mux      *http.ServeMux
	patterns map[string]struct{}
}

// New compiles path-only patterns and rejects invalid or conflicting patterns.
func New(patterns []string) (*Matcher, error) {
	m := &Matcher{mux: http.NewServeMux(), patterns: make(map[string]struct{}, len(patterns))}
	var errs []error
	for _, pattern := range patterns {
		if !strings.HasPrefix(pattern, "/") {
			errs = append(errs, fmt.Errorf("path pattern %q must start with /", pattern))
			continue
		}
		if _, exists := m.patterns[pattern]; exists {
			continue
		}
		if err := register(m.mux, pattern); err != nil {
			errs = append(errs, err)
			continue
		}
		m.patterns[pattern] = struct{}{}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return m, nil
}

// Match selects the most-specific matching pattern and returns its path captures.
func (m *Matcher) Match(path string) (*Match, bool) {
	if m == nil || len(m.patterns) == 0 {
		return nil, false
	}
	requestURL, err := url.ParseRequestURI(path)
	if err != nil || requestURL.Path == "" {
		return nil, false
	}
	var result *Match
	request := (&http.Request{URL: requestURL}).WithContext(context.WithValue(context.Background(), matcherContextKey{}, func(pattern string, params map[string]string) {
		result = &Match{Pattern: pattern, Params: params}
	}))
	m.mux.ServeHTTP(httptest.NewRecorder(), request)
	return result, result != nil
}

type matcherContextKey struct{}

func register(mux *http.ServeMux, pattern string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("invalid or conflicting path pattern %q: %v", pattern, recovered)
		}
	}()
	mux.HandleFunc(pattern, func(_ http.ResponseWriter, request *http.Request) {
		set, ok := request.Context().Value(matcherContextKey{}).(func(string, map[string]string))
		if !ok {
			return
		}
		params := make(map[string]string)
		for _, name := range variableNames(pattern) {
			params[name] = request.PathValue(name)
		}
		set(pattern, params)
	})
	return nil
}

func variableNames(pattern string) []string {
	var names []string
	for _, part := range strings.Split(pattern, "/") {
		if strings.HasPrefix(part, "{") && strings.HasSuffix(part, "}") {
			name := strings.TrimSuffix(strings.TrimPrefix(part, "{"), "}")
			name = strings.TrimSuffix(name, "...")
			if name != "" && name != "$" {
				names = append(names, name)
			}
		}
	}
	return names
}
