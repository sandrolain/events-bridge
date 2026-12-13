package bridge

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type routeCandidate struct {
	index    int
	metadata map[string]string
}

type routeMatcher struct {
	mux      *http.ServeMux
	patterns map[string][]routeCandidate
	pathless []routeCandidate
}

type routeSelection struct {
	metadata map[string]string
	index    int
	params   map[string]string
}

type routeSelectionContextKey struct{}

func newRouteMatcher(runners []connectors.RunnerConfig) (*routeMatcher, int, error) {
	matcher := &routeMatcher{mux: http.NewServeMux(), patterns: make(map[string][]routeCandidate)}
	first := -1
	for i, runner := range runners {
		if runner.Route == nil {
			continue
		}
		if first < 0 {
			first = i
		}
		if len(runner.Route.Metadata) == 0 {
			return nil, -1, fmt.Errorf("runner %d route.metadata must contain at least one match", i)
		}
		candidate := routeCandidate{index: i, metadata: runner.Route.Metadata}
		pattern, hasPath := candidate.metadata["http.path"]
		if !hasPath {
			matcher.pathless = append(matcher.pathless, candidate)
			continue
		}
		matcher.patterns[pattern] = append(matcher.patterns[pattern], candidate)
	}
	if first < 0 {
		return nil, -1, nil
	}

	if err := matcher.registerPatterns(); err != nil {
		return nil, -1, err
	}
	if err := rejectOverlappingCandidates(matcher.pathless, "pathless metadata route"); err != nil {
		return nil, -1, err
	}
	return matcher, first, nil
}

func (m *routeMatcher) registerPatterns() error {
	for pattern, candidates := range m.patterns {
		if err := rejectOverlappingCandidates(candidates, pattern); err != nil {
			return err
		}
		pattern := pattern
		if err := registerRoutePattern(m.mux, pattern, m.patternHandler(pattern, candidates)); err != nil {
			return err
		}
	}
	return nil
}

func (m *routeMatcher) patternHandler(pattern string, candidates []routeCandidate) http.HandlerFunc {
	return func(_ http.ResponseWriter, request *http.Request) {
		selection, ok := request.Context().Value(routeSelectionContextKey{}).(*routeSelection)
		if !ok || selection == nil {
			return
		}
		for _, candidate := range candidates {
			if !routeMetadataMatches(candidate.metadata, selection.metadata) {
				continue
			}
			selection.index = candidate.index
			selection.params = make(map[string]string)
			for _, name := range routePathVariableNames(pattern) {
				selection.params[name] = request.PathValue(name)
			}
			return
		}
	}
}

func registerRoutePattern(mux *http.ServeMux, pattern string, handler http.HandlerFunc) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("invalid or conflicting route pattern %q: %v", pattern, recovered)
		}
	}()
	mux.HandleFunc(pattern, handler)
	return nil
}

func rejectOverlappingCandidates(candidates []routeCandidate, label string) error {
	for left := 0; left < len(candidates); left++ {
		for right := left + 1; right < len(candidates); right++ {
			if routeCriteriaOverlap(candidates[left].metadata, candidates[right].metadata) {
				return fmt.Errorf("runners %d and %d have overlapping route metadata for %s", candidates[left].index, candidates[right].index, label)
			}
		}
	}
	return nil
}

func routeCriteriaOverlap(left, right map[string]string) bool {
	for key, value := range left {
		if key == "http.path" {
			continue
		}
		if other, exists := right[key]; exists && other != value {
			return false
		}
	}
	return true
}

func (m *routeMatcher) Match(msg *message.RunnerMessage) (int, map[string]string, error) {
	if m == nil || msg == nil {
		return -1, nil, nil
	}
	metadata, err := msg.GetMetadata()
	if err != nil {
		return -1, nil, fmt.Errorf("read event metadata for route matching: %w", err)
	}
	metadata = maps.Clone(metadata)
	if metadata == nil {
		metadata = make(map[string]string)
	}
	if request := msg.GetHTTPRequest(); request != nil {
		metadata["http.method"] = request.Method
		metadata["http.path"] = request.Path
		for key, values := range request.Query {
			metadata["http.query."+key] = strings.Join(values, ",")
		}
		for key, values := range request.Headers {
			metadata["http.header."+strings.ToLower(key)] = strings.Join(values, ",")
		}
	}

	if path := metadata["http.path"]; path != "" && len(m.patterns) > 0 {
		requestURL, err := url.ParseRequestURI(path)
		if err == nil && requestURL.Path != "" {
			selection := &routeSelection{metadata: metadata, index: -1}
			ctx := context.WithValue(context.Background(), routeSelectionContextKey{}, selection)
			request := (&http.Request{Method: metadata["http.method"], URL: requestURL, Header: make(http.Header)}).WithContext(ctx)
			recorder := httptest.NewRecorder()
			m.mux.ServeHTTP(recorder, request)
			if selection.index >= 0 {
				return selection.index, selection.params, nil
			}
		}
	}

	for _, candidate := range m.pathless {
		if routeMetadataMatches(candidate.metadata, metadata) {
			return candidate.index, nil, nil
		}
	}
	return -1, nil, nil
}

func routeMetadataMatches(criteria, metadata map[string]string) bool {
	for key, expected := range criteria {
		if key == "http.path" {
			continue
		}
		if value, exists := metadata[key]; !exists || value != expected {
			return false
		}
	}
	return true
}

func routePathVariableNames(pattern string) []string {
	var names []string
	for _, part := range strings.Split(pattern, "/") {
		if strings.HasPrefix(part, "{") && strings.HasSuffix(part, "}") {
			name := strings.TrimSuffix(strings.TrimPrefix(part, "{"), "}")
			name = strings.TrimSuffix(name, "...")
			if name != "" {
				names = append(names, name)
			}
		}
	}
	return names
}
