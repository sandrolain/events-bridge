package bridge

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/sandrolain/events-bridge/src/common/httppattern"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type routeCandidate struct {
	index    int
	metadata map[string]string
}

type routeMatcher struct {
	paths    *httppattern.Matcher
	patterns map[string][]routeCandidate
	pathless []routeCandidate
}

func newRouteMatcher(runners []connectors.RunnerConfig) (*routeMatcher, int, error) {
	matcher := &routeMatcher{patterns: make(map[string][]routeCandidate)}
	first := -1
	var errs []error
	for i, runner := range runners {
		if runner.Route == nil {
			continue
		}
		if first < 0 {
			first = i
		}
		if len(runner.Route.Metadata) == 0 {
			errs = append(errs, fmt.Errorf("runner %d route.metadata must contain at least one match", i))
			continue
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

	errs = append(errs, matcher.registerPatterns(), rejectOverlappingCandidates(matcher.pathless, "pathless metadata route"))
	if err := errors.Join(errs...); err != nil {
		return nil, -1, err
	}
	return matcher, first, nil
}

func (m *routeMatcher) registerPatterns() error {
	var errs []error
	patterns := slices.Sorted(maps.Keys(m.patterns))
	for _, pattern := range patterns {
		errs = append(errs, rejectOverlappingCandidates(m.patterns[pattern], pattern))
	}
	matcher, err := httppattern.New(patterns)
	if err != nil {
		errs = append(errs, fmt.Errorf("compile runner route paths: %w", err))
	}
	m.paths = matcher
	return errors.Join(errs...)
}

func rejectOverlappingCandidates(candidates []routeCandidate, label string) error {
	var errs []error
	for left := 0; left < len(candidates); left++ {
		for right := left + 1; right < len(candidates); right++ {
			if routeCriteriaOverlap(candidates[left].metadata, candidates[right].metadata) {
				errs = append(errs, fmt.Errorf("runners %d and %d have overlapping route metadata for %s", candidates[left].index, candidates[right].index, label))
			}
		}
	}
	return errors.Join(errs...)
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
	metadata, err := routeMatchingMetadata(msg)
	if err != nil {
		return -1, nil, err
	}

	if path := metadata["http.path"]; path != "" && m.paths != nil {
		if match, ok := m.paths.Match(path); ok {
			for _, candidate := range m.patterns[match.Pattern] {
				if routeMetadataMatches(candidate.metadata, metadata) {
					return candidate.index, match.Params, nil
				}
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

func routeMatchingMetadata(msg *message.RunnerMessage) (map[string]string, error) {
	metadata, err := msg.GetMetadata()
	if err != nil {
		return nil, fmt.Errorf("read event metadata for route matching: %w", err)
	}
	metadata = maps.Clone(metadata)
	if metadata == nil {
		metadata = make(map[string]string)
	}
	request := msg.GetHTTPRequest()
	if request == nil {
		// Only HTTP sources provide http.* routing keys. Other sources may carry
		// client-controlled metadata with the same names, which must not select routes.
		for key := range metadata {
			if strings.HasPrefix(key, "http.") {
				delete(metadata, key)
			}
		}
	} else {
		metadata["http.method"] = request.Method
		metadata["http.path"] = request.Path
		for key, values := range request.Query {
			metadata["http.query."+key] = strings.Join(values, ", ")
		}
		for key, values := range request.Headers {
			if joined, ok := message.JoinHeaderValues(key, values); ok {
				metadata["http.header."+strings.ToLower(key)] = joined
			}
		}
	}
	return metadata, nil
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
