package connectors

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

type scriptedRevisions struct {
	mu        sync.Mutex
	revisions []string
	errs      []error
}

func (s *scriptedRevisions) Revision(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]
		if err != nil {
			return "", err
		}
	}
	if len(s.revisions) == 1 {
		return s.revisions[0], nil
	}
	current := s.revisions[0]
	s.revisions = s.revisions[1:]
	return current, nil
}

func TestPollRevisionsReportsChangesOnly(t *testing.T) {
	provider := &scriptedRevisions{revisions: []string{"a", "a", "b", "b"}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var got []string
	var errCount int
	err := PollRevisions(ctx, provider, time.Millisecond, func(r string) { got = append(got, r) }, func(error) { errCount++ })
	if err != nil {
		t.Fatalf("PollRevisions error: %v", err)
	}
	if len(got) < 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("expected changes a then b, got %v", got)
	}
	for i := 2; i < len(got); i++ {
		if got[i] == got[i-1] {
			t.Fatalf("repeated revision reported: %v", got)
		}
	}
}

func TestPollRevisionsKeepsPollingAfterErrors(t *testing.T) {
	provider := &scriptedRevisions{
		revisions: []string{"c"},
		errs:      []error{errors.New("temporary")},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	var got []string
	var errs []error
	if err := PollRevisions(ctx, provider, time.Millisecond, func(r string) { got = append(got, r) }, func(e error) { errs = append(errs, e) }); err != nil {
		t.Fatalf("PollRevisions error: %v", err)
	}
	if len(errs) != 1 || len(got) != 1 || got[0] != "c" {
		t.Fatalf("expected one error then revision c, got errs=%v got=%v", errs, got)
	}
}

func TestPollRevisionsRejectsNonPositiveInterval(t *testing.T) {
	if err := PollRevisions(context.Background(), &scriptedRevisions{revisions: []string{"x"}}, 0, func(string) {}, nil); err == nil {
		t.Fatal("expected an error for a zero interval")
	}
}

type traceRunner struct{}

func (traceRunner) Process(context.Context, *message.RunnerInput) error { return nil }
func (traceRunner) Close() error                                        { return nil }
func (traceRunner) TracePropagationSupported() bool                     { return true }

type planRunner struct{ traceRunner }

func (planRunner) RunnerCapabilities() RunnerCapabilities {
	return RunnerCapabilities{Services: true}
}

func TestRunnerCapabilitiesOfDerivesFromOptionalInterfaces(t *testing.T) {
	derived := RunnerCapabilitiesOf(traceRunner{})
	if !derived.TracePropagation || derived.Services {
		t.Fatalf("unexpected derived capabilities: %+v", derived)
	}
	declared := RunnerCapabilitiesOf(planRunner{})
	if declared.TracePropagation || !declared.Services {
		t.Fatalf("declared capabilities should win: %+v", declared)
	}
}
