package logbound

import (
	"bytes"
	"strings"
	"testing"
)

func TestBudgetForwardsWithinLimits(t *testing.T) {
	var out bytes.Buffer
	b := NewBudget(100, 10, nil)
	w := b.Writer(&out)
	_, _ = w.Write([]byte("one\ntwo\n"))
	if out.String() != "one\ntwo\n" {
		t.Fatalf("got %q", out.String())
	}
}

func TestBudgetStopsAtByteLimitWithOneMarker(t *testing.T) {
	var out bytes.Buffer
	truncated := 0
	b := NewBudget(4, 10, func() { truncated++ })
	w := b.Writer(&out)
	_, _ = w.Write([]byte("abcdef"))
	_, _ = w.Write([]byte("more"))
	if !strings.HasPrefix(out.String(), "abcd\n[events-bridge: output truncated") {
		t.Fatalf("got %q", out.String())
	}
	if strings.Count(out.String(), "truncated") != 1 || truncated != 1 {
		t.Fatalf("marker or callback repeated: %q, callbacks=%d", out.String(), truncated)
	}
}

func TestBudgetStopsAtLineLimit(t *testing.T) {
	var out bytes.Buffer
	b := NewBudget(1000, 2, nil)
	_, _ = b.Writer(&out).Write([]byte("a\nb\nc\n"))
	if strings.Contains(out.String(), "\nc\n") {
		t.Fatalf("third line was forwarded: %q", out.String())
	}
}

func TestBudgetIsSharedAcrossWriters(t *testing.T) {
	var out bytes.Buffer
	b := NewBudget(5, 10, nil)
	_, _ = b.Writer(&out).Write([]byte("abc"))
	_, _ = b.Writer(&out).Write([]byte("def"))
	if !strings.HasPrefix(out.String(), "abcde\n[events-bridge") || strings.Contains(out.String(), "def") {
		t.Fatalf("shared budget not applied: %q", out.String())
	}
}

func TestLineLoggerEmitsLinesAndFlushesPartial(t *testing.T) {
	var lines []string
	l := NewLineLogger(func(line string) { lines = append(lines, line) })
	n, err := l.Write([]byte("first\nsec"))
	if err != nil || n != len("first\nsec") {
		t.Fatalf("Write = %d, %v", n, err)
	}
	_, _ = l.Write([]byte("ond\nthird"))
	l.Flush()
	want := []string{"first", "second", "third"}
	if strings.Join(lines, "|") != strings.Join(want, "|") {
		t.Fatalf("lines = %q, want %q", lines, want)
	}
}
