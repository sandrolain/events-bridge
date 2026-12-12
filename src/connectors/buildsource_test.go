package connectors

import (
	"context"
	"testing"
)

type testBuildSource struct{}

func (testBuildSource) Snapshot(_ context.Context, directory string) (BuildSnapshot, error) {
	return BuildSnapshot{Directory: directory, Revision: "revision-1"}, nil
}

func (testBuildSource) Close() error { return nil }

var _ BuildSource = testBuildSource{}

func TestBuildSourceSnapshotCarriesDirectoryAndRevision(t *testing.T) {
	got, err := (testBuildSource{}).Snapshot(context.Background(), "snapshot-dir")
	if err != nil {
		t.Fatal(err)
	}
	if got.Directory != "snapshot-dir" || got.Revision != "revision-1" {
		t.Fatalf("Snapshot() = %+v, want caller directory and stable revision", got)
	}
}
